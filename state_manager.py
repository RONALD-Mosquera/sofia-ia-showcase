"""
state_manager.py — Gestor de Estado Global Asíncrono (Marcapasos L1)
Mantiene un caché local de tickers, posiciones y métricas de Hyperliquid en RAM para
evitar el antipatrón N+1 y el Rate Limiting (HTTP 429) en el watchdog.

Patches aplicados (Informe Forense 2026-08-26):
  [P1] POST-STOP COOLDOWN: Bloquea re-entradas 1h tras TIME_IN_ZONE_SOFT_SL.
  [P4] STARTUP WARMUP GATE: Ventana de 90s post-arranque sin nuevas señales de entrada.
"""

import asyncio
import collections
import logging
import math
import multiprocessing
import threading
import time
from collections import OrderedDict
from collections.abc import Iterable
from datetime import UTC, datetime, timedelta
from typing import Any

import pandas as pd

from alerts.risk_filter_v2 import evaluate_structural_regime_6h
from sectors import (
    ACTIVE_UNIVERSE,
    ELITE_SET,
    clean_symbol,
    get_symbol_candle_limit,
)
from strategy_params import (
    ACTIVE_STRATEGIES,
    ELITE_CLUSTERS,
    FENIX_CLUSTERS,
    MACRO_ANCHORS,
    get_backoff_hours,
)
from utils.orders import normalize_order
from utils.throttle import Throttle, warn_throttled

logger = logging.getLogger(__name__)

# Mapa de duración de timeframe en milisegundos para cálculo de velas
_TF_MS_MAP = {
    '1m': 60_000,   '3m': 180_000,   '5m': 300_000,
    '15m': 900_000, '30m': 1_800_000, '1h': 3_600_000,
    '4h': 14_400_000, '6h': 21_600_000, '1d': 86_400_000,
}

_DERIVED_TIMEFRAMES: tuple[str, ...] = ("1h", "4h", "6h", "1d")
_RESAMPLE_RULE_MAP: dict[str, str] = {"1h": "1h", "4h": "4h", "6h": "6h", "1d": "1D"}
_RECONCILED_FILL_MAX_CACHE: int = 1000


def _resample_ohlcv_df(base_df: pd.DataFrame, rule: str) -> pd.DataFrame:
    """Re-muestrea velas 15m a un timeframe superior sin retener locks asyncio."""
    if base_df is None or base_df.empty or not isinstance(base_df.index, pd.DatetimeIndex):
        return pd.DataFrame()
    return base_df.resample(rule, label="left", closed="left").agg({
        'open': 'first',
        'high': 'max',
        'low': 'min',
        'close': 'last',
        'volume': 'sum',
    }).dropna()

# ── [REMEDIACIÓN 2026-09-10 · H7/C4r] Throttle ÚNICO (utils/throttle.py) ────────────────
# Antes coexistían cinco implementaciones divergentes del mismo concepto. Estas dos ventanas
# se declaran aquí como única fuente de verdad; el resto del sistema importa el mismo util.
_DD_SKIP_WARN_THROTTLE_SECONDS: float = 300.0
_DD_SKIP_THROTTLE = Throttle(default_ttl=_DD_SKIP_WARN_THROTTLE_SECONDS)

# Escala de backoff adaptativo para disyuntor NLP/LLM (15m, 30m, 1h, 2h)
_NLP_COOLDOWN_STEPS: list[float] = [900.0, 1800.0, 3600.0, 7200.0]

# Ventana de gracia antes de congelar una estrategia por ATRIBUCIÓN DEGRADADA de PnL
# [REMEDIACIÓN · D3/B1 · decisión del operador: fail-closed al congelar]
# Debe superar varios ciclos del watchdog (30 s) y varios refrescos de la caché de DB (15 s):
# si no, toda entrada recién abierta (posición en L1 aún no presente en la caché de DB)
# congelaría su propia estrategia durante 4 h por un artefacto de caché.
UNATTRIBUTED_FREEZE_GRACE_SECONDS: float = 90.0

# Frames REALES consecutivos del feed privado necesarios para levantar un halt/coma.
# [REMEDIACIÓN · D1] Antes se contaban también los refrescos REST, de modo que un feed mudo
# con REST sano levantaba el halt en ~45 min (3 × 900 s).
_WEBDATA2_RECOVERY_CYCLES: int = 3

# 🚨 [MIGRACIÓN 2026-09-10 · SSOT del halt] Fuentes que acreditan un LIBRO COMPLETO del feed
# privado y por tanto pueden levantar el halt de entradas / el coma inducido.
# El L1 retiró el canal `webData2` del WebSocket (rechazo verificado en vivo) y el feed pasó a
# ser multi-canal (`webData3` + `clearinghouseState` + `openOrders`), entregado por
# `ws_client.py` bajo la etiqueta `l1_ws_full` cuando AMBAS partes son observaciones de WS
# vigentes. Se conserva `webdata2` como alias para no romper despliegues antiguos.
# Un frame COMPUESTO con caché se etiqueta `webdata2_partial` y NUNCA entra en este conjunto:
# esa es la garantía de que el halt no se levanta con una foto incompleta del libro.
_L1_FULL_SNAPSHOT_SOURCES: frozenset[str] = frozenset({"l1_ws_full", "webdata2"})

def _safe_float(val, fallback: float) -> float:
    """Convierte a float con guardia NaN/None; retorna fallback si inválido."""
    try:
        f = float(val)
        return fallback if math.isnan(f) else f
    except (TypeError, ValueError):
        return fallback

class L1StateManager:
    """
    Caché Singleton en RAM que almacena el estado actual de Hyperliquid (L1).
    """
    _instance: "L1StateManager | None" = None
    _initialized: bool = False

    def __new__(cls, *args: Any, **kwargs: Any) -> "L1StateManager":
        if cls._instance is None:
            cls._instance = super().__new__(cls)
            cls._instance._initialized = False
        return cls._instance

    def __init__(self) -> None:
        if self._initialized:
            return
        self._initialized = True

        self.tickers: dict[str, Any] = {}
        self.positions: list[dict[str, Any]] = []
        self.global_open_orders: list[dict[str, Any]] = []
        self.global_account_state: dict[str, float] = {"balance": 0.0, "equity": 0.0, "floating_pnl": 0.0}
        self.l1_pnl_map: dict[str, float] = {}
        self.l1_margin_map: dict[str, float] = {}
        self.l1_size_map: dict[str, float] = {}
        self.active_l1_bases: set[str] = set()
        self.ohlcv_data: dict[str, dict[str, Any]] = {}  # symbol -> timeframe -> pd.DataFrame
        self._ohlcv_versions: dict[str, int] = {}
        self._closed_versions: dict[str, int] = {}
        self._derived_meta: dict[tuple[str, str], tuple[Any, int]] = {}

        # --- ESCUDO ANTI-CHOP EN RAM O(1) ---
        self.loss_tracker: dict[str, list[float]] = {}  # symbol -> list of float timestamps (UTC)
        self.cooldown_registry: dict[str, float] = {}  # symbol -> float timestamp (expiration)

        # --- COMA INDUCIDO ---
        self.is_coma_induced: bool = False
        self.webdata2_success_cycles: int = 0
        # [REMEDIACIÓN 2026-09-10 · D2 · decisión del operador: HALT de apertura en desync]
        # Flag DEDICADO que suspende ÚNICAMENTE la apertura de exposición. NO se reutiliza
        # `is_coma_induced` porque ese flag además hace abortar el sweeper (main.py:1982),
        # que es el único mecanismo que restaura SL/TP: acoplar ambos dejaría las posiciones
        # sin stop-loss y sin nadie que los reponga (hallazgo D2 del informe).
        self.entries_halted_reason: str | None = None

        # --- [P1] POST-STOP COOLDOWN O(1) (Parche Forense Bug Crítico #1) ---
        # Bloquea re-entradas direccionales hasta 1h después de un TIME_IN_ZONE_SOFT_SL.
        # Previene el bucle de pérdida: cierre → re-entrada inmediata en el mismo activo adverso.
        self._stop_cooldown_registry: dict[str, float] = {}  # symbol -> expiration timestamp (UTC)
        # [V2] Cooldown direccional persistente: (clean_symbol, DIRECTION) -> metadata dict
        self._directional_cooldowns: dict[tuple[str, str], dict[str, Any]] = {}

        # --- [P4] STARTUP WARMUP GATE O(1) (Parche Forense Problema Alto #4) ---
        # Ventana de 90s post-arranque: el RADAR hidrata caché pero rechaza señales nuevas.
        # Previene entradas con tickers congelados (Stale 429 CloudFront en los primeros 60s).
        self._startup_warmup_until: float = 0.0  # Unix timestamp de fin de ventana

        # --- ESCUDO STOP LOSS ANTI-MECHA (Time-in-Zone RAM O(1)) ---
        self._zone_breach_timers: dict[str, float] = {}  # symbol -> float timestamp (entrada en zona)

        # --- SINCRONIZACIÓN ESTRICTA (Race Condition Sweeper) ---
        self._last_action_times: dict[str, float] = {}  # symbol -> float timestamp (UTC)
        self._symbol_status: dict[str, str] = {}  # symbol -> status ('PENDING_CLOSE', etc)
        self._symbol_status_times: dict[str, float] = {}

        # --- SISTEMA DE ÉPOCAS (Amnesia Táctica & High-Watermark Clawback) en RAM O(1) ---
        self.is_epoch_active: bool = False
        self.epoch_high_watermark: float = 0.0
        self.epoch_initial_capital: float = 0.0

        try:
            if multiprocessing.current_process().name == "MainProcess":
                from alerts.portfolio_manager import portfolio_manager
                locks = portfolio_manager.get_system_locks()
                self._risk_modifier: float = float(locks.get("risk_modifier", 1.0))
            else:
                self._risk_modifier = 1.0
        except Exception as err:
            logger.error(
                f"❌ [STATE MANAGER INIT] Error hidratando risk_modifier desde DB (fail-closed 0.50): {err}",
                exc_info=True,
            )
            self._risk_modifier = 0.5

        # --- SISTEMA DE ENFRIAMIENTO DINÁMICO & AUTO-RECUPERACIÓN (RAM O(1)) ---
        self.drawdown_cooldown_until: datetime | None = None
        self.auto_recoveries_24h: int = 0
        self.warm_up_trades_remaining: int = 0

        # --- CIRCUIT BREAKER NLP ---
        self._nlp_circuit_fails: int = 0
        self._nlp_circuit_until: float = 0.0

        # --- CONTROL DE RIESGO BI-MOTOR: FROZEN STATES & BACKOFF EXPONENCIAL O(1) ---
        self.strategy_risk_states: dict[str, dict[str, Any]] = {
            "Vam_elite": {
                "status": "ACTIVE",               # "ACTIVE" | "FROZEN"
                "dd_calibrado": 10.0,             # Semilla inicial o valor calibrado
                "initial_allocation": 0.0,        # [P0-3 FIX] 0.0 = NO establecido (antes: placeholder 10.0)
                "frozen_reason": None,
                "frozen_at": None,
                "calibration_attempt": 0,
                "next_calibration_at": None,
                "strategy_hwm": 0.0,
                "strategy_realized_pnl": 0.0,
            },
            "Fenix_elite": {
                "status": "ACTIVE",
                "dd_calibrado": 10.0,
                "initial_allocation": 0.0,
                "frozen_reason": None,
                "frozen_at": None,
                "calibration_attempt": 0,
                "next_calibration_at": None,
                "strategy_hwm": 0.0,
                "strategy_realized_pnl": 0.0,
            },
        }

        # Cached DB fields for Zero-Latency visual reconexión
        self.cached_win_rate: float = 0.0
        self.cached_total_trades: int = 0
        self.cached_pnl_total: float = 0.0
        self.cached_profit_factor: float = 0.0
        self.cached_closed_positions: list[dict[str, Any]] = []
        self.cached_db_open_positions: list[dict[str, Any]] = []
        self.cached_inbox_messages: list[dict[str, Any]] = []
        self.cached_equity_curve: list[Any] = []
        self.cached_panic_score: int = 0
        self.cached_current_heat: float = 0.0
        self.cached_net_deposits: float = 0.0
        self.cached_max_balance: float = 0.0
        self.cached_ia_settings: dict[str, Any] = {}
        self.cached_api_expiry: dict[str, Any] = {}
        self._structural_regime_m2: dict[str, Any] = {
            "state": "BEAR_OR_CHOP",
            "btc_ok": False,
            "breadth": 0.0,
            "missing_ratio": 1.0,
            "closed_bar_ts": None,
            "panic_score": 0,
        }
        self._frozen_logged_states: dict[str, str] = {}  # strategy -> state signature
        self._db_cache_version: int = 0
        # [REMEDIACIÓN · H11 re-auditoría] Se elimina el alias de instancia
        # `self._dd_skip_warned_at = _DD_SKIP_THROTTLE.seen`: cualquier fixture que haga
        # `deepcopy(__dict__)` + `setattr` lo rebindeaba a un dict nuevo, dejando de ser el
        # almacén compartido (alias inestable). El throttle se consulta directamente por
        # `_DD_SKIP_THROTTLE`, que es la única fuente de verdad.
        # [REMEDIACIÓN · B2] Métricas de DD pendientes de persistir en PostgreSQL y marca del
        # último volcado (throttle): el HWM puede cambiar a menudo en una racha ganadora.
        self._risk_metrics_dirty: set[str] = set()
        self._last_risk_metrics_flush: float = 0.0
        self.calibration_download_active: bool = False
        # [REMEDIACIÓN · H3 re-auditoría] Marca del último registro de PnL realizado: el balance
        # ya refleja el cierre antes de que la reconciliación termine de registrarlo, así que el
        # detector de flujos debe callar durante esa ventana contable (si no, confunde un cierre
        # con un depósito/retiro).
        self._last_realized_registration: float = 0.0

        self._db_settings_synced: bool = False  # 🛡️ Flag dedicado para hidratación inicial desde DB
        self.is_ready: bool = False
        self.last_sync_time: datetime | None = None
        # [F5] Marca de última sincronización L1 (webData2 o REST). Fijada en update_l1_state.
        # Ausente (None) hasta el primer push: permite al watchdog/sweeper caer a REST.
        self.last_l1_sync_time: datetime | None = None
        # [F5.5] Contadores de observabilidad para la migración de órdenes a webData2.
        self.sweeper_rest_fallbacks: int = 0
        self.optimistic_invalidations: int = 0
        self.webdata2_messages: int = 0          # sólo frames REALES del feed privado (ver D1)
        self.l1_rest_refreshes: int = 0          # refrescos REST (emergencia o arranque)
        self.webdata2_partial_frames: int = 0    # frames sin clearinghouseState (no acreditan salud)
        self._lock = asyncio.Lock()
        # Candado SÍNCRONO dedicado (threads/ejecutores). Jamás se mantiene a través de un await
        # ni se anida con self._lock (asyncio): sección crítica mínima => sin riesgo de deadlock.
        self._sync_lock = threading.Lock()
        self.sweeper_skip_symbols: set[str] = set()
        self._sweeper_skip_counts: dict[str, int] = {}
        self._sweeper_skip_times: dict[str, float] = {}
        self.symbols_in_transition: set[str] = set()
        self._transition_seen_times: dict[str, float] = {}
        self._symbol_locks: collections.defaultdict[str, asyncio.Lock] = collections.defaultdict(asyncio.Lock)
        self.symbol_locks = self._symbol_locks
        self._symbol_lock_last_used: dict[str, float] = {}
        self._background_tasks: set[asyncio.Task[Any]] = set()
        self._pending_cluster_exposure: dict[tuple[str, str], int] = collections.defaultdict(int)
        self._pending_cluster_timestamps: dict[tuple[str, str], list[float]] = collections.defaultdict(list)
        self._defi_skimming_total: float = 0.0
        self._epoch_skimming_baseline: float = 0.0
        self._ghost_absence_streaks: dict[str, int] = {}
        self._reconciled_fill_ids: OrderedDict[str, None] = OrderedDict()

    def get_symbol_lock(self, symbol: str) -> asyncio.Lock:
        """Retorna el Lock exclusivo O(1) por símbolo normalizado, instanciándolo bajo demanda (SSOT)."""
        key = clean_symbol(symbol) or symbol
        self._symbol_lock_last_used[key] = time.time()
        return self._symbol_locks[key]

    @staticmethod
    def _normalized_skip_keys(symbol: str | None) -> tuple[str, ...]:
        raw = (symbol or "").strip()
        base = clean_symbol(raw) if raw else ""
        return tuple(k for k in dict.fromkeys((raw, base)) if k)

    def acquire_sweeper_skip(self, *symbols: str) -> None:
        """Registra skip refcounted sobre `sweeper_skip_symbols` normalizando clave cruda y base."""
        keys: set[str] = set()
        for sym in symbols:
            keys.update(self._normalized_skip_keys(sym))
        if not keys:
            return
        now = time.time()
        with self._sync_lock:
            skip_times = getattr(self, "_sweeper_skip_times", None)
            if skip_times is None:
                skip_times = {}
                self._sweeper_skip_times = skip_times
            for key in keys:
                current = self._sweeper_skip_counts.get(key, 1) if key in self.sweeper_skip_symbols else 0
                self._sweeper_skip_counts[key] = current + 1
                self.sweeper_skip_symbols.add(key)
                skip_times[key] = now

    def release_sweeper_skip(self, *symbols: str) -> None:
        """Libera skip refcounted; retrocompatible si se usó `.add()` manual sin contador previo."""
        keys: set[str] = set()
        for sym in symbols:
            keys.update(self._normalized_skip_keys(sym))
        if not keys:
            return
        with self._sync_lock:
            skip_times = getattr(self, "_sweeper_skip_times", None)
            for key in keys:
                current = self._sweeper_skip_counts.get(key, 0)
                if current <= 1:
                    self._sweeper_skip_counts.pop(key, None)
                    self.sweeper_skip_symbols.discard(key)
                    if isinstance(skip_times, dict):
                        skip_times.pop(key, None)
                else:
                    self._sweeper_skip_counts[key] = current - 1

    def get_local_mutex(self, symbol: str) -> asyncio.Lock:
        """Alias retrocompatible hacia get_symbol_lock."""
        return self.get_symbol_lock(symbol)

    def get_defi_skimming_total(self) -> float:
        return self._defi_skimming_total

    def get_epoch_skimming_baseline(self) -> float:
        """Retorna el baseline de skimming DeFi fijado al inicio/re-anclaje de época."""
        return max(0.0, _safe_float(getattr(self, "_epoch_skimming_baseline", 0.0), 0.0))

    def _get_sync_lock(self) -> threading.Lock:
        lock = getattr(self, "_sync_lock", None)
        if lock is None:
            lock = threading.Lock()
            self._sync_lock = lock
        return lock

    def _get_ghost_absence_streaks(self) -> dict[str, int]:
        streaks = getattr(self, "_ghost_absence_streaks", None)
        if not isinstance(streaks, dict):
            streaks = {}
            self._ghost_absence_streaks = streaks
        return streaks

    def _get_reconciled_fill_ids(self) -> OrderedDict[str, None]:
        cache = getattr(self, "_reconciled_fill_ids", None)
        if not isinstance(cache, OrderedDict):
            cache = OrderedDict()
            self._reconciled_fill_ids = cache
        return cache

    def get_ghost_streak(self, symbol: str) -> int:
        """Retorna la racha consecutiva de ausencia L1 del símbolo normalizado."""
        base = clean_symbol(symbol) or symbol
        if not base:
            return 0
        with self._get_sync_lock():
            return self._get_ghost_absence_streaks().get(base, 0)

    def increment_ghost_streak(self, symbol: str) -> int:
        """Incrementa de forma atómica la racha consecutiva de ausencia L1 del símbolo."""
        base = clean_symbol(symbol) or symbol
        if not base:
            return 0
        with self._get_sync_lock():
            streaks = self._get_ghost_absence_streaks()
            val = streaks.get(base, 0) + 1
            streaks[base] = val
            return val

    def reset_ghost_streak(self, symbol: str) -> None:
        """Limpia la racha consecutiva de ausencia L1 del símbolo."""
        base = clean_symbol(symbol) or symbol
        if not base:
            return
        with self._get_sync_lock():
            self._get_ghost_absence_streaks().pop(base, None)

    @staticmethod
    def _clean_id_token(val: Any) -> str | None:
        if val is None or isinstance(val, bool):
            return None
        text = str(val).strip()
        return None if not text or text.lower() in ("none", "null") else text

    @staticmethod
    def _format_fill_num_token(val: Any) -> str:
        if val is None or isinstance(val, bool):
            return ""
        try:
            num = float(val)
        except (TypeError, ValueError):
            return str(val).strip()
        if not math.isfinite(num):
            return ""
        return str(int(num)) if num.is_integer() and num >= 1e6 else f"{num:.10g}"

    @classmethod
    def _extract_oid_dedup_key(cls, trade: dict[str, Any], info: dict[str, Any]) -> str | None:
        oid_tok = next(
            (tok for raw in (trade.get("order"), info.get("oid"), trade.get("oid"), info.get("order"))
             if (tok := cls._clean_id_token(raw)) is not None),
            None,
        )
        if oid_tok is None:
            return None
        ts_cands = (trade.get("timestamp"), trade.get("time"), info.get("time"), info.get("timestamp"))
        ts_raw = next((v for v in ts_cands if v is not None), None)
        sz_raw = next((v for v in (trade.get("amount"), info.get("sz"), trade.get("sz")) if v is not None), None)
        px_raw = next((v for v in (trade.get("price"), info.get("px"), trade.get("px")) if v is not None), None)
        return (
            f"oid:{oid_tok}:{cls._format_fill_num_token(ts_raw)}:"
            f"{cls._format_fill_num_token(sz_raw)}:{cls._format_fill_num_token(px_raw)}"
        )

    @classmethod
    def build_fill_dedup_key(cls, trade: dict[str, Any]) -> str | None:
        """Construye clave determinista para deduplicar fills L1 (soporta tid=0 y fallback oid)."""
        if not isinstance(trade, dict):
            return None
        raw_info = trade.get("info")
        info: dict[str, Any] = raw_info if isinstance(raw_info, dict) else {}
        for raw_tid in (trade.get("tid"), info.get("tid"), trade.get("id"), info.get("id")):
            if (tid_tok := cls._clean_id_token(raw_tid)) is not None:
                return f"tid:{tid_tok}"
        return cls._extract_oid_dedup_key(trade, info)

    def is_fill_reconciled(self, fill_key: str | None) -> bool:
        """Verifica síncronamente si una clave de fill L1 ya fue consumida."""
        if not fill_key:
            return False
        with self._get_sync_lock():
            return fill_key in self._get_reconciled_fill_ids()

    def mark_fills_reconciled(self, fill_keys: Iterable[str]) -> int:
        """Registra claves de fills consumidos en OrderedDict FIFO acotado a 1000 entradas."""
        added = 0
        with self._get_sync_lock():
            cache = self._get_reconciled_fill_ids()
            for key in fill_keys:
                if not key or key in cache:
                    continue
                cache[key] = None
                added += 1
                while len(cache) > _RECONCILED_FILL_MAX_CACHE:
                    cache.popitem(last=False)
        return added

    def hydrate_reconciled_fills(self, fill_keys: Iterable[str]) -> int:
        """Hidrata en arranque las claves de fills L1 reconciliados en orden cronológico."""
        return self.mark_fills_reconciled(fill_keys)

    def _on_bg_task_done(self, task: asyncio.Task[Any]) -> None:
        """Registra excepciones de tareas background antes de liberar su referencia."""
        try:
            if not task.cancelled():
                exc = task.exception()
                if exc is not None:
                    logger.error(
                        "❌ [BG TASK ERROR] Error en tarea background: %s",
                        exc,
                        exc_info=(type(exc), exc, exc.__traceback__),
                    )
        finally:
            self._background_tasks.discard(task)

    def set_defi_skimming_total(self, amount: float, *, persist_db: bool = True) -> None:
        self._defi_skimming_total = amount
        if not persist_db:
            return
        # Persistir en DB de forma no bloqueante con strong reference
        try:
            from alerts.portfolio_manager import portfolio_manager
            try:
                loop = asyncio.get_running_loop()
                task = loop.create_task(asyncio.to_thread(portfolio_manager.update_defi_skimming_total_db, amount))
                self._background_tasks.add(task)
                task.add_done_callback(self._on_bg_task_done)
            except RuntimeError:
                portfolio_manager.update_defi_skimming_total_db(amount)
        except Exception as e:
            logger.error(f"Error persistiendo skimming: {e}", exc_info=True)

    def has_position(self, symbol: str) -> bool:
        target = clean_symbol(symbol)
        if not target:
            return False
        if target in self.active_l1_bases:
            return True
        for pos in tuple(self.positions):
            if not isinstance(pos, dict):
                continue
            c = pos.get("coin") or pos.get("symbol")
            if c and clean_symbol(str(c)) == target:
                return float(pos.get("szi", pos.get("position_size", 0.0)) or 0.0) != 0.0
        return False

    def is_symbol_active_or_in_flight(self, symbol: str) -> bool:
        """Verifica en O(1) RAM si el símbolo tiene posición activa, orden abierta o está en vuelo."""
        target = clean_symbol(symbol)
        if not target:
            return False
        if target in self.active_l1_bases or any(clean_symbol(s) == target for s in tuple(self.active_l1_bases)):
            return True
        if target in self.symbols_in_transition or any(clean_symbol(s) == target for s in tuple(self.symbols_in_transition)):
            return True
        if self.has_position(symbol):
            return True
        if any(clean_symbol(str(o.get("coin") or o.get("symbol") or "")) == target for o in tuple(self.global_open_orders) if isinstance(o, dict)):
            return True
        return any(
            clean_symbol(str(p.get("symbol") or p.get("coin") or "")) == target
            for p in tuple(self.cached_db_open_positions)
            if isinstance(p, dict)
        )

    async def update_tickers(self, tickers: dict) -> None:
        """
        Actualiza de forma atómica y segura la caché de tickers, filtrando por el universo permitido.
        Almacena tanto la clave base canónica (clean_symbol) como la clave original (sym) para
        garantizar resolución O(1) inmediata para cualquier formato de consulta sin I/O.
        """
        
        filtered_tickers = {}
        for sym, data in tickers.items():
            base = clean_symbol(sym)
            if base in ACTIVE_UNIVERSE or base in MACRO_ANCHORS:
                filtered_tickers[base] = data
                filtered_tickers[sym] = data
                # [F6] La clave f"{base}/USDC:USDC" fue eliminada: ningún consumidor
                # interno la lee (todos resuelven vía clean_symbol antes del lookup O(1)).
                # Ahorra 1 f-string + 1 entrada de dict por símbolo por mensaje allMids.

        if not filtered_tickers:
            # [FASE 4] No sobrescribir la caché con un dict vacío: previene ceguera de precios
            # si un payload allMids llega sin activos del universo (drift de contrato o desliste).
            logger.warning("⚠️ [STATE MANAGER] update_tickers sin activos del universo. Caché preservada.")
            return

        async with self._lock:
            self.tickers = filtered_tickers
            self.last_sync_time = datetime.now(UTC)

    async def update_state(self, tickers, positions, open_orders=None):
        """
        Método de compatibilidad para inicializar y actualizar el estado
        en simulaciones y pruebas unitarias.
        ⚠️ Retenido a propósito: la suite de tests unitarios (qa_test.py,
        test_watchdog_ratchet.py) depende de él. `update_tickers` aplica filtrado
        por universo (ACTIVE_UNIVERSE / MACRO_ANCHORS), por lo que este setter
        directo sigue siendo necesario para fixtures con símbolos fuera del
        universo de trading (p.ej. 'SOL/USDC').
        """
        async with self._lock:
            self.tickers = tickers
            self.positions = positions
            if open_orders is not None:
                self.global_open_orders = open_orders

            pnl_map = {}
            margin_map = {}
            size_map = {}
            active_bases = set()

            for l1_pos in positions:
                if not isinstance(l1_pos, dict):
                    continue
                coin = clean_symbol(l1_pos.get('coin') or l1_pos.get('symbol') or '')
                if not coin:
                    continue
                szi_val = l1_pos.get('szi') or l1_pos.get('contracts', 0.0)
                try:
                    contracts = abs(float(szi_val))
                except (ValueError, TypeError):
                    contracts = 0.0
                if contracts > 0:
                    active_bases.add(coin)
                    try:
                        pnl_map[coin] = float(l1_pos.get('unrealizedPnl', 0.0))
                    except (ValueError, TypeError):
                        pnl_map[coin] = 0.0
                    try:
                        margin_map[coin] = float(l1_pos.get('marginUsed') or l1_pos.get('initialMargin') or l1_pos.get('collateral') or 1.0)
                    except (ValueError, TypeError):
                        margin_map[coin] = 1.0
                    size_map[coin] = contracts

            self.l1_pnl_map = pnl_map
            self.l1_margin_map = margin_map
            self.l1_size_map = size_map
            self.active_l1_bases = active_bases
            now_utc = datetime.now(UTC)
            self.last_sync_time = now_utc
            self.last_l1_sync_time = now_utc
            self.is_ready = True

    async def register_loss(self, symbol: str) -> None:
        """Registra una pérdida y activa cuarentena (6h) si acumula 2 en 12h."""
        # using global time
        async with self._lock:
            now = time.time()
            if symbol not in self.loss_tracker:
                self.loss_tracker[symbol] = []
                
            # Pruning automático: limpiar pérdidas mayores a 12 horas (43200 seg)
            self.loss_tracker[symbol] = [t for t in self.loss_tracker[symbol] if (now - t) < 43200]
            
            self.loss_tracker[symbol].append(now)
            
            if len(self.loss_tracker[symbol]) >= 2:
                # Cuarentena por 6 horas (21600 seg)
                self.cooldown_registry[symbol] = now + 21600
                logger.warning(f"🛡️ [ANTI-CHOP] {symbol} entra en CUARENTENA L1 por 6 horas (2 strikes en 12h).")
                self.loss_tracker[symbol] = []  # Reset tracker

    async def is_in_cooldown(self, symbol: str) -> bool:
        """Verifica si el símbolo está en cuarentena activa L1."""
        # using global time
        async with self._lock:
            if symbol not in self.cooldown_registry:
                return False
            expiration = self.cooldown_registry[symbol]
            if time.time() < expiration:
                return True
            else:
                del self.cooldown_registry[symbol]
                return False

    async def force_quarantine(self, symbol: str, duration_seconds: float = 21600) -> None:
        """Fuerza la cuarentena inmediata de un activo en RAM (por defecto 6 horas / 21600s)."""
        async with self._lock:
            now = time.time()
            self.cooldown_registry[symbol] = now + duration_seconds
            logger.warning(f"🛡️ [ANTI-CHOP] Cuarentena FORZADA para {symbol} por {duration_seconds/3600:.1f} horas.")

    # --- [P1] POST-STOP COOLDOWN (Parche Forense Bug Crítico #1) ---

    async def register_stop_cooldown(self, symbol: str, duration_seconds: float = 3600.0) -> None:
        """
        Registra un cooldown de re-entrada para 'symbol' durante 'duration_seconds' (default: 1h).
        Debe llamarse tras cada cierre por TIME_IN_ZONE_SOFT_SL para prevenir el bucle
        cierre → re-entrada inmediata en el mismo activo adverso.
        Complejidad: O(1) · Sin I/O · Atómico bajo _lock.
        """
        async with self._lock:
            expiration = time.time() + duration_seconds
            self._stop_cooldown_registry[symbol] = expiration
            logger.info(
                f"🕐 [POST-STOP COOLDOWN] Re-entrada bloqueada para {symbol} "
                f"por {duration_seconds/3600:.1f}h (hasta {expiration:.0f} UNIX)."
            )

    async def is_in_stop_cooldown(self, symbol: str) -> bool:
        """
        Verifica si 'symbol' tiene un cooldown post-stop activo.
        Auto-purga entradas expiradas en O(1) bajo _lock.
        """
        return (await self.get_stop_cooldown_remaining(symbol)) > 0.0

    async def get_stop_cooldown_remaining(self, symbol: str) -> float:
        """
        Retorna los segundos restantes de cooldown post-stop en O(1) bajo _lock.
        Auto-purga entradas expiradas y devuelve 0.0 si no hay cooldown activo.
        """
        async with self._lock:
            expiration = self._stop_cooldown_registry.get(symbol)
            if expiration is None:
                return 0.0
            remaining = expiration - time.time()
            if remaining > 0.0:
                return remaining
            del self._stop_cooldown_registry[symbol]
            return 0.0

    # --- [V2] COOLDOWN DIRECCIONAL PERSISTENTE O(1) ---

    def _get_directional_cooldowns(self) -> dict[tuple[str, str], dict[str, Any]]:
        """Retorna el registro direccional V2 inicializándolo si fue omitido por __new__."""
        reg = getattr(self, "_directional_cooldowns", None)
        if reg is None:
            reg = {}
            self._directional_cooldowns = reg
        return reg

    @staticmethod
    def _normalize_utc_ts(raw_dt: Any) -> float | None:
        """Convierte datetime o string ISO (naive o con tz) a timestamp UNIX UTC."""
        dt_obj: datetime | None = None
        if isinstance(raw_dt, datetime):
            dt_obj = raw_dt
        elif isinstance(raw_dt, str) and raw_dt.strip():
            try:
                dt_obj = datetime.fromisoformat(raw_dt.strip().replace("Z", "+00:00"))
            except ValueError:
                return None
        if dt_obj is None:
            return None
        utc_dt = dt_obj.replace(tzinfo=UTC) if dt_obj.tzinfo is None else dt_obj.astimezone(UTC)
        return utc_dt.timestamp()

    @staticmethod
    def _is_finite_float(val: Any) -> float | None:
        """Convierte a float finito o devuelve None si es bool, None, NaN o infinito."""
        if val is None or isinstance(val, bool):
            return None
        try:
            f_val = float(val)
        except (TypeError, ValueError):
            return None
        return f_val if math.isfinite(f_val) else None

    @staticmethod
    def classify_cooldown_v2(reason: str | None, exact_pnl: float | None) -> tuple[str, float]:
        """Clasifica cierre en POST_TP (6h, solo L1_NATIVE_CLOSE/L1_SYNC_GHOST con pnl > 0) o POST_SL (2h)."""
        from strategy_params import get_cooldown_v2_config

        cfg = get_cooldown_v2_config()
        reason_u = (reason or "").upper()
        pnl_val = L1StateManager._is_finite_float(exact_pnl)
        if reason_u in ("L1_NATIVE_CLOSE", "L1_SYNC_GHOST") and pnl_val is not None and pnl_val > 0.0:
            return "POST_TP", float(cfg["COOLDOWN_POST_TP_HOURS"]) * 3600.0
        return "POST_SL", float(cfg["COOLDOWN_POST_SL_HOURS"]) * 3600.0

    @staticmethod
    def _can_bypass_post_tp_pullback(
        entry: dict[str, Any], features: dict[str, Any] | None, now_val: float, cfg: dict[str, Any]
    ) -> bool:
        """Autoriza Pullback Bypass únicamente tras >= 90m desde closed_at y dentro de bandas EMA/RSI."""
        elapsed_s = now_val - float(entry.get("closed_at", 0.0))
        if elapsed_s < float(cfg["COOLDOWN_PULLBACK_MIN_ELAPSED_MINUTES"]) * 60.0:
            return False
        if not isinstance(features, dict):
            return False
        ema_v = L1StateManager._is_finite_float(features.get("ema_4h_dist"))
        rsi_v = L1StateManager._is_finite_float(features.get("f5_rsi_value"))
        if ema_v is None or rsi_v is None:
            return False
        max_ema = float(cfg["COOLDOWN_PULLBACK_MAX_EMA_DIST"])
        rsi_min, rsi_max = float(cfg["COOLDOWN_PULLBACK_RSI_MIN"]), float(cfg["COOLDOWN_PULLBACK_RSI_MAX"])
        return abs(ema_v) <= max_ema and rsi_min <= rsi_v <= rsi_max

    async def register_directional_cooldown_v2(
        self,
        symbol: str,
        direction: str,
        reason: str | None,
        exact_pnl: float | None,
        *,
        closed_at: datetime | None = None,
    ) -> tuple[str, float]:
        """Registra cooldown direccional V2 en RAM O(1) bajo _lock."""
        closed_ts = self._normalize_utc_ts(closed_at) if closed_at is not None else time.time()
        if closed_ts is None:
            closed_ts = time.time()
        cd_type, duration_s = self.classify_cooldown_v2(reason, exact_pnl)
        key = (clean_symbol(symbol), (direction or "LONG").upper())
        async with self._lock:
            self._get_directional_cooldowns()[key] = {
                "type": cd_type,
                "closed_at": closed_ts,
                "expires_at": closed_ts + duration_s,
                "reason": (reason or ""),
                "pnl": exact_pnl or 0.0,
            }
        return cd_type, duration_s

    def _build_cooldown_entry(self, row: Any, now_ts: float) -> tuple[tuple[str, str], dict[str, Any]] | None:
        """Construye una entrada válida de cooldown V2 desde una fila DB si no expiró."""
        if not isinstance(row, dict):
            return None
        closed_ts = self._normalize_utc_ts(row.get("closed_at"))
        if closed_ts is None:
            return None
        cd_type, duration_s = self.classify_cooldown_v2(row.get("reason"), row.get("pnl"))
        expires_at = closed_ts + duration_s
        if expires_at <= now_ts:
            return None
        key = (clean_symbol(str(row.get("symbol", ""))), str(row.get("direction", "LONG")).upper())
        entry = {
            "type": cd_type, "closed_at": closed_ts, "expires_at": expires_at,
            "reason": str(row.get("reason") or ""), "pnl": float(row.get("pnl") or 0.0),
        }
        return key, entry

    async def hydrate_directional_cooldowns(self, rows: list[dict[str, Any]]) -> int:
        """Hidrata cooldowns direccionales activos desde closed_positions normalizando naive/ISO a UTC."""
        now_ts = time.time()
        hydrated = 0
        async with self._lock:
            reg = self._get_directional_cooldowns()
            for row in rows or []:
                parsed = self._build_cooldown_entry(row, now_ts)
                if parsed is None:
                    continue
                key, entry = parsed
                if key not in reg or float(reg[key].get("closed_at", 0.0)) < float(entry["closed_at"]):
                    reg[key] = entry
                    hydrated += 1
        return hydrated

    async def check_directional_cooldown_v2(
        self,
        symbol: str,
        direction: str,
        features: dict[str, Any] | None = None,
        *,
        now_ts: float | None = None,
    ) -> tuple[bool, str]:
        """Verifica bloqueo direccional V2: POST_SL inquebrantable; POST_TP solo bypass tras >=90m."""
        from strategy_params import get_cooldown_v2_config

        cfg = get_cooldown_v2_config()
        if not cfg.get("ENABLE_DIRECTIONAL_COOLDOWN_V2", True):
            return True, "OK"
        key = (clean_symbol(symbol), (direction or "LONG").upper())
        now_val = now_ts if now_ts is not None else time.time()
        async with self._lock:
            reg = self._get_directional_cooldowns()
            entry = reg.get(key)
            if not entry:
                return True, "OK"
            remaining_s = float(entry["expires_at"]) - now_val
            if remaining_s <= 0.0:
                reg.pop(key, None)
                return True, "OK"
            if entry.get("type") == "POST_SL":
                return False, f"POST_SL_COOLDOWN({remaining_s:.0f}s)"
            if self._can_bypass_post_tp_pullback(entry, features, now_val, cfg):
                return True, "PULLBACK_BYPASS"
            return False, f"POST_TP_COOLDOWN({remaining_s:.0f}s)"

    # --- [P4] STARTUP WARMUP GATE (Parche Forense Problema Alto #4) ---

    def set_startup_warmup(self, duration_seconds: float = 90.0) -> None:
        """
        Activa la ventana de warm-up post-arranque durante 'duration_seconds' (default: 90s).
        SIN lock: es una asignación atómica de float en CPython (GIL garantiza atomicidad).
        El RADAR consulta is_in_startup_warmup() antes de procesar señales de entrada.
        """
        self._startup_warmup_until = time.time() + duration_seconds
        logger.info(
            f"🌅 [STARTUP WARMUP] Ventana de hidratación activa por {duration_seconds:.0f}s. "
            f"El RADAR rechazará señales de entrada hasta que la caché esté estabilizada."
        )

    def is_in_startup_warmup(self) -> bool:
        """
        Retorna True si el sistema está dentro de la ventana de warm-up post-arranque.
        O(1) · Sin lock · Sin I/O (lectura de float atómica en CPython).
        """
        return time.time() < self._startup_warmup_until

    # --- SINCRONIZACIÓN ESTRICTA (Debounce de acciones L1) ---
    def set_last_action_time(self, symbol: str, timestamp: float | None = None) -> None:
        """Registra el tiempo de la última modificación estructural normalizada por clean_symbol."""
        key = clean_symbol(symbol) or symbol
        with self._sync_lock:
            self._last_action_times[key] = timestamp or time.time()

    def get_last_action_time(self, symbol: str) -> float:
        """Retorna el timestamp de la última acción normalizada o 0.0 si no hay registro."""
        key = clean_symbol(symbol) or symbol
        with self._sync_lock:
            return self._last_action_times.get(key, 0.0)

    def set_symbol_status(self, symbol: str, status: str | None) -> None:
        """Registra un estado local normalizado por clean_symbol (ej. PENDING_CLOSE) o lo elimina si status is None."""
        key = clean_symbol(symbol) or symbol
        with self._sync_lock:
            if status is None:
                self._symbol_status.pop(key, None)
                self._symbol_status_times.pop(key, None)
            else:
                self._symbol_status[key] = status
                self._symbol_status_times[key] = time.time()

    def get_symbol_status(self, symbol: str) -> str | None:
        """Retorna el estado local normalizado por clean_symbol o None."""
        key = clean_symbol(symbol) or symbol
        with self._sync_lock:
            return self._symbol_status.get(key)

    # --- MÉTODOS STOP LOSS ANTI-MECHA (Time-in-Zone RAM O(1)) ---
    async def record_zone_breach(self, symbol: str, timestamp: float) -> None:
        """Registra el timestamp absoluto de entrada en zona de riesgo bajo candado."""
        async with self._lock:
            self._zone_breach_timers[symbol] = timestamp

    async def clear_zone_breach(self, symbol: str) -> None:
        """Purga el temporizador si el precio recupera la zona segura."""
        async with self._lock:
            self._zone_breach_timers.pop(symbol, None)

    async def get_zone_breach_time(self, symbol: str) -> float | None:
        """
        Devuelve el timestamp de ruptura o None si no hay infracción.
        Lectura pura (sin purga). Retenido para verificación atómica en tests
        unitarios; el consumidor de producción usa get_soft_stop_evaluation_context()
        (que además purga timers inactivos según active_l1_bases).
        """
        async with self._lock:
            return self._zone_breach_timers.get(symbol)

    async def get_all_zone_breaches(self) -> dict[str, float]:
        """Devuelve una copia del mapa de temporizadores de infracción (lectura pura, sin purga)."""
        async with self._lock:
            return self._zone_breach_timers.copy()

    async def pause_zone_breaches(self, dt: float) -> None:
        """Desplaza +dt los timers finitos bajo _lock, protegiendo tombstones inf."""
        if dt <= 0.0 or not math.isfinite(dt):
            return
        async with self._lock:
            for sym, ts in self._zone_breach_timers.items():
                if isinstance(ts, (int, float)) and math.isfinite(ts):
                    self._zone_breach_timers[sym] = ts + dt

    async def prune_zone_breaches(self, active_symbols: set[str]) -> None:
        """
        🛡️ POKA-YOKE: Elimina de RAM timers de símbolos cuyas posiciones ya no existen en DB/L1.
        Previene fugas de memoria y liquidaciones prematuras en trades futuros.
        """
        async with self._lock:
            clean_active = {clean_symbol(s) for s in active_symbols}
            stale_symbols = [s for s in self._zone_breach_timers if clean_symbol(s) not in clean_active]
            for s in stale_symbols:
                del self._zone_breach_timers[s]

    async def get_epoch_state(self) -> tuple[bool, float]:
        """Retorna (is_epoch_active, epoch_high_watermark) con latencia O(1) bajo candado."""
        async with self._lock:
            return self.is_epoch_active, self.epoch_high_watermark

    async def set_epoch_state(self, is_active: bool, high_watermark: float) -> None:
        """Mutación atómica inmediata en RAM del estado de Época."""
        async with self._lock:
            self.is_epoch_active = is_active
            self.epoch_high_watermark = high_watermark

    async def get_cooldown_state(self) -> tuple[datetime | None, int, int]:
        """Retorna (drawdown_cooldown_until, auto_recoveries_24h, warm_up_trades_remaining) con latencia O(1)."""
        async with self._lock:
            return self.drawdown_cooldown_until, self.auto_recoveries_24h, self.warm_up_trades_remaining

    async def set_cooldown_state(
        self,
        cooldown_until: datetime | None,
        auto_recoveries: int,
        warm_up: int = 0
    ) -> None:
        """Mutación atómica inmediata en RAM del estado de enfriamiento y auto-recuperación."""
        async with self._lock:
            self.drawdown_cooldown_until = cooldown_until
            self.auto_recoveries_24h = auto_recoveries
            self.warm_up_trades_remaining = warm_up

    async def get_warm_up_trades_remaining(self) -> int:
        """Retorna la cantidad de trades restantes en fase defensiva (Warm-Up)."""
        async with self._lock:
            return self.warm_up_trades_remaining

    async def decrement_warm_up_trades(self, strategy: str | None = None) -> int:
        """Decrementa en 1 el contador de trades warm-up en RAM tras un trade completado."""
        async with self._lock:
            if self.warm_up_trades_remaining > 0:
                self.warm_up_trades_remaining -= 1
            return self.warm_up_trades_remaining

    def get_db_cache_version(self) -> int:
        """Retorna la versión monótona actual de `cached_db_open_positions` en RAM."""
        return int(getattr(self, "_db_cache_version", 0))

    async def update_cached_open_position_fields(
        self, symbol: str, fields: dict[str, Any] | None = None, **kwargs: Any
    ) -> bool:
        """Actualiza campos puntuales en `cached_db_open_positions` bajo `_lock` elevando versión."""
        merged = {**(fields or {}), **kwargs}
        target_base = clean_symbol(symbol)
        async with self._lock:
            for pos in self.cached_db_open_positions:
                if clean_symbol(str(pos.get("symbol", ""))) == target_base:
                    pos.update(merged)
                    self._db_cache_version = int(getattr(self, "_db_cache_version", 0)) + 1
                    return True
            return False

    async def upsert_cached_open_position(self, position: dict[str, Any]) -> None:
        """Inserta o actualiza inmediatamente una posición recién abierta en RAM evitando ventana ciega."""
        if not isinstance(position, dict):
            return
        target_base = clean_symbol(str(position.get("symbol") or ""))
        if not target_base:
            return
        async with self._lock:
            remaining = [
                p for p in self.cached_db_open_positions
                if not (isinstance(p, dict) and clean_symbol(str(p.get("symbol", ""))) == target_base)
            ]
            remaining.append(dict(position))
            self.cached_db_open_positions = remaining
            self._db_cache_version = int(getattr(self, "_db_cache_version", 0)) + 1
        self.reset_ghost_streak(target_base)

    async def evict_cached_open_position(self, symbol: str) -> dict[str, Any] | None:
        """Purga inmediatamente de RAM la posición cerrada y devuelve su snapshot."""
        target_base = clean_symbol(symbol)
        async with self._lock:
            self.active_l1_bases.discard(target_base)
            evicted: dict[str, Any] | None = None
            remaining: list[dict[str, Any]] = []
            for pos in self.cached_db_open_positions:
                if evicted is None and clean_symbol(str(pos.get("symbol", ""))) == target_base:
                    evicted = pos
                else:
                    remaining.append(pos)
            self.cached_db_open_positions = remaining
            self._db_cache_version = int(getattr(self, "_db_cache_version", 0)) + 1
        self.reset_ghost_streak(target_base)
        return evicted

    # ─── MÉTODOS DE CONTROL DE RIESGO DUAL-MOTOR & BACKOFF EXPONENCIAL ─────────

    async def is_strategy_frozen(self, strategy: str) -> bool:
        """Verifica si la estrategia se encuentra en estado FROZEN en RAM O(1)."""
        with self._get_sync_lock():
            strat_info = self.strategy_risk_states.get(strategy)
            return isinstance(strat_info, dict) and strat_info.get("status") == "FROZEN"

    def is_strategy_frozen_sync(self, strategy: str) -> bool:
        """Verificación sincrónica O(1) segura para loops no asíncronos."""
        with self._get_sync_lock():
            strat_info = self.strategy_risk_states.get(strategy)
            return isinstance(strat_info, dict) and strat_info.get("status") == "FROZEN"

    def _log_frozen_state_if_needed(self, strategy: str, reason: str, attempt: int, next_cal: datetime) -> None:
        next_cal_str = next_cal.isoformat()
        state_sig = f"{reason}|{attempt}|{next_cal_str}"
        if self._frozen_logged_states.get(strategy) != state_sig:
            self._frozen_logged_states[strategy] = state_sig
            logger.warning(
                f"⚠️ [STRATEGY FROZEN] Estrategia '{strategy}' CONGELADA | Razón: {reason} | Intento: {attempt} | Próxima calibración: {next_cal_str}"
            )

    @staticmethod
    def _new_risk_state() -> dict[str, Any]:
        """Estado de riesgo por defecto (ACTIVE) para una estrategia aún no registrada."""
        return {
            "status": "ACTIVE", "dd_calibrado": 10.0, "initial_allocation": 0.0,
            "frozen_reason": None, "frozen_at": None, "calibration_attempt": 0,
            "next_calibration_at": None, "strategy_hwm": 0.0, "strategy_realized_pnl": 0.0
        }

    def freeze_strategy_sync(self, strategy: str, reason: str = "MANUAL_FREEZE", attempt: int = 1) -> None:
        """Congela de forma sincrónica e inmediata una estrategia en RAM (usado en bootstrap/SSOT loader)."""
        now = datetime.now(UTC)
        # Backoff Exponencial SSOT: Intento 1 -> 4h, Intento 2 -> 8h, Intento 3+ -> 12h
        next_cal = now + timedelta(hours=get_backoff_hours(attempt))
        with self._get_sync_lock():
            state = self.strategy_risk_states.setdefault(strategy, self._new_risk_state())
            state.update({
                "status": "FROZEN",
                "frozen_reason": reason,
                "frozen_at": now,
                "calibration_attempt": attempt,
                "next_calibration_at": next_cal
            })
        self._log_frozen_state_if_needed(strategy, reason, attempt, next_cal)

    async def freeze_strategy(self, strategy: str, reason: str = "MAX_DD_BREACH", attempt: int = 1) -> tuple[int, datetime]:
        """Congela una estrategia en RAM O(1) bajo _get_sync_lock() y programa backoff."""
        now = datetime.now(UTC)
        next_cal = now + timedelta(hours=get_backoff_hours(attempt))
        with self._get_sync_lock():
            state = self.strategy_risk_states.setdefault(strategy, self._new_risk_state())
            state.update({
                "status": "FROZEN",
                "frozen_reason": reason,
                "frozen_at": now,
                "calibration_attempt": attempt,
                "next_calibration_at": next_cal,
            })
        self._log_frozen_state_if_needed(strategy, reason, attempt, next_cal)
        return attempt, next_cal

    async def defer_calibration_until(self, strategy: str, next_cal: datetime) -> datetime:
        """Pospone next_calibration_at bajo _get_sync_lock() sin incrementar calibration_attempt."""
        with self._get_sync_lock():
            strat_info = self._ensure_strategy_risk_entry(strategy)
            strat_info["next_calibration_at"] = next_cal
        return next_cal


    def _ensure_strategy_risk_entry(self, strategy: str) -> dict[str, Any]:
        """Garantiza y retorna la entrada de estado de riesgo en RAM para `strategy`."""
        return self.strategy_risk_states.setdefault(
            strategy,
            {
                "status": "ACTIVE", "dd_calibrado": 10.0, "initial_allocation": 0.0,
                "frozen_reason": None, "frozen_at": None, "calibration_attempt": 0,
                "next_calibration_at": None, "strategy_hwm": 0.0, "strategy_realized_pnl": 0.0,
            },
        )

    async def unfreeze_strategy(self, strategy: str, new_hwm: float = 0.0) -> None:
        """Descongela la estrategia en RAM O(1) en fases no anidadas y reancla su HWM sin contaminar el par."""
        reanchored = False
        async with self._lock:
            equity = self.global_account_state.get("equity", 0.0) or 0.0
            current_capital = equity if equity > 0.0 else None
            if new_hwm <= 0.0 and current_capital is not None:
                new_hwm = max(current_capital, 0.0)
            resolved_hwm = new_hwm if new_hwm > 0 else self.epoch_high_watermark
            if current_capital is not None and current_capital > 0.0:
                self.epoch_high_watermark = current_capital
                reanchored = True
        with self._get_sync_lock():
            strat_info = self._ensure_strategy_risk_entry(strategy)
            cur_realized = _safe_float(strat_info.get("strategy_realized_pnl"), 0.0)
            strat_info.update({
                "status": "ACTIVE", "frozen_reason": None, "frozen_at": None,
                "calibration_attempt": 0, "next_calibration_at": None,
                "strategy_hwm": resolved_hwm,
                "strategy_pnl_hwm": cur_realized,
            })
            self._risk_metrics_dirty.add(strategy)
        suffix = " | ancla de época RE-ANCLADA al capital actual." if reanchored else "."
        logger.info(f"☀️ [STATE MANAGER] Estrategia '{strategy}' DESCONGELADA (ACTIVE). HWM=${resolved_hwm:.2f}{suffix}")

    async def schedule_next_calibration(
        self, strategy: str, attempt: int | None = None, reason: str | None = None
    ) -> tuple[int, datetime]:
        """Agenda el siguiente intento con backoff exponencial progresivo (4h -> 8h -> 12h)."""
        now = datetime.now(UTC)
        with self._get_sync_lock():
            state = self.strategy_risk_states.get(strategy)
            if state is None:
                state = self._new_risk_state()
                state.update({"status": "FROZEN", "frozen_reason": "SCHEDULED", "frozen_at": now})
                self.strategy_risk_states[strategy] = state
            curr_attempt = int(state.get("calibration_attempt") or 0)
            target_attempt = attempt if attempt is not None else (curr_attempt + 1)
            next_cal = now + timedelta(hours=get_backoff_hours(target_attempt))
            updates: dict[str, Any] = {"calibration_attempt": target_attempt, "next_calibration_at": next_cal}
            if reason is not None:
                updates["frozen_reason"] = reason
            state.update(updates)
            resolved_reason = str(state.get("frozen_reason") or "SCHEDULED")
        self._log_frozen_state_if_needed(strategy, resolved_reason, target_attempt, next_cal)
        return target_attempt, next_cal

    async def get_strategy_risk_state(self, strategy: str) -> dict:
        with self._get_sync_lock():
            return self.strategy_risk_states.get(strategy, {}).copy()

    async def get_all_strategy_risk_states(self) -> dict:
        with self._get_sync_lock():
            result = {}
            for strat, data in self.strategy_risk_states.items():
                copy_data = data.copy()
                if isinstance(copy_data.get("frozen_at"), datetime):
                    copy_data["frozen_at"] = copy_data["frozen_at"].isoformat()
                if isinstance(copy_data.get("next_calibration_at"), datetime):
                    copy_data["next_calibration_at"] = copy_data["next_calibration_at"].isoformat()
                result[strat] = copy_data
            return result

    async def set_strategy_dd_calibrado(self, strategy: str, dd_val: float) -> None:
        with self._get_sync_lock():
            if strategy in self.strategy_risk_states:
                self.strategy_risk_states[strategy]["dd_calibrado"] = dd_val

    async def set_initial_allocation(self, strategy: str, allocation: float) -> None:
        """Registra asignación bajo _get_sync_lock() y ancla época global bajo _lock sin anidar."""
        safe_alloc = max(0.0, allocation)
        with self._get_sync_lock():
            strat_info = self._ensure_strategy_risk_entry(strategy)
            strat_info["initial_allocation"] = safe_alloc
            if float(strat_info.get("strategy_hwm") or 0.0) <= 0.0:
                strat_info["strategy_hwm"] = safe_alloc
            self._risk_metrics_dirty.add(strategy)
        async with self._lock:
            total_bal = _safe_float(self.global_account_state.get("balance"), 0.0) or (safe_alloc * max(1, len(ACTIVE_STRATEGIES)))
            if getattr(self, "epoch_initial_capital", 0.0) <= 0.0 and total_bal > 0.0:
                self.epoch_initial_capital = total_bal
            if getattr(self, "epoch_high_watermark", 0.0) <= 0.0 and total_bal > 0.0:
                self.epoch_high_watermark = total_bal
                logger.info(f"⚓ [GLOBAL MARGIN POOL] Ancla global establecida en ${total_bal:.2f}")

    async def reanchor_epoch_allocation(self, allocation: float, reason: str) -> int:
        """
        Re-escala el High Watermark proporcionalmente al flujo externo de capital
        sin borrar el drawdown histórico ni causar amnesia de riesgo.
        """
        async with self._lock:
            old_base = getattr(self, "epoch_initial_capital", 0.0)
            if old_base <= 0.0:
                old_base = self.epoch_high_watermark
            new_base = max(0.0, allocation)

            if old_base > 0.0 and new_base > 0.0 and self.epoch_high_watermark > 0.0:
                scale_factor = new_base / old_base
                self.epoch_high_watermark = self.epoch_high_watermark * scale_factor
            else:
                self.epoch_high_watermark = new_base

            self.epoch_initial_capital = new_base
            self._epoch_skimming_baseline = max(0.0, _safe_float(getattr(self, "_defi_skimming_total", 0.0), 0.0))

        logger.critical(
            f"🔄 [EPOCH RE-ANCHOR GLOBAL] Base de capital actualizada a ${self.epoch_initial_capital:.2f} "
            f"| HWM re-escalado a ${self.epoch_high_watermark:.2f} | motivo: {reason}."
        )
        return 1

    async def get_total_anchored_capital(self) -> float:
        """Devuelve el capital base de anclaje (no el pico HWM) para auditoría de flujos."""
        async with self._lock:
            if hasattr(self, "epoch_initial_capital") and self.epoch_initial_capital > 0.0:
                return self.epoch_initial_capital
            return self.epoch_high_watermark

    async def get_total_epoch_realized_pnl(self) -> float:
        """Devuelve la suma del PnL realizado acumulado en la época bajo _get_sync_lock()."""
        with self._get_sync_lock():
            return sum(
                float(s.get("strategy_realized_pnl") or 0.0)
                for s in self.strategy_risk_states.values()
            )

    def _collect_dirty_risk_snapshots(self, force: bool) -> list[tuple[str, float, float, float]]:
        """Extrae bajo candado síncrono las tuplas pendientes sin limpiar _risk_metrics_dirty."""
        targets = list(self._risk_metrics_dirty or (self.strategy_risk_states.keys() if force else ()))
        return [
            (
                s,
                float(self.strategy_risk_states[s].get("initial_allocation") or 0.0),
                float(self.strategy_risk_states[s].get("strategy_hwm") or 0.0),
                float(self.strategy_risk_states[s].get("strategy_realized_pnl") or 0.0),
            )
            for s in targets if s in self.strategy_risk_states
        ]

    def _discard_dirty_if_unchanged(self, strat: str, flushed_vals: tuple[float, float, float]) -> None:
        """Descarta strat de _risk_metrics_dirty solo si sus valores no mutaron en curso."""
        with self._get_sync_lock():
            state = self.strategy_risk_states.get(strat)
            if not state:
                self._risk_metrics_dirty.discard(strat)
                return
            current_vals = (
                float(state.get("initial_allocation") or 0.0),
                float(state.get("strategy_hwm") or 0.0),
                float(state.get("strategy_realized_pnl") or 0.0),
            )
            if current_vals == flushed_vals:
                self._risk_metrics_dirty.discard(strat)

    async def flush_strategy_risk_metrics(self, throttle_seconds: float = 60.0, force: bool = False) -> int:
        """Persiste en PostgreSQL las métricas de riesgo sucias sin perder cambios concurrentes."""
        now = time.monotonic()
        with self._get_sync_lock():
            if not force and (now - self._last_risk_metrics_flush) < throttle_seconds:
                return 0
            snapshots = self._collect_dirty_risk_snapshots(force)
            if not snapshots:
                return 0
        from alerts.portfolio_manager import portfolio_manager
        persisted = 0
        for strat, alloc, hwm, rpnl in snapshots:
            try:
                ok = await asyncio.to_thread(portfolio_manager.persist_strategy_risk_metrics, strat, alloc, hwm, rpnl)
            except Exception as err:
                logger.warning(f"⚠️ [STATE] Error persistiendo métricas de riesgo para {strat}: {err}")
                continue
            if not ok:
                continue
            persisted += 1
            self._discard_dirty_if_unchanged(strat, (alloc, hwm, rpnl))
        if persisted > 0:
            with self._get_sync_lock():
                self._last_risk_metrics_flush = time.monotonic()
        return persisted

    async def _sync_boot_freeze_to_db(self, strategy: str, strat_info: dict) -> None:
        """Sincroniza el congelamiento de boot en RAM hacia PostgreSQL de forma no bloqueante."""
        logger.warning(
            f"🧊 [SSOT HYDRATE] Preservando FROZEN de boot para '{strategy}' "
            f"(motivo: {strat_info.get('frozen_reason')}). Sincronizando hacia PostgreSQL..."
        )
        try:
            from alerts.portfolio_manager import portfolio_manager
            await asyncio.to_thread(
                portfolio_manager.set_strategy_frozen_status,
                strategy_name=strategy,
                is_frozen=True,
                reason=strat_info.get("frozen_reason", "BOOT_BARRIER_FAILURE"),
                attempt=strat_info.get("calibration_attempt", 1),
                next_calibration_at=strat_info.get("next_calibration_at"),
            )
        except Exception as e:  # noqa: BLE001
            logger.error(f"❌ Error sincronizando boot freeze a DB para {strategy}: {e}")

    def _hydrate_strategy_from_row(
        self, strategy: str, row: dict, strat_info: dict | None, *, params_exist: bool | None = None
    ) -> dict:
        """Carga los atributos de estado FSM desde la fila de BD si no estaba congelada en boot."""
        if strat_info is None:
            strat_info = {
                "status": "ACTIVE", "dd_calibrado": 10.0, "initial_allocation": 0.0,
                "frozen_reason": None, "frozen_at": None, "calibration_attempt": 0,
                "next_calibration_at": None, "strategy_hwm": 0.0, "strategy_realized_pnl": 0.0,
            }
            self.strategy_risk_states[strategy] = strat_info

        status = str(row.get("status") or "ACTIVE").upper()
        strat_info["status"] = status if status in ("ACTIVE", "FROZEN") else "ACTIVE"
        if row.get("dd_calibrado") is not None:
            try:
                has_params = params_exist
                if has_params is None:
                    from strategy_params import get_params_path
                    has_params = get_params_path(strategy).exists()
                if has_params:
                    strat_info["dd_calibrado"] = float(row["dd_calibrado"])
            except (TypeError, ValueError):
                pass
        strat_info["frozen_reason"] = row.get("frozen_reason")
        strat_info["frozen_at"] = row.get("frozen_at")
        strat_info["calibration_attempt"] = int(row.get("calibration_attempt") or 0)
        strat_info["next_calibration_at"] = row.get("next_calibration_at")
        return strat_info

    def _hydrate_durable_metrics(self, strat_info: dict, row: dict) -> None:
        """Carga las métricas de drawdown y anclas durables."""
        for col in ("initial_allocation", "strategy_hwm", "strategy_realized_pnl"):
            if row.get(col) is not None:
                try:
                    strat_info[col] = float(row[col])
                except (TypeError, ValueError):
                    pass
        alloc = float(strat_info.get("initial_allocation") or 0.0)
        if alloc > 0.0 and getattr(self, "epoch_initial_capital", 0.0) <= 0.0:
            self.epoch_initial_capital = alloc

    def _log_hydration_summary(self, hydrated: int) -> None:
        """Emite telemetría resumida de la rehidratación de estados de riesgo."""
        with self._get_sync_lock():
            frozen = [s for s, i in self.strategy_risk_states.items() if i.get("status") == "FROZEN"]
            anchors = {s: round(float(i.get("initial_allocation") or 0.0), 2) for s, i in self.strategy_risk_states.items()}
        logger.info(f"✅ [SSOT HYDRATE] Estados rehidratados: {hydrated} | FROZEN={frozen or 'ninguna'} | anclas={anchors}")
        if frozen:
            logger.warning(f"🧊 [SSOT HYDRATE] Estrategias que arrancan CONGELADAS: {frozen}")

    async def hydrate_strategy_risk_states(self, db_states: dict | None) -> int:
        """
        [P0-3 FIX 2026-09-10 / FASE 12 FIX] Rehidrata desde strategy_risk_state en PostgreSQL.
        Preserva el estado FROZEN si la estrategia falló su barrera de boot, sincronizando la BD.
        """
        if not isinstance(db_states, dict) or not db_states:
            logger.warning("⚠️ [SSOT HYDRATE] Sin estados de riesgo en DB para rehidratar.")
            return 0

        from strategy_params import get_params_path

        def _check_params_exist(strategies: list[str]) -> dict[str, bool]:
            return {s: get_params_path(s).exists() for s in strategies}

        cand_strats = [s for s in db_states if s in ACTIVE_STRATEGIES]
        params_exist_map = await asyncio.to_thread(_check_params_exist, cand_strats)
        pending_boot_syncs: list[tuple[str, dict[str, Any]]] = []
        hydrated = 0
        with self._get_sync_lock():
            for strategy, row in db_states.items():
                if not isinstance(row, dict) or strategy not in ACTIVE_STRATEGIES:
                    continue
                strat_info = self.strategy_risk_states.get(strategy)
                if strat_info and strat_info.get("status") == "FROZEN":
                    pending_boot_syncs.append((strategy, dict(strat_info)))
                else:
                    strat_info = self._hydrate_strategy_from_row(
                        strategy, row, strat_info, params_exist=params_exist_map.get(strategy, False)
                    )
                self._hydrate_durable_metrics(strat_info, row)
                hydrated += 1

        for strategy, strat_snap in pending_boot_syncs:
            await self._sync_boot_freeze_to_db(strategy, strat_snap)
        self._log_hydration_summary(hydrated)
        return hydrated

    def _hydrate_epoch_hwm_fallback_unlocked(
        self,
        system_state: dict[str, Any] | None = None,
        ia_settings: dict[str, Any] | None = None,
        risk_states: dict[str, Any] | None = None,
    ) -> None:
        """Inicializa epoch_high_watermark usando max(..., default=0.0) sobre el pool compartido."""
        if getattr(self, "is_epoch_active", False):
            return
        if _safe_float(getattr(self, "epoch_high_watermark", 0.0), 0.0) > 0.0:
            return
        sys_max = _safe_float((system_state or {}).get("max_balance"), 0.0)
        ia_max = _safe_float((ia_settings or {}).get("max_balance"), 0.0)
        candidate = sys_max if sys_max > 0.0 else ia_max
        if candidate <= 0.0:
            states = (getattr(self, "strategy_risk_states", None) or {}) if risk_states is None else risk_states
            max_hwm = max(
                (_safe_float(v.get("strategy_hwm"), 0.0) for v in states.values() if isinstance(v, dict)),
                default=0.0,
            )
            max_alloc = max(
                (_safe_float(v.get("initial_allocation"), 0.0) for v in states.values() if isinstance(v, dict)),
                default=0.0,
            )
            candidate = max_hwm if max_hwm > 0.0 else max_alloc
        if candidate > 0.0:
            self.epoch_high_watermark = candidate

    async def hydrate_epoch_and_strategies(
        self,
        db_states: dict[str, Any] | None = None,
        system_state: dict[str, Any] | None = None,
        ia_settings: dict[str, Any] | None = None,
    ) -> int:
        """Rehidrata estrategias y restaura epoch_high_watermark en fases no anidadas."""
        hydrated = await self.hydrate_strategy_risk_states(db_states) if db_states is not None else 0
        with self._get_sync_lock():
            risk_snap = {k: dict(v) for k, v in self.strategy_risk_states.items() if isinstance(v, dict)}
        async with self._lock:
            if isinstance(ia_settings, dict):
                if "is_epoch_active" in ia_settings:
                    self.is_epoch_active = bool(ia_settings["is_epoch_active"])
                if "epoch_high_watermark" in ia_settings:
                    self.epoch_high_watermark = _safe_float(ia_settings["epoch_high_watermark"], 0.0)
            if isinstance(system_state, dict) and system_state.get("epoch_skimming_baseline") is not None:
                self._epoch_skimming_baseline = max(0.0, _safe_float(system_state.get("epoch_skimming_baseline"), 0.0))
            self._hydrate_epoch_hwm_fallback_unlocked(system_state, ia_settings, risk_states=risk_snap)
        return hydrated

    async def record_strategy_realized_pnl(self, strategy: str, pnl: float) -> None:
        """Registra el PnL cerrado atribuible a la estrategia bajo _get_sync_lock()."""
        with self._get_sync_lock():
            if strategy in self.strategy_risk_states:
                self.strategy_risk_states[strategy]["strategy_realized_pnl"] += pnl
                self._risk_metrics_dirty.add(strategy)
                self._last_realized_registration = time.monotonic()

    async def realized_registered_within(self, seconds: float) -> bool:
        """
        True si se registró PnL realizado en los últimos `seconds`.

        [REMEDIACIÓN · H3 re-auditoría] El balance de L1 refleja un cierre ANTES de que termine
        la reconciliación del fill (que sondea hasta 10×1 s). Sin esta ventana de gracia, el
        detector de flujos veía una discrepancia transitoria y la interpretaba como
        depósito/retiro: CRITICAL falso + re-anclaje que borraba el drawdown en curso.
        """
        with self._get_sync_lock():
            return (
                self._last_realized_registration > 0.0
                and (time.monotonic() - self._last_realized_registration) < seconds
            )

    def _warn_dd_skipped(self, strategy: str, reason: str) -> None:
        """Aviso con throttle (300 s) de un cálculo de DD abortado por datos no fiables."""
        key = f"{strategy}:{reason}"
        warn_throttled(
            _DD_SKIP_THROTTLE,
            key,
            f"⚠️ [DD SKIP] DD de '{strategy}' NO calculado ({reason}): no se congela la estrategia. "
            f"Fail-safe activo — se requieren asignación establecida y atribución de PnL fiable.",
            ttl=_DD_SKIP_WARN_THROTTLE_SECONDS,
            log=logger,
        )


    @staticmethod
    def _compute_macro_atr_elevated_from_df(df: pd.DataFrame | None) -> bool:
        """Calcula ATR% macro (BTC 15m > P90) podando vela abierta UTC de forma vectorizada."""
        if df is None or len(df) < 50:
            return False
        try:
            import numpy as np

            if isinstance(df.index, pd.DatetimeIndex) and len(df) > 0:
                last_ts = df.index[-1]
                last_utc = last_ts.tz_localize(UTC) if last_ts.tzinfo is None else last_ts.tz_convert(UTC)
                if last_utc + pd.Timedelta(minutes=15) > pd.Timestamp.now(UTC):
                    df = df.iloc[:-1]
            if len(df) < 50:
                return False

            high = df["high"].to_numpy(dtype=float)
            low = df["low"].to_numpy(dtype=float)
            close = df["close"].to_numpy(dtype=float)
            tr = np.maximum(
                high[1:] - low[1:],
                np.maximum(np.abs(high[1:] - close[:-1]), np.abs(low[1:] - close[:-1])),
            )
            if len(tr) < 14:
                return False
            atr = np.convolve(tr, [1.0 / 14.0] * 14, mode="valid")
            denom = close[14 : len(close) - 1] if len(close) - 1 == len(atr) else close[-len(atr) :]
            denom_safe = np.where(denom > 0.0, denom, np.nan)
            atr_pct = atr / denom_safe
            if np.isnan(atr_pct[-1]) or np.all(np.isnan(atr_pct)):
                return False
            return bool(atr_pct[-1] > np.nanpercentile(atr_pct, 90))
        except Exception as e:  # noqa: BLE001
            logger.warning(f"⚠️ [MACRO ATR] Fallo calculando ATR macro (fail-safe False): {e}", exc_info=True)
            return False

    def is_macro_atr_elevated(self) -> bool:
        """
        [TICKET 3.1] Verifica si la volatilidad ATR general (BTC 15m) es excepcionalmente alta (> umbral P90).
        Retorna True si el mercado está en un pico extremo de volatilidad, para habilitar
        elasticidad de Drawdown (Overdraft). Ante error retorna False (fail-safe) y lo loguea.
        """
        df = (self.ohlcv_data.get("BTC") or {}).get("15m")
        return self._compute_macro_atr_elevated_from_df(df)

    async def is_macro_atr_elevated_async(self) -> bool:
        """Versión no bloqueante de `is_macro_atr_elevated`: fotografía el DF bajo lock y computa vía `to_thread`."""
        async with self._lock:
            df_ref = (self.ohlcv_data.get("BTC") or {}).get("15m")
            df_snap = df_ref.copy() if isinstance(df_ref, pd.DataFrame) else None
        if df_snap is None or len(df_snap) < 50:
            return False
        return await asyncio.to_thread(self._compute_macro_atr_elevated_from_df, df_snap)

    def _compute_attributed_floating_pnl_unlocked(self, strategy: str) -> float:
        """Suma PnL flotante L1 atribuido exclusivamente a `strategy` bajo self._lock."""
        from sectors import owner_strategy_for

        floating = 0.0
        seen_bases: set[str] = set()
        for pos in self.cached_db_open_positions:
            if not isinstance(pos, dict):
                continue
            base = clean_symbol(str(pos.get("symbol") or ""))
            if not base or base in seen_bases:
                continue
            trig = pos.get("trigger_source")
            owner = trig if trig and trig not in ("STARTUP_L1_ADOPTION", "NEUTRAL", "SWEEPER_GHOST_ADOPTION") else owner_strategy_for(base)
            if owner == strategy and (not self.active_l1_bases or base in self.active_l1_bases):
                pnl_val = self.l1_pnl_map.get(base)
                if pnl_val is None:
                    pnl_val = pos.get("pnl", 0.0)
                floating += _safe_float(pnl_val, 0.0)
                seen_bases.add(base)
        for base in self.active_l1_bases:
            if base not in seen_bases and owner_strategy_for(base) == strategy:
                floating += _safe_float(self.l1_pnl_map.get(base, 0.0), 0.0)
        return floating

    async def compute_strategy_dd_detailed(self, strategy: str) -> dict | None:
        """Drawdown aislado por estrategia (realized + floating propio) sobre Pool HWM sin anidar locks."""
        with self._get_sync_lock():
            strat_state = self.strategy_risk_states.get(strategy)
            if not isinstance(strat_state, dict):
                return None
            strat_realized = _safe_float(strat_state.get("strategy_realized_pnl"), 0.0)
            raw_pnl_hwm = strat_state.get("strategy_pnl_hwm")
            prev_pnl_hwm = _safe_float(raw_pnl_hwm, max(0.0, strat_realized)) if raw_pnl_hwm is not None else max(0.0, strat_realized)

        async with self._lock:
            current_capital = self.global_account_state.get("equity", 0.0)
            if current_capital <= 0.0:
                self._warn_dd_skipped(strategy, "GLOBAL_EQUITY_NOT_ESTABLISHED")
                return None
            hwm = self.epoch_high_watermark
            if hwm <= 0.0:
                self._warn_dd_skipped(strategy, "EPOCH_HWM_NOT_ESTABLISHED")
                return None
            pool_hwm = max(hwm, current_capital)
            strat_floating = self._compute_attributed_floating_pnl_unlocked(strategy)

        strat_total_pnl = strat_realized + strat_floating
        new_pnl_hwm = max(prev_pnl_hwm, strat_total_pnl, 0.0)
        with self._get_sync_lock():
            st_cur = self.strategy_risk_states.get(strategy)
            if isinstance(st_cur, dict):
                st_cur["strategy_pnl_hwm"] = new_pnl_hwm

        strat_loss_usd = max(0.0, new_pnl_hwm - strat_total_pnl)
        dd_pct = (strat_loss_usd / pool_hwm * 100.0) if pool_hwm > 0.0 else 0.0
        return {
            "strategy": strategy,
            "dd": max(0.0, dd_pct),
            "confidence": "attributed_global",
            "baseline": pool_hwm,
            "floating_pnl": strat_floating,
            "realized_pnl": strat_realized,
            "current_capital": max(0.0, pool_hwm - strat_loss_usd),
            "hwm": pool_hwm,
        }

    async def compute_strategy_dd(self, strategy: str) -> float | None:
        """
        Calcula en RAM O(1) el Drawdown actual de la estrategia a partir del capital asignado
        (Asignación Base + PnL no realizado + PnL realizado histórico de la sesión) comparado con su High Watermark.
        Devuelve `None` cuando el cálculo no es fiable (ver `compute_strategy_dd_detailed`).
        """
        detailed = await self.compute_strategy_dd_detailed(strategy)
        return None if detailed is None else detailed["dd"]


    async def get_tickers(self):
        async with self._lock:
            return self.tickers.copy()

    async def get_positions(self):
        async with self._lock:
            return self.positions.copy()

    @staticmethod
    def _resolve_cluster_id(clean_coin: str) -> str | None:
        return ELITE_CLUSTERS.get(clean_coin) or FENIX_CLUSTERS.get(clean_coin)

    async def get_cluster_directional_exposure(self, cluster_id: str, direction: str) -> int:
        """Cuenta exposición direccional en RAM (posiciones L1 + DB recién confirmadas + reservas)."""
        target_dir = direction.upper() if isinstance(direction, str) else ""
        exposure = 0
        seen_bases: set[str] = set()

        async with self._lock:
            for pos in self.positions:
                if not isinstance(pos, dict):
                    continue
                clean_coin = clean_symbol(pos.get("coin") or pos.get("symbol") or "")
                try:
                    szi_float = float(pos.get("szi") or pos.get("contracts", 0.0))
                except (ValueError, TypeError):
                    szi_float = 0.0
                if not clean_coin or szi_float == 0.0:
                    continue
                seen_bases.add(clean_coin)
                if self._resolve_cluster_id(clean_coin) == cluster_id:
                    if ("LONG" if szi_float > 0 else "SHORT") == target_dir:
                        exposure += 1

            for db_pos in self.cached_db_open_positions:
                if not isinstance(db_pos, dict):
                    continue
                clean_db = clean_symbol(db_pos.get("symbol") or db_pos.get("coin") or "")
                if not clean_db or clean_db in seen_bases:
                    continue
                seen_bases.add(clean_db)
                if self._resolve_cluster_id(clean_db) == cluster_id:
                    if str(db_pos.get("direction") or "").upper() == target_dir:
                        exposure += 1

            exposure += self._pending_cluster_exposure.get((cluster_id, target_dir), 0)

        return exposure

    async def reserve_cluster_exposure(self, cluster_id: str, direction: str) -> None:
        """Reserva atómicamente 1 slot de exposición en vuelo para un clúster y dirección."""
        target_dir = direction.upper() if isinstance(direction, str) else ""
        key = (cluster_id, target_dir)
        async with self._lock:
            self._pending_cluster_exposure[key] += 1
            self._pending_cluster_timestamps[key].append(time.time())

    async def release_cluster_exposure(self, cluster_id: str, direction: str) -> None:
        """Libera atómicamente 1 slot de exposición en vuelo para un clúster y dirección."""
        target_dir = direction.upper() if isinstance(direction, str) else ""
        key = (cluster_id, target_dir)
        async with self._lock:
            if self._pending_cluster_exposure.get(key, 0) > 0:
                self._pending_cluster_exposure[key] -= 1
                if self._pending_cluster_timestamps.get(key):
                    self._pending_cluster_timestamps[key].pop(0)
            if self._pending_cluster_exposure.get(key, 0) <= 0:
                self._pending_cluster_exposure.pop(key, None)
                self._pending_cluster_timestamps.pop(key, None)

    async def get_l1_pnl_map(self):
        async with self._lock:
            return self.l1_pnl_map.copy()

    async def get_active_l1_bases(self):
        async with self._lock:
            return self.active_l1_bases.copy()

    async def get_l1_reconciliation_snapshot(self) -> dict:
        """
        Retorna un snapshot atómico (O(1) contención de candado) de todo el estado L1
        requerido por el watchdog de riesgo, eliminando el state tearing y optimizando el GIL.
        """
        async with self._lock:
            return {
                "tickers": self.tickers,
                "positions": list(self.positions),
                "active_bases": self.active_l1_bases.copy(),
                "l1_pnl_map": self.l1_pnl_map.copy(),
                "l1_margin_map": self.l1_margin_map.copy(),
                "l1_size_map": self.l1_size_map.copy(),
                "open_orders": list(self.global_open_orders),
                "account_state": self.global_account_state.copy(),
                "timers": self._zone_breach_timers.copy(),
                "sync_ts": self.last_l1_sync_time.timestamp() if self.last_l1_sync_time else None,
                "ticker_sync_ts": self.last_sync_time.timestamp() if self.last_sync_time else None,
                "market_regime": str(self.cached_ia_settings.get("market_regime", "NORMAL"))
            }

    def _purge_stale_symbol_status_sync(self, now: float, stale_ttl_sec: float, active_bases: set[str]) -> None:
        """Purga estados expirados bajo _get_sync_lock(), incluyendo PENDING_CLOSE huérfanos > 180s."""
        status_times = getattr(self, "_symbol_status_times", {})
        pending_close_ttl = min(stale_ttl_sec, 180.0)
        stale_statuses: list[str] = []
        for k, st in list(self._symbol_status.items()):
            age = now - float(status_times.get(k, 0.0))
            if st == "PENDING_CLOSE":
                if age >= pending_close_ttl:
                    stale_statuses.append(k)
                    logger.warning(f"🧹 [GC TTL] Liberando PENDING_CLOSE huérfano para {k} (edad={age:.1f}s >= {pending_close_ttl:.0f}s).")
            elif age >= stale_ttl_sec and clean_symbol(k) not in active_bases:
                stale_statuses.append(k)
        for k in stale_statuses:
            self._symbol_status.pop(k, None)
            status_times.pop(k, None)

        skip_ttl = min(stale_ttl_sec, 180.0)
        skip_times = getattr(self, "_sweeper_skip_times", None)
        if not isinstance(skip_times, dict):
            skip_times = {}
            self._sweeper_skip_times = skip_times
        for sk in list(self.sweeper_skip_symbols):
            if sk not in skip_times:
                skip_times[sk] = now
            elif (now - float(skip_times[sk])) >= skip_ttl:
                logger.warning(f"🧹 [GC TTL] Purgando sweeper_skip huérfano para {sk} (edad={now - skip_times[sk]:.1f}s).")
                self.sweeper_skip_symbols.discard(sk)
                self._sweeper_skip_counts.pop(sk, None)
                skip_times.pop(sk, None)
        for sk in [k for k in list(skip_times.keys()) if k not in self.sweeper_skip_symbols]:
            skip_times.pop(sk, None)

    def _purge_sync_symbol_metadata(
        self, now: float, stale_ttl_sec: float, active_bases: set[str], live_ghost_bases: set[str]
    ) -> tuple[set[str], set[str]]:
        """Purga metadatos síncronos bajo _get_sync_lock() sin mantener self._lock."""
        with self._get_sync_lock():
            stale_times = [
                k for k, ts in self._last_action_times.items()
                if (now - ts) >= stale_ttl_sec and clean_symbol(k) not in active_bases
            ]
            for k in stale_times:
                self._last_action_times.pop(k, None)
            self._purge_stale_symbol_status_sync(now, stale_ttl_sec, active_bases)
            streaks = self._get_ghost_absence_streaks()
            for g_sym in [k for k in streaks if k not in live_ghost_bases]:
                streaks.pop(g_sym, None)
            return set(self._last_action_times.keys()), set(self._symbol_status.keys())

    def _purge_async_symbol_metadata_unlocked(
        self,
        now: float,
        stale_ttl_sec: float,
        active_bases: set[str],
        kept_times: set[str],
        kept_statuses: set[str],
        live_open_bases: set[str] | None = None,
    ) -> None:
        """Purga locks/versiones OHLCV y timers huérfanos bajo self._lock sin tocar _sync_lock."""
        lock_times = getattr(self, "_symbol_lock_last_used", {})
        stale_locks = [
            k for k, lock_obj in list(self._symbol_locks.items())
            if not lock_obj.locked()
            and clean_symbol(k) not in active_bases
            and k not in kept_times
            and k not in kept_statuses
            and (now - float(lock_times.get(k, 0.0))) >= stale_ttl_sec
        ]
        for k in stale_locks:
            self._symbol_locks.pop(k, None)
            lock_times.pop(k, None)
        for v_sym in [k for k in list(self._ohlcv_versions.keys()) if k not in self.ohlcv_data]:
            self._ohlcv_versions.pop(v_sym, None)
        closed_vers = getattr(self, "_closed_versions", None)
        if isinstance(closed_vers, dict):
            for c_sym in [k for k in list(closed_vers.keys()) if k not in self.ohlcv_data]:
                closed_vers.pop(c_sym, None)
        for meta_key in [k for k in list(self._derived_meta.keys()) if k[0] not in self.ohlcv_data]:
            self._derived_meta.pop(meta_key, None)
        open_bases = live_open_bases if live_open_bases is not None else set(self.active_l1_bases)
        transition_ttl = min(stale_ttl_sec, 180.0)
        trans_times = getattr(self, "_transition_seen_times", None)
        if not isinstance(trans_times, dict):
            trans_times = {}
            self._transition_seen_times = trans_times
        for t_sym in list(self.symbols_in_transition):
            if t_sym not in trans_times:
                trans_times[t_sym] = now
            elif (now - float(trans_times[t_sym])) >= transition_ttl:
                logger.warning(f"🧹 [GC TTL] Purgando symbol_in_transition huérfano para {t_sym}.")
                self.symbols_in_transition.discard(t_sym)
                trans_times.pop(t_sym, None)
        for t_sym in [k for k in list(trans_times.keys()) if k not in self.symbols_in_transition]:
            trans_times.pop(t_sym, None)
        for zb_sym, zb_ts in list(self._zone_breach_timers.items()):
            zb_base = clean_symbol(zb_sym)
            if zb_base in open_bases or zb_sym in kept_statuses or zb_base in kept_statuses:
                continue
            if not isinstance(zb_ts, (int, float)) or not math.isfinite(zb_ts) or (now - float(zb_ts)) >= stale_ttl_sec:
                self._zone_breach_timers.pop(zb_sym, None)

    def _purge_cooldown_maps_unlocked(self, now: float) -> None:
        """Purga registros de cooldown expirados y ventanas de loss_tracker bajo self._lock."""
        for reg in (self.cooldown_registry, self._stop_cooldown_registry):
            for sym in [s for s, exp in reg.items() if now >= exp]:
                del reg[sym]
        dir_reg = self._get_directional_cooldowns()
        for k in [k for k, v in dir_reg.items() if now >= float(v.get("expires_at", 0.0))]:
            del dir_reg[k]
        for sym, trackers in list(self.loss_tracker.items()):
            valid = [t for t in trackers if (now - t) < 43200]
            if not valid:
                del self.loss_tracker[sym]
            else:
                self.loss_tracker[sym] = valid

    def _purge_cluster_reservations_unlocked(self, now: float) -> None:
        """Purga timestamps y exposiciones pendientes de clúster con TTL > 120s."""
        for ckey in list(self._pending_cluster_timestamps.keys()):
            valid_ts = [t for t in self._pending_cluster_timestamps[ckey] if (now - t) < 120.0]
            expired_cnt = len(self._pending_cluster_timestamps[ckey]) - len(valid_ts)
            if expired_cnt > 0:
                self._pending_cluster_exposure[ckey] = max(0, self._pending_cluster_exposure[ckey] - expired_cnt)
                if valid_ts:
                    self._pending_cluster_timestamps[ckey] = valid_ts
                else:
                    self._pending_cluster_exposure.pop(ckey, None)
                    self._pending_cluster_timestamps.pop(ckey, None)

    def _purge_stale_ohlcv_unlocked(self) -> None:
        """Purga entradas ohlcv_data de símbolos fuera del universo activo y L1."""
        try:
            from sectors import ACTIVE_UNIVERSE
            from strategy_params import MACRO_ANCHORS
            stale_ohlcv = [
                sym for sym in self.ohlcv_data
                if clean_symbol(sym) not in ACTIVE_UNIVERSE
                and clean_symbol(sym) not in MACRO_ANCHORS
                and clean_symbol(sym) not in self.active_l1_bases
            ]
            for sym in stale_ohlcv:
                del self.ohlcv_data[sym]
        except Exception as e:
            logger.warning(f"Fallo en recolección de basura ohlcv_data: {e}")

    def _purge_gc_ttl_maps_unlocked(self, now: float) -> tuple[set[str], set[str]]:
        """Fase 1 de GC bajo self._lock: purga cooldowns, clusters y ohlcv stale."""
        self._purge_cooldown_maps_unlocked(now)
        self._purge_cluster_reservations_unlocked(now)
        self._purge_stale_ohlcv_unlocked()
        active_bases = set(self.active_l1_bases) | {clean_symbol(s) for s in self.ohlcv_data}
        db_bases = {clean_symbol(str(p.get("symbol") or "")) for p in self.cached_db_open_positions if isinstance(p, dict)}
        return active_bases, set(self.active_l1_bases) | db_bases

    async def run_garbage_collector(self, stale_ttl_sec: float = 3600.0) -> None:
        """Purga entradas expiradas en tres fases secuenciales sin anidar _lock <-> _sync_lock."""
        now = time.time()
        async with self._lock:
            active_bases, live_ghost_bases = self._purge_gc_ttl_maps_unlocked(now)
        kept_times, kept_statuses = self._purge_sync_symbol_metadata(now, stale_ttl_sec, active_bases, live_ghost_bases)
        async with self._lock:
            self._purge_async_symbol_metadata_unlocked(
                now, stale_ttl_sec, active_bases, kept_times, kept_statuses, live_open_bases=live_ghost_bases
            )

    async def get_soft_stop_evaluation_context(self) -> dict:
        """
        Retorna el contexto necesario para evaluar los soft stops en 1Hz y
        purga de forma atómica y concurrente los temporizadores inactivos, O(1).
        Reemplaza a `get_soft_stop_evaluation_snapshot` para evitar fugas y contención.
        """
        async with self._lock:
            # POKA-YOKE (Parche A): Saneamiento canónico O(1) con clean_symbol
            # Si la DB no está sincronizada o active_l1_bases está vacía, evitamos purgar a ciegas.
            if self.active_l1_bases:
                stale_symbols = [s for s in self._zone_breach_timers if clean_symbol(s) not in self.active_l1_bases]
                for s in stale_symbols:
                    del self._zone_breach_timers[s]

            market_regime = str(self.cached_ia_settings.get("market_regime", "NORMAL"))

            return {
                "tickers": self.tickers,  # Referencia O(1), solo se lee
                "timers": self._zone_breach_timers.copy(),  # Copia ligera
                "active_bases": self.active_l1_bases.copy(),       # Copia ligera
                "sync_ts": self.last_sync_time.timestamp() if self.last_sync_time else None,
                "cached_db_open_positions": list(self.cached_db_open_positions),
                "market_regime": market_regime,
            }

    async def get_global_open_orders(self):
        async with self._lock:
            return self.global_open_orders.copy()

    async def get_global_account_state(self):
        async with self._lock:
            return self.global_account_state.copy()

    async def get_open_orders_from_ram(self, symbol=None, max_age: float = 60.0):
        """
        [F5.1] Lee órdenes abiertas desde RAM (webData2) con guarda de frescura.

        Devuelve una lista de órdenes NORMALIZADAS (normalize_order) o `None` cuando la
        RAM no es confiable (arranque o `last_l1_sync_time` > max_age). El llamador
        decide el fallback REST. La política de frescura vive en un solo sitio.
        """
        async with self._lock:
            now = datetime.now(UTC)
            if self.last_l1_sync_time is None:
                age = float("inf")
            else:
                age = (now - self.last_l1_sync_time).total_seconds()
            if not self.is_ready or age > max_age:
                return None
            orders = [normalize_order(o) for o in self.global_open_orders]
        if symbol:
            c = clean_symbol(symbol)
            orders = [o for o in orders if o["coin"] == c]
        return orders

    async def get_l1_snapshot(self) -> dict:
        """
        [F5.1] Snapshot atómica del estado L1 bajo un único _lock.

        Devuelve posiciones + órdenes de la MISMA generación de estado (coherentes),
        eliminando el state tearing de las dos llamadas REST separadas que hacía el
        sweeper. `open_orders` se devuelve en bruto (esquema Hyperliquid `coin`/`oid`)
        porque el sweeper inspecciona campos crudos (reduceOnly, triggerPx, limitPx, ...)
        que `normalize_order` no preserva como claves de primer nivel.
        """
        async with self._lock:
            return {
                "positions": list(self.positions),
                "open_orders": list(self.global_open_orders),
                "account_state": dict(self.global_account_state),
                "active_bases": set(self.active_l1_bases),
                "last_l1_sync_time": self.last_l1_sync_time,
                "is_ready": self.is_ready,
            }

    async def invalidate_orders_local(self, oids: list) -> None:
        """
        [F5.3] Invalidación local optimista: elimina de RAM los `oid` recién cancelados
        por REST, sin esperar el push de webData2. Cierra la ventana de carrera
        cancel→reconcile (límites desnudos / órdenes fantasma).

        Solo toca `state_manager._lock` (nunca symbol_locks) — regla de no invasión.
        """
        oidset = set()
        for x in oids:
            try:
                oidset.add(int(x))
            except (TypeError, ValueError):
                pass
        if not oidset:
            return
        async with self._lock:
            kept = []
            for o in self.global_open_orders:
                raw_oid = o.get("oid") if o.get("oid") is not None else o.get("id")
                try:
                    if raw_oid is not None and int(raw_oid) in oidset:
                        continue
                except (TypeError, ValueError):
                    pass
                kept.append(o)
            removed = len(self.global_open_orders) - len(kept)
            self.global_open_orders = kept
            # [F5.5] Métrica: nº de órdenes invalidadas optimistamente (debe ser > 0 en cancel).
            self.optimistic_invalidations += removed

    async def note_sweeper_rest_fallback(self) -> None:
        """[F5.5] Incrementa el contador de fallbacks REST del sweeper (debe tender a 0)."""
        async with self._lock:
            self.sweeper_rest_fallbacks += 1

    async def set_global_account_state(self, balance: float, equity: float, floating_pnl: float):
        async with self._lock:
            self.global_account_state = {
                "balance": balance,
                "equity": equity,
                "floating_pnl": floating_pnl
            }

    async def update_l1_state(
        self,
        positions: list,
        open_orders: list,
        account_state: dict,
        active_bases: set,
        source: str = "unknown",
    ) -> None:
        """
        Método atómico que actualiza TODO el estado L1 bajo un único candado.
        Reemplaza la mutación directa en ws_client.py, eliminando la violación
        de encapsulamiento y cerrando la ventana de Race Condition.

        [REMEDIACIÓN 2026-09-10 · D1 · decisión del operador: fail-closed en desync]
        `source` distingue el ORIGEN y la CALIDAD del refresco:
          • "l1_ws_full"       → libro COMPLETO observado por WebSocket (posiciones+margen y
                                 órdenes vigentes). Es la ÚNICA fuente que acredita salud del
                                 feed privado y puede levantar el halt de entradas.
          • "webdata2"         → alias histórico equivalente a "l1_ws_full" (compatibilidad).
          • "webdata2_partial" → frame privado COMPUESTO con caché (o sin snapshot). Estado
                                 VIVO pero NO acreditable: nunca levanta el halt.
          • "rest" / "unknown" → fallback de emergencia o reconciliación de arranque: nunca
                                 acredita salud del feed privado.
          • "rest_startup"     → reconciliación de arranque por REST.

        Es imprescindible porque este método lo comparten TRES llamadores
        (`ws_client.py` feed privado, `main.py` REST de emergencia, `main.py` REST de
        arranque) y antes TODOS acreditaban "ciclos webData2 exitosos": con el feed privado
        mudo pero el REST sano, el halt de entradas se levantaba solo en ~45 min (3 refrescos
        de 900 s) y el motor volvía a operar a ciegas. Ahora sólo un frame COMPLETO del feed
        privado acredita la salida del halt.

        🚨 [MIGRACIÓN 2026-09-10] La comparación por igualdad de cadena (`source == "webdata2"`)
        se sustituye por un CONJUNTO POSITIVO SSOT. Motivo: el L1 retiró el canal `webData2` y
        el feed pasó a ser multi-canal, así que la cadena que acredita el halt cambió de nombre.
        Depender de una igualdad literal en el mismo commit que renombra canales es una bomba
        de relojería: si todo frame se etiquetase `partial` "por prudencia", el halt NO se
        levantaría JAMÁS (inoperancia silenciosa) — el fallo inverso y peor.
        """
        async with self._lock:
            self.positions = positions
            self.global_open_orders = open_orders
            self.global_account_state = {
                "balance": float(account_state.get("balance", 0.0)),
                "equity": float(account_state.get("equity", 0.0)),
                "floating_pnl": float(account_state.get("floating_pnl", 0.0)),
            }
            live_bal = self.global_account_state["balance"]
            if math.isfinite(live_bal) and live_bal > float(getattr(self, "cached_max_balance", 0.0) or 0.0):
                self.cached_max_balance = live_bal
            # Canonizar active_bases con clean_symbol para evitar desajustes L1
            clean_active_bases = {clean_symbol(b) for b in active_bases if b}
            self.active_l1_bases = clean_active_bases
            # [F5] Marca de última sincronización L1 (webData2 o REST). Permite al watchdog
            # pasivo l1_position_sync_worker omitir REST cuando el feed WS está saludable.
            # [H8 de la re-auditoría] Un frame PARCIAL (sin `clearinghouseState`) reutiliza la
            # caché de estado: NO refresca la frescura real. Antes ponía `l1_age` a 0, con dos
            # consecuencias medidas: (a) contaba como refresco REST e inflaba
            # `sweeper_rest_fallbacks` (métrica expuesta en la telemetría del frontend), y
            # (b) silenciaba la alarma CRITICAL de desync dejando el halt imposible de levantar
            # ⇒ bot sin abrir posiciones y sin nada en Telegram que lo explicara.
            if source == "webdata2_partial":
                self.webdata2_partial_frames += 1
            else:
                self.last_l1_sync_time = datetime.now(UTC)

            if source in _L1_FULL_SNAPSHOT_SOURCES:
                # [F5.5] Contador de mensajes del feed privado COMPLETOS (métricas de frescura).
                # Antes este contador lo inflaban también los refrescos REST.
                self.webdata2_messages += 1
                # --- SALIDA DE COMA / HALT: SÓLO CON FRAMES COMPLETOS DEL FEED PRIVADO ---
                if self.is_coma_induced or self.entries_halted_reason:
                    self.webdata2_success_cycles += 1
                    if self.webdata2_success_cycles >= _WEBDATA2_RECOVERY_CYCLES:
                        if self.is_coma_induced:
                            logger.info(
                                f"🟢 [COMA INDUCIDO LEVANTADO] {_WEBDATA2_RECOVERY_CYCLES} frames "
                                f"webData2 reales consecutivos. Rehidratación completa."
                            )
                            self.is_coma_induced = False
                        if self.entries_halted_reason:
                            logger.info(
                                f"🟢 [ENTRY HALT LEVANTADO] {_WEBDATA2_RECOVERY_CYCLES} frames "
                                f"webData2 reales consecutivos: se reanuda la apertura de exposición "
                                f"(motivo previo: {self.entries_halted_reason})."
                            )
                            self.entries_halted_reason = None
                        self.webdata2_success_cycles = 0
                else:
                    self.webdata2_success_cycles = 0
            elif source == "webdata2_partial":
                # [H8 re-auditoría] Un frame sin `clearinghouseState` NO es un refresco REST:
                # tiene su propio contador y no debe inflar `sweeper_rest_fallbacks` (métrica de
                # salud expuesta en la telemetría del frontend, "debe tender a 0").
                pass
            else:
                # Un refresco REST NO acredita salud del feed privado ni levanta el halt.
                self.l1_rest_refreshes += 1
                self.sweeper_rest_fallbacks += 1

            # Re-calcular los mapas rápidos de forma interna y atómica
            pnl_map: dict = {}
            margin_map: dict = {}
            size_map: dict = {}
            for pos in positions:
                if not isinstance(pos, dict):
                    continue
                raw_base = pos.get("coin") or pos.get("symbol") or ""
                if not raw_base:
                    continue
                base = clean_symbol(raw_base)
                try:
                    pnl_val = float(pos.get("unrealizedPnl", 0.0))
                except (ValueError, TypeError):
                    pnl_val = 0.0
                try:
                    margin_val = float(pos.get("marginUsed") or pos.get("collateral") or 0.0)
                except (ValueError, TypeError):
                    margin_val = 0.0
                size_val = pos.get("szi") or pos.get("contracts", 0.0)
                try:
                    size_float = abs(float(size_val))
                except (ValueError, TypeError):
                    size_float = 0.0

                # Indexar bajo base canónica y clave cruda para O(1) garantizado
                pnl_map[base] = pnl_val
                pnl_map[raw_base] = pnl_val
                margin_map[base] = margin_val
                margin_map[raw_base] = margin_val
                size_map[base] = size_float
                size_map[raw_base] = size_float

            self.l1_pnl_map = pnl_map
            self.l1_margin_map = margin_map
            self.l1_size_map = size_map
            self.is_ready = True

    def _apply_initial_db_settings(
        self,
        ia_settings: dict,
        fetched_skim: float | None,
        system_state: dict[str, Any] | None = None,
        risk_states: dict[str, Any] | None = None,
    ) -> None:
        """Aplica la sincronización inicial única de settings DB en RAM (bajo self._lock)."""
        if fetched_skim is not None:
            self._defi_skimming_total = fetched_skim
        if isinstance(system_state, dict) and system_state.get("epoch_skimming_baseline") is not None:
            self._epoch_skimming_baseline = max(0.0, _safe_float(system_state.get("epoch_skimming_baseline"), 0.0))
        if "is_epoch_active" in ia_settings:
            self.is_epoch_active = bool(ia_settings["is_epoch_active"])
        if "epoch_high_watermark" in ia_settings:
            self.epoch_high_watermark = float(ia_settings["epoch_high_watermark"] or 0.0)
        self._hydrate_epoch_hwm_fallback_unlocked(system_state, ia_settings, risk_states=risk_states)
        if "drawdown_cooldown_until" in ia_settings:
            cd_val = ia_settings.get("drawdown_cooldown_until")
            if isinstance(cd_val, str):
                try:
                    self.drawdown_cooldown_until = datetime.fromisoformat(cd_val)
                except Exception:
                    self.drawdown_cooldown_until = None
            else:
                self.drawdown_cooldown_until = cd_val
        if "warm_up_trades_remaining" in ia_settings:
            self.warm_up_trades_remaining = int(ia_settings.get("warm_up_trades_remaining") or 0)
        self._db_settings_synced = True

    async def update_db_cache(
        self,
        win_rate: float,
        total_trades: int,
        pnl_total: float,
        profit_factor: float,
        closed_positions: list,
        db_open_positions: list,
        inbox_messages: list,
        equity_curve: list,
        panic_score: int = 0,
        current_heat: float = 0.0,
        ia_settings: dict | None = None,
        expected_version: int | None = None,
        net_deposits: float = 0.0,
        api_expiry: dict[str, Any] | None = None,
        max_balance: float | None = None,
    ) -> bool:
        fetched_skim: float | None = None
        fetched_sys_state: dict[str, Any] | None = None
        risk_snap: dict[str, Any] | None = None
        if not self._db_settings_synced and ia_settings:
            from alerts.portfolio_manager import portfolio_manager
            fetched_skim = await asyncio.to_thread(portfolio_manager.get_defi_skimming_total_db)
            try:
                fetched_sys_state = await asyncio.to_thread(portfolio_manager.get_system_state)
            except Exception as sys_err:
                logger.warning(f"⚠️ [STATE] Error hidratando system_state en update_db_cache: {sys_err}", exc_info=True)
                fetched_sys_state = None
            with self._get_sync_lock():
                risk_snap = {k: dict(v) for k, v in self.strategy_risk_states.items() if isinstance(v, dict)}

        async with self._lock:
            current_version = int(getattr(self, "_db_cache_version", 0))
            if expected_version is not None and expected_version != current_version:
                return False
            self.cached_win_rate = win_rate
            self.cached_total_trades = total_trades
            self.cached_pnl_total = pnl_total
            self.cached_profit_factor = profit_factor
            self.cached_closed_positions = closed_positions
            self.cached_db_open_positions = db_open_positions
            self.cached_inbox_messages = inbox_messages
            self.cached_equity_curve = equity_curve
            self.cached_panic_score = panic_score
            self.cached_current_heat = current_heat
            self.cached_net_deposits = _safe_float(net_deposits, 0.0)
            if max_balance is not None:
                parsed_max_bal = _safe_float(max_balance, 0.0)
                if parsed_max_bal > float(getattr(self, "cached_max_balance", 0.0) or 0.0):
                    self.cached_max_balance = parsed_max_bal
            self.cached_ia_settings = ia_settings or {}
            if api_expiry is not None:
                self.cached_api_expiry = dict(api_expiry)
            self._db_cache_version = current_version + 1
            if not self._db_settings_synced and ia_settings:
                self._apply_initial_db_settings(ia_settings, fetched_skim, fetched_sys_state, risk_states=risk_snap)
            return True

    async def set_api_expiry_meta(self, meta: dict[str, Any] | None) -> None:
        """Actualiza inmediatamente en RAM los metadatos de vencimiento de la API Hyperliquid."""
        async with self._lock:
            self.cached_api_expiry = dict(meta or {})
            self._db_cache_version = getattr(self, "_db_cache_version", 0) + 1

    async def set_defi_skim_pct(self, pct: float) -> None:
        """Actualiza atómicamente en RAM el porcentaje de profit skimming DeFi HLP."""
        async with self._lock:
            if not isinstance(self.cached_ia_settings, dict):
                self.cached_ia_settings = {}
            self.cached_ia_settings["defi_skim_pct"] = pct
            self._db_cache_version = getattr(self, "_db_cache_version", 0) + 1

    async def hide_inbox_message_in_cache(self, message_id: int):
        async with self._lock:
            self.cached_inbox_messages = [
                m for m in self.cached_inbox_messages
                if m.get("id") != message_id
            ]

    async def get_panic_score(self) -> int:
        # Lectura atómica de int: el GIL de CPython garantiza atomicidad sin lock.
        # No hay await ni I/O que justifique la contención del candado.
        return self.cached_panic_score

    async def set_risk_modifier(self, modifier: float) -> None:
        clamped = max(0.0, min(1.0, modifier))
        async with self._lock:
            if self._risk_modifier == clamped:
                return
            self._risk_modifier = clamped
        
        # Persistir en PostgreSQL de forma asíncrona
        from alerts.portfolio_manager import portfolio_manager
        try:
            def _update_db(target_val: float = clamped) -> None:
                with portfolio_manager.get_connection() as conn:
                    with conn.cursor() as cursor:
                        cursor.execute("UPDATE bot_settings SET risk_modifier = %s WHERE id = 1", (target_val,))
                    conn.commit()
            await asyncio.to_thread(_update_db)
        except Exception as e:
            logger.error("Error persistiendo risk_modifier=%s: %s", clamped, e, exc_info=True)

    async def get_risk_modifier(self) -> float:
        return self._risk_modifier


    async def set_panic_score(self, panic_score: int) -> None:
        """Actualiza de forma atómica e inmediata el panic_score en RAM O(1)."""
        async with self._lock:
            self.cached_panic_score = panic_score

    async def get_market_regime(self) -> str:
        """Retorna el régimen de mercado actual en RAM O(1) sin contención innecesaria."""
        # cached_ia_settings.get() es una lectura de dict en CPython — atómica bajo el GIL.
        # Añadir el lock aquí sólo generaba contención sin beneficio de seguridad.
        return str(self.cached_ia_settings.get("market_regime", "NORMAL"))

    def _get_structural_regime_m2_store(self) -> dict[str, Any]:
        """Retorna el almacén aislado _structural_regime_m2 seguro para __new__ en tests."""
        snap = getattr(self, "_structural_regime_m2", None)
        if not isinstance(snap, dict):
            snap = {
                "state": "BEAR_OR_CHOP",
                "btc_ok": False,
                "breadth": 0.0,
                "missing_ratio": 1.0,
                "closed_bar_ts": None,
                "panic_score": 0,
            }
            self._structural_regime_m2 = snap
        return snap

    def get_structural_regime_m2(self) -> str:
        """Lectura O(1) del régimen estructural M2 con degradación instantánea por pánico o flag."""
        import strategy_params as _sp

        if not bool(getattr(_sp, "ENABLE_DYNAMIC_REGIME_M2", True)):
            return "BEAR_OR_CHOP"
        panic = int(getattr(self, "cached_panic_score", 0) or 0)
        if panic >= int(getattr(_sp, "REGIME_PANIC_VETO_THRESHOLD", 6)):
            return "BEAR_OR_CHOP"
        snap = self._get_structural_regime_m2_store()
        return "BULL" if str(snap.get("state") or "").upper() == "BULL" else "BEAR_OR_CHOP"

    def _snapshot_regime_m2_inputs_unlocked(
        self,
        panic_score: int | None,
    ) -> tuple[dict[str, pd.DataFrame], int]:
        """Extrae copias 15m de BTC y ELITE_SET bajo _lock sin ejecutar pandas."""
        target_syms = {"BTC"} | ELITE_SET
        snapshots: dict[str, pd.DataFrame] = {}
        for raw_sym, tf_map in (self.ohlcv_data or {}).items():
            canon = clean_symbol(raw_sym)
            if canon not in target_syms or not isinstance(tf_map, dict):
                continue
            df_15m = tf_map.get("15m")
            if isinstance(df_15m, pd.DataFrame) and not df_15m.empty:
                if canon not in snapshots or raw_sym == canon:
                    snapshots[canon] = df_15m.copy()
        eff_panic = int(panic_score if panic_score is not None else getattr(self, "cached_panic_score", 0) or 0)
        return snapshots, eff_panic

    @staticmethod
    def _log_regime_m2_transition(
        result: dict[str, Any],
        prev_state: str | None,
        prev_bar_ts: Any,
    ) -> None:
        """Emite log estructurado [REGIME_M2] en cambio de estado o nuevo cierre 6H."""
        state_val = str(result.get("state") or "BEAR_OR_CHOP")
        closed_ts = result.get("closed_bar_ts")
        if state_val == prev_state and (closed_ts is None or closed_ts == prev_bar_ts):
            return
        raw_b = result.get("breadth", 0.0)
        try:
            breadth_f = float(raw_b) if raw_b is not None else 0.0
        except (TypeError, ValueError):
            breadth_f = 0.0
        if not math.isfinite(breadth_f):
            breadth_f = 0.0
        btc_ok = bool(result.get("btc_ok", False))
        panic = int(result.get("panic_score", 0) or 0)
        logger.info(f"🧭 [REGIME_M2] state={state_val} btc_ok={btc_ok} breadth={breadth_f:.2f} panic={panic}")

    async def refresh_structural_regime_m2_async(
        self,
        *,
        panic_score: int | None = None,
        now_utc: datetime | pd.Timestamp | None = None,
    ) -> dict[str, Any]:
        """Refresca _structural_regime_m2 vía snapshot bajo _lock y to_thread fuera del candado."""
        import strategy_params as _sp

        async with self._lock:
            snapshots, eff_panic = self._snapshot_regime_m2_inputs_unlocked(panic_score)
        result = await asyncio.to_thread(
            evaluate_structural_regime_6h, snapshots, panic_score=eff_panic, now_utc=now_utc
        )
        async with self._lock:
            prev = dict(self._get_structural_regime_m2_store())
            if panic_score is None:
                latest_panic = int(getattr(self, "cached_panic_score", 0) or 0)
                if latest_panic >= int(getattr(_sp, "REGIME_PANIC_VETO_THRESHOLD", 6)):
                    result["state"] = "BEAR_OR_CHOP"
                    result["panic_score"] = latest_panic
            self._structural_regime_m2 = dict(result)
        self._log_regime_m2_transition(result, prev.get("state"), prev.get("closed_bar_ts"))
        return dict(result)

    async def get_cached_db_data(self) -> dict:
        with self._get_sync_lock():
            risk_states_snap = {k: v.copy() for k, v in self.strategy_risk_states.items()}
        async with self._lock:
            # 🛡️ POKA-YOKE: Superponer las variables vivas de RAM sobre el volcado de DB
            ia_settings_overlay = dict(self.cached_ia_settings)
            real_auto_recoveries = int(getattr(self, "auto_recoveries_24h", 0) or 0)
            ia_settings_overlay.update({
                "is_epoch_active": self.is_epoch_active,
                "epoch_high_watermark": self.epoch_high_watermark,
                "drawdown_cooldown_until": self.drawdown_cooldown_until.isoformat() if self.drawdown_cooldown_until else None,
                "auto_recoveries_24h": real_auto_recoveries,
                "warm_up_trades_remaining": self.warm_up_trades_remaining,
                "panic_score": self.cached_panic_score,
            })
            return {
                "win_rate": self.cached_win_rate,
                "total_trades": self.cached_total_trades,
                "pnl_total": self.cached_pnl_total,
                "profit_factor": self.cached_profit_factor,
                "closed_positions": self.cached_closed_positions,
                "open_positions_db": self.cached_db_open_positions,
                "macro_risk_inbox": self.cached_inbox_messages,
                "equity_curve": self.cached_equity_curve,
                "panic_score": self.cached_panic_score,
                "current_heat": self.cached_current_heat,
                "net_deposits": _safe_float(getattr(self, "cached_net_deposits", 0.0), 0.0),
                "max_balance": _safe_float(getattr(self, "cached_max_balance", 0.0), 0.0),
                "ia_settings": ia_settings_overlay,
                "is_epoch_active": self.is_epoch_active,
                "epoch_high_watermark": self.epoch_high_watermark,
                "drawdown_cooldown_until": self.drawdown_cooldown_until.isoformat() if self.drawdown_cooldown_until else None,
                "auto_recoveries_24h": real_auto_recoveries,
                "warm_up_trades_remaining": self.warm_up_trades_remaining,
                "strategy_risk_states": risk_states_snap,
                "api_expiry": dict(getattr(self, "cached_api_expiry", {}) or {}),
            }

    def _get_ohlcv_tracking_maps(self) -> tuple[dict[str, int], dict[tuple[str, str], tuple[Any, int]]]:
        """Retorna los mapas de versiones y metadatos derivados (seguro para __new__ en tests)."""
        versions = getattr(self, "_ohlcv_versions", None)
        if versions is None:
            versions = {}
            self._ohlcv_versions = versions
        derived_meta = getattr(self, "_derived_meta", None)
        if derived_meta is None:
            derived_meta = {}
            self._derived_meta = derived_meta
        return versions, derived_meta

    def _get_closed_versions_map(self) -> dict[str, int]:
        """Retorna el mapa de versiones de velas cerradas (seguro para __new__ en tests)."""
        closed_vers = getattr(self, "_closed_versions", None)
        if closed_vers is None:
            closed_vers = {}
            self._closed_versions = closed_vers
        return closed_vers

    async def get_ohlcv_dataframe(self, symbol: str, timeframe: str):
        """Retorna una copia del DataFrame de velas en RAM con remuestreo perezoso y detección de frescura fuera del lock."""
        base_copy: pd.DataFrame | None = None
        target_idx: Any = None
        target_ver: int = 0

        async with self._lock:
            _, derived_meta = self._get_ohlcv_tracking_maps()
            closed_vers = self._get_closed_versions_map()
            symbol_data = self.ohlcv_data.get(symbol, {})
            df = symbol_data.get(timeframe)
            base_df = symbol_data.get("15m")
            cur_closed_ver = closed_vers.get(symbol, 0)
            base_idx = base_df.index[-1] if (base_df is not None and not base_df.empty) else None

            if df is not None and not df.empty:
                if timeframe not in _RESAMPLE_RULE_MAP or base_idx is None:
                    return df.copy()
                cached_meta = derived_meta.get((symbol, timeframe))
                if cached_meta == (base_idx, cur_closed_ver) or (cached_meta is None and cur_closed_ver == 0):
                    return df.copy()

            if base_df is not None and not base_df.empty and timeframe in _RESAMPLE_RULE_MAP:
                base_copy = base_df.copy()
                target_idx = base_idx
                target_ver = cur_closed_ver
            else:
                return df.copy() if (df is not None and not df.empty) else pd.DataFrame()

        try:
            rule = _RESAMPLE_RULE_MAP.get(timeframe, "1h")
            resampled = await asyncio.to_thread(_resample_ohlcv_df, base_copy, rule)
        except Exception as resample_err:
            logger.error(f"❌ [RESAMPLE ERROR] Fallo resampleando {symbol} de 15m a {timeframe}: {resample_err}")
            return pd.DataFrame()

        if resampled is None or resampled.empty:
            return pd.DataFrame()

        async with self._lock:
            _, derived_meta = self._get_ohlcv_tracking_maps()
            closed_vers = self._get_closed_versions_map()
            if symbol not in self.ohlcv_data:
                self.ohlcv_data[symbol] = {}
            if closed_vers.get(symbol, 0) == target_ver:
                self.ohlcv_data[symbol][timeframe] = resampled.copy()
                derived_meta[(symbol, timeframe)] = (target_idx, target_ver)
        return resampled.copy()

    @staticmethod
    def _merge_ohlcv_df(df: pd.DataFrame, existing_df: pd.DataFrame | None, asym_limit: int) -> pd.DataFrame:
        """Combina y ordena velas fuera del loop principal con copia desvinculada CoW."""
        if existing_df is not None and not existing_df.empty:
            combined = pd.concat([df, existing_df])
            combined = combined[~combined.index.duplicated(keep="first")]
            combined = combined.sort_index()
            return combined.tail(asym_limit).copy()
        return df.tail(asym_limit).copy()

    async def set_ohlcv_dataframe(self, symbol: str, timeframe: str, df) -> None:
        """Establece/Reemplaza el DataFrame de velas en RAM fuera de lock con pd.concat en hilo dedicado."""
        asym_limit = get_symbol_candle_limit(symbol)
        while True:
            async with self._lock:
                versions, _ = self._get_ohlcv_tracking_maps()
                existing_ref = (self.ohlcv_data.get(symbol) or {}).get(timeframe)
                existing_snap = existing_ref.copy() if existing_ref is not None and not existing_ref.empty else None
                expected_ver = versions.get(symbol, 0)

            merged = await asyncio.to_thread(self._merge_ohlcv_df, df, existing_snap, asym_limit)

            async with self._lock:
                versions, derived_meta = self._get_ohlcv_tracking_maps()
                closed_vers = self._get_closed_versions_map()
                sym_map = self.ohlcv_data.setdefault(symbol, {})
                if sym_map.get(timeframe) is not existing_ref or versions.get(symbol, 0) != expected_ver:
                    continue
                sym_map[timeframe] = merged
                if timeframe == "15m":
                    versions[symbol] = versions.get(symbol, 0) + 1
                    closed_vers[symbol] = closed_vers.get(symbol, 0) + 1
                elif timeframe in _RESAMPLE_RULE_MAP:
                    base_df = sym_map.get("15m")
                    if base_df is not None and not base_df.empty:
                        derived_meta[(symbol, timeframe)] = (base_df.index[-1], closed_vers.get(symbol, 0))
                return

    @staticmethod
    def _extract_last_ts_ms(last_idx: Any) -> int:
        try:
            if hasattr(last_idx, "timestamp"):
                return int(last_idx.timestamp() * 1000)
            return int(last_idx)
        except Exception:
            return 0

    @staticmethod
    def _build_appended_candle_dfs(
        pending_opens: list[tuple[str, pd.DataFrame, int, float, Any]],
    ) -> dict[str, pd.DataFrame]:
        built: dict[str, pd.DataFrame] = {}
        for symbol, df, _ver, mid_price, new_idx in pending_opens:
            new_row = pd.DataFrame(
                [{"open": mid_price, "high": mid_price, "low": mid_price, "close": mid_price, "volume": 0.0}],
                index=[new_idx],
            )
            new_row.index.name = df.index.name
            combined = pd.concat([df, new_row])
            asym_limit = get_symbol_candle_limit(symbol)
            built[symbol] = combined.tail(asym_limit).copy()
        return built

    def _update_in_place_candle_unlocked(
        self, symbol: str, df: pd.DataFrame, mid_price: float, timeframe: str, versions: dict[str, int]
    ) -> bool:
        last_idx = df.index[-1]
        try:
            current_high = _safe_float(df.at[last_idx, "high"], mid_price)
            current_low = _safe_float(df.at[last_idx, "low"], mid_price)
            df.at[last_idx, "close"] = mid_price
            df.at[last_idx, "high"] = max(current_high, mid_price)
            df.at[last_idx, "low"] = min(current_low, mid_price)
            if timeframe == "15m":
                versions[symbol] = versions.get(symbol, 0) + 1
            return True
        except (KeyError, TypeError, ValueError) as e:
            logger.debug(f"[UPDATE_CANDLE_WS] Fallo escribiendo {symbol}/{timeframe} @ {last_idx}: {e}")
            return False

    async def update_candle_from_ws(self, symbol: str, mid_price: float, timeframe: str = "15m") -> bool:
        """[HÍBRIDO RAM+WS] Actualiza en tiempo real la vela en curso usando allMids de WebSocket."""
        if mid_price <= 0:
            return False
        return (await self.update_candles_batch_from_ws({symbol: mid_price}, timeframe)) > 0

    async def update_candles_batch_from_ws(self, price_map: dict[str, float], timeframe: str = "15m") -> int:
        """Actualiza en lote las velas WS; auto-apertura fuera de `_lock` con `.copy()` para el thread."""
        if not price_map:
            return 0
        tf_duration_ms = _TF_MS_MAP.get(timeframe, 900_000)
        now_ms = int(time.time() * 1000)
        bucket_start_ms = (now_ms // tf_duration_ms) * tf_duration_ms
        updated = 0
        pending_opens: list[tuple[str, pd.DataFrame, pd.DataFrame, int, float, Any]] = []

        async with self._lock:
            versions, _ = self._get_ohlcv_tracking_maps()
            for symbol, raw_px in price_map.items():
                mid_price = raw_px
                if mid_price <= 0:
                    continue
                df = (self.ohlcv_data.get(symbol) or {}).get(timeframe)
                if df is None or df.empty:
                    continue
                last_ts_ms = self._extract_last_ts_ms(df.index[-1])
                if last_ts_ms > 0 and now_ms >= last_ts_ms + tf_duration_ms:
                    new_idx: Any = (
                        pd.to_datetime(bucket_start_ms, unit="ms", utc=True)
                        if isinstance(df.index, pd.DatetimeIndex)
                        else bucket_start_ms
                    )
                    pending_opens.append((symbol, df, df.copy(), versions.get(symbol, 0), mid_price, new_idx))
                elif self._update_in_place_candle_unlocked(symbol, df, mid_price, timeframe, versions):
                    updated += 1

        if not pending_opens:
            return updated

        thread_payload = [(s, df_copy, ver, px, idx) for s, _orig, df_copy, ver, px, idx in pending_opens]
        built = await asyncio.to_thread(self._build_appended_candle_dfs, thread_payload)
        async with self._lock:
            versions, _ = self._get_ohlcv_tracking_maps()
            closed_vers = self._get_closed_versions_map()
            for symbol, orig_df, _copy_df, expected_ver, mid_price, _new_idx in pending_opens:
                sym_map = self.ohlcv_data.get(symbol)
                cur_df = sym_map.get(timeframe) if sym_map is not None else None
                if sym_map is None or cur_df is None or cur_df.empty:
                    continue
                if cur_df is orig_df and (timeframe != "15m" or versions.get(symbol, 0) == expected_ver):
                    sym_map[timeframe] = built[symbol]
                    if timeframe == "15m":
                        versions[symbol] = versions.get(symbol, 0) + 1
                        closed_vers[symbol] = closed_vers.get(symbol, 0) + 1
                    updated += 1
                elif self._update_in_place_candle_unlocked(symbol, cur_df, mid_price, timeframe, versions):
                    updated += 1
        return updated

    async def is_nlp_circuit_open(self) -> bool:
        """Devuelve True si el circuito de inferencia NLP/LLM está abierto y no ha expirado."""
        async with self._lock:
            import time
            return self._nlp_circuit_until > time.time()
            
    async def record_nlp_failure(self) -> tuple[bool, float]:
        """Registra un fallo en NLP/LLM y abre el circuito con backoff adaptativo. Retorna (is_open, cooldown)."""
        async with self._lock:
            self._nlp_circuit_fails += 1
            if self._nlp_circuit_fails >= 2:
                step_idx = min(self._nlp_circuit_fails - 2, len(_NLP_COOLDOWN_STEPS) - 1)
                cooldown = _NLP_COOLDOWN_STEPS[step_idx]
                self._nlp_circuit_until = time.time() + cooldown
                return True, cooldown
            return False, 0.0

            
    async def record_nlp_success(self) -> None:
        """Restablece los fallos de NLP/LLM tras un éxito."""
        async with self._lock:
            self._nlp_circuit_fails = 0
            self._nlp_circuit_until = 0.0

# Instancia global (Singleton)
state_manager = L1StateManager()

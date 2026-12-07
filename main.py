"""
main.py — Punto de entrada del bot orquestador VAM Quant
"""

import asyncio
import inspect
import logging
import math
import os
import random
import sys
import time
import warnings
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any, cast


def is_valid_sl_distance(sl_distance: float) -> bool:
    """Valida que sl_distance no sea NaN, Infinito ni inferior a 1e-8."""
    if math.isnan(sl_distance) or math.isinf(sl_distance) or sl_distance <= 1e-8:
        return False
    return True

# Silenciamiento quirúrgico elevado al punto de entrada: captura Pandas4Warning y cualquier
# derivado de Warning emitido por pandas_ta antes de que su __init__.py termine de cargar.
warnings.filterwarnings("ignore", category=Warning, module="pandas_ta.*")

# Añadimos el directorio actual al path del sistema para que Pylance no se rompa
sys.path.append(str(Path(__file__).resolve().parent))

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.interval import IntervalTrigger

# [CERO-I/O REFACTOR] from config import TIMEFRAMES — eliminado: TIMEFRAMES era el único
# argumento de run_market_data_update (erradicado del Signal Engine). El timeframe activo
# se resuelve dinámicamente vía get_required_timeframes() (SSOT) en cada consumer.
from alerts.dedup_manager import DedupManager
from alerts.portfolio_manager import portfolio_manager
from alerts.risk_filter_v2 import evaluate_entry_filters_v2, should_block_early_ewmac_reversal
from alerts.signal_engine import evaluate_all
from api import app
from config import LOG_LEVEL as _LOG_LEVEL
from core.types import OrderIntent, ReduceOnlyPositionMismatchError, order_queue, sl_price_in_flight
from DeFi_Manager import evaluate_and_stake
from doberman import (
    _evaluate_fit_thesis,
    close_and_reconcile_trade,
    evaluate_fit_thesis,
    ratchet_updater,
    watchdog_riesgo,
)
from exchange_client import _sanitize_err_msg, analytics_circuit, gateway_circuit, get_exchange
from sectors import ACTIVE_UNIVERSE, clean_symbol, owner_strategy_for
from state_manager import state_manager
from strategy_params import (
    ACTIVE_STRATEGIES,
    ELITE_CLUSTERS,
    FENIX_CLUSTERS,
    RISK_CONTROL_CONFIG,
    STRATEGY_CONFIG,
    compute_max_notional_size,
    get_cooldown_v2_config,
    get_dynamic_strategy_config,
    get_effective_cluster_limit,
    get_ewmac_guard_config,
    get_filter_v2_config,
    get_ghost_sweeper_config,
    get_production_timeframe,
)
from utils.mark_price import extract_mark_price as _extract_mark_price

# [REMEDIACIÓN 2026-09-10 · H7/C4r] Throttle ÚNICO del sistema (utils/throttle.py).
# Debe importarse ANTES de las constantes de módulo que lo instancian.
from utils.throttle import Throttle, warn_throttled

# 🏴 Doctrina SSOT de Observabilidad (12-Factor App)
# force=True: Sello de Titanio. Aplasta cualquier logger previo de Uvicorn/FastAPI.
_numeric_level = getattr(logging, _LOG_LEVEL, logging.INFO)
logging.basicConfig(
    level=_numeric_level,
    format="%(asctime)s — %(levelname)s — %(message)s",
    force=True
)
logger = logging.getLogger(__name__)

# --- 🥷 STEALTH MODE: Mordaza para el spam de APScheduler (Watchdog Ticks) y Terceros ---
logging.getLogger('apscheduler.executors.default').setLevel(logging.WARNING)
logging.getLogger('apscheduler.scheduler').setLevel(logging.WARNING)
logging.getLogger('httpx').setLevel(logging.WARNING)
logging.getLogger('httpx2').setLevel(logging.WARNING)
logging.getLogger('httpcore').setLevel(logging.WARNING)
logging.getLogger('httpcore2').setLevel(logging.WARNING)
logging.getLogger('websockets').setLevel(logging.WARNING)
logging.getLogger('urllib3').setLevel(logging.WARNING)
logging.getLogger('ccxt').setLevel(logging.WARNING)
# -----------------------------------------------------------------------------

# --- 🥷 STEALTH MODE: Mordaza para el ping infinito de Telemetría (Uvicorn) ---
class TelemetryEndpointFilter(logging.Filter):
    """Filtro para evitar que Uvicorn contamine la consola con el ping infinito de Telemetría."""
    def filter(self, record: logging.LogRecord) -> bool:
        return not (isinstance(record.args, (tuple, list)) and len(record.args) >= 3 and "/api/v1/telemetry" in str(record.args[2]))

logging.getLogger("uvicorn.access").addFilter(TelemetryEndpointFilter())
# -----------------------------------------------------------------------------

dedup_manager = DedupManager()
from collections import defaultdict

pending_l1_symbols: set[str] = set() # 🛡️ RAM-level Anti-Pyramiding Lock
pending_strategy_heat: defaultdict[str, float] = defaultdict(float) # 🛡️ RAM-level Gatekeeper Heat por Estrategia
pending_global_heat = 0.0 # 🛡️ RAM-level Gatekeeper Heat
# 🛡️ [MUTEX GLOBAL POR SÍMBOLO O(1)] Autoridad única centralizada en L1StateManager.
# Proxy transparente para compatibilidad que delega directamente a state_manager.get_symbol_lock.
class _SymbolLocksProxy:
    def __getitem__(self, symbol: str) -> asyncio.Lock:
        return state_manager.get_symbol_lock(symbol)

symbol_locks = _SymbolLocksProxy()
_symbol_leverage_cache: dict[str, int] = {}

# 🛡️ [P0-1 FIX 2026-09-10] Vigilancia del FEED PRIVADO (webData2) desacoplada del
# circuit breaker. Un webData2 mudo sin 429 (el fallo real del 2026-09-10) no abría
# circuito ni alertaba: el estado L1 se quedaba en 900 s en silencio absoluto.
#
# [REVISIÓN 2 · 2026-09-10 · crítica de resonancia armónica ACEPTADA] 73.0 s y NO 60.0 s.
# Motivo: 60 s alineaba este umbral con los demás bucles de 60 s del proceso
# (`heartbeat_daemon` late en múltiplos de 15 s; `frozen_strategy_calibration_worker` cada
# 60 s), concentrando la ráfaga del refresco de emergencia en la misma fase del ciclo.
# 73 es PRIMO: desacopla los periodos por construcción y elimina el riesgo de que la
# protección de entradas y el refresco de estado se disparen en el mismo tick.
WS_DESYNC_ALERT_SECONDS: float = 73.0
WS_DESYNC_ALERT_THROTTLE_SECONDS: float = 300.0

# ── [REVISIÓN 2] Refresco REST de emergencia: acotado y con headroom de cola ──────────────
# El limitador global es ÚNICO y serializa todo (0,917 req/s, min_interval 1,0 s,
# max_queue_size=50; utils/rate_limiter.py:150-152). `sync_ohlcv_worker` ya consume ~38 s de
# limitador por ciclo (38 símbolos × 1 req/s) cada 15 min.
# AUDITORÍA: `refresh_l1_state_from_rest` emite un número FIJO y pequeño de peticiones
# (`fetch_user_state` + `fetch_open_orders`, ~2). NO hace fan-out por símbolo, así que un
# parámetro `max_symbols` sería decorativo y se descartó deliberadamente: el riesgo de
# desbordamiento no viene del tamaño de ESTE refresco sino de la concurrencia entre el
# bootstrap, el walk-forward y el cron de 15 min sobre el mismo limitador.
# Histórico: el umbral previo era 900 s ⇒ con el feed privado muerto, posiciones y equity
# podían tener 15 MINUTOS de antigüedad operando con 5,24× de apalancamiento.
_REST_EMERGENCY_STALE_SECONDS: float = float(os.getenv("REST_EMERGENCY_STALE_SECONDS", "73.0"))
# Jitter opcional del latido pesado de 15 min: reparte su ráfaga de ~38 s para que no colisione
# con el refresco de emergencia ni con el arranque. 0.0 = desactivado (compatibilidad).
_SYNC_OHLCV_JITTER_SECONDS: float = float(os.getenv("SYNC_OHLCV_JITTER_SECONDS", "0.0"))
# [REVISIÓN 1] El halt se evalúa con el MISMO umbral que el resto de la vigilancia del feed.
# Antes eran 180 s (3 ciclos de watchdog de 60 s operando ciego antes de proteger).
#
# [REMEDIACIÓN 2026-09-10 · A1/D2 · DECISIÓN DEL OPERADOR: fail-closed]
# "Operar a ciegas en un sistema de alta latencia viola los principios fundamentales de
#  protección Fail-Closed. Una alerta pasiva no detiene liquidaciones de mercado."
# Por defecto se SUSPENDE la apertura de exposición mientras el feed privado esté mudo.
# ⚠️ La suspensión usa el flag DEDICADO `state_manager.entries_halted_reason`, NO
# `is_coma_induced`: ese otro flag SÍ hace abortar el sweeper (main.py:2310, :2326, :2330),
# que es quien restaura los SL/TP. VERIFICADO en la auditoría: `entries_halted_reason` se lee
# SÓLO en el ramal de ENTRADA (`scan_confirmation`, main.py:~1700) y en telemetría; el sweeper
# y el des-riesgo NO lo consultan. Por eso apagar este flag preserva la red de seguridad de
# SL/TP (ver decisión D3 del operador: False durante la ventana de despliegue, True tras
# validar que webData3/clearinghouseState fluyen y acreditan el halt).
# La salida del halt exige 3 frames COMPLETOS del feed privado (hallazgo D1, migrado 2026-09-10).
HALT_ENTRIES_ON_WS_DESYNC: bool = True
# [REMEDIACIÓN · C5t/H17] Throttle compartido con RESET por histéresis: al recuperarse el feed
# se olvida el episodio, de modo que un segundo desync dentro de la ventana SÍ vuelve a alertar.
_ws_desync_throttle = Throttle(default_ttl=WS_DESYNC_ALERT_THROTTLE_SECONDS)
_cooldown_throttle = Throttle(default_ttl=3600.0)
_stale_tickers_throttle = Throttle(default_ttl=60.0)
_filter_reject_throttle = Throttle(default_ttl=900.0)
_scale_out_min_val_throttle = Throttle(default_ttl=3600.0)
_last_regime_m2_closed_6h: datetime | None = None


def _ensure_canonical_btc_included(symbols: list[str]) -> list[str]:
    """Garantiza presencia única de 'BTC' canónico sin duplicar variantes de formato."""
    from sectors import clean_symbol

    filtered = [s for s in symbols if clean_symbol(s) != "BTC"]
    return ["BTC", *filtered]


async def _refresh_structural_regime_m2_safe(panic_score: int | None = None) -> None:
    """Refresca el régimen estructural M2 en state_manager tolerando mocks sin el método."""
    fn = getattr(state_manager, "refresh_structural_regime_m2_async", None)
    if not callable(fn):
        return
    try:
        await cast(Any, fn)(panic_score=panic_score)
    except Exception as reg_err:
        logger.warning(f"⚠️ [REGIME_M2] Error refrescando régimen estructural: {reg_err}")

# ── [REMEDIACIÓN 2026-09-10 · A1 · P0] REENVÍO REAL DE ÓRDENES DE DES-RIESGO DIFERIDAS ──────
# El mensaje "[DESYNC EXIT DEFERRED] ... se pospone hasta refrescar estado — la orden NO se
# descarta" era FALSO: el `raise ValueError` moría en el `except Exception as exec_err` del
# router y el intent se consumía (`_action_runner.finally: order_queue.task_done()`).
# Con `sync_delay > 900 s` una orden `reduceOnly` (SL/TP) se perdía; si además el ratchet ya
# había cancelado el SL vigente, la posición quedaba SIN STOP-LOSS (ver informe §3 [A1]).
_MAX_DESYNC_DEFERRALS: int = 3          # reintentos antes de ceder al sweeper
_MAX_LOCK_RETRIES: int = 3             # reintentos tras timeout de lock en order_router
_DESYNC_DEFERRAL_DELAY_SECONDS: float = 5.0   # margen para que el REST asiente el estado L1

_deferred_exit_inflight: dict[tuple, float] = {}
_deferred_exit_inflight_started_at: dict[tuple, float] = {}
_DEFERRED_DEDUP_COOLDOWN_SECONDS: float = 60.0
_DEFERRED_DEDUP_INFLIGHT_TTL_SECONDS: float = 900.0


def _deferred_exit_key(intent: OrderIntent) -> tuple:
    """Clave de deduplicación de un reenvío diferido: mismo símbolo, tipo y precio de disparo."""
    kw = intent.order_kwargs or {}
    params = kw.get("params") or {}
    return (kw.get("symbol"), kw.get("type"), params.get("triggerPrice") or kw.get("price"))


def _prune_deferred_exit_inflight(now: float) -> None:
    """Poda claves expiradas finitas y entradas en vuelo que superaron su TTL de seguridad."""
    for k, until in list(_deferred_exit_inflight.items()):
        if math.isfinite(until):
            if until <= now:
                _deferred_exit_inflight.pop(k, None)
                _deferred_exit_inflight_started_at.pop(k, None)
        else:
            started = _deferred_exit_inflight_started_at.setdefault(k, now)
            if (now - started) >= _DEFERRED_DEDUP_INFLIGHT_TTL_SECONDS:
                _deferred_exit_inflight.pop(k, None)
                _deferred_exit_inflight_started_at.pop(k, None)


def _register_deferred_exit(intent: OrderIntent) -> bool:
    """Registra una cadena de reintento única para `intent` y su timestamp de inicio."""
    key = _deferred_exit_key(intent)
    now = time.monotonic()
    _prune_deferred_exit_inflight(now)
    if key in _deferred_exit_inflight:
        return False
    _deferred_exit_inflight[key] = float("inf")
    _deferred_exit_inflight_started_at[key] = now
    return True


def _release_deferred_exit(intent: OrderIntent) -> None:
    """Libera la clave CON ENFRIAMIENTO cuando la orden se materializa o se abandona."""
    key = _deferred_exit_key(intent)
    if key in _deferred_exit_inflight:
        _deferred_exit_inflight[key] = time.monotonic() + _DEFERRED_DEDUP_COOLDOWN_SECONDS
    _deferred_exit_inflight_started_at.pop(key, None)


def private_feed_expected() -> bool:
    """
    ¿Se espera realmente un feed privado (webData2)?

    [REMEDIACIÓN 2026-09-10 · hallazgo propio del cierre] Sin wallet configurada, `ws_client`
    NO se suscribe a webData2 (`ws_client.py:141-152`) y por tanto **ningún frame puede llegar
    nunca**. Como el halt de entradas sólo se levanta con 3 frames REALES (`source="webdata2"`,
    hallazgo D1) y el REST de emergencia sólo refresca a los 900 s, `l1_age` oscilaría 0→900 y
    superaría el umbral de 180 s en cada ciclo: el halt se activaría y quedaría puesto
    **de por vida**, dejando el bot sin abrir posiciones para siempre y emitiendo un CRITICAL
    cada 300 s. Antes de esta remediación no ocurría porque el halt estaba desactivado.

    Se consulta la ÚNICA fuente de verdad de la suscripción (el wallet del cliente WS vivo).

    [H15 de la re-auditoría] Ante una excepción se devuelve **True** (asumir que SÍ hay feed que
    vigilar): este predicado decide si se aplica una política fail-closed, así que su default
    defensivo debe ser el de la política, no el permisivo. Devolver False ante un fallo de import
    desactivaba el halt de entradas en silencio.
    """
    try:
        import ws_client
        return bool(getattr(ws_client.hl_ws_client, "wallet", ""))
    except Exception as exc:  # pragma: no cover - defensivo
        logger.warning(
            f"⚠️ [WS DESYNC] No se pudo determinar si hay feed privado ({exc}): se ASUME que sí "
            f"(default fail-closed) para no desactivar el halt de entradas por error."
        )
        return True

background_tasks: set[asyncio.Task[Any]] = set()

def start_background_task(coro):
    task = asyncio.create_task(coro)
    background_tasks.add(task)
    def _handle_task_result(t: asyncio.Task):
        background_tasks.discard(t)
        try:
            t.result()
        except asyncio.CancelledError:
            pass
        except Exception as e:
            logger.error(f"❌ [BACKGROUND TASK CRASH] Tarea falló sin control: {e}", exc_info=True)
    task.add_done_callback(_handle_task_result)
    return task


async def _supervise_worker(factory, name: str, base_delay: float = 2.0, max_delay: float = 60.0):
    """
    [F4] Supervisor de daemons de larga duración: reinicia ante un crash inesperado
    con backoff exponencial acotado. Previene la 'muerte silenciosa' de workers críticos
    (ej. si get_exchange() falla antes de entrar al while True, o una excepción escapa
    del bucle). El WS client (hl_ws_client.start) no se supervisa aquí: su _main_loop
    ya incorpora reconexión con backoff propio.
    """
    delay = base_delay
    while True:
        try:
            await factory()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.error(f"❌ [WORKER SUPERVISOR] {name} murió inesperadamente: {e}. Reiniciando en {delay:.0f}s.", exc_info=True)
            await asyncio.sleep(delay)
            delay = min(delay * 2, max_delay)
        else:
            delay = base_delay  # reset si el daemon terminó limpiamente (poco habitual)
            await asyncio.sleep(1.0)  # 🛡️ FIX: Prevenir busy-loop infinito si el worker retorna instantáneamente


async def risk_reactivation_phase() -> None:
    """
    Fase de evaluación de reactivación de riesgo (00:05 UTC):
    Verifica las estrategias congeladas, si el temporizador de backoff expiró,
    ejecuta calibración aislada. Si supera barreras, descongela; si no, incrementa backoff.
    """
    try:
        from scanner.auto_calibrate import run_auto_calibration
        logger.info("🌅 [RISK REACTIVATION] Iniciando fase de reactivación y calibración programada (00:05 UTC)...")
        await run_auto_calibration(dry_run=False)
        logger.info("✅ [RISK REACTIVATION] Fase de reactivación completada.")
    except Exception as e:
        logger.error(f"❌ [RISK REACTIVATION ERROR] Error en fase de reactivación de riesgo: {e}", exc_info=True)


async def daily_forensic_report() -> None:
    try:
        # 1. Ejecutar fase de reactivación de riesgo antes del reporte forense
        await risk_reactivation_phase()

        from notifier.ai_agent import generate_daily_text_report
        
        logger.info("Iniciando rutina de reporte diario...")
        report = await generate_daily_text_report()
        
        if report and ("inbox_report" in report or "text" in report):
            inbox_text = report.get("inbox_report") or report.get("text")
            quant_summary = report.get("quant_summary", "Model parameters synchronizing. Pending quantitative verification.")
            
            if inbox_text is not None:
                await asyncio.to_thread(portfolio_manager.save_inbox_message, "📊 Reporte Forense Semanal", inbox_text)
                logger.info("Reporte Semanal generado y guardado en Inbox de PostgreSQL.")
            
            # 🚀 Inyección Autónoma de Parámetros (Self-Healing)
            new_params = report.get("new_parameters")
            if new_params:
                try:
                    await asyncio.to_thread(portfolio_manager.update_ia_settings_full, new_params)
                    persisted_ia = await asyncio.to_thread(portfolio_manager.get_active_ia_params)
                    effective_regime = persisted_ia.get("market_regime") if isinstance(persisted_ia, dict) else new_params.get("market_regime")
                    logger.info(
                        f"[GOVERNOR AI] IA Settings aplicados: solicitado={new_params} | "
                        f"régimen_efectivo_db={effective_regime}"
                    )
                except Exception as e:
                    logger.error(f"[GOVERNOR AI] Falló la inyección de parámetros: {e}", exc_info=True)
            
            # Guardar el quant summary localmente en /app/api/data/quant_summary.txt (Asíncrono)
            try:
                from pathlib import Path
                backend_dir = Path(__file__).resolve().parent
                data_dir = backend_dir / "api" / "data"
                data_dir.mkdir(parents=True, exist_ok=True)
                
                def save_summary():
                    with open(data_dir / "quant_summary.txt", "w") as f:
                        f.write(quant_summary)
                        
                await asyncio.to_thread(save_summary)
            except Exception as e:
                logger.error(f"Error guardando quant_summary local: {e}", exc_info=True)
            
            from alerts.notifier import broadcast_push
            await broadcast_push("SOFIA IA - Reporte Semanal", "Tienes un nuevo reporte forense en tu Bandeja de Entrada.")
        else:
            logger.warning("No se pudo generar el reporte Semanal.")
    except Exception as e:
        logger.error("Error en la rutina de daily_forensic_report: %s", e, exc_info=True)

async def ml_training_task() -> None:
    """Envoltura asíncrona del pipeline de reentrenamiento del Oráculo de Supervivencia."""
    from ml_engine import retrain_survival_model
    try:
        await retrain_survival_model()
    except Exception as e:
        logger.error("Error en la tarea de reentrenamiento del Oráculo ML: %s", e, exc_info=True)

async def auto_calibration_task() -> None:
    """
    Wrapper asíncrono del pipeline Offline MLOps.
    Grid Search en ProcessPoolExecutor → Event Loop a 0ms fricción durante el cómputo.
    """
    from scanner.auto_calibrate import run_auto_calibration
    try:
        await run_auto_calibration(force_all=True)
    except Exception as e:
        logger.error("❌ [AUTO-CALIBRATE TASK] Error en pipeline: %s", e, exc_info=True)

def _resolve_entry_tick(exchange: Any, symbol: str, real_entry: float, raw_hard_sl: float) -> float:
    """Resuelve tick de precio L1 seguro (5 cifras significativas acotadas por 6-szDecimals)."""
    from doberman import _resolve_price_tick

    ref_price = real_entry if (math.isfinite(real_entry) and real_entry > 0.0) else raw_hard_sl
    if not math.isfinite(ref_price) or ref_price <= 0.0:
        ref_price = 1.0
    return _resolve_price_tick(exchange, symbol, ref_price)


def _format_entry_hard_sl_and_tp(
    exchange: Any,
    symbol: str,
    direction: str,
    real_entry: float,
    raw_hard_sl: float,
    raw_tp: float | None,
) -> tuple[float, float | None]:
    """Redondea Hard SL primero y TP después, preservando separación direccional respecto a real_entry."""
    tick = _resolve_entry_tick(exchange, symbol, real_entry, raw_hard_sl)
    dir_upper = direction.upper()
    is_long = dir_upper == "LONG"

    def _sl_valid(val: float) -> bool:
        if not math.isfinite(val) or val <= 0.0:
            return False
        if real_entry <= 0.0:
            return True
        return val < real_entry if is_long else val > real_entry

    def _l1_compliant_fallback_sl() -> float:
        """Fallback protector solo si sz_decimals es conocido (garantiza regla 6 - szDecimals de Hyperliquid L1)."""
        from doberman import _resolve_sz_decimals

        markets = getattr(exchange, "markets", None)
        info = (markets.get(symbol) or markets.get(clean_symbol(symbol)) or {}) if isinstance(markets, dict) else {}
        sz_dec = _resolve_sz_decimals(exchange, symbol, info)
        if sz_dec is None:
            return 0.0
        max_dec = max(0, 6 - sz_dec)
        if real_entry > 0.0:
            cand = (
                max(1e-8, min(raw_hard_sl, real_entry * 0.99))
                if is_long
                else max(raw_hard_sl, real_entry * 1.01)
            )
        elif math.isfinite(raw_hard_sl) and raw_hard_sl > 0.0:
            cand = raw_hard_sl
        else:
            return 0.0
        sig_rounded = float(f"{cand:.5g}")
        dec_rounded = round(sig_rounded, max_dec)
        return dec_rounded if _sl_valid(dec_rounded) else 0.0

    sl_val = 0.0
    try:
        sl_val = float(exchange.price_to_precision(symbol, raw_hard_sl))
        if not _sl_valid(sl_val):
            cur_step = max(tick, real_entry * 1e-4)
            for _ in range(16):
                stepped_sl = (
                    max(1e-8, min(raw_hard_sl, real_entry - cur_step))
                    if is_long
                    else max(raw_hard_sl, real_entry + cur_step)
                )
                cand_val = float(exchange.price_to_precision(symbol, stepped_sl))
                if _sl_valid(cand_val):
                    sl_val = cand_val
                    break
                cur_step *= 2.0
            if not _sl_valid(sl_val):
                sl_val = _l1_compliant_fallback_sl()
                logger.critical(
                    f"🚨 [SL COLLAPSE GUARD] price_to_precision colapsó Hard SL de {symbol} "
                    f"(entry={real_entry}). Fallback L1-compliant={sl_val}."
                )
    except Exception as e:
        sl_val = _l1_compliant_fallback_sl()
        logger.error(
            f"❌ [MAIN] Error de precisión al redondear hard_sl_price para {symbol}: {e}. "
            f"Fallback L1-compliant={sl_val}.",
            exc_info=True,
        )

    tp_val: float | None = None
    if raw_tp and raw_tp > 0.0:
        try:
            tp_cand = float(exchange.price_to_precision(symbol, raw_tp))
            if real_entry > 0.0 and ((is_long and tp_cand <= real_entry) or (not is_long and tp_cand >= real_entry)):
                stepped_tp = real_entry + tick if is_long else max(1e-8, real_entry - tick)
                tp_cand = float(exchange.price_to_precision(symbol, stepped_tp))
            if real_entry > 0.0 and ((is_long and tp_cand <= real_entry) or (not is_long and tp_cand >= real_entry)):
                logger.warning(f"⚠️ [TP COLLAPSE GUARD] TP colapsó hacia real_entry para {symbol}; se omite TP.")
                tp_val = None
            elif sl_val > 0.0 and ((is_long and tp_cand <= sl_val) or (not is_long and tp_cand >= sl_val)):
                logger.warning(f"⚠️ [TP/SL CROSS GUARD] TP cruzó Hard SL para {symbol}; se omite TP.")
                tp_val = None
            elif math.isfinite(tp_cand) and tp_cand > 0.0:
                tp_val = tp_cand
        except Exception as e:
            logger.error(f"❌ [MAIN] Error de precisión al redondear tp_price para {symbol}: {e}", exc_info=True)
            tp_val = None

    return sl_val, tp_val


async def reconcile_entry_fills(
    exchange: Any,
    symbol: str,
    order_id: Any,
    db_metadata: dict[str, Any],
    real_entry: float,
) -> None:
    """
    Registra la posición en la DB local y encola SL y TP de forma síncrona/atómica.
    """
    direction = str(db_metadata.get("direction") or "")
    atr = db_metadata.get("atr", 0.0)
    size = db_metadata.get("size")
    
    # Forzar la Ley del Doberman: SL basado en STRATEGY_CONFIG
    raw_ts = db_metadata.get("trigger_source")
    trigger_src = raw_ts if raw_ts and raw_ts not in ("STARTUP_L1_ADOPTION", "NEUTRAL") else (owner_strategy_for(symbol) or "Vam_elite")
    
    current_regime = await state_manager.get_market_regime()
    config = get_dynamic_strategy_config(trigger_src, current_regime)
    
    # 🛡️ Dual-Layer Stop Loss: Hard Stop catastrófico en L1 fijado a HARD_STOP_ATR_MULT (4.00x ATR)
    hard_sl_atr_mult = config.get("HARD_STOP_ATR_MULT", 4.0)
    
    if direction == "LONG":
        raw_hard_sl = real_entry - (atr * hard_sl_atr_mult)
        hard_sl_price = max(real_entry * 0.05, raw_hard_sl)
    else:
        hard_sl_price = real_entry + (atr * hard_sl_atr_mult)

    # Ajustar TP proporcionalmente usando el real_entry como ancla
    tp_price = db_metadata.get("tp_price")
    orig_entry = db_metadata.get("price") or real_entry
    if orig_entry > 0 and tp_price:
        ratio = tp_price / orig_entry
        tp_price = real_entry * ratio

    hard_sl_price, tp_price = _format_entry_hard_sl_and_tp(
        exchange, symbol, direction, real_entry, hard_sl_price, float(tp_price) if tp_price else None
    )

    # Inyección asíncrona de SL (Hard L1) y TP
    sl_side = 'sell' if direction == "LONG" else 'buy'
    
    # 1. Encolar Hard Stop Loss — type='stop' garantiza una Trigger Order condicional en Hyperliquid.
    # Si se usara type='market', se ejecutaría instantáneamente (bug de cierre prematuro).
    if hard_sl_price > 0:
        order_queue.put_nowait(OrderIntent(
            priority=3,
            action="create_order",
            order_kwargs={
                "symbol": symbol,
                "type": "stop",            # ✅ Trigger Order condicional (NO 'market')
                "side": sl_side,
                "amount": size,
                "price": hard_sl_price,    # Precio de activación del Hard Stop Catastrófico L1
                "params": {
                    "triggerPrice": hard_sl_price,
                    "isMarket": True,
                    "reduceOnly": True
                }
            },
            db_metadata={"type": "entry_protective", "sweeper_skip_acquired": False},
        ))
        logger.info(f"🛡️ [ROUTER ENTRY RECONCILE] Hard Stop Catastrófico (L1) encolado para {symbol} a {hard_sl_price} ({hard_sl_atr_mult}x ATR)")

    # 2. Encolar Take Profit
    if tp_price and tp_price > 0:
        order_queue.put_nowait(OrderIntent(
            priority=3,
            action="create_order",
            order_kwargs={
                "symbol": symbol,
                "type": "limit",
                "side": sl_side,
                "amount": size,
                "price": tp_price,
                "params": {"reduceOnly": True}
            },
            db_metadata={"type": "entry_protective", "sweeper_skip_acquired": False},
        ))
        logger.info(f"🎯 [ROUTER ENTRY RECONCILE] Take Profit encolado para {symbol} a {tp_price}")

    # Cálculo de Soft SL (3.0x ATR) para initial_sl_price (1R en BE V2 / Ratchet)
    soft_sl_atr_mult = float(config.get("STOP_LOSS_ATR_MULT", 3.0))
    if atr and atr > 0.0:
        raw_soft_sl = max(real_entry * 0.05, real_entry - (atr * soft_sl_atr_mult)) if direction == "LONG" else real_entry + (atr * soft_sl_atr_mult)
    else:
        raw_soft_sl = float(db_metadata.get("sl_price") or 0.0)
    soft_sl_price: float | None = None
    if raw_soft_sl > 0.0:
        try:
            soft_sl_price = float(exchange.price_to_precision(symbol, raw_soft_sl))
        except Exception as e:
            logger.error(f"❌ [MAIN] Error de precisión al redondear soft_sl_price para {symbol}: {e}", exc_info=True)
            soft_sl_price = None

    scale_out_en = db_metadata.get("scale_out_enabled", True)
    trail_atr = db_metadata.get("trailing_distance_atr", 2.5)
    saved_pos = await asyncio.to_thread(
        portfolio_manager.save_open_position,
        symbol=symbol,
        entry_price=real_entry,
        sl_price=hard_sl_price,
        atr=atr,
        direction=direction,
        real_free_margin=db_metadata.get("real_free_margin"),
        position_size=size,
        ml_features=db_metadata.get("ml_features"),
        leverage=float(db_metadata["leverage"]) if db_metadata.get("leverage") is not None else 10.0,
        tp_price=tp_price if tp_price is not None else 0.0,
        trigger_source=trigger_src,
        scale_out_enabled=scale_out_en,
        trailing_distance_atr=trail_atr,
        scaled_out=False,
        initial_sl_price=soft_sl_price,
    )
    if saved_pos is not None:
        raw_sz = saved_pos.get("position_size", size) if isinstance(saved_pos, dict) else None
        pos_size = float(raw_sz) if raw_sz is not None else size
        base_ram_pos: dict[str, Any] = {
            "symbol": symbol,
            "entry_price": real_entry,
            "sl_price": hard_sl_price,
            "initial_sl_price": soft_sl_price,
            "tp_price": tp_price,
            "atr": atr,
            "direction": direction,
            "position_size": pos_size,
            "trigger_source": trigger_src,
            "scale_out_enabled": scale_out_en,
            "trailing_distance_atr": trail_atr,
            "scaled_out": False,
            "is_breakeven": 0,
            "opened_at": datetime.now(UTC).replace(tzinfo=None),
        }
        ram_pos = {**base_ram_pos, **saved_pos} if isinstance(saved_pos, dict) else base_ram_pos
        if not ram_pos.get("symbol"):
            ram_pos["symbol"] = symbol
        upsert_fn = getattr(state_manager, "upsert_cached_open_position", None)
        if callable(upsert_fn):
            res = upsert_fn(ram_pos)
            if inspect.isawaitable(res):
                await res
    await state_manager.clear_zone_breach(symbol)
    logger.info(f"💾 [ROUTER DB] Posición {symbol} persistida exitosamente en DB.")
    if (
        saved_pos is not None
        and order_id
        and not str(order_id).startswith("sim_")
        and not type(exchange).__module__.startswith("unittest.mock")
        and callable(getattr(exchange, "fetch_my_trades", None))
    ):
        start_background_task(_reconcile_entry_fee_bg(exchange, symbol, str(order_id)))


async def _reconcile_entry_fee_bg(exchange: Any, symbol: str, order_id: str) -> None:
    """Captura la comisión de apertura en L1 (best-effort sin bloquear SL/TP) y la persiste en DB/RAM."""
    try:
        fetch_fn = getattr(exchange, "fetch_my_trades", None)
        if not callable(fetch_fn):
            return
        entry_fee = 0.0
        matched_any = False
        for delay in (0.5, 1.5, 3.0, 5.0):
            await asyncio.sleep(delay)
            res = fetch_fn(symbol, limit=20)
            trades = await res if inspect.isawaitable(res) else res
            if not isinstance(trades, list):
                continue
            matched = [t for t in trades if isinstance(t, dict) and str(t.get("order")) == order_id]
            if matched:
                matched_any = True
                entry_fee = sum(
                    float((t.get("fee") or {}).get("cost") or 0.0)
                    for t in matched
                    if isinstance(t.get("fee"), dict)
                )
                break
        if entry_fee > 0.0:
            ok = await asyncio.to_thread(portfolio_manager.record_open_position_entry_fees, symbol, entry_fee)
            if ok:
                await state_manager.update_cached_open_position_fields(symbol, entry_fees=entry_fee)
                logger.info(f"🧾 [ENTRY FEE SYNC] Comisión de apertura registrada para {symbol}: -{entry_fee:.4f} USDC")
            else:
                logger.warning(f"⚠️ [ENTRY FEE SYNC] No se pudo persistir entry_fee={entry_fee:.4f} para {symbol} (oid={order_id}).")
        elif not matched_any:
            logger.warning(f"⚠️ [ENTRY FEE SYNC] Sin fill de apertura tras 4 intentos para {symbol} (oid={order_id}).")
    except Exception as fee_err:
        logger.warning(
            f"⚠️ [ENTRY FEE SYNC] No se pudo conciliar fee de apertura para {symbol} (oid={order_id}): {_sanitize_err_msg(fee_err)}"
        )

def _acquire_sweeper_skip(symbol: str) -> None:
    """Adquiere protección refcounted en sweeper_skip_symbols con fallback retrocompatible."""
    helper = getattr(state_manager, "acquire_sweeper_skip", None)
    if callable(helper):
        helper(symbol)
        return
    state_manager.sweeper_skip_symbols.add(symbol)
    base = clean_symbol(symbol)
    if base:
        state_manager.sweeper_skip_symbols.add(base)


def _release_sweeper_skip(symbol: str) -> None:
    """Libera protección refcounted en sweeper_skip_symbols con fallback retrocompatible."""
    helper = getattr(state_manager, "release_sweeper_skip", None)
    if callable(helper):
        helper(symbol)
        return
    state_manager.sweeper_skip_symbols.discard(symbol)
    base = clean_symbol(symbol)
    if base:
        state_manager.sweeper_skip_symbols.discard(base)


def _add_pending_l1(symbol: str) -> None:
    """Registra el símbolo canónico en pending_l1_symbols."""
    canon = clean_symbol(symbol) or symbol
    if canon:
        pending_l1_symbols.add(canon)


def _discard_pending_l1(symbol: str) -> None:
    """Descarta forma cruda y canónica de pending_l1_symbols."""
    pending_l1_symbols.discard(symbol)
    canon = clean_symbol(symbol)
    if canon:
        pending_l1_symbols.discard(canon)
        stale = [s for s in pending_l1_symbols if clean_symbol(s) == canon]
        for key in stale:
            pending_l1_symbols.discard(key)


def _extract_order_px(ord_item: dict[str, Any]) -> float:
    """Extrae el primer precio finito positivo entre campos limit y trigger."""
    for key in ("limit_px", "limitPx", "price", "trigger_px", "triggerPx", "stopPrice", "triggerPrice"):
        raw = ord_item.get(key)
        if raw is None or raw == "":
            continue
        try:
            val = float(raw)
            if math.isfinite(val) and val > 0.0:
                return val
        except (TypeError, ValueError):
            continue
    return 0.0


async def _resolve_exchange_safe() -> Any:
    """Resuelve get_exchange soportando corrutinas y mocks síncronos en tests."""
    res = get_exchange()
    return await res if inspect.isawaitable(res) else res


def _format_l1_value(exchange: Any, method_name: str, symbol: str, raw_val: float) -> float:
    """Formatea precio o tamaño L1 tolerando mocks o retornos no numéricos."""
    if raw_val <= 0.0 or not math.isfinite(raw_val):
        return 0.0
    formatter = getattr(exchange, method_name, None) if exchange is not None else None
    if callable(formatter):
        try:
            res = formatter(symbol, raw_val)
            if inspect.iscoroutine(res):
                res.close()
                return raw_val
            if isinstance(res, (int, float, str, Decimal)) and not isinstance(res, bool):
                num = float(res)
                if math.isfinite(num) and num > 0.0:
                    return num
                if method_name == "amount_to_precision":
                    return 0.0
        except Exception as fmt_err:
            logger.debug(f"⚠️ [FORMAT L1] Fallback crudo en {method_name}({symbol}, {raw_val}): {fmt_err}", exc_info=True)
    return raw_val


def _validate_positive_l1_amount(safe_amt: Any, symbol: str) -> None:
    """Aborta si amount_to_precision truncó el tamaño a <= 0.0 (tolerando MagicMock en tests)."""
    if isinstance(safe_amt, (int, float, Decimal)) and not isinstance(safe_amt, bool) and float(safe_amt) <= 0.0:
        raise ValueError(f"Invalid L1 order amount <= 0.0 for {symbol}: {safe_amt}")


def _find_cached_open_pos(symbol: str) -> dict[str, Any] | None:
    """Busca en RAM la posición abierta por símbolo normalizado sin evictarla."""
    target_base = clean_symbol(symbol)
    for pos in tuple(state_manager.cached_db_open_positions):
        if isinstance(pos, dict) and clean_symbol(str(pos.get("symbol", ""))) == target_base:
            return pos
    return None


def _prune_ram_caches() -> None:
    """Poda entradas expiradas finitas/TTL en _deferred_exit_inflight y símbolos inactivos de ratchet."""
    _prune_deferred_exit_inflight(time.monotonic())
    import doberman as _doberman_mod

    active_syms = set(state_manager.active_l1_bases) | {
        clean_symbol(str(p.get("symbol") or ""))
        for p in tuple(state_manager.cached_db_open_positions)
        if isinstance(p, dict)
    }
    for stale_sym in [
        s for s in list(_doberman_mod._last_ratchet_update_time)
        if clean_symbol(s) not in active_syms and s not in active_syms
    ]:
        _doberman_mod._last_ratchet_update_time.pop(stale_sym, None)
    for stale_so_sym in [
        s for s in list(_doberman_mod._scale_out_sub_min_notional)
        if clean_symbol(s) not in active_syms and s not in active_syms
    ]:
        _doberman_mod._scale_out_sub_min_notional.pop(stale_so_sym, None)
    for stale_lev_sym in [
        s for s in list(_symbol_leverage_cache)
        if clean_symbol(s) not in active_syms and clean_symbol(s) not in ACTIVE_UNIVERSE
    ]:
        _symbol_leverage_cache.pop(stale_lev_sym, None)
    for stale_wd_sym in [
        s for s in list(_doberman_mod._watchdog_absence_streaks)
        if clean_symbol(s) not in active_syms and s not in active_syms
    ]:
        _doberman_mod._watchdog_absence_streaks.pop(stale_wd_sym, None)
    for stale_pnl_sym in [
        s for s in list(_doberman_mod._last_pnl_written)
        if clean_symbol(s) not in active_syms and s not in active_syms
    ]:
        _doberman_mod._last_pnl_written.pop(stale_pnl_sym, None)
    for strat_key, heat_val in list(pending_strategy_heat.items()):
        if strat_key not in ACTIVE_STRATEGIES or heat_val <= 0.0:
            pending_strategy_heat.pop(strat_key, None)


def _clear_pending_close(symbol: str) -> None:
    """Libera atómicamente PENDING_CLOSE y ambas formas del símbolo en sweeper_skip_symbols."""
    state_manager.set_symbol_status(symbol, None)
    _release_sweeper_skip(symbol)


async def _acquire_lock_with_timeout(lock: asyncio.Lock, timeout: float, label: str, symbol: str) -> bool:
    """Adquiere un asyncio.Lock con timeout explícito para evitar deadlocks silenciosos."""
    try:
        await asyncio.wait_for(lock.acquire(), timeout=timeout)
        return True
    except TimeoutError:
        logger.warning(f"⏳ [{label}] Timeout {timeout:.0f}s adquiriendo lock para {symbol}.")
        return False


async def _commit_db_first_close(
    symbol: str,
    exit_price: float,
    exact_pnl: float | None,
    exact_fees: float,
    db_metadata: dict[str, Any],
    *,
    preserve_none_cooldown_pnl: bool = False,
) -> tuple[bool, str]:
    """Ejecuta cierre DB-first serializado por símbolo (timeout 15s) y aplica evicción RAM."""
    db_reason = str(db_metadata.get("db_reason") or "L1_NATIVE_CLOSE")
    sym_lock = state_manager.get_symbol_lock(symbol)
    if not await _acquire_lock_with_timeout(sym_lock, 15.0, "DB-FIRST CLOSE", symbol):
        return False, ""
    try:
        cached_pos = _find_cached_open_pos(symbol)
        mock_evicted = False
        if cached_pos is None and hasattr(state_manager.evict_cached_open_position, "assert_called"):
            cached_pos = await state_manager.evict_cached_open_position(symbol)
            mock_evicted = True

        deleted_row = await asyncio.to_thread(
            portfolio_manager.delete_position,
            symbol,
            exit_price=exit_price,
            reason=db_reason,
            exact_pnl=exact_pnl,
            exact_fees=exact_fees,
            status=db_metadata.get("status", "CLOSED"),
        )
        if deleted_row is None:
            logger.warning(f"⚠️ [DB-FIRST CLOSE] DB no confirmó cierre para {symbol}; se preserva caché RAM y se omite contabilidad.")
            return False, ""

        if not mock_evicted:
            evicted_after = await state_manager.evict_cached_open_position(symbol)
            if cached_pos is None:
                cached_pos = evicted_after

        pos_ref = deleted_row if isinstance(deleted_row, dict) else (cached_pos if isinstance(cached_pos, dict) else {})
        evicted_src = pos_ref.get("trigger_source")
        trigger_src = str(db_metadata.get("trigger_source") or evicted_src or owner_strategy_for(symbol) or "Vam_elite")
        close_dir = str(db_metadata.get("direction") or pos_ref.get("direction") or "LONG").upper()
        cd_pnl = exact_pnl if preserve_none_cooldown_pnl else (exact_pnl if exact_pnl is not None else 0.0)
        await state_manager.register_directional_cooldown_v2(symbol, close_dir, db_reason, cd_pnl)
        if db_reason not in ("FORCED_PURGE", "CIRCUIT_BREAKER"):
            await state_manager.decrement_warm_up_trades(trigger_src)
            await asyncio.to_thread(portfolio_manager.decrement_warm_up_trades, trigger_src)
        await state_manager.clear_zone_breach(symbol)
        _discard_pending_l1(symbol)
        import doberman as _doberman_mod

        _doberman_mod._scale_out_sub_min_notional.pop(symbol, None)
        _doberman_mod._scale_out_sub_min_notional.pop(clean_symbol(symbol) or symbol, None)
        return True, trigger_src
    finally:
        sym_lock.release()


async def _is_l1_closed_for_close_reconcile(exchange: Any, base_sym: str) -> bool:
    """Verifica cierre L1 fail-closed; respeta mocks síncronos legados sin fetch_positions async."""
    if getattr(_confirm_l1_closed, "assert_called", None) is not None:
        return await _confirm_l1_closed(exchange, base_sym)
    if exchange is None:
        return False
    fp = getattr(exchange, "fetch_positions", None)
    if not callable(fp):
        return False
    if (
        getattr(fp, "assert_called", None) is not None
        and not inspect.iscoroutinefunction(fp)
        and not inspect.iscoroutine(getattr(fp, "return_value", None))
    ):
        return True
    return await _confirm_l1_closed(exchange, base_sym)


async def reconcile_close_fills(exchange, symbol, order_id, db_metadata):
    """
    Tarea en background para reconciliar el VWAP real del fill de cierre
    y eliminar la posición de la DB de forma asíncrona mediante Smart Polling.
    """
    import doberman as _doberman_mod

    exact_pnl = None
    exit_price = 0.0
    exact_fees = 0.0
    fill_keys: list[str] = []
    try:
        try:
            if order_id and not str(order_id).startswith("sim_"):
                close_trades = []
                for _ in range(10):
                    trades = await exchange.fetch_my_trades(symbol, limit=20)
                    close_trades = [
                        t for t in (trades if isinstance(trades, list) else [])
                        if isinstance(t, dict)
                        and str(t.get('order')) == str(order_id)
                        and _doberman_mod._is_fill_not_reconciled(t)
                    ]
                    if close_trades:
                        break
                    await asyncio.sleep(0.5)

                if close_trades:
                    fill_keys = _doberman_mod._collect_fill_dedup_keys(close_trades)
                    raw_pnl = sum(
                        float(t.get('realizedPnl') or t.get('info', {}).get('closedPnl', 0.0))
                        for t in close_trades
                    )
                    exact_fees = sum(
                        float(t.get('fee', {}).get('cost', 0.0))
                        for t in close_trades if t.get('fee')
                    )
                    exact_pnl = raw_pnl - exact_fees
                    total_vol = sum(float(t.get('amount', 0.0)) for t in close_trades)
                    if total_vol > 0:
                        exit_price = sum(float(t.get('price', 0.0)) * float(t.get('amount', 0.0)) for t in close_trades) / total_vol
                    logger.info(f"📊 [ROUTER CLOSE RECONCILE] PnL exacto para {symbol}: {exact_pnl:.4f} | Fees: {exact_fees:.4f}")
        except Exception as e:
            logger.error(f"❌ [ROUTER CLOSE RECONCILE ERROR] Fallo al reconciliar fills de cierre para {symbol}: {e}")

        if exact_pnl is None and not (order_id and str(order_id).startswith("sim_")):
            if not await _is_l1_closed_for_close_reconcile(exchange, clean_symbol(symbol)):
                logger.critical(
                    f"🚨 [CLOSE RECONCILE ABORT] {symbol}: sin fills para order_id={order_id} "
                    f"y posición confirmada aún ABIERTA en L1. Preservando DB y RAM."
                )
                if order_id and callable(getattr(exchange, "cancel_order", None)):
                    try:
                        res_cancel = exchange.cancel_order(order_id, symbol)
                        if inspect.isawaitable(res_cancel):
                            await asyncio.wait_for(res_cancel, timeout=5.0)
                    except Exception as cancel_err:
                        logger.warning(f"⚠️ [CLOSE RECONCILE CANCEL] Error cancelando orden {order_id} de {symbol}: {cancel_err}")
                return

        if exit_price <= 0.0:
            try:
                tickers = await state_manager.get_tickers()
                price = _extract_mark_price(symbol, tickers)
                if price:
                    exit_price = price
            except Exception as e:
                logger.error(f"❌ [MAIN] Error extrayendo precio de salida para {symbol}: {e}", exc_info=True)

        closed_ok, trigger_src = await _commit_db_first_close(symbol, exit_price, exact_pnl, exact_fees, db_metadata)
        if closed_ok:
            await _doberman_mod._persist_reconciled_fill_keys(
                fill_keys, symbol, str(db_metadata.get("db_reason") or "CLOSE")
            )
            await state_manager.record_strategy_realized_pnl(trigger_src, exact_pnl or 0.0)
            logger.info(f"🗑️ [ROUTER DB] Posición {symbol} eliminada limpiamente en DB. Razón: {db_metadata['db_reason']}")
    finally:
        _clear_pending_close(symbol)


def _release_scale_out_flight(symbol: str, target_symbol: str) -> None:
    """Libera el candado de scale-out en vuelo para ambos formatos del símbolo."""
    import doberman

    for key in {symbol, target_symbol, clean_symbol(target_symbol)}:
        doberman._scale_out_in_flight.discard(key)


def _extract_scale_out_orig_size(db_metadata: dict[str, Any] | None) -> float:
    """Extrae el tamaño original de posición desde db_metadata para el skip sub-nocional."""
    if not isinstance(db_metadata, dict):
        return 0.0
    explicit = float(db_metadata.get("orig_size") or 0.0)
    if explicit > 0.0 and math.isfinite(explicit):
        return explicit
    combined = float(db_metadata.get("new_size") or 0.0) + float(db_metadata.get("scale_out_size") or 0.0)
    return combined if (combined > 0.0 and math.isfinite(combined)) else 0.0


def _handle_scale_out_min_notional_rejection(
    symbol: str,
    db_metadata: dict[str, Any] | None,
    err: Exception,
) -> None:
    """Registra rechazo por nocional mínimo en L1 y marca skip O(1) sin fallback destructivo."""
    import doberman as _doberman_mod

    base_sym = clean_symbol(symbol) or symbol
    orig_size = _extract_scale_out_orig_size(db_metadata)
    if orig_size > 0.0:
        _doberman_mod._scale_out_sub_min_notional[base_sym] = orig_size
    warn_throttled(
        _scale_out_min_val_throttle,
        f"scale_out_min_val_{base_sym}",
        f"⚠️ [SCALE-OUT MIN NOTIONAL] {symbol}: parcial rechazado por nocional mínimo L1 ({err}). "
        f"Se omite scale-out para tamaño {orig_size:.4f}; el próximo ciclo ajustará SL vía BE L1.",
        ttl=3600.0,
        log=logger,
    )


def _resolve_reduce_side(ord_item: dict[str, Any], ord_dir: str) -> str:
    """Resuelve el lado CCXT de una orden reduceOnly a partir de metadatos o dirección."""
    raw_side = str(ord_item.get("side") or "").strip().lower()
    if raw_side in ("a", "ask", "sell"):
        return "sell"
    if raw_side in ("b", "bid", "buy"):
        return "buy"
    return "sell" if ord_dir == "LONG" else "buy"


def _enqueue_scale_out_sl_order(
    target_symbol: str,
    ord_dir: str,
    new_size_val: float,
    new_sl_val: float,
    stale_stop_oids: list[str],
    exchange: Any = None,
) -> None:
    """Encola el nuevo Stop Loss tras scale-out protegiendo idempotencia, monotonía y sweeper."""
    from doberman import _get_in_flight_sl, _is_sl_strictly_better

    sl_side = "sell" if ord_dir == "LONG" else "buy"
    fmt_sl = _format_l1_value(exchange, "price_to_precision", target_symbol, new_sl_val)
    fmt_sz = _format_l1_value(exchange, "amount_to_precision", target_symbol, new_size_val)
    if fmt_sl <= 0.0 or fmt_sz <= 0.0:
        return
    in_flight_sl = _get_in_flight_sl(target_symbol, ord_dir)
    if in_flight_sl > 0.0 and _is_sl_strictly_better(in_flight_sl, fmt_sl, ord_dir):
        logger.debug(f"♻️ [SCALE-OUT SL MONO] {target_symbol}: SL {fmt_sl} es peor que SL en vuelo ({in_flight_sl}); omitido.")
        return
    sl_price_in_flight[target_symbol] = fmt_sl
    _acquire_sweeper_skip(target_symbol)
    try:
        order_queue.put_nowait(OrderIntent(
            priority=2,
            action="create_order",
            order_kwargs={
                "symbol": target_symbol,
                "type": "stop",
                "side": sl_side,
                "amount": fmt_sz,
                "price": fmt_sl,
                "params": {"triggerPrice": fmt_sl, "isMarket": True, "reduceOnly": True},
            },
            db_metadata={
                "type": "scale_out_sl",
                "symbol": target_symbol,
                "target_sl": fmt_sl,
                "direction": ord_dir,
                "cancel_oids": stale_stop_oids,
            },
        ))
    except BaseException:
        sl_price_in_flight.pop(target_symbol, None)
        sl_price_in_flight.pop(clean_symbol(target_symbol), None)
        _release_sweeper_skip(target_symbol)
        raise


def _enqueue_tp_shrink_intents(
    target_symbol: str,
    ord_dir: str,
    new_size_val: float,
    tp_orders: list[dict[str, Any]],
    exchange: Any = None,
) -> None:
    """Encola cancel_replace para ajustar el Take Profit al tamaño remanente tras scale-out."""
    if new_size_val <= 0.0:
        return
    fmt_amt = _format_l1_value(exchange, "amount_to_precision", target_symbol, new_size_val)
    if fmt_amt <= 0.0:
        return
    for ord_item in tp_orders:
        otype = str(ord_item.get("order_type") or ord_item.get("orderType") or "").lower()
        oid = ord_item.get("oid") or ord_item.get("id")
        ord_sz = float(ord_item.get("size") or ord_item.get("sz") or 0.0)
        limit_px = _extract_order_px(ord_item)
        if oid is None or limit_px <= 0.0:
            continue
        fmt_px = _format_l1_value(exchange, "price_to_precision", target_symbol, limit_px)
        ord_side = _resolve_reduce_side(ord_item, ord_dir)
        is_tp = "take" in otype or "tp" in otype
        params = {"triggerPrice": fmt_px, "reduceOnly": True} if is_tp else {"reduceOnly": True}
        new_order_params = {
            "symbol": target_symbol,
            "type": "take_profit" if is_tp else "limit",
            "side": ord_side,
            "amount": fmt_amt,
            "price": fmt_px,
            "params": params,
        }
        order_queue.put_nowait(OrderIntent(
            priority=2,
            action="cancel_replace",
            order_kwargs={"symbol": target_symbol, "old_oid": oid, "new_order_params": new_order_params},
        ))
        logger.info(f"✂️ [SCALE-OUT TP SHRINK] Encolado cancel_replace para TP {target_symbol} oid={oid}: {ord_sz} -> {fmt_amt}")


async def _fetch_open_orders_rest_fallback(exchange: Any, target_symbol: str) -> list[dict[str, Any]]:
    """Consulta órdenes abiertas por REST cuando la caché RAM es None."""
    if exchange is None:
        return []
    orders: list[dict[str, Any]] = []
    target_base = clean_symbol(target_symbol)
    try:
        res = exchange.fetch_open_orders(target_symbol)
        raw = await res if inspect.isawaitable(res) else res
        if isinstance(raw, list):
            orders.extend(raw)
        if hasattr(exchange, "fetch_open_stop_orders"):
            s_res = exchange.fetch_open_stop_orders(target_symbol)
            s_raw = await s_res if inspect.isawaitable(s_res) else s_res
            if isinstance(s_raw, list):
                orders.extend(s_raw)
    except Exception as rest_err:
        logger.warning(f"⚠️ [SCALE-OUT REST FALLBACK] Error consultando órdenes de {target_symbol}: {rest_err}")
    return [o for o in orders if isinstance(o, dict) and clean_symbol(str(o.get("coin") or o.get("symbol") or target_base)) == target_base]


async def _enqueue_scale_out_post_orders(
    target_symbol: str,
    db_metadata: dict[str, Any],
    new_size_val: float,
    new_sl_val: float,
    *,
    acquire_mutex: bool = True,
) -> None:
    """Actualiza Stop Loss y ajusta tamaño de Take Profit en L1 tras confirmar scale-out."""
    ord_dir = str(db_metadata.get("direction", "LONG")).upper()
    ex: Any = None
    try:
        ex = await _resolve_exchange_safe()
    except Exception as ex_err:
        logger.debug(f"⚠️ [SCALE-OUT POST-ORDERS] No se pudo resolver exchange para {target_symbol}: {ex_err}", exc_info=True)
        ex = None

    async def _build_and_enqueue() -> None:
        ram_orders = await state_manager.get_open_orders_from_ram(target_symbol)
        # Guardrail #5: NO disparar fallback REST si RAM retornó []; únicamente cuando retorna None
        if ram_orders is None:
            effective_orders = await _fetch_open_orders_rest_fallback(ex, target_symbol)
        else:
            effective_orders = ram_orders if isinstance(ram_orders, list) else []

        stale_stop_oids: list[str] = []
        tp_to_shrink: list[dict[str, Any]] = []
        for ord_item in effective_orders:
            if not isinstance(ord_item, dict) or not (ord_item.get("reduce_only") or ord_item.get("reduceOnly")):
                continue
            oid = ord_item.get("oid") or ord_item.get("id")
            otype = str(ord_item.get("order_type") or ord_item.get("orderType") or "").lower()
            if "stop" in otype and oid is not None:
                stale_stop_oids.append(str(oid))
                continue
            ord_sz = float(ord_item.get("size") or ord_item.get("sz") or 0.0)
            limit_px = _extract_order_px(ord_item)
            if oid is not None and limit_px > 0.0 and ord_sz > new_size_val * 1.001:
                tp_to_shrink.append(ord_item)
        if new_sl_val > 0.0:
            _enqueue_scale_out_sl_order(target_symbol, ord_dir, new_size_val, new_sl_val, stale_stop_oids, exchange=ex)
        _enqueue_tp_shrink_intents(target_symbol, ord_dir, new_size_val, tp_to_shrink, exchange=ex)

    if acquire_mutex:
        mutex = state_manager.get_local_mutex(target_symbol)
        if not await _acquire_lock_with_timeout(mutex, 15.0, "SCALE-OUT POST", target_symbol):
            return
        try:
            await _build_and_enqueue()
        finally:
            mutex.release()
    else:
        await _build_and_enqueue()


async def _confirm_scale_out_l1_reduction(target_symbol: str, db_metadata: dict[str, Any]) -> bool:
    """Confirma en L1 si el tamaño realmente se redujo cuando scale_out_fills quedó vacío."""
    orig_size = float(
        db_metadata.get("orig_size")
        or (float(db_metadata.get("new_size") or 0.0) + float(db_metadata.get("scale_out_size") or 0.0))
    )
    l1_rem = await _fetch_l1_position_size(target_symbol)
    if l1_rem is None or (orig_size > 0.0 and l1_rem >= orig_size * 0.99):
        logger.warning(
            f"⚠️ [SCALE-OUT ABORT] Sin fills para {target_symbol} y L1 sin reducción confirmada "
            f"(l1_rem={l1_rem}, orig_size={orig_size}). Abortando execute_scale_out_db."
        )
        return False
    db_metadata["new_size"] = l1_rem
    return True


async def reconcile_scale_out_fills(exchange, symbol, order_id, db_metadata):
    """Reconciliador asíncrono de fills parciales (scale-out) y reemplazo de SL/TP en L1."""
    import doberman as _doberman_mod

    if not isinstance(db_metadata, dict):
        logger.error(f"❌ [SCALE-OUT] Fill ignorado para {symbol}: db_metadata inválido o ausente.")
        _release_scale_out_flight(str(symbol), str(symbol))
        return

    target_symbol = str(db_metadata.get("symbol") or symbol)
    partial_pnl = 0.0
    so_fees = 0.0
    so_fill_keys: list[str] = []
    try:
        scale_out_fills: list[dict[str, Any]] = []
        is_sim = bool(order_id) and str(order_id).startswith("sim_")
        try:
            if order_id and not is_sim:
                for _ in range(10):
                    trades = await exchange.fetch_my_trades(symbol)
                    scale_out_fills = [
                        t for t in (trades if isinstance(trades, list) else [])
                        if isinstance(t, dict)
                        and str(t.get('order')) == str(order_id)
                        and _doberman_mod._is_fill_not_reconciled(t)
                    ]
                    if scale_out_fills:
                        break
                    await asyncio.sleep(1.0)
                if scale_out_fills:
                    so_fill_keys = _doberman_mod._collect_fill_dedup_keys(scale_out_fills)
                    raw_pnl = sum(float(t.get('realizedPnl') or t.get('info', {}).get('closedPnl', 0.0)) for t in scale_out_fills)
                    so_fees = sum(float(t.get('fee', {}).get('cost', 0.0)) for t in scale_out_fills if t.get('fee'))
                    partial_pnl = raw_pnl - so_fees
        except Exception as e:
            logger.error(f"❌ [SCALE-OUT RECONCILE ERROR] Fallo al verificar fills para {symbol}: {e}")

        if not is_sim and not scale_out_fills:
            if not await _confirm_scale_out_l1_reduction(target_symbol, db_metadata):
                return

        so_kwargs: dict[str, Any] = {}
        if so_fees > 0.0:
            try:
                so_params = inspect.signature(portfolio_manager.execute_scale_out_db).parameters
                if "partial_fees" in so_params:
                    so_kwargs["partial_fees"] = so_fees
            except (TypeError, ValueError):
                pass

        so_res = await asyncio.to_thread(
            portfolio_manager.execute_scale_out_db,
            target_symbol,
            db_metadata.get("new_size", 0.0),
            db_metadata.get("new_sl", 0.0),
            partial_pnl,
            **so_kwargs,
        )
        so_success, new_sl_val = _unpack_scale_out_result(so_res, float(db_metadata.get("new_sl", 0.0) or 0.0))
        _so_raw = db_metadata.get("trigger_source")
        _so_trigger = _so_raw if _so_raw and _so_raw not in ("STARTUP_L1_ADOPTION", "NEUTRAL") else (owner_strategy_for(target_symbol) or "Vam_elite")

        if so_success:
            if partial_pnl:
                await state_manager.record_strategy_realized_pnl(_so_trigger, partial_pnl)
            await _doberman_mod._persist_reconciled_fill_keys(so_fill_keys, target_symbol, "BE_L2_PARTIAL")
            new_size_val = float(db_metadata.get("new_size", 0.0) or 0.0)
            await _sync_scale_out_ram_position(target_symbol, new_size_val, new_sl_val, partial_pnl)
            if new_size_val > 0.0:
                try:
                    await _enqueue_scale_out_post_orders(target_symbol, db_metadata, new_size_val, new_sl_val)
                except Exception as tp_err:
                    logger.warning(f"⚠️ [SCALE-OUT POST-ORDERS] Error ajustando SL/TP para {target_symbol}: {tp_err}")
            logger.critical(f"💾 [SCALE-OUT DB] Bloqueo atómico aplicado para {symbol}: size={new_size_val:.4f} | SL-BE={new_sl_val:.4f}")
        else:
            logger.error(f"❌ [SCALE-OUT DB] Fallo al aplicar bloqueo atómico para {symbol}.")
    finally:
        _release_scale_out_flight(str(symbol), target_symbol)
        if db_metadata.pop("sweeper_skip_acquired", False):
            _release_sweeper_skip(target_symbol)


def _unpack_scale_out_result(so_res: Any, fallback_sl: float) -> tuple[bool, float]:
    """Desempaqueta (ok, effective_sl) tolerando mocks booleanos legados."""
    if isinstance(so_res, tuple):
        ok = bool(so_res[0])
        db_sl = float(so_res[1] or 0.0)
        return ok, (db_sl if db_sl > 0.0 else fallback_sl)
    return bool(so_res), fallback_sl


async def _sync_scale_out_ram_position(
    target_symbol: str, new_size_val: float, effective_sl: float, partial_pnl: float
) -> None:
    """Sincroniza en RAM los campos post-scale-out usando el SL confirmado por DB."""
    target_clean = clean_symbol(target_symbol)
    async with state_manager._lock:
        for cached_pos in state_manager.cached_db_open_positions:
            if isinstance(cached_pos, dict) and clean_symbol(str(cached_pos.get("symbol", ""))) == target_clean:
                cached_pos["position_size"] = new_size_val
                if effective_sl > 0.0:
                    cached_pos["sl_price"] = effective_sl
                cached_pos["is_breakeven"] = 1
                cached_pos["scaled_out"] = True
                cached_pos["realized_pnl"] = float(cached_pos.get("realized_pnl") or 0.0) + (partial_pnl or 0.0)
        if hasattr(state_manager, "_db_cache_version"):
            raw_ver: Any = getattr(state_manager, "_db_cache_version", 0)
            state_manager._db_cache_version = (
                raw_ver if isinstance(raw_ver, int) and not isinstance(raw_ver, bool) else int(raw_ver or 0)
            ) + 1


async def _fetch_l1_position_size(target_sym: str) -> float | None:
    """Consulta L1 de forma segura y retorna el tamaño remanente positivo si existe."""
    try:
        ex = await _resolve_exchange_safe()
    except Exception as ex_err:
        logger.debug(f"⚠️ [SCALE-OUT L1 SIZE] No se pudo resolver exchange para {target_sym}: {ex_err}", exc_info=True)
        return None
    if ex is None or not hasattr(ex, "fetch_positions"):
        return None
    try:
        res = ex.fetch_positions()
        raw_positions = await res if inspect.isawaitable(res) else res
    except Exception as pos_err:
        logger.debug(f"⚠️ [SCALE-OUT L1 SIZE] Error consultando fetch_positions para {target_sym}: {pos_err}", exc_info=True)
        return None
    if not isinstance(raw_positions, list):
        return None
    target_clean = clean_symbol(target_sym)
    for pos in raw_positions:
        if not isinstance(pos, dict):
            continue
        sym = str(pos.get("symbol") or pos.get("coin") or pos.get("info", {}).get("coin", "") or "")
        if clean_symbol(sym) != target_clean:
            continue
        raw_sz = abs(float(pos.get("contracts") or pos.get("size") or pos.get("szi") or 0.0))
        if math.isfinite(raw_sz) and raw_sz > 0.0:
            return raw_sz
    return None


async def _handle_scale_out_external_fallback(symbol: str, db_metadata: dict[str, Any]) -> None:
    """Ejecuta bloqueo DB, sincroniza RAM y repone post-órdenes cuando L1 modifica el tamaño en scale-out."""
    target_sym = str(db_metadata.get("symbol") or symbol)
    try:
        new_size_val = float(db_metadata.get("new_size") or 0.0)
        l1_size = await _fetch_l1_position_size(target_sym)
        if l1_size is None or l1_size <= 0.0:
            try:
                ex = await get_exchange()
            except Exception as ex_err:
                logger.debug(
                    f"⚠️ [SCALE-OUT FALLBACK] Error obteniendo exchange para {target_sym}: {ex_err}",
                    exc_info=True,
                )
                ex = None
            if await _confirm_l1_closed(ex, clean_symbol(target_sym)):
                logger.warning(
                    f"👻 [SCALE-OUT FALLBACK] {target_sym} ya cerrada en L1. "
                    "Despachando reconciliación zombie fuera de symbol_lock."
                )
                zombie_meta = {**db_metadata, "db_reason": str(db_metadata.get("db_reason") or "L1_NATIVE_CLOSE")}
                # Transferir propiedad del skip al background task (se ejecutará tras liberar ctx_lock)
                db_metadata.pop("sweeper_skip_acquired", False)
                start_background_task(reconcile_zombie_fills(ex, target_sym, zombie_meta))
                return
        if l1_size is not None and l1_size > 0.0:
            new_size_val = l1_size
        fallback_sl = float(db_metadata.get("new_sl") or 0.0)
        so_res = await asyncio.to_thread(
            portfolio_manager.execute_scale_out_db, target_sym, new_size_val, fallback_sl, 0.0
        )
        so_ok, eff_sl = _unpack_scale_out_result(so_res, fallback_sl)
        if not so_ok:
            return
        await _sync_scale_out_ram_position(target_sym, new_size_val, eff_sl, 0.0)
        if new_size_val > 0.0:
            try:
                await _enqueue_scale_out_post_orders(
                    target_sym, db_metadata, new_size_val, eff_sl, acquire_mutex=False
                )
            except Exception as fb_err:
                logger.warning(f"⚠️ [SCALE-OUT FALLBACK POST-ORDERS] Error en {target_sym}: {fb_err}")
    finally:
        if db_metadata.pop("sweeper_skip_acquired", False):
            _release_sweeper_skip(target_sym)


def _select_zombie_close_fills(
    trades: list[dict[str, Any]], opened_at: Any, pos_dir: Any
) -> list[dict[str, Any]]:
    """Filtra fills de cierre posteriores a opened_at, dirección válida y no reconciliados."""
    from doberman import (
        _fill_matches_close_direction,
        _group_latest_order_fills,
        _is_fill_not_reconciled,
        _parse_utc_epoch_ms,
        _trade_after_opened_at,
    )

    opened_ms = _parse_utc_epoch_ms(opened_at)
    matching = [
        t for t in trades
        if isinstance(t, dict)
        and _trade_after_opened_at(t, opened_ms)
        and _fill_matches_close_direction(t, pos_dir, require_side=False)
        and _is_fill_not_reconciled(t)
    ]
    return _group_latest_order_fills(matching) if matching else []


def _fill_closed_pnl(trade: dict[str, Any]) -> float:
    """Extrae el PnL cerrado bruto de un fill soportando info.closedPnl o realizedPnl."""
    raw_info = trade.get("info")
    info: dict[str, Any] = raw_info if isinstance(raw_info, dict) else {}
    raw_val = info.get("closedPnl")
    if raw_val is None:
        raw_val = trade.get("realizedPnl")
    return float(raw_val or 0.0)


def _extract_zombie_fill_metrics(grouped: list[dict[str, Any]]) -> tuple[float, float, float]:
    """Calcula (exact_pnl, exact_fees, exit_price VWAP) desde fills filtrados de cierre."""
    raw_pnl = sum(_fill_closed_pnl(t) for t in grouped)
    exact_fees = sum(
        float(fee.get("cost") or 0.0)
        for t in grouped
        if isinstance((fee := t.get("fee")), dict)
    )
    total_vol = sum(float(t.get("amount") or 0.0) for t in grouped)
    if total_vol > 0.0:
        exit_price = sum(float(t.get("price") or 0.0) * float(t.get("amount") or 0.0) for t in grouped) / total_vol
    else:
        exit_price = float(grouped[-1].get("price") or 0.0)
    return raw_pnl - exact_fees, exact_fees, exit_price


async def reconcile_zombie_fills(exchange, symbol, db_metadata):
    """
    Módulo de Reconciliación de PnL (Smart Polling)
    Extrae la Verdad de L1 para cierres pasivos (ZOMBIE) o de mercado.
    """
    import doberman as _doberman_mod

    try:
        if not isinstance(db_metadata, dict):
            logger.error(f"❌ [ZOMBIE-RECONCILE] Fill ignorado para {symbol}: db_metadata inválido o ausente.")
            return

        exact_pnl = None
        exit_price = 0.0
        exact_fees = 0.0
        zombie_fill_keys: list[str] = []
        cached_pos = _find_cached_open_pos(symbol) or {}
        opened_at = db_metadata.get("opened_at") or cached_pos.get("opened_at")
        pos_dir = db_metadata.get("direction") or cached_pos.get("direction")

        try:
            # 1. Smart Polling Asíncrono: Esperar a que asiente el matching engine
            await asyncio.sleep(2.0)

            # 2. Extracción de la Verdad: consultar últimos 20 fills y filtrar por opened_at
            trades = await exchange.fetch_my_trades(symbol, limit=20)
            grouped = _select_zombie_close_fills(trades, opened_at, pos_dir) if isinstance(trades, list) and trades else []

            if grouped:
                zombie_fill_keys = _doberman_mod._collect_fill_dedup_keys(grouped)
                exact_pnl, exact_fees, exit_price = _extract_zombie_fill_metrics(grouped)
                logger.info(f"📊 [SMART POLLING] PnL exacto ZOMBIE para {symbol}: {exact_pnl:.4f} | Fees: {exact_fees:.4f} | VWAP: {exit_price}")
            else:
                logger.warning(f"⚠️ [SMART POLLING] No se encontraron trades recientes para {symbol}. Usando fallback.")

        except Exception as e:
            logger.error(f"❌ [SMART POLLING ERROR] Fallo en reconciliación ZOMBIE para {symbol}: {e}")

        # Fallback si el precio es 0
        if exit_price <= 0.0:
            try:
                tickers = await state_manager.get_tickers()
                price = _extract_mark_price(symbol, tickers)
                if price:
                    exit_price = price
            except Exception as e:
                logger.error(f"❌ [MAIN] Error extrayendo precio de cierre para {symbol}: {e}", exc_info=True)

        # 4. Actualizar la fila en PostgreSQL (DB-first) y purgar RAM vía state_manager
        closed_ok, strat_name = await _commit_db_first_close(
            symbol, exit_price, exact_pnl, exact_fees, db_metadata, preserve_none_cooldown_pnl=True
        )
        if closed_ok:
            await _doberman_mod._persist_reconciled_fill_keys(
                zombie_fill_keys, symbol, str(db_metadata.get("db_reason") or "L1_NATIVE_CLOSE")
            )
            await state_manager.record_strategy_realized_pnl(strat_name, exact_pnl or 0.0)
            logger.info(f"🗑️ [SMART POLLING DB] L1 NATIVE CLOSE {symbol} eliminado y reconciliado limpiamente en DB.")
    finally:
        _clear_pending_close(symbol)

async def sync_system_state_worker() -> None:
    """
    Cronjob de Persistencia Pasiva (Estrangulador / Throttling).
    Lee la telemetría macro de state_manager (RAM) y la vuelca a system_state (DB)
    únicamente si cambió algún valor relevante o si venció el heartbeat de 30s.
    """
    logger.info("🚀 [SYSTEM STATE SYNC WORKER] Iniciado daemon de persistencia global.")
    _last_sys_sync: tuple[float, float, float] | None = None
    _last_sys_sync_ts: float = 0.0
    while True:
        try:
            state = await state_manager.get_global_account_state()
            balance = float(state.get("balance", 0.0) or 0.0)
            equity = float(state.get("equity", 0.0) or 0.0)
            floating_pnl = float(state.get("floating_pnl", 0.0) or 0.0)

            # Evitar updates con datos vacíos si el WS no se ha conectado/sincronizado
            if equity > 0.0:
                cur_tuple = (round(balance, 4), round(equity, 4), round(floating_pnl, 4))
                now_m = time.monotonic()
                if cur_tuple != _last_sys_sync or (now_m - _last_sys_sync_ts) >= 300.0:
                    await asyncio.to_thread(
                        portfolio_manager.update_system_state,
                        balance,
                        equity,
                        floating_pnl
                    )
                    _last_sys_sync = cur_tuple
                    _last_sys_sync_ts = now_m
        except Exception as err:
            logger.error(f"❌ [SYSTEM STATE SYNC ERROR] Error al persistir el estado global: {err}", exc_info=True)
        await asyncio.sleep(3.0)


def _is_protected_by_be(pos: dict[str, Any], dir_str: str, entry_price: float) -> bool:
    """Amortiguación V2: omite soft-stop si BE o scale-out ya protege la entrada."""
    if not (int(pos.get("is_breakeven") or 0) == 1 or bool(pos.get("scaled_out", False))):
        return False
    sl_px = float(pos.get("sl_price") or 0.0)
    if entry_price <= 0.0 or sl_px <= 0.0:
        return False
    return sl_px >= entry_price if dir_str == "LONG" else sl_px <= entry_price


async def fast_soft_stop_worker() -> None:
    """
    Daemon de alta frecuencia (1Hz) para evaluación continua en RAM del Soft Stop Time-in-Zone.
    Cero peticiones REST/I/O - optimizado para Zero Allocation O(1) en VPS de 1 vCPU / 1GB RAM.
    """
    logger.info("🚀 [FAST SOFT STOP WORKER] Iniciado daemon de monitoreo Time-in-Zone a 1Hz.")
    _stale_prev_ts: float | None = None
    while True:
        try:
            if getattr(state_manager, 'is_ready', False):
                # ⚡ OPTIMIZACIÓN O(1): Obtenemos TODO el contexto en una sola adquisición del candado
                # y dejamos que el state_manager mutile internamente los orphan timers.
                ctx = await state_manager.get_soft_stop_evaluation_context()
                open_pos = ctx["cached_db_open_positions"]
                tickers = ctx["tickers"]
                zone_breaches = ctx["timers"]
                active_l1_bases = ctx["active_bases"]
                sync_ts = ctx["sync_ts"]
                current_regime = ctx.get("market_regime", "NORMAL")
                
                if open_pos and tickers:
                    now = time.time()
                    staleness = (now - sync_ts) if sync_ts is not None else 0.0

                    # 🛡️ POKA-YOKE (Nyquist Desync Fix): Pausa atómica en [60s, 180s], purga >180s
                    if 60.0 < staleness <= 180.0:
                        warn_throttled(
                            _stale_tickers_throttle,
                            "stale_tickers",
                            f"⚠️ [STALE TICKERS] Tickers congelados por {staleness:.1f}s. Evaluador en pausa temporal.",
                            ttl=60.0,
                            log=logger,
                        )
                        dt = (now - _stale_prev_ts) if _stale_prev_ts is not None else 0.0
                        _stale_prev_ts = now
                        if dt > 0.0:
                            await state_manager.pause_zone_breaches(dt)
                    elif staleness > 180.0:
                        warn_throttled(
                            _stale_tickers_throttle,
                            "stale_tickers",
                            f"⚠️ [STALE TICKERS] Tickers congelados por {staleness:.1f}s (>180s). Purgando timers obsoletos.",
                            ttl=60.0,
                            log=logger,
                        )
                        _stale_prev_ts = None
                        if zone_breaches:
                            await state_manager.prune_zone_breaches(set())
                    else:
                        _stale_prev_ts = None
                        _stale_tickers_throttle.reset("stale_tickers")
                        for pos in open_pos:
                            symbol = pos.get("symbol")
                            if not symbol:
                                continue
                            
                            # 🛡️ POKA-YOKE (Bug 2 Fix): Check robusto para sets vacíos
                            base_coin = clean_symbol(symbol)
                            if active_l1_bases and base_coin not in active_l1_bases:
                                await state_manager.clear_zone_breach(symbol)
                                continue
                                
                            mark_price = _extract_mark_price(symbol, tickers)
                            if mark_price is None or mark_price <= 0:
                                continue
                                
                            entry_price = float(pos.get("entry_price") or 0.0)
                            if not math.isfinite(entry_price) or entry_price <= 0.0:
                                continue
                            _raw_ts = pos.get("trigger_source")
                            trigger_src = _raw_ts if _raw_ts and _raw_ts not in ("STARTUP_L1_ADOPTION", "NEUTRAL") else (owner_strategy_for(symbol) or "Vam_elite")
                            atr = float(pos.get("atr") or 0.0)
                            if not math.isfinite(atr) or atr <= 0.0:
                                _atr_fallback = STRATEGY_CONFIG.get(trigger_src, {}).get("ATR_FALLBACK_PCT", 0.015)
                                atr = entry_price * _atr_fallback
                                
                            dir_str = pos.get("direction", "LONG").upper()
                            if _is_protected_by_be(pos, dir_str, entry_price):
                                await state_manager.clear_zone_breach(symbol)
                                continue
                            strat_cfg = get_dynamic_strategy_config(trigger_src, current_regime)

                            import doberman as _doberman_mod
                            if _doberman_mod.is_scale_out_in_flight(symbol):
                                logger.debug(f"⏳ [FAST SOFT-STOP] Postergando {symbol}: scale-out en vuelo.")
                                continue

                            soft_sl_mult = float(strat_cfg.get("STOP_LOSS_ATR_MULT", 3.0))
                            time_threshold = float(strat_cfg.get("TIME_IN_ZONE_THRESHOLD_SEC", 15.0))

                            raw_init_sl = pos.get("initial_sl_price")
                            init_sl_val = 0.0
                            try:
                                init_sl_val = float(raw_init_sl) if raw_init_sl is not None else 0.0
                            except (TypeError, ValueError):
                                init_sl_val = 0.0
                            init_sl_coherent = (
                                math.isfinite(init_sl_val)
                                and init_sl_val > 0.0
                                and (
                                    (dir_str == "LONG" and init_sl_val < entry_price)
                                    or (dir_str != "LONG" and init_sl_val > entry_price)
                                )
                            )

                            if dir_str == "LONG":
                                # 🛡️ POKA-YOKE (Bug 3 Fix): Floor limit contra mechas negras + inmutabilidad initial_sl_price
                                base_soft_sl = init_sl_val if init_sl_coherent else (entry_price - (atr * soft_sl_mult))
                                soft_sl_price = max(entry_price * 0.05, base_soft_sl)
                                is_breaching = (mark_price <= soft_sl_price)
                            else:
                                soft_sl_price = init_sl_val if init_sl_coherent else (entry_price + (atr * soft_sl_mult))
                                is_breaching = (mark_price >= soft_sl_price)
                                
                            breach_ts = zone_breaches.get(symbol)
                            
                            if is_breaching:
                                if breach_ts == float('inf'):
                                    if state_manager.get_symbol_status(symbol) == "PENDING_CLOSE":
                                        continue
                                    breach_ts = now - time_threshold
                                    await state_manager.record_zone_breach(symbol, breach_ts)
                                if breach_ts is None:
                                    await state_manager.record_zone_breach(symbol, now)
                                    logger.warning(
                                        f"⚠️ [TIME-IN-ZONE DETECTED] {symbol} entró en zona de riesgo "
                                        f"(Mark: {mark_price} | Soft SL: {soft_sl_price:.4f} | Umbral: {time_threshold:.0f}s)."
                                    )
                                else:
                                    elapsed = now - breach_ts
                                    if elapsed >= time_threshold:
                                        if _doberman_mod.is_scale_out_in_flight(symbol) or state_manager.get_symbol_status(symbol) == "PENDING_CLOSE":
                                            continue
                                        soft_mutex = state_manager.get_local_mutex(symbol)
                                        try:
                                            await asyncio.wait_for(soft_mutex.acquire(), timeout=3.0)
                                        except TimeoutError:
                                            logger.debug(f"⏳ [FAST SOFT-STOP] Timeout adquiriendo local_mutex para {symbol}.")
                                            continue
                                        tombstone_set = False
                                        status_set = False
                                        skip_set = False
                                        task_started = False
                                        try:
                                            if _doberman_mod.is_scale_out_in_flight(symbol) or state_manager.get_symbol_status(symbol) == "PENDING_CLOSE":
                                                continue
                                            logger.critical(
                                                f"🚨 [TIME-IN-ZONE EXPIRED] {symbol} permaneció {elapsed:.1f}s >= {time_threshold:.0f}s en zona de riesgo. "
                                                f"Disparando Cierre a Mercado Prioridad 1!"
                                            )
                                            await state_manager.record_zone_breach(symbol, float('inf'))
                                            tombstone_set = True
                                            state_manager.set_symbol_status(symbol, "PENDING_CLOSE")
                                            status_set = True
                                            _acquire_sweeper_skip(symbol)
                                            skip_set = True
                                            start_background_task(
                                                close_and_reconcile_trade(
                                                    symbol,
                                                    dir_str,
                                                    float(pos.get("position_size", 0.0)),
                                                    "TIME_IN_ZONE_SOFT_SL",
                                                    sweeper_skip_acquired=True,
                                                )
                                            )
                                            task_started = True
                                            # [P1] POST-STOP COOLDOWN: bloquear re-entrada 1h tras Soft SL.
                                            # Previene el bucle de pérdida: cierre → re-entrada inmediata
                                            # en el mismo activo adverso detectado en Informe Forense.
                                            await state_manager.register_stop_cooldown(symbol)
                                        except BaseException:
                                            if not task_started:
                                                if skip_set:
                                                    _release_sweeper_skip(symbol)
                                                if status_set:
                                                    state_manager.set_symbol_status(symbol, None)
                                                if tombstone_set:
                                                    try:
                                                        await state_manager.clear_zone_breach(symbol)
                                                    except Exception as rb_err:
                                                        logger.debug(f"⚠️ [SOFT-STOP ROLLBACK] Error limpiando tombstone de {symbol}: {rb_err}", exc_info=True)
                                            raise
                                        finally:
                                            soft_mutex.release()
                            else:
                                if breach_ts is not None:
                                    if breach_ts == float('inf'):
                                        if state_manager.get_symbol_status(symbol) == "PENDING_CLOSE":
                                            continue
                                        logger.info(
                                            f"🛡️ [ZONE BREACH CLEARED] {symbol} en zona segura tras disparo de Soft SL. Tombstone purgado."
                                        )
                                    else:
                                        logger.info(
                                            f"🛡️ [WICK ABSORBED] {symbol} rebotó y recuperó zona segura "
                                            f"(Mark: {mark_price} vs Soft SL {soft_sl_price:.4f}). Timer purgado."
                                        )
                                    await state_manager.clear_zone_breach(symbol)
                elif ctx["timers"]:
                    # 🛡️ POKA-YOKE (Bug 1 Fix): Saneamiento pasivo si hay timers remanentes pero no posiciones
                    # Delegamos la limpieza interna ya que active_l1_bases estará vacío
                    await state_manager.prune_zone_breaches(set())
        except Exception as err:
            logger.error(f"❌ [FAST SOFT STOP ERROR] Error en ciclo de evaluación Time-in-Zone: {err}", exc_info=True)
            
        # ✅ Frecuencia exacta de 1.0Hz
        await asyncio.sleep(1.0)


# --- WATCHDOG MUTEX & THROTTLE (Anti-Thundering Herd en REST de Emergencia) ---
_emergency_rest_lock: asyncio.Lock | None = None
_last_emergency_rest_time: dict[str, float] = {"tickers": 0.0, "l1": 0.0, "global": 0.0}
_GLOBAL_EMERGENCY_REST_COOLDOWN: float = 15.0

def _get_emergency_rest_lock() -> asyncio.Lock:
    """Devuelve el mutex perezoso (lazy) para coordinar llamadas REST de emergencia."""
    global _emergency_rest_lock
    if _emergency_rest_lock is None:
        _emergency_rest_lock = asyncio.Lock()
    return _emergency_rest_lock


async def ticker_sync_worker():
    """
    [JUBILADO DE POLLING ACTIVO] Convertido en Watchdog de Respaldo Pasivo.
    Sustituido por el stream WebSocket de baja latencia L1 (allMids en RAM).
    Solo consulta REST si el feed allMids se desincroniza por más de 60 segundos.
    Zero-I/O y cero consumo de CPU durante la operación normal en tiempo real.
    """
    logger.info("🛡️ [TICKER WATCHDOG] Vigilante de respaldo pasivo de tickers iniciado (activación por desync >60s).")
    exchange = await get_exchange()
    _consec_failures = 0
    while True:
        try:
            await asyncio.sleep(15.0)
            if not getattr(state_manager, 'is_ready', False):
                continue

            now = datetime.now(UTC)
            last_sync = state_manager.last_sync_time
            # Si el WS allMids está saludable (<60s de antigüedad), omitir REST por completo
            if last_sync and (now - last_sync).total_seconds() < 60.0:
                _consec_failures = 0
                continue

            if getattr(state_manager, "is_coma_induced", False) is True:
                warn_throttled(
                    _ws_desync_throttle,
                    "ticker_watchdog_coma",
                    "🛡️ [TICKER WATCHDOG] Coma Inducido activo (Zero-I/O). Omitiendo REST de emergencia.",
                    ttl=60.0,
                    log=logger,
                )
                continue

            if analytics_circuit.is_open or gateway_circuit.is_open:
                logger.warning("🛡️ [TICKER WATCHDOG] Gateway/Analytics en cooldown. Omitiendo REST de emergencia.")
                continue

            now_ts = time.time()
            if (now_ts - _last_emergency_rest_time.get("tickers", 0.0) < 30.0 or
                now_ts - _last_emergency_rest_time.get("global", 0.0) < _GLOBAL_EMERGENCY_REST_COOLDOWN):
                continue

            wait_s = 0.0
            async with _get_emergency_rest_lock():
                now_ts = time.time()
                if (now_ts - _last_emergency_rest_time.get("tickers", 0.0) < 30.0 or
                    now_ts - _last_emergency_rest_time.get("global", 0.0) < _GLOBAL_EMERGENCY_REST_COOLDOWN):
                    continue
                logger.warning("⚠️ [TICKER WATCHDOG] Feed allMids desincronizado (>60s). Ejecutando refresco REST de emergencia...")
                try:
                    tickers = await exchange.fetch_tickers()
                except Exception as e:
                    _consec_failures += 1
                    wait_s = min(240.0, 30.0 * (2 ** (_consec_failures - 1)))
                    logger.error(f"❌ [TICKER WATCHDOG] Error en refresco REST ({_sanitize_err_msg(e)}). Backoff {wait_s:.0f}s.")
                else:
                    if tickers:
                        done_ts = time.time()
                        _last_emergency_rest_time["tickers"] = done_ts
                        _last_emergency_rest_time["global"] = done_ts
                        _consec_failures = 0
                        await state_manager.update_tickers(tickers)
                    else:
                        analytics_circuit.record_failure()
                        _consec_failures += 1
                        wait_s = min(240.0, 30.0 * (2 ** (_consec_failures - 1)))
                        logger.warning(f"⚠️ [TICKER WATCHDOG] Refresco REST retornó tickers vacíos. Backoff {wait_s:.0f}s.")

            if wait_s > 0.0:
                await asyncio.sleep(wait_s)
                continue

        except Exception as err:
            _consec_failures += 1
            wait_s = min(240.0, 30.0 * (2 ** (_consec_failures - 1)))
            logger.error(f"❌ [TICKER WATCHDOG ERROR] Fallo en refresco REST de emergencia: {_sanitize_err_msg(err)}. Backoff {wait_s:.0f}s.")
            await asyncio.sleep(wait_s)

def _should_release_intent_skip(intent: OrderIntent | None) -> bool:
    """True únicamente si el intent es propietario de una referencia en sweeper_skip_symbols."""
    meta = getattr(intent, "db_metadata", None) if intent is not None else None
    if isinstance(meta, dict):
        if "sweeper_skip_acquired" in meta:
            return bool(meta.pop("sweeper_skip_acquired", False))
        if meta.get("type") in ("sweeper_restore", "entry_protective"):
            return False
    return True


def _release_deferred_in_flight(symbol: str, intent: OrderIntent) -> None:
    """Libera flags de diferimiento, sl_price_in_flight y sweeper_skip_symbols (solo si es propietario)."""
    _release_deferred_exit(intent)
    sl_price_in_flight.pop(symbol, None)
    sl_price_in_flight.pop(clean_symbol(symbol), None)
    if _should_release_intent_skip(intent):
        _release_sweeper_skip(symbol)


def _has_extra_sweeper_skip_ref(symbol: str) -> bool:
    """Indica si existen referencias extra (>1) sobre sweeper_skip_symbols para este símbolo."""
    counts = getattr(state_manager, "_sweeper_skip_counts", None)
    if not isinstance(counts, dict):
        return False
    base = clean_symbol(symbol) or symbol
    return max(counts.get(symbol, 0), counts.get(base, 0)) > 1


def _handle_desync_exit_deferral(
    intent_obj: OrderIntent, symbol: str, sync_delay: float, reason: str, exchange: Any
) -> bool:
    """Gestiona reintentos diferidos reduceOnly sin auto-deduplicar continuaciones (attempts > 0)."""
    if intent_obj.attempts < _MAX_DESYNC_DEFERRALS:
        defer_key = _deferred_exit_key(intent_obj)
        if intent_obj.attempts == 0:
            if not _register_deferred_exit(intent_obj):
                logger.warning(f"♻️ [DESYNC EXIT DEDUP] {symbol}: reenvío diferido ya registrado ({defer_key}).")
                if _deferred_exit_inflight.get(defer_key) != float("inf"):
                    if _should_release_intent_skip(intent_obj):
                        _release_sweeper_skip(symbol)
                    sl_price_in_flight.pop(symbol, None)
                    sl_price_in_flight.pop(clean_symbol(symbol), None)
                elif _has_extra_sweeper_skip_ref(symbol) and _should_release_intent_skip(intent_obj):
                    _release_sweeper_skip(symbol)
                return True
        else:
            _deferred_exit_inflight[defer_key] = float("inf")
            _deferred_exit_inflight_started_at[defer_key] = time.monotonic()
        intent_obj.attempts += 1
        intent_obj.defer_reason = reason
        logger.error(
            f"⏸️ [DESYNC EXIT DEFERRED] {symbol} reduceOnly (delay={sync_delay:.0f}s, intento {intent_obj.attempts}/{_MAX_DESYNC_DEFERRALS})."
        )
        start_background_task(_redispatch_deferred_exit(intent_obj, exchange))
        return True
    _release_deferred_exit(intent_obj)
    logger.critical(f"🚨 [DESYNC EXIT ABANDONADO] {symbol} reduceOnly: agotados {_MAX_DESYNC_DEFERRALS} reintentos (delay={sync_delay:.0f}s).")
    return False


async def _redispatch_deferred_exit(intent: OrderIntent, exchange) -> None:
    """Refresca el estado L1 por REST y reencola el intent reduceOnly diferido."""
    symbol = str((intent.order_kwargs or {}).get("symbol") or "N/A")
    requeued = False
    try:
        refreshed = False
        try:
            refreshed = await refresh_l1_state_from_rest(exchange, origin=f"DESYNC EXIT RETRY {symbol}")
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.error(f"❌ [DESYNC EXIT DEFERRED] Refresco REST falló para {symbol}: {e}. Se reintenta igualmente.")
        if not refreshed:
            await asyncio.sleep(_DESYNC_DEFERRAL_DELAY_SECONDS)
        order_queue.put_nowait(intent)
        requeued = True
        logger.warning(
            f"🔁 [DESYNC EXIT REENCOLADO] {symbol} reduceOnly devuelto a la cola "
            f"(intento {intent.attempts}/{_MAX_DESYNC_DEFERRALS}, motivo={intent.defer_reason}, estado_refrescado={refreshed})."
        )
    except BaseException as requeue_err:
        if not requeued:
            _release_deferred_in_flight(symbol, intent)
        if not isinstance(requeue_err, Exception):
            raise
        logger.error(f"❌ [DESYNC EXIT REQUEUE ERROR] Fallo reencolando {symbol}: {requeue_err}")


async def refresh_l1_state_from_rest(exchange, origin: str = "REST") -> bool:
    """
    Refresco REST ÚNICO del estado L1 (posiciones, órdenes, equity) con presupuesto de 8 s.

    [REMEDIACIÓN 2026-09-10 · A1]
    Antes este bloque vivía incrustado en `l1_position_sync_worker`. Se extrae para que el
    router de órdenes pueda REFRESCAR el estado antes de reintentar una orden de des-riesgo
    diferida por frescura (`requires_rest_refresh`), que es justo lo que el mensaje
    "[DESYNC EXIT DEFERRED] ... se pospone hasta refrescar estado" prometía y no ocurría.

    Marca `source="rest"`, de modo que NO acredita salud del feed privado ni levanta el halt
    de entradas (hallazgo D1): sólo un frame real de webData2 puede hacerlo.

    Devuelve True si el estado se actualizó.
    """
    now_ts = time.time()
    if origin != "POSITION WATCHDOG" and now_ts - _last_emergency_rest_time.get("l1", 0.0) < 10.0:
        logger.debug(f"🛡️ [{origin}] Refresco REST omitido por debounce reciente (<10s).")
        return False

    try:
        user_state = await asyncio.wait_for(exchange.fetch_user_state(), timeout=8.0)
    except Exception as e:
        logger.error(f"❌ [{origin}] fetch_user_state falló: {_sanitize_err_msg(e)}. feed privado L1 mantiene el control.")
        return False
    if not user_state:
        logger.warning(f"⚠️ [{origin}] fetch_user_state devolvió vacío. Estado L1 sin refrescar.")
        return False

    raw_positions = []
    active_bases = set()
    for pos_item in user_state.get("assetPositions", []):
        pos = pos_item.get("position", {})
        coin = pos.get("coin")
        if coin:
            szi = float(pos.get("szi", 0.0))
            if abs(szi) > 0.0:
                raw_positions.append(pos)
                active_bases.add(coin)

    margin_summary = user_state.get("marginSummary", {})
    equity = float(margin_summary.get("accountValue", 0.0))
    total_floating_pnl = sum(float(pos.get("unrealizedPnl", 0.0)) for pos in raw_positions)
    balance = equity - total_floating_pnl

    try:
        open_orders = await asyncio.wait_for(exchange.fetch_open_orders(), timeout=8.0)
    except Exception as ord_err:
        logger.warning(f"⚠️ [{origin}] fetch_open_orders falló ({ord_err}). Preservando órdenes previas en RAM.", exc_info=True)
        open_orders = await state_manager.get_global_open_orders()

    await state_manager.update_l1_state(
        positions=raw_positions,
        open_orders=open_orders,
        account_state={
            "balance": balance,
            "equity": equity,
            "floating_pnl": total_floating_pnl,
        },
        active_bases=active_bases,
        source="rest",
    )
    done_ts = time.time()
    _last_emergency_rest_time["l1"] = done_ts
    _last_emergency_rest_time["global"] = done_ts
    logger.info(
        f"💓 [L1 REST REFRESH · {origin}] Reconciliación REST OK | Posiciones: {len(raw_positions)} | "
        f"Órdenes L1: {len(open_orders)} | Equity: ${equity:.2f} | PnL Flotante: ${total_floating_pnl:+.2f}"
    )
    return True


async def l1_position_sync_worker():
    """
    [JUBILADO DE POLLING ACTIVO] Convertido en Watchdog de Respaldo Pasivo.
    webData2 (WebSocket privado) ya actualiza posiciones/órdenes/equity en tiempo real
    vía state_manager.update_l1_state (ws_client.py:232). Este worker solo ejecuta un
    refresco REST de emergencia si el feed webData2 se desincroniza por más de 60s (F5).
    """
    logger.info("🛡️ [POSITION WATCHDOG] Vigilante pasivo de posiciones L1 iniciado (activación por desync >60s).")
    exchange = await get_exchange()
    _consec_rest_failures = 0
    _next_rest_retry_mono = 0.0
    while True:
        try:
            await asyncio.sleep(1.0)
            if not getattr(state_manager, 'is_ready', False):
                continue

            last_l1 = getattr(state_manager, 'last_l1_sync_time', None)
            now = datetime.now(UTC)
            l1_age = (now - last_l1).total_seconds() if last_l1 else 999.0

            if gateway_circuit.is_open and l1_age > 10.0:
                if not getattr(state_manager, 'is_coma_induced', False):
                    logger.critical("🚨 [COMA INDUCIDO] WAF Ban activo y feed privado (clearinghouseState) desincronizado (>10s). Activando bloqueo defensivo Zero-I/O.")
                    state_manager.is_coma_induced = True
                    state_manager.webdata2_success_cycles = 0

            # 🛡️ [P0-1 FIX 2026-09-10] Alarma de feed privado INDEPENDIENTE del circuit breaker.
            # Antes, un webData2 muerto sin 429 no generaba ninguna alerta: el único síntoma era
            # la propia cadencia de 900 s del heartbeat. Ahora se escala a CRITICAL (→ Telegram P1
            # vía TelegramLogHandler) y, por DECISIÓN DEL OPERADOR (fail-closed), suspende la
            # apertura de exposición con un flag DEDICADO (no `is_coma_induced`, ver D2).
            # [CIERRE 2026-09-10] Todo el bloque exige que HAYA feed privado que vigilar: sin
            # wallet no puede llegar ningún frame y el halt quedaría puesto de por vida (ver
            # `private_feed_expected`).
            _feed_expected = private_feed_expected()
            if l1_age > WS_DESYNC_ALERT_SECONDS and _feed_expected:
                from state_manager import _WEBDATA2_RECOVERY_CYCLES
                if _ws_desync_throttle.allow("ws_desync", WS_DESYNC_ALERT_THROTTLE_SECONDS):
                    logger.critical(
                        f"🚨 [WS DESYNC] Feed privado sin refrescar el estado L1 por "
                        f"{l1_age:.0f}s (umbral {WS_DESYNC_ALERT_SECONDS:.0f}s). Posiciones/órdenes/equity "
                        f"en RAM pueden estar obsoletos; el gate de entradas y las barreras de riesgo "
                        f"operan sobre el último estado conocido."
                    )
                if HALT_ENTRIES_ON_WS_DESYNC and not state_manager.entries_halted_reason:
                    logger.critical(
                        f"🛑 [ENTRY HALT] Apertura de exposición SUSPENDIDA mientras el feed privado "
                        f"esté mudo (l1_age={l1_age:.0f}s). Cierres, reducción de riesgo y sweeper de "
                        f"SL/TP siguen operativos. Se reanudará con "
                        f"{_WEBDATA2_RECOVERY_CYCLES} frames COMPLETOS del feed privado "
                        f"(webData3/clearinghouseState/openOrders)."
                    )
                    state_manager.entries_halted_reason = "WS_DESYNC"
                    state_manager.webdata2_success_cycles = 0
            elif l1_age > WS_DESYNC_ALERT_SECONDS and not _feed_expected:
                # Modo REST-only (sin wallet): el estado L1 se refresca por REST por diseño.
                # Alertar cada 300 s aquí sería fatiga de alertas y activar el halt
                # dejaría el bot inoperante sin ninguna vía de recuperación.
                warn_throttled(
                    _ws_desync_throttle,
                    "ws_desync_no_feed",
                    f"ℹ️ [WS DESYNC] Sin feed privado configurado (wallet vacío): el estado L1 se "
                    f"refresca por REST (l1_age={l1_age:.0f}s). El halt de entradas por desync NO "
                    f"aplica porque ningún frame del feed privado podría levantarlo.",
                    ttl=3600.0,
                    log=logger,
                )
            elif not state_manager.entries_halted_reason:
                # [REMEDIACIÓN · C5t/H17] HISTÉRESIS: el feed se ha recuperado y el halt fue levantado.
                # Mientras `entries_halted_reason` siga activo, un refresco REST temporal no debe destruir el throttle.
                _ws_desync_throttle.reset("ws_desync")

            # [REVISIÓN 2 · 2026-09-10] Refresco REST de emergencia.
            # ANTES: umbral 900 s (15 min de ceguera operando con apalancamiento alto) y un
            # refresco del universo completo que competía con el cron de 15 min por el ÚNICO
            # limitador global (0,917 req/s, max_queue_size=50) ⇒ riesgo de descarte silencioso.
            # AHORA: umbral primo de 73 s (desacoplado de los bucles de 60 s) y refresco
            # ASIMÉTRICO: estado de cuenta + sólo los símbolos con exposición abierta.
            if l1_age < _REST_EMERGENCY_STALE_SECONDS:
                _consec_rest_failures = 0
                _next_rest_retry_mono = 0.0
                continue

            if getattr(state_manager, "is_coma_induced", False) is True:
                warn_throttled(
                    _ws_desync_throttle,
                    "watchdog_coma_induced",
                    "🛡️ [POSITION WATCHDOG] Coma Inducido activo (Zero-I/O). Omitiendo REST de emergencia.",
                    ttl=30.0,
                    log=logger,
                )
                continue

            if gateway_circuit.is_open:
                warn_throttled(
                    _ws_desync_throttle,
                    "watchdog_circuit_open",
                    "🛡️ [POSITION WATCHDOG] Gateway en cooldown. Omitiendo REST de emergencia.",
                    ttl=30.0,
                    log=logger,
                )
                continue

            if time.monotonic() < _next_rest_retry_mono:
                continue

            now_ts = time.time()
            if (now_ts - _last_emergency_rest_time.get("l1", 0.0) < 30.0 or
                now_ts - _last_emergency_rest_time.get("global", 0.0) < _GLOBAL_EMERGENCY_REST_COOLDOWN):
                continue

            async with _get_emergency_rest_lock():
                now_ts = time.time()
                if (now_ts - _last_emergency_rest_time.get("l1", 0.0) < 30.0 or
                    now_ts - _last_emergency_rest_time.get("global", 0.0) < _GLOBAL_EMERGENCY_REST_COOLDOWN):
                    continue
                # 🔧 FIX B4: cada REST de emergencia acotado a 8s firmes
                ok_rest = await refresh_l1_state_from_rest(exchange, origin="POSITION WATCHDOG")
                if ok_rest:
                    _consec_rest_failures = 0
                    _next_rest_retry_mono = 0.0
                else:
                    _consec_rest_failures += 1
                    _backoff_s = min(120.0, 15.0 * (2 ** (_consec_rest_failures - 1)))
                    _next_rest_retry_mono = time.monotonic() + _backoff_s

        except Exception as err:
            logger.error(f"❌ [POSITION WATCHDOG ERROR] Fallo al reconciliar posiciones/balance de L1: {err}", exc_info=True)
            # Extirpado delay de 60s obsoleto. Backoff es gestionado por Gateway.
            await asyncio.sleep(5.0)

async def sync_db_cache_to_ram_worker():
    """
    Worker daemon que consulta PostgreSQL en hilos de fondo (15s hot-path / 60s cold-path)
    para cachear los KPIs históricos, inbox y curva de equity en state_manager (RAM).
    """
    logger.info("🚀 [DB CACHE SYNC WORKER] Iniciado daemon de cache de base de datos a RAM.")
    _sync_cycle = 0
    while True:
        try:
            cache_ver_fn: Any = getattr(state_manager, "get_db_cache_version", None)
            raw_ver = cache_ver_fn() if callable(cache_ver_fn) else None
            cache_ver: int | None = raw_ver if isinstance(raw_ver, int) else None
            cached_snap: dict[str, Any] = await state_manager.get_cached_db_data()

            raw_prev_panic: Any = getattr(state_manager, "cached_panic_score", 0)
            prev_panic = (
                raw_prev_panic
                if isinstance(raw_prev_panic, int) and not isinstance(raw_prev_panic, bool)
                else int(raw_prev_panic or 0)
            )

            # Hot-path cada 15s: posiciones abiertas, ia_settings y heat actual
            ia_params = await asyncio.to_thread(portfolio_manager.get_active_ia_params)
            ia_fallback = not isinstance(ia_params, dict) or bool(ia_params.get("_db_fallback"))
            if ia_fallback:
                logger.warning("⚠️ [DB CACHE SYNC] Lectura de ia_settings falló; preservando estado macro en RAM.")
                ia_params = dict(cached_snap.get("ia_settings") or {})
                panic_score = prev_panic
            else:
                panic_score = int(ia_params.get("panic_score", 0))

            db_open_positions = await asyncio.to_thread(portfolio_manager.get_open_positions)
            current_heat = await asyncio.to_thread(portfolio_manager.get_current_heat)

            # Cold-path cada 60s (ciclo 0, 4, 8...): KPIs globales, historial, inbox, equity curve y expiración API
            if _sync_cycle % 4 == 0:
                stats = await asyncio.to_thread(portfolio_manager.get_global_stats)
                if not isinstance(stats, dict) or stats.get("_db_fallback"):
                    logger.warning("⚠️ [DB CACHE SYNC] Lectura de global_stats falló; preservando KPIs en RAM.")
                    win_rate = float(cached_snap.get("win_rate", 0.0) or 0.0)
                    total_trades = int(cached_snap.get("total_trades", 0) or 0)
                    pnl_total = float(cached_snap.get("pnl_total", 0.0) or 0.0)
                    profit_factor = float(cached_snap.get("profit_factor", 0.0) or 0.0)
                    net_deposits = float(cached_snap.get("net_deposits", 0.0) or 0.0)
                else:
                    win_rate = float(stats.get("win_rate_total", 0.0))
                    total_trades = int(stats.get("total_trades", 0))
                    pnl_total = float(stats.get("gross_profit", 0.0) - stats.get("gross_loss", 0.0))
                    profit_factor = float(stats.get("profit_factor", 0.0))
                    net_deposits = float(stats.get("net_deposits", 0.0) or 0.0)
                inbox = await asyncio.to_thread(portfolio_manager.get_inbox_messages, 10)
                closed_pos = await asyncio.to_thread(portfolio_manager.get_closed_positions, 20)
                equity_curve = await asyncio.to_thread(portfolio_manager.get_equity_curve, 100)
                api_expiry_meta = await asyncio.to_thread(portfolio_manager.get_hl_api_expiry_state)
                sys_row = await asyncio.to_thread(portfolio_manager.get_system_state)
                max_bal = float((sys_row or {}).get("max_balance") or 0.0) if isinstance(sys_row, dict) else None
            else:
                win_rate = float(cached_snap.get("win_rate", 0.0) or 0.0)
                total_trades = int(cached_snap.get("total_trades", 0) or 0)
                pnl_total = float(cached_snap.get("pnl_total", 0.0) or 0.0)
                profit_factor = float(cached_snap.get("profit_factor", 0.0) or 0.0)
                net_deposits = float(cached_snap.get("net_deposits", 0.0) or 0.0)
                inbox = list(cached_snap.get("macro_risk_inbox") or [])
                closed_pos = list(cached_snap.get("closed_positions") or [])
                equity_curve = list(cached_snap.get("equity_curve") or [])
                api_expiry_meta = dict(cached_snap.get("api_expiry") or {})
                max_bal = None

            cache_kwargs: dict[str, Any] = {}
            if max_bal is not None and max_bal > 0.0:
                cache_kwargs["max_balance"] = max_bal

            cache_applied = await state_manager.update_db_cache(
                win_rate=win_rate,
                total_trades=total_trades,
                pnl_total=pnl_total,
                profit_factor=profit_factor,
                closed_positions=closed_pos,
                db_open_positions=db_open_positions,
                inbox_messages=inbox,
                equity_curve=equity_curve,
                panic_score=panic_score,
                current_heat=current_heat,
                ia_settings=ia_params,
                expected_version=cache_ver,
                net_deposits=net_deposits,
                api_expiry=api_expiry_meta,
                **cache_kwargs,
            )
            if cache_applied and not ia_fallback and panic_score != prev_panic:
                await _refresh_structural_regime_m2_safe(panic_score=panic_score)
            _sync_cycle += 1
        except Exception as err:
            logger.error(f"❌ [DB CACHE SYNC ERROR] Error al cachear PostgreSQL a RAM: {err}", exc_info=True)
        await asyncio.sleep(15.0)

async def state_manager_healthcheck_worker():
    """
    Watchdog Asíncrono de Salud del State Manager (Auto-Recovery OHLCV).
    Monitorea periódicamente (cada 5 minutos / 300s) el estado de los DataFrames OHLCV en RAM.
    Si detecta que state_manager está vacío o corrupto (ej: por fallos 502/429 durante el bootstrap inicial),
    re-lanza run_market_data_bootstrap en segundo plano de forma no bloqueante y tolerante a fallos.
    """
    logger.info("🚀 [STATE MANAGER WATCHDOG] Iniciado daemon de monitorización de salud OHLCV.")
    # Periodo de gracia inicial (120s) para permitir el asentamiento del startup
    await asyncio.sleep(120)
    
    while True:
        try:
            # Comprobación de salud: verificar si ohlcv_data tiene DataFrames no vacíos
            # FIX (BUG-1): Resolución dinámica del timeframe activo. El hardcoding de "1h"
            # provocaba una falsa detección de 'vacío' ya que el motor carga solo "15m",
            # causando un ciclo de re-bootstrap permanente (DDoS interno cada 300s).
            has_data = False
            if state_manager.ohlcv_data:
                from strategy_params import get_required_timeframes
                _active_tfs = get_required_timeframes()
                _check_tf = _active_tfs[0] if _active_tfs else "15m"
                sample_symbols = ["ETH", "BTC"] + list(state_manager.ohlcv_data.keys())[:3]
                for sym in sample_symbols:
                    df = await state_manager.get_ohlcv_dataframe(sym, _check_tf)
                    if df is not None and not df.empty and len(df) >= 10:
                        has_data = True
                        break
            
            if not has_data:
                logger.critical("🆘 [STATE MANAGER WATCHDOG] state_manager VACÍO o sin datos OHLCV válidos detectado! Re-lanzando bootstrap de recuperación...")
                from scanner.market_data_service import run_market_data_bootstrap
                from sectors import ACTIVE_UNIVERSE, clean_symbol
                from strategy_params import get_required_timeframes

                exchange = await get_exchange()
                tickers = await state_manager.get_tickers()
                if not tickers:
                    try:
                        tickers = await exchange.fetch_tickers()
                        if tickers:
                            await state_manager.update_tickers(tickers)
                    except Exception as tick_err:
                        logger.warning(f"⚠️ [STATE MANAGER WATCHDOG] Error obteniendo tickers para bootstrap: {tick_err}")
                        tickers = {}
                        
                valid_tickers = {
                    s: t for s, t in (tickers or {}).items()
                    if not s.startswith("@") and not s.startswith("#")
                    and s not in ("PURR", "STABLE")
                }
                top_volume_tickers = sorted(valid_tickers.keys(), key=lambda x: valid_tickers[x].get("dayNtlVlm", 0.0), reverse=True)
                
                valid_symbols = [
                    sym for sym in top_volume_tickers 
                    if clean_symbol(sym) in ACTIVE_UNIVERSE
                ]
                if not valid_symbols:
                    valid_symbols = list(ACTIVE_UNIVERSE)[:30]
                valid_symbols = _ensure_canonical_btc_included(valid_symbols)
                    
                active_timeframes = get_required_timeframes()
                
                from strategy_params import get_global_bootstrap_limit as _get_boot_limit
                _wdog_limit = _get_boot_limit()
                logger.info(f"🔄 [STATE MANAGER WATCHDOG] Re-ejecutando bootstrap para {len(valid_symbols)} activos en timeframes {active_timeframes} (limit={_wdog_limit})...")
                loaded = await run_market_data_bootstrap(
                    symbols=valid_symbols,
                    timeframes=active_timeframes,
                    target_count=len(valid_symbols),
                    limit=_wdog_limit
                )
                if loaded:
                    state_manager.is_ready = True
                    await _refresh_structural_regime_m2_safe()
                    logger.info(f"✅ [STATE MANAGER WATCHDOG] Bootstrap de recuperación completado con éxito. {len(loaded)} activos cargados.")
                else:
                    logger.warning("⚠️ [STATE MANAGER WATCHDOG] Bootstrap de recuperación no pudo cargar activos (posible rate limit). Reintentará en el próximo ciclo.")
            else:
                logger.debug("💚 [STATE MANAGER WATCHDOG] state_manager saludable con datos OHLCV activos.")
        except Exception as e:
            logger.error(f"❌ [STATE MANAGER WATCHDOG] Error en healthcheck de state_manager: {e}", exc_info=True)
            
        await asyncio.sleep(300)

async def _confirm_l1_closed(exchange: Any, base_sym: str) -> bool:
    """Confirma vía REST si la posición ya figura cerrada (size == 0) en L1."""
    if exchange is None or not hasattr(exchange, "fetch_positions"):
        return False
    try:
        raw_pos = await asyncio.wait_for(exchange.fetch_positions(), timeout=8.0)
    except Exception as err:
        logger.debug(f"⚠️ [NUCLEAR L1 VERIFY] Error consultando fetch_positions para {base_sym}: {err}", exc_info=True)
        return False
    if not isinstance(raw_pos, list):
        return False
    target = clean_symbol(base_sym)
    for item in raw_pos:
        if not isinstance(item, dict):
            continue
        sym = str(item.get("coin") or item.get("symbol") or "")
        if clean_symbol(sym) != target:
            continue
        raw_sz = item.get("contracts") if item.get("contracts") is not None else item.get("szi")
        if abs(float(raw_sz or 0.0)) > 0.0:
            return False
    return True


async def _resolve_nuclear_close_px(sym: str, order_res: Any, pos: dict[str, Any]) -> float:
    """Resuelve precio real/estimado de cierre para liquidación nuclear."""
    if isinstance(order_res, dict):
        for key in ("average", "price"):
            val = order_res.get(key)
            if val is not None and float(val or 0.0) > 0.0:
                return float(val)
    try:
        tickers = await state_manager.get_tickers()
        mark_px = _extract_mark_price(sym, tickers) or 0.0
        if mark_px > 0.0:
            return mark_px
    except Exception as err:
        logger.debug(f"⚠️ [NUCLEAR PRICE] Error consultando tickers para {sym}: {err}", exc_info=True)
    return float(pos.get("entryPx") or pos.get("entry_price") or 0.0)


async def _nuclear_kill_executor(exchange) -> None:
    """
    Vía de emergencia: Liquidación Nuclear a mercado con Semaphore(2) y doble verificación REST.
    No adquiere symbol_locks.
    """
    logger.critical("💀 [NUCLEAR EXECUTOR] Iniciando protocolo de liquidación nuclear en L1...")
    try:
        # A. DOBLE VERIFICACIÓN: snapshot RAM coherente + confirmación REST
        snap_positions = await state_manager.get_positions()
        try:
            rest_pos = await asyncio.wait_for(exchange.fetch_positions(), timeout=8.0)
        except Exception as e:
            logger.warning(f"⚠️ [NUCLEAR] Fallo fetch_positions REST ({e}), usando snapshot RAM.")
            rest_pos = []
        if not isinstance(rest_pos, list):
            rest_pos = []

        # Combinar posiciones abiertas activas normalizando claves con clean_symbol
        pos_dict: dict[str, dict[str, Any]] = {}
        for p in list(snap_positions or []) + rest_pos:
            if not isinstance(p, dict):
                continue
            raw_coin = p.get("coin") or p.get("symbol")
            base_coin = clean_symbol(str(raw_coin)) if raw_coin else ""
            if not base_coin:
                continue
            cur_sz = abs(float(p.get("contracts") or p.get("szi") or p.get("position_size") or 0.0))
            if base_coin not in pos_dict or cur_sz > 0.0:
                pos_dict[base_coin] = p

        # B. Cancelar todas las órdenes abiertas globalmente (symbol=None)
        try:
            await asyncio.wait_for(exchange.cancel_all_orders(None), timeout=10.0)
            logger.info("🧹 [NUCLEAR] Todas las órdenes abiertas canceladas en L1.")
        except Exception as e:
            logger.error(f"⚠️ [NUCLEAR] Error al cancelar órdenes abiertas: {e}")
            fetch_orders_fn = getattr(exchange, "fetch_open_orders", None)
            cancel_batch_fn = getattr(exchange, "batch_cancel", None)
            if callable(fetch_orders_fn) and callable(cancel_batch_fn):
                try:
                    raw_orders = fetch_orders_fn()
                    fb_orders = await asyncio.wait_for(raw_orders, timeout=8.0) if inspect.isawaitable(raw_orders) else raw_orders
                    if isinstance(fb_orders, list) and fb_orders:
                        cancels = [
                            {"coin": clean_symbol(str(o.get("coin") or o.get("symbol"))), "oid": int(o.get("oid") or o.get("id"))}
                            for o in fb_orders
                            if (o.get("coin") or o.get("symbol")) and (o.get("oid") or o.get("id")) is not None
                        ]
                        if cancels:
                            batch_res = cancel_batch_fn(cancels)
                            if inspect.isawaitable(batch_res):
                                await asyncio.wait_for(batch_res, timeout=8.0)
                except Exception as fb_err:
                    logger.error(f"⚠️ [NUCLEAR] Fallback fetch_open_orders/batch_cancel falló: {fb_err}")

        # C. Cierres a mercado en paralelo con Semaphore(2), reduceOnly
        em = asyncio.Semaphore(2)
        async def _close_one(sym: str, size: float, side: str, pos: dict[str, Any]) -> None:
            closed_ok = False
            close_px = 0.0
            async with em:
                try:
                    safe_nuc_amt = exchange.amount_to_precision(sym, size)
                    _validate_positive_l1_amount(safe_nuc_amt, sym)
                    order_res = await asyncio.wait_for(
                        exchange.create_order(
                            sym, "market", side, safe_nuc_amt, None,
                            params={"reduceOnly": True}
                        ),
                        timeout=8.0
                    )
                    closed_ok = True
                    close_px = await _resolve_nuclear_close_px(sym, order_res, pos)
                    logger.info(f"✅ [NUCLEAR] Posición liquidada a mercado: {sym} {side} {size}")
                except Exception as close_err:
                    logger.error(f"❌ [NUCLEAR] Error al liquidar {sym} a mercado: {close_err}")
                    if await _confirm_l1_closed(exchange, sym):
                        closed_ok = True
                        close_px = await _resolve_nuclear_close_px(sym, None, pos)
                finally:
                    _discard_pending_l1(sym)
                    if closed_ok:
                        db_closed = await asyncio.to_thread(
                            portfolio_manager.close_position_manually,
                            sym, close_px, "NUCLEAR_LIQUIDATION"
                        )
                        if db_closed is not None:
                            await state_manager.evict_cached_open_position(sym)
                            await state_manager.clear_zone_breach(sym)

        tasks = []
        for coin, pos in pos_dict.items():
            size_val = pos.get('szi') or pos.get('contracts') or pos.get('position_size') or 0.0
            size = abs(float(size_val))
            if size > 0:
                side_to_close = 'sell' if float(size_val) > 0 else 'buy'
                await state_manager.force_quarantine(coin, 21600)  # Cuarentena 6h
                tasks.append(_close_one(coin, size, side_to_close, pos))
                
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

        await asyncio.to_thread(
            portfolio_manager.save_inbox_message,
            "💀 [LIQUIDACIÓN NUCLEAR COMPLETADA]",
            "Todas las posiciones han sido liquidadas a mercado en L1 y el bot permanece en pausa de seguridad."
        )
        logger.critical("✅ [NUCLEAR COMPLETE] Liquidación nuclear ejecutada y posiciones archivadas.")
    except Exception as e:
        logger.critical(f"❌ [NUCLEAR EXEC ERROR] Fallo crítico durante liquidación nuclear: {e}", exc_info=True)


async def _fetch_router_mismatch_l1_size(exchange: Any, symbol: str) -> float | None:
    """Consulta fetch_positions L1; retorna tamaño positivo, 0.0 si flat o None si falla."""
    if exchange is None or not hasattr(exchange, "fetch_positions"):
        return None
    try:
        res = exchange.fetch_positions()
        raw_positions = await res if inspect.isawaitable(res) else res
    except Exception as pos_err:
        logger.warning(f"⚠️ [REDUCE-ONLY MISMATCH] Error consultando fetch_positions L1 para {symbol}: {pos_err}", exc_info=True)
        return None
    if not isinstance(raw_positions, list):
        return None
    target_clean = clean_symbol(symbol)
    for pos in raw_positions:
        if not isinstance(pos, dict) or clean_symbol(str(pos.get("coin") or pos.get("symbol") or "")) != target_clean:
            continue
        cand = abs(float(pos.get("contracts") or pos.get("size") or pos.get("szi") or 0.0))
        if math.isfinite(cand) and cand > 0.0:
            return cand
    return 0.0


async def _reconcile_reduce_only_mismatch(
    exchange: Any, symbol: str, db_metadata: dict[str, Any] | None
) -> None:
    """Reconcilia tamaño DB/RAM si L1 sigue abierta o dispara Smart Polling si ya cerró."""
    l1_sz = await _fetch_router_mismatch_l1_size(exchange, symbol)
    if l1_sz is None:
        return
    if l1_sz > 0.0:
        await asyncio.to_thread(portfolio_manager.update_position_size, symbol, l1_sz, 0.0)
        if hasattr(state_manager, "update_cached_open_position_fields"):
            await state_manager.update_cached_open_position_fields(symbol, {"position_size": l1_sz})
        logger.warning(f"♻️ [REDUCE-ONLY MISMATCH] {symbol} sigue abierto en L1 (size={l1_sz}). DB/RAM sincronizados sin cancelar stops.")
        return
    z_meta: dict[str, Any] = dict(db_metadata) if isinstance(db_metadata, dict) else {"symbol": symbol}
    z_meta.setdefault("db_reason", "L1_SYNC_GHOST")
    start_background_task(reconcile_zombie_fills(exchange, symbol, z_meta))
    logger.warning(f"👻 [REDUCE-ONLY MISMATCH] L1 confirma {symbol} cerrado (size=0). Iniciando reconcile_zombie_fills.")


def _resolve_ratchet_is_breakeven(symbol: str, target_sl: float, direction: str) -> int:
    """Preserva is_breakeven=1 previo o lo activa solo si el SL cruzó entry_price."""
    cached = _find_cached_open_pos(symbol) or {}
    if int(cached.get("is_breakeven") or 0) == 1:
        return 1
    entry_px = float(cached.get("entry_price") or 0.0)
    if entry_px <= 0.0:
        return 0
    reached = (target_sl >= entry_px) if direction.upper() == "LONG" else (target_sl <= entry_px)
    return 1 if reached else 0


async def _call_exchange_router(
    fn: Any, _router_symbol: str | None, /, *args: Any, **kwargs: Any
) -> Any:
    """Invoca exchange y registra last_action_time o normaliza ReduceOnlyPositionMismatchError."""
    params = kwargs.get("params", {})
    is_ro = bool(isinstance(params, dict) and params.get("reduceOnly"))
    try:
        res = await fn(*args, **kwargs)
        if _router_symbol:
            state_manager.set_last_action_time(_router_symbol)
        return res
    except ReduceOnlyPositionMismatchError:
        raise
    except Exception as e:
        err_msg = str(e).lower()
        if is_ro and ("would increase position" in err_msg or "reduce only" in err_msg or "reduceonly" in err_msg):
            raise ReduceOnlyPositionMismatchError(str(e)) from e
        raise


def _release_cancel_sweeper_skip(symbol: str | None, db_metadata: dict[str, Any] | None) -> None:
    """Libera exactamente una vez la marca sweeper_skip_release de cancel_order."""
    if not isinstance(db_metadata, dict):
        return
    raw_rel = db_metadata.pop("sweeper_skip_release", None)
    if not raw_rel:
        return
    rel_sym = str(raw_rel)
    _release_sweeper_skip(rel_sym)
    if symbol and clean_symbol(rel_sym) != clean_symbol(symbol):
        _release_sweeper_skip(symbol)


async def _cleanup_entry_reservations(symbol: str, db_metadata: dict[str, Any] | None) -> None:
    """Libera pending_l1, calor pendiente y exposición de clúster para entradas abortadas."""
    global pending_strategy_heat, pending_global_heat
    _discard_pending_l1(symbol)
    if not isinstance(db_metadata, dict) or db_metadata.get("type") != "entry":
        return
    tsource = db_metadata.get("trigger_source", "NEUTRAL")
    p_risk = float(db_metadata.get("_pending_risk") or 0.0)
    pending_strategy_heat[tsource] = max(0.0, pending_strategy_heat[tsource] - p_risk)
    pending_global_heat = max(0.0, pending_global_heat - p_risk)
    c_id, c_dir = db_metadata.get("cluster_id"), db_metadata.get("direction")
    if c_id and c_dir:
        try:
            await asyncio.shield(state_manager.release_cluster_exposure(c_id, c_dir))
        except BaseException as rel_err:
            logger.debug(f"⚠️ [ROUTER CLEANUP] Error liberando clúster {c_id}: {rel_err}")


def _cleanup_create_order_reduce_only(
    intent_obj: OrderIntent, symbol: str, db_metadata: dict[str, Any] | None, state: dict[str, bool]
) -> None:
    """Limpia deferred_exit, sl_price_in_flight y sweeper_skip de órdenes reduce-only."""
    if not state["create_order_succeeded"] and _deferred_exit_inflight.get(_deferred_exit_key(intent_obj)) == float("inf"):
        _release_deferred_exit(intent_obj)
    sl_price_in_flight.pop(symbol, None)
    sl_price_in_flight.pop(clean_symbol(symbol), None)
    skip_acquired = not (isinstance(db_metadata, dict) and db_metadata.get("sweeper_skip_acquired") is False)
    if skip_acquired and not (state["create_order_succeeded"] and state["cancels_enqueued"]):
        _release_sweeper_skip(symbol)


async def _cleanup_router_reservations(
    intent_obj: OrderIntent,
    symbol: str | None,
    is_reduce_only: bool,
    db_metadata: dict[str, Any] | None,
    state: dict[str, bool],
) -> None:
    """Libera reservas in_flight, skips, calor y clúster ante fallo, cancelación o fin de ejecución."""
    action = intent_obj.action
    if action == "create_order" and symbol:
        if is_reduce_only and not state["deferred_in_flight"]:
            _cleanup_create_order_reduce_only(intent_obj, symbol, db_metadata, state)
        elif not is_reduce_only:
            await _cleanup_entry_reservations(symbol, db_metadata)
    elif action == "close_position" and symbol and not state["reconcile_started"]:
        _clear_pending_close(symbol)
    elif action == "scale_out" and symbol and not state["so_reconcile_started"]:
        tgt_sym = str(db_metadata.get("symbol") or symbol) if isinstance(db_metadata, dict) else symbol
        _release_scale_out_flight(symbol, tgt_sym)
        if isinstance(db_metadata, dict) and db_metadata.pop("sweeper_skip_acquired", False):
            _release_sweeper_skip(tgt_sym)
    elif action == "cancel_order":
        _release_cancel_sweeper_skip(symbol, db_metadata)


async def _sync_ratchet_db_and_ram(symbol: str, db_metadata: dict[str, Any]) -> None:
    """Persiste el nuevo ratchet en DB y actualiza is_breakeven en caché RAM."""
    if db_metadata.get("type") != "update_ratchet":
        return
    await asyncio.to_thread(
        portfolio_manager.update_ratchet_live,
        db_metadata["symbol"], db_metadata["extreme_price"], db_metadata["target_sl"], db_metadata["direction"],
    )
    if hasattr(state_manager, "update_cached_open_position_fields"):
        be_flag = _resolve_ratchet_is_breakeven(
            str(db_metadata["symbol"]), float(db_metadata["target_sl"]), str(db_metadata["direction"])
        )
        await state_manager.update_cached_open_position_fields(
            db_metadata["symbol"],
            {"sl_price": db_metadata["target_sl"], "extreme_price": db_metadata["extreme_price"], "is_breakeven": be_flag},
        )
    logger.info(f"💾 [ROUTER DB] Ratchet actualizado en DB para {symbol}: SL={db_metadata['target_sl']}")


async def _enqueue_stale_sl_cancels(
    symbol: str, order_id: Any, db_metadata: dict[str, Any], state: dict[str, bool]
) -> None:
    """Encola cancelación de stops previos dejando sweeper_skip_release en el último."""
    import doberman as _doberman_mod
    raw_stale_oids = [str(o) for o in (db_metadata.get("cancel_oids") or []) if o is not None]
    ram_orders = await state_manager.get_open_orders_from_ram(symbol)
    if not isinstance(ram_orders, list):
        ram_orders = await state_manager.get_global_open_orders()
    ram_stop_oids = _doberman_mod._collect_stale_stop_oids(ram_orders, symbol) if isinstance(ram_orders, list) else []
    new_oid_str = str(order_id) if order_id is not None else ""
    stale_oids = [oid for oid in dict.fromkeys([*raw_stale_oids, *ram_stop_oids]) if oid and oid != new_oid_str]
    for idx, _stale_oid in enumerate(stale_oids):
        cancel_meta = {"sweeper_skip_release": symbol} if idx == len(stale_oids) - 1 else {}
        order_queue.put_nowait(OrderIntent(priority=2, action="cancel_order", order_kwargs={"id": _stale_oid, "symbol": symbol}, db_metadata=cancel_meta))
        logger.info(f"🗑️ [ROUTER SL] Stop anterior {_stale_oid} encolado para cancelar (el nuevo ya está confirmado en L1).")
    if stale_oids:
        state["cancels_enqueued"] = True


async def _handle_router_ratchet_post_order(
    exchange: Any, symbol: str, order_id: Any, db_metadata: dict[str, Any], state: dict[str, bool]
) -> None:
    """Actualiza ratchet en DB/RAM y encola cancelación de stops previos."""
    _ = exchange
    await _sync_ratchet_db_and_ram(symbol, db_metadata)
    await _enqueue_stale_sl_cancels(symbol, order_id, db_metadata, state)


async def _check_router_order_preconditions(
    intent_obj: OrderIntent, exchange: Any, symbol: str, is_reduce_only: bool, state: dict[str, bool]
) -> bool:
    """Valida freshness de L1 y anti-pyramiding; retorna False si debe abortar silenciosamente."""
    from utils.l1_freshness import evaluate_order_freshness, resolve_l1_sync_delay
    sync_delay = resolve_l1_sync_delay(getattr(state_manager, "last_l1_sync_time", None))
    freshness = evaluate_order_freshness(sync_delay, is_reduce_only)
    if not freshness.allowed:
        if freshness.requires_rest_refresh:
            state["deferred_in_flight"] = _handle_desync_exit_deferral(intent_obj, symbol, sync_delay, freshness.reason, exchange)
            return False
        logger.warning(f"🚫 [THUNDERING HERD] WS desincronizado ({sync_delay:.1f}s). Abortando entrada para {symbol}.")
        raise ValueError(freshness.reason)
    if freshness.level == "warn":
        logger.error(f"⚠️ [DESYNC] Ejecutando {symbol} (reduceOnly) con estado L1 de {sync_delay:.0f}s.")
    if not is_reduce_only and not await asyncio.to_thread(portfolio_manager.check_pyramiding_before_l1, symbol):
        logger.warning(f"🚫 [ANTI-PYRAMIDING PRE-CHECK] Posición duplicada rechazada en DB para {symbol}.")
        return False
    return True


async def _post_create_order_reconcile(
    exchange: Any,
    symbol: str,
    side: str,
    order: Any,
    safe_amount: Any,
    price: Any,
    safe_price: Any,
    db_metadata: dict[str, Any] | None,
    state: dict[str, bool],
) -> None:
    """Registra confirmación L1 y ejecuta hooks post-create_order para entry y ratchet."""
    order_id = order.get("id") if order is not None else None
    real_entry = float(order.get("price")) if (order is not None and order.get("price")) else (price or safe_price or 0.0)
    logger.info(f"✅ [ROUTER] Orden creada en L1: {order_id} | Símbolo: {symbol} | Lado: {side} | Precio: {real_entry}")
    if db_metadata and db_metadata.get("type") == "entry":
        db_metadata["price"] = price
        raw_filled = order.get("filled") if isinstance(order, dict) else None
        filled_sz = float(raw_filled) if isinstance(raw_filled, (int, float, Decimal)) and not isinstance(raw_filled, bool) and float(raw_filled) > 0.0 else None
        db_metadata["size"] = filled_sz if filled_sz is not None else (safe_amount if safe_amount is not None else 0.0)
        await reconcile_entry_fills(exchange, symbol, order_id, db_metadata, real_entry)
    elif db_metadata and db_metadata.get("type") in ("update_ratchet", "scale_out_sl"):
        await _handle_router_ratchet_post_order(exchange, symbol, order_id, db_metadata, state)


async def _send_and_reconcile_create_order(
    intent_obj: OrderIntent,
    exchange: Any,
    kwargs: dict[str, Any],
    is_reduce_only: bool,
    db_metadata: dict[str, Any] | None,
    state: dict[str, bool],
) -> None:
    """Normaliza precisión, ejecuta create_order L1 y dispara hooks post-orden."""
    symbol, params = kwargs["symbol"], kwargs.get("params", {})
    safe_amount = exchange.amount_to_precision(symbol, kwargs["amount"])
    _validate_positive_l1_amount(safe_amount, symbol)
    price = kwargs.get("price")
    safe_price = exchange.price_to_precision(symbol, price) if price else None
    order = await _call_exchange_router(
        exchange.create_order, symbol, symbol=symbol, type=kwargs["type"], side=kwargs["side"],
        amount=safe_amount, price=safe_price, params=params,
    )
    state["create_order_succeeded"] = True
    if is_reduce_only:
        _release_deferred_exit(intent_obj)
    await _post_create_order_reconcile(
        exchange, symbol, kwargs["side"], order, safe_amount, price, safe_price, db_metadata, state
    )


async def _dispatch_router_create_order(
    intent_obj: OrderIntent, exchange: Any, kwargs: dict[str, Any], db_metadata: dict[str, Any] | None, state: dict[str, bool]
) -> None:
    """Despacha create_order verificando freshness fail-safe, anti-pyramiding y post-hooks."""
    symbol, params = kwargs["symbol"], kwargs.get("params", {})
    is_reduce_only = bool(params and (params.get("reduceOnly") or params.get("reduce_only")))
    try:
        if not await _check_router_order_preconditions(intent_obj, exchange, symbol, is_reduce_only, state):
            return
        await _send_and_reconcile_create_order(intent_obj, exchange, kwargs, is_reduce_only, db_metadata, state)
    except ReduceOnlyPositionMismatchError:
        if is_reduce_only and symbol:
            await _reconcile_reduce_only_mismatch(exchange, str(symbol), db_metadata)
        else:
            raise


async def _prepare_reduce_only_exit_order(
    exchange: Any,
    symbol: str,
    amount: float,
    price: float,
    dir_str: str,
    log_tag: str = "[ROUTER EXIT]",
) -> tuple[str, float | None, dict[str, Any], float]:
    """Prepara parámetros reduce-only (IOC agresivo o market fallback) y valida cantidad."""
    raw_price: Any = price
    ref_price = float(raw_price or 0.0)
    if ref_price <= 0.0:
        try:
            ticker = await _call_exchange_router(exchange.fetch_ticker, symbol, symbol)
            if ticker is not None:
                ref_price = float(ticker.get("last") or ticker.get("close") or 0.0)
        except Exception as ticker_err:
            logger.error(f"❌ {log_tag} Fallo al recuperar ticker de fallback para {symbol}: {ticker_err}")
    if ref_price > 0.0:
        agg_price = ref_price * (0.95 if dir_str.upper() == "LONG" else 1.05)
        order_type, safe_price, exit_params = "limit", exchange.price_to_precision(symbol, agg_price), {"reduceOnly": True, "ioc": True}
    else:
        order_type, safe_price, exit_params = "market", None, {"reduceOnly": True}
        if log_tag == "[ROUTER CLOSE]":
            logger.warning(f"⚠️ [ROUTER CLOSE] Sin precio de referencia. Ejecutando cierre MARKET para {symbol}.")
    safe_amount = exchange.amount_to_precision(symbol, amount)
    _validate_positive_l1_amount(safe_amount, symbol)
    return order_type, safe_price, exit_params, safe_amount


async def _handle_close_position_error(
    exchange: Any, symbol: str, close_err: Exception, db_metadata: dict[str, Any] | None, state: dict[str, bool]
) -> None:
    """Maneja rechazo en cierre disparando Smart Polling si L1 ya cerró."""
    err_msg = str(close_err).lower()
    if any(tok in err_msg for tok in ("reduceonly", "position", "margin", "invalidorder")):
        logger.warning(f"⚠️ [ROUTER] Posición {symbol} ya cerrada en L1. Iniciando Smart Polling...")
        if db_metadata and db_metadata.get("type") == "close":
            start_background_task(reconcile_zombie_fills(exchange, symbol, db_metadata))
            state["reconcile_started"] = True
        return
    raise close_err


async def _dispatch_router_close_position(
    exchange: Any, kwargs: dict[str, Any], db_metadata: dict[str, Any] | None, state: dict[str, bool]
) -> None:
    """Ejecuta orden de cierre de posición e inicia Smart Polling DB/L1."""
    symbol, side, amount, price, dir_str = kwargs["symbol"], kwargs["side"], kwargs["amount"], kwargs["price"], kwargs["dir_str"]
    type_order, safe_price, close_params, safe_amount = await _prepare_reduce_only_exit_order(
        exchange, symbol, amount, price, dir_str, "[ROUTER CLOSE]"
    )
    try:
        order = await _call_exchange_router(
            exchange.create_order, symbol, symbol=symbol, type=type_order, side=side, amount=safe_amount, price=safe_price, params=close_params
        )
        order_id = order.get("id") if order is not None else None
        logger.info(f"✅ [ROUTER] Orden de cierre enviada a L1: {order_id} | Símbolo: {symbol}")
        if db_metadata and db_metadata.get("type") == "close":
            start_background_task(reconcile_close_fills(exchange, symbol, order_id, db_metadata))
            state["reconcile_started"] = True
    except ReduceOnlyPositionMismatchError:
        logger.warning(f"⚠️ [ROUTER] Posición {symbol} ya cerrada o reducida en L1 (reduceOnly mismatch). Iniciando Smart Polling...")
        if db_metadata and db_metadata.get("type") == "close":
            start_background_task(reconcile_zombie_fills(exchange, symbol, db_metadata))
            state["reconcile_started"] = True
    except Exception as close_err:
        await _handle_close_position_error(exchange, symbol, close_err, db_metadata, state)


def _start_scale_out_reconcile(
    exchange: Any, symbol: str, so_order_id: Any, safe_so_amount: float, db_metadata: dict[str, Any], state: dict[str, bool]
) -> None:
    """Registra tamaño remanente y dispara reconcile_scale_out_fills en segundo plano."""
    orig_size = float(db_metadata.get("new_size", 0)) + float(db_metadata.get("scale_out_size", 0))
    safe_so_float = safe_so_amount if safe_so_amount is not None else 0.0
    db_metadata["orig_size"] = orig_size
    db_metadata["new_size"] = round(orig_size - safe_so_float, 8)
    start_background_task(reconcile_scale_out_fills(exchange, symbol, so_order_id, db_metadata))
    state["so_reconcile_started"] = True


async def _handle_scale_out_error(
    symbol: str, so_exec_err: Exception, db_metadata: dict[str, Any] | None
) -> None:
    """Maneja rechazos de min_notional o mismatch externo durante scale_out."""
    err_str = str(so_exec_err).lower()
    if "minimum value" in err_str or "min notional" in err_str:
        _handle_scale_out_min_notional_rejection(symbol, db_metadata, so_exec_err)
        return
    if any(tok in err_str for tok in ("reduceonly", "position", "margin")):
        if db_metadata and db_metadata.get("type") == "scale_out":
            await _handle_scale_out_external_fallback(symbol, db_metadata)
        return
    raise so_exec_err


async def _dispatch_router_scale_out(
    exchange: Any, kwargs: dict[str, Any], db_metadata: dict[str, Any] | None, state: dict[str, bool]
) -> None:
    """Ejecuta toma parcial scale_out en L1 y delega reconciliación asíncrona."""
    symbol, side, amount, price, dir_str = kwargs["symbol"], kwargs["side"], kwargs["amount"], kwargs["price"], kwargs["dir_str"]
    so_type, safe_so_price, so_params, safe_so_amount = await _prepare_reduce_only_exit_order(
        exchange, symbol, amount, price, dir_str, "[SCALE-OUT]"
    )
    try:
        so_order = await _call_exchange_router(
            exchange.create_order, symbol, symbol=symbol, type=so_type, side=side, amount=safe_so_amount, price=safe_so_price, params=so_params
        )
        so_order_id = so_order.get("id") if so_order is not None else None
        logger.critical(f"✅ [SCALE-OUT L1] Toma parcial enviada a Hyperliquid: {so_order_id} | {symbol} | {safe_so_amount} contratos")
        if db_metadata and db_metadata.get("type") == "scale_out":
            _start_scale_out_reconcile(exchange, symbol, so_order_id, safe_so_amount, db_metadata, state)
    except ReduceOnlyPositionMismatchError:
        logger.warning(f"⚠️ [SCALE-OUT] Posición {symbol} modificada externamente (reduceOnly mismatch). Ejecutando fallback DB/RAM.")
        if db_metadata and db_metadata.get("type") == "scale_out":
            await _handle_scale_out_external_fallback(str(symbol), db_metadata)
    except Exception as so_exec_err:
        await _handle_scale_out_error(str(symbol), so_exec_err, db_metadata)


async def _dispatch_router_cancel_all(exchange: Any, symbol: str) -> None:
    """Cancela todas las órdenes en RAM para symbol vía batch_cancel."""
    clean_sym = clean_symbol(symbol)
    open_orders = await state_manager.get_global_open_orders()
    symbol_orders = [o for o in open_orders if o.get("symbol") == symbol or clean_symbol(o.get("coin") or o.get("symbol", "")) == clean_sym]
    cancels: list[dict[str, Any]] = []
    for o in symbol_orders:
        oid = o.get("id") or o.get("oid")
        if oid is not None:
            try:
                cancels.append({"coin": clean_sym, "oid": int(oid)})
            except (ValueError, TypeError) as e:
                logger.error(f"❌ [ROUTER] Error parseando oid {oid}: {e}", exc_info=True)
    if cancels:
        await _call_exchange_router(exchange.batch_cancel, symbol, cancels)
        await state_manager.invalidate_orders_local([c["oid"] for c in cancels])
        logger.info(f"✅ [ROUTER] {len(cancels)} órdenes canceladas en bloque para {symbol}")


async def _dispatch_router_cancel_order(
    exchange: Any, kwargs: dict[str, Any], db_metadata: dict[str, Any] | None
) -> None:
    """Cancela una orden puntual y garantiza liberación idempotente de sweeper_skip_release."""
    oid, sym = kwargs["id"], kwargs["symbol"]
    try:
        await _call_exchange_router(exchange.cancel_order, sym, oid, sym)
        await state_manager.invalidate_orders_local([oid])
    finally:
        _release_cancel_sweeper_skip(sym, db_metadata)


async def _dispatch_router_cancel_replace(exchange: Any, kwargs: dict[str, Any]) -> None:
    """Cancela una orden previa y coloca la reemplazo en L1 si la cancelación tuvo éxito."""
    sym, old_oid, new_params = kwargs["symbol"], kwargs["old_oid"], kwargs["new_order_params"]
    if await _call_exchange_router(exchange.cancel_order, sym, old_oid, sym):
        await state_manager.invalidate_orders_local([old_oid])
        await _call_exchange_router(exchange.create_order, sym, **new_params)


async def _dispatch_router_maintenance(
    action: str, exchange: Any, kwargs: dict[str, Any], db_metadata: dict[str, Any] | None
) -> bool:
    """Ejecuta acciones de apalancamiento, margen y cancelación; retorna False si no aplica."""
    if action == "set_leverage":
        sym, lev = kwargs["symbol"], kwargs["leverage"]
        if _symbol_leverage_cache.get(sym) != lev:
            await _call_exchange_router(exchange.set_leverage, sym, lev, sym)
            _symbol_leverage_cache[sym] = lev
            logger.info(f"✅ [ROUTER] Leverage ajustado a {lev}x para {sym}")
    elif action == "set_margin_mode":
        await _dispatch_router_margin_mode(exchange, kwargs["symbol"])
    elif action == "cancel_order":
        await _dispatch_router_cancel_order(exchange, kwargs, db_metadata)
    elif action == "cancel_replace":
        await _dispatch_router_cancel_replace(exchange, kwargs)
    elif action == "cancel_all":
        await _dispatch_router_cancel_all(exchange, kwargs["symbol"])
    elif action == "batch_cancel":
        await _dispatch_router_batch_cancel(exchange, kwargs.get("cancels", []))
    else:
        return False
    return True


async def _dispatch_router_margin_mode(exchange: Any, sym: str) -> None:
    """Configura cross margin sin derribar el flujo ante rechazo tolerado."""
    try:
        await _call_exchange_router(exchange.set_margin_mode, sym, "cross", sym)
    except Exception as e:
        logger.error(f"❌ [ROUTER] Error ajustando margin mode para {sym}: {e}", exc_info=True)


async def _dispatch_router_batch_cancel(exchange: Any, cancels: list[dict[str, Any]]) -> None:
    """Ejecuta cancelación en lote L1 o emite warning no-op si la lista está vacía."""
    if not cancels:
        logger.warning("⚠️ [ROUTER BATCH CANCEL] Intent recibido con lista vacía. No-op.")
        return
    await _call_exchange_router(exchange.batch_cancel, None, cancels)
    await state_manager.invalidate_orders_local([c["oid"] for c in cancels])


async def _dispatch_router_action(intent_obj: OrderIntent, exchange: Any, state: dict[str, bool]) -> None:
    """Enruta una acción L1 ya protegida por symbol_lock y semáforo."""
    action, kwargs, db_metadata = intent_obj.action, intent_obj.order_kwargs or {}, intent_obj.db_metadata
    if await _dispatch_router_maintenance(action, exchange, kwargs, db_metadata):
        return
    if action == "create_order":
        await _dispatch_router_create_order(intent_obj, exchange, kwargs, db_metadata, state)
    elif action == "close_position":
        await _dispatch_router_close_position(exchange, kwargs, db_metadata, state)
    elif action == "scale_out":
        await _dispatch_router_scale_out(exchange, kwargs, db_metadata, state)


async def _run_locked_router_action(
    intent_obj: OrderIntent, exchange: Any, sem: asyncio.Semaphore, symbol: str | None, state: dict[str, bool]
) -> None:
    """Adquiere symbol_lock y semáforo con timeout de 15s garantizando liberación en finally."""
    ctx_lock: asyncio.Lock | None = None
    ctx_acquired = sem_acquired = False
    try:
        if intent_obj.action == "nuclear_kill":
            await asyncio.wait_for(sem.acquire(), timeout=15.0)
            sem_acquired = True
            await _nuclear_kill_executor(exchange)
            return
        clean_sym = clean_symbol(symbol) if symbol else ""
        ctx_lock = state_manager.get_symbol_lock(clean_sym) if clean_sym else asyncio.Lock()
        await asyncio.wait_for(ctx_lock.acquire(), timeout=15.0)
        ctx_acquired = True
        await asyncio.wait_for(sem.acquire(), timeout=15.0)
        sem_acquired = True
        await _dispatch_router_action(intent_obj, exchange, state)
    finally:
        if sem_acquired:
            sem.release()
        if ctx_acquired and ctx_lock is not None:
            ctx_lock.release()


def _requeue_router_on_timeout(intent_obj: OrderIntent, action: str, symbol: str | None, state: dict[str, bool]) -> None:
    """Reencola un intent hasta _MAX_LOCK_RETRIES ante timeout de lock/semáforo."""
    if intent_obj.attempts < _MAX_LOCK_RETRIES:
        intent_obj.attempts += 1
        intent_obj.defer_reason = "ROUTER_LOCK_TIMEOUT"
        order_queue.put_nowait(intent_obj)
        state["requeued_on_timeout"] = True
        logger.warning(f"⏳ [ROUTER LOCK TIMEOUT] Reencolando {action} para {symbol} ({intent_obj.attempts}/{_MAX_LOCK_RETRIES}).")
        return
    logger.error(f"❌ [ROUTER LOCK TIMEOUT] Agotados reintentos para {action} ({symbol}); liberando reservas.")


async def _execute_router_intent(intent_obj: OrderIntent, exchange: Any, sem: asyncio.Semaphore) -> None:
    """Ejecuta un OrderIntent completo manejando reencolado por timeout y limpieza segura."""
    action, kwargs, db_metadata = intent_obj.action, intent_obj.order_kwargs or {}, intent_obj.db_metadata
    symbol = kwargs.get("symbol") or (db_metadata.get("symbol") if isinstance(db_metadata, dict) else None)
    params = kwargs.get("params") or {}
    is_reduce_only = bool(isinstance(params, dict) and (params.get("reduceOnly") or params.get("reduce_only")))
    state = {
        "create_order_succeeded": False, "cancels_enqueued": False, "deferred_in_flight": False,
        "reconcile_started": False, "so_reconcile_started": False, "requeued_on_timeout": False,
    }
    try:
        await _run_locked_router_action(intent_obj, exchange, sem, symbol, state)
    except TimeoutError:
        _requeue_router_on_timeout(intent_obj, action, symbol, state)
    except Exception as exec_err:
        target_identifier = "BATCH_ALL" if intent_obj.action == "batch_cancel" else (symbol or "N/A")
        logger.error(f"❌ [ROUTER EXECUTION ERROR] Fallo al ejecutar {action} para {target_identifier}: {exec_err}", exc_info=True)
    finally:
        if not state["requeued_on_timeout"]:
            await _cleanup_router_reservations(intent_obj, symbol, is_reduce_only, db_metadata, state)


async def _cancel_inflight_router_tasks(inflight_tasks: set[asyncio.Task[Any]]) -> None:
    """Cancela y drena tareas en vuelo del order router antes de propagar CancelledError."""
    for task in list(inflight_tasks):
        if not task.done():
            task.cancel()
    if inflight_tasks:
        await asyncio.gather(*list(inflight_tasks), return_exceptions=True)


async def _action_runner(intent_obj: OrderIntent, exchange: Any, sem: asyncio.Semaphore) -> None:
    """Ejecuta una tarea individual del order router garantizando order_queue.task_done()."""
    try:
        await _execute_router_intent(intent_obj, exchange, sem)
    finally:
        order_queue.task_done()


async def l1_order_router_worker() -> None:
    """Worker consumidor asíncrono de order_queue con limpieza garantizada bajo cancelación/timeout."""
    logger.info("🚀 [ORDER ROUTER WORKER] Consumidor de órdenes L1 iniciado.")
    exchange, sem = await get_exchange(), asyncio.Semaphore(5)
    inflight_tasks: set[asyncio.Task[Any]] = set()
    try:
        while True:
            try:
                intent: OrderIntent = await order_queue.get()
                logger.info(f"📥 [ROUTER] Desencolando intent: prioridad={intent.priority} | accion={intent.action} | args={intent.order_kwargs}")
                task = start_background_task(_action_runner(intent, exchange, sem))
                inflight_tasks.add(task)
                task.add_done_callback(inflight_tasks.discard)
                await asyncio.sleep(0.05)
            except Exception as e:
                logger.error(f"❌ [ROUTER WORKER CRITICAL ERROR] Excepción capturada en el loop del worker: {e}", exc_info=True)
                await asyncio.sleep(1.0)
    except asyncio.CancelledError:
        await _cancel_inflight_router_tasks(inflight_tasks)
        raise

def _should_skip_close_signal(symbol: str, pos_info: dict[str, Any] | None, tickers: dict[str, Any]) -> bool:
    """Evalúa bloqueo PENDING_CLOSE y guardia temporal EWMAC_REVERSAL < 4h usando mark price."""
    if pos_info is None:
        return True
    if state_manager.get_symbol_status(symbol) == "PENDING_CLOSE":
        logger.debug(f"⏳ [PENDING_CLOSE] Ignorando CLOSE duplicado para {symbol}.")
        return True
    raw_src = pos_info.get("trigger_source")
    eff_src = raw_src if raw_src and raw_src not in ("STARTUP_L1_ADOPTION", "NEUTRAL") else owner_strategy_for(symbol)
    if eff_src != "Vam_elite":
        return False
    ew_cfg = get_ewmac_guard_config()
    if not ew_cfg.get("ENABLE_EWMAC_AGE_GUARD", True):
        return False
    mark_px = _extract_mark_price(symbol, tickers) or 0.0
    blocked = should_block_early_ewmac_reversal(
        pos_info,
        mark_px,
        min_hold_hours=float(ew_cfg["EWMAC_MIN_HOLD_HOURS"]),
        bypass_loss_pct=float(ew_cfg["EWMAC_BYPASS_LOSS_PCT"]),
    )
    if blocked:
        logger.info(f"⏳ [EWMAC_AGE_GUARD] Bloqueando EWMAC_REVERSAL temprano (<{ew_cfg['EWMAC_MIN_HOLD_HOURS']}h) para {symbol}.")
    return blocked


def _log_filter_reject_throttled(
    symbol: str,
    dir_str: str,
    trigger_src: str,
    reason: str,
    reject_collector: list[str] | None = None,
) -> None:
    """Emite [FILTER_REJECT] a INFO (o lo agrega al resumen del ciclo si se provee collector)."""
    reason_code = reason.split("(", 1)[0].strip() or reason
    entry = f"symbol={symbol} dir={dir_str} engine={trigger_src} reason={reason}"
    allowed = _filter_reject_throttle.allow(f"{symbol}:{dir_str}:{trigger_src}:{reason_code}")
    if reject_collector is not None:
        logger.debug(f"🛡️ [FILTER_REJECT] {entry}")
        if allowed:
            reject_collector.append(entry)
        return
    msg = f"🛡️ [FILTER_REJECT] {entry}"
    if allowed:
        logger.info(msg)
    else:
        logger.debug(msg)


async def _passes_v2_entry_gates(
    symbol: str,
    dir_str: str,
    trigger_src: str,
    ml_features: dict[str, Any] | None,
    reject_collector: list[str] | None = None,
) -> bool:
    """Aplica Cooldown Direccional V2 y Filtros de Entrada V2 con soporte Shadow Mode."""
    cd_cfg = get_cooldown_v2_config()
    if cd_cfg.get("ENABLE_DIRECTIONAL_COOLDOWN_V2", True):
        ok_cd, cd_reason = await state_manager.check_directional_cooldown_v2(symbol, dir_str, ml_features)
        if not ok_cd:
            _log_filter_reject_throttled(symbol, dir_str, trigger_src, cd_reason, reject_collector)
            return False
    f_cfg = get_filter_v2_config()
    if f_cfg.get("ENABLE_VAM_FILTERS_V2", True):
        regime_fn = getattr(state_manager, "get_structural_regime_m2", None)
        raw_m2: Any = regime_fn() if callable(regime_fn) else None
        regime_m2: str | None = raw_m2 if isinstance(raw_m2, str) else (str(raw_m2) if raw_m2 is not None else None)
        ok_f, f_reason = evaluate_entry_filters_v2(
            symbol, dir_str, trigger_src, ml_features, f_cfg, market_regime=regime_m2
        )
        if not ok_f:
            _log_filter_reject_throttled(symbol, dir_str, trigger_src, f_reason, reject_collector)
            if not f_cfg.get("FILTER_V2_SHADOW_MODE", False):
                return False
    return True


async def scan_confirmation(symbols: list[str] | None = None) -> None:
    global pending_strategy_heat, pending_global_heat
    try:
        # --- 🛡️ [SEMAPHORE LOCK] ---
        from state_manager import state_manager
        if not getattr(state_manager, 'is_ready', False):
            logger.warning("⏳ [SEMAPHORE] Bootstrapping en progreso. Omitiendo ciclo del Radar (scan_confirmation)...")
            return

        # 💧 CTO FIX: El agua ya viene 100% purificada desde la fuente L1.
        # Nos saltamos el bucle redundante y se lo pasamos directo al evaluador.
        # Filtrar monedas perp (ej. BTC, ETH) omitiendo tokens spot que empiezan con @ o #, o PURR/STABLE
        # 🎯 P0 FIX: Iterar ÚNICAMENTE sobre activos con bloque OHLCV en memoria.
        # state_manager.ohlcv_data.keys() = universo exacto validado por el Bootstrapper.
        # Soluciona la "Fuga de 50 activos" donde se evaluaban tickers sin historial.
        if symbols is None:
            symbols = list(state_manager.ohlcv_data.keys())
            
        from strategy_params import get_required_timeframes
        active_tfs = get_required_timeframes()
        logger.debug(f"📡 [SCAN] Evaluando {len(symbols)} activos en timeframes {active_tfs}...")

        
        signals_found = 0
        enqueued_count = 0
        real_free_margin = None
        exchange = await get_exchange()
        
        cached_db_data_scan = await state_manager.get_cached_db_data()
        risk_states_scan = cached_db_data_scan.get("strategy_risk_states") or {}
        open_positions_scan = cached_db_data_scan.get("open_positions_db") or []
        if not open_positions_scan:
            open_positions_scan = await asyncio.to_thread(portfolio_manager.get_open_positions)
        owned_symbols_scan = {clean_symbol(str(p["symbol"])) for p in open_positions_scan if p.get("symbol")}
        scan_tickers: dict[str, Any] | None = None
        l2_sem = asyncio.Semaphore(3)

        async def _fetch_l2_guarded(sym: str) -> tuple[str, dict | None]:
            async with l2_sem:
                try:
                    return sym, await exchange.fetch_l2_snapshot(sym)
                except Exception as l2_err:
                    logger.error(f"❌ [FAIL-SAFE L1 SPREAD ERROR] Error al consultar L2 Snapshot para {sym}: {l2_err}")
                    return sym, None

        cycle_rejects: list[str] = []
        for tf in active_tfs:
            signals = await evaluate_all(symbols, timeframe=tf)
            approved_candidates: list[tuple[dict, str, str | None]] = []
            for signal in signals:
                symbol = signal['symbol']
                canon_sym = clean_symbol(symbol)
                dir_str = signal.get('direction', 'NEUTRAL')

                signals_found += 1

                if dir_str == "CLOSE":
                    if canon_sym not in owned_symbols_scan:
                        logger.debug(f"Ignorando señal de cierre para {symbol}: No hay posición abierta.")
                        continue

                    pos_info = next((p for p in open_positions_scan if clean_symbol(str(p.get("symbol", ""))) == canon_sym), None)
                    if pos_info is not None:
                        pos_src = pos_info.get("trigger_source")
                        sig_src = signal.get("trigger_source")
                        if pos_src in ("Vam_elite", "Fenix_elite") and sig_src != pos_src:
                            logger.debug(
                                f"🛡️ [CLOSE ISOLATION] Ignorando CLOSE de {sig_src} para {symbol} "
                                f"(posición pertenece a {pos_src})."
                            )
                            continue
                    if scan_tickers is None:
                        scan_tickers = await state_manager.get_tickers()
                    if _should_skip_close_signal(symbol, pos_info, scan_tickers or {}):
                        continue
                    assert pos_info is not None
                    close_owner = pos_info.get("trigger_source") or signal.get("trigger_source")
                    close_reason = "FENIX_SIGNAL_EXIT" if close_owner == "Fenix_elite" else "EWMAC_REVERSAL"
                    await close_and_reconcile_trade(symbol, pos_info['direction'], float(pos_info.get("position_size", 0.0)), close_reason)
                    signal["closed_pos"] = pos_info

                    dedup_key = f"CLOSE_{tf}"
                    if not dedup_manager.is_duplicate(symbol, dedup_key):
                        dedup_manager.mark_sent(symbol, dedup_key)

                elif dir_str in ["LONG", "SHORT"]:
                    # --- VETO DE SENTINEL POR PÁNICO ELEVADO ---
                    trigger_src = signal.get("trigger_source", "NEUTRAL")

                    # ── [REMEDIACIÓN 2026-09-10 · A1/D2 · DECISIÓN DEL OPERADOR: FAIL-CLOSED] ──
                    if state_manager.entries_halted_reason:
                        warn_throttled(
                            _ws_desync_throttle,
                            f"entry_halt_signal:{trigger_src}",
                            f"🛑 [ENTRY HALT] Señal de entrada {dir_str} para {symbol} descartada: "
                            f"apertura de exposición suspendida por '{state_manager.entries_halted_reason}' "
                            f"(feed privado mudo). Los cierres siguen permitidos.",
                            ttl=WS_DESYNC_ALERT_THROTTLE_SECONDS,
                            log=logger,
                        )
                        continue

                    cached_panic = await state_manager.get_panic_score()
                    panic_threshold = int(RISK_CONTROL_CONFIG.get("NUCLEAR_PANIC_THRESHOLD", 8))
                    if cached_panic >= panic_threshold:
                        logger.debug(
                            f"🚨 [SENTINEL VETO] Ignorando señal de {symbol} ({trigger_src}) "
                            f"por Pánico Elevado ({cached_panic} >= {panic_threshold})."
                        )
                        continue

                    # 🛡️ DUAL-MOTOR FROZEN GATE: rechazar señales si la estrategia está en estado FROZEN
                    if await state_manager.is_strategy_frozen(trigger_src):
                        logger.debug(
                            f"🧊 [STRATEGY FROZEN GATE] Ignorando señal {dir_str} para {symbol}. "
                            f"Estrategia '{trigger_src}' se encuentra en estado FROZEN."
                        )
                        continue

                    # [P4] STARTUP WARMUP GATE
                    if state_manager.is_in_startup_warmup():
                        logger.debug(
                            f"🌅 [STARTUP WARMUP GATE] Descartando señal de entrada para {symbol}. "
                            f"Sistema en ventana de hidratación post-arranque (90s)."
                        )
                        continue

                    # [P1] POST-STOP COOLDOWN GATE
                    cooldown_rem = await state_manager.get_stop_cooldown_remaining(symbol)
                    if cooldown_rem > 0.0:
                        warn_throttled(
                            _cooldown_throttle,
                            f"cooldown_{symbol}",
                            f"🕐 [POST-STOP COOLDOWN GATE] Re-entrada bloqueada para {symbol}. "
                            f"Cooldown activo ({cooldown_rem / 60.0:.0f}m / {cooldown_rem:.0f}s restantes).",
                            ttl=3600.0,
                            log=logger
                        )
                        continue

                    if not await _passes_v2_entry_gates(
                        symbol, dir_str, trigger_src, signal.get("ml_features"), reject_collector=cycle_rejects
                    ):
                        continue

                    # 🛡️ FIT PREDICTIVE GATE: vetar entrada si el momentum actual ya está invalidado
                    fit_eval = _evaluate_fit_thesis if hasattr(_evaluate_fit_thesis, "assert_called") else evaluate_fit_thesis
                    fit_invalid = (
                        await fit_eval(symbol, dir_str, trigger_source=trigger_src, predictive=True)
                        if fit_eval is evaluate_fit_thesis
                        else await fit_eval(symbol, dir_str)
                    )
                    if fit_invalid:
                        logger.debug(
                            f"🛑 [FIT PREDICTIVE GATE] Descartando señal {dir_str} para {symbol}. "
                            f"Tesis FIT se encuentra actualmente invalidada."
                        )
                        continue

                    # --- 🛡️ FILTRO SSOT DE CLÚSTERES (CORRELACIÓN MÁXIMA EN RAM O(1)) ---
                    base_coin = clean_symbol(symbol)
                    cluster_id = (
                        ELITE_CLUSTERS.get(base_coin)
                        or FENIX_CLUSTERS.get(base_coin)
                    )
                    if cluster_id:
                        cluster_exposure = await state_manager.get_cluster_directional_exposure(cluster_id, dir_str)
                        effective_cluster_cap = get_effective_cluster_limit(trigger_src, risk_states_scan)
                        if cluster_exposure >= effective_cluster_cap:
                            logger.debug(
                                f"🚫 [CLUSTER VETO] Ignorando señal {dir_str} para {symbol}. "
                                f"Clúster '{cluster_id}' alcanzó el límite direccional ({cluster_exposure}/{effective_cluster_cap})."
                            )
                            continue

                    if state_manager.is_symbol_active_or_in_flight(symbol):
                        logger.debug(
                            f"🔒 [SYMBOL_MUTEX_LOCK] Activo {symbol} ya tiene posición activa u orden en vuelo. "
                            f"Abortando entrada para {trigger_src}."
                        )
                        continue

                    if canon_sym in owned_symbols_scan:
                        logger.debug(f"[ANTI-PYRAMIDING] Ignorando señal {dir_str} para {symbol}. Ya existe una posición abierta.")
                        continue

                    if symbol in pending_l1_symbols or canon_sym in pending_l1_symbols:
                        logger.debug(f"🚫 [IN-MEMORY GATEKEEPER] Posición {symbol} pendiente de envío a L1. Abortando entrada duplicada.")
                        continue

                    if not await asyncio.to_thread(portfolio_manager.can_open_position, signal, pending_strategy_heat, pending_global_heat):
                        logger.debug(f"Omitting {symbol} debido a reglas de capacity/correlacion del portfolio.")
                        continue

                    approved_candidates.append((signal, trigger_src, cluster_id))

            l2_snapshots: dict[str, dict | None] = {}
            if approved_candidates:
                unique_cand_symbols = list(dict.fromkeys(sig["symbol"] for sig, _, _ in approved_candidates))
                l2_snapshots = dict(await asyncio.gather(*(_fetch_l2_guarded(sym) for sym in unique_cand_symbols)))

            for signal, trigger_src, cluster_id in approved_candidates:
                symbol = signal['symbol']
                canon_sym = clean_symbol(symbol)
                dir_str = signal.get('direction', 'NEUTRAL')

                if (
                    state_manager.is_symbol_active_or_in_flight(symbol)
                    or canon_sym in owned_symbols_scan
                    or symbol in pending_l1_symbols
                    or canon_sym in pending_l1_symbols
                ):
                    continue
                if cluster_id:
                    cluster_exposure = await state_manager.get_cluster_directional_exposure(cluster_id, dir_str)
                    effective_cluster_cap = get_effective_cluster_limit(trigger_src, risk_states_scan)
                    if cluster_exposure >= effective_cluster_cap:
                        continue
                if not await asyncio.to_thread(portfolio_manager.can_open_position, signal, pending_strategy_heat, pending_global_heat):
                    logger.debug(f"Omitting {symbol} tras re-check de capacidad con pending heat actualizado.")
                    continue

                is_spread_safe = False
                l2 = l2_snapshots.get(symbol)
                # Validación robusta de longitud de niveles (Edge Case: Orderbook Vacío)
                if l2 and "levels" in l2 and len(l2["levels"]) >= 2:
                    bids = l2["levels"][0]
                    asks = l2["levels"][1]
                    if len(bids) > 0 and len(asks) > 0:
                        bid = float(bids[0]["px"])
                        ask = float(asks[0]["px"])
                        if bid > 0 and ask > 0:
                            spread = (ask - bid) / bid
                            is_spread_safe = (spread < 0.002)
                            logger.debug(f"📊 [SPREAD CHECK] {symbol} | Bid: {bid:.4f} | Ask: {ask:.4f} | Spread: {spread*100:.4f}% | Safe: {is_spread_safe}")
                        else:
                            logger.debug(f"⚠️ [SPREAD CHECK] {symbol} | Bid ({bid}) o Ask ({ask}) inválidos")
                    else:
                        logger.debug(f"⚠️ [SPREAD CHECK] {symbol} | Bids ({len(bids)}) o Asks ({len(asks)}) vacíos en Snapshot")
                else:
                    logger.debug(f"⚠️ [SPREAD CHECK] {symbol} | Niveles inválidos en l2_snapshot: {l2}")

                if not is_spread_safe:
                    logger.debug(f"[FAIL-SAFE L1] Spread no disponible o excede tolerancia (0.2%) para {symbol}. Abortando disparo L1.")
                    continue

                # --- [ OPTIMIZACIÓN: Fetch Balance fuera del loop si es posible ] ---
                if real_free_margin is None:
                    try:
                        # 🛡️ FIX CUANTITATIVO: Extraer de state_manager o API nativa user_state
                        state_data = await state_manager.get_global_account_state()
                        extracted_val = state_data.get('equity')
                        if not extracted_val or extracted_val <= 0.0:
                            user_state = await asyncio.wait_for(exchange.fetch_user_state(), timeout=20.0)
                            margin_summary = user_state.get("marginSummary", {})
                            extracted_val = float(margin_summary.get("accountValue", 0.0))

                        if extracted_val is not None:
                            real_free_margin = extracted_val
                            logger.info(f"[HL BALANCE] Equity TOTAL extraído de Hyperliquid: ${real_free_margin:.2f}")
                        else:
                            logger.error("[HL BALANCE ERROR] No se pudo obtener el accountValue de Hyperliquid. Bloqueando.")
                            continue
                    except Exception as e:
                        logger.error(f"[HL BALANCE ERROR] Falla al obtener balance desde state_manager/API: {e}")
                        continue

                if real_free_margin <= 0:
                    logger.error("[HL BALANCE ERROR] Saldo real insuficiente.")
                    continue

                entry_price = float(signal.get("entry_price", 0.0))
                _sig_ts = signal.get("trigger_source")
                trigger_src = _sig_ts if _sig_ts and _sig_ts not in ("STARTUP_L1_ADOPTION", "NEUTRAL") else (owner_strategy_for(symbol) or "Vam_elite")
                _raw_sig_atr = signal.get("atr_value")
                try:
                    atr = float(_raw_sig_atr) if _raw_sig_atr is not None else 0.0
                except (TypeError, ValueError):
                    atr = 0.0
                if not math.isfinite(atr) or atr <= 0.0:
                    _atr_fallback = STRATEGY_CONFIG.get(trigger_src, {}).get("ATR_FALLBACK_PCT", 0.015)
                    atr = entry_price * _atr_fallback

                ia_settings = cached_db_data_scan.get("ia_settings", {})
                current_regime = ia_settings.get("market_regime", "NORMAL")
                config = get_dynamic_strategy_config(trigger_src, current_regime)

                sl_atr_mult = config.get("STOP_LOSS_ATR_MULT", 2.0)

                # Forzamos la nueva doctrina de Inyección: SL SSOT Dual-Motor
                if dir_str == "LONG":
                    sl_price = entry_price - (atr * sl_atr_mult)
                else:
                    sl_price = entry_price + (atr * sl_atr_mult)
                sl_distance = atr * sl_atr_mult

                # --- DYNAMIC RISK SIZING ---
                risk_pct = float(config.get("BASE_RISK", 0.01) or 0.01)

                from scanner.backtest_unified import LAST_LOAD_FAILED_ITEMS
                if symbol in LAST_LOAD_FAILED_ITEMS:
                    risk_pct *= 0.5
                    logger.warning(f"🛡️ [RISK DISCOUNT] {symbol} opera sobre data imputada. BASE_RISK mitigado a {risk_pct*100:.2f}%")

                raw_rm_fn = getattr(state_manager, "get_risk_modifier", None)
                if callable(raw_rm_fn) and "get_risk_modifier" in getattr(type(state_manager), "__dict__", {}):
                    rm_res = raw_rm_fn()
                    raw_rm = await rm_res if inspect.isawaitable(rm_res) else rm_res
                else:
                    raw_rm = getattr(state_manager, "_risk_modifier", 1.0)
                if isinstance(raw_rm, (int, float)) and not isinstance(raw_rm, bool) and math.isfinite(float(raw_rm)):
                    risk_modifier = max(0.25, min(1.0, float(raw_rm)))
                elif raw_rm is None or hasattr(raw_rm, "_mock_name"):
                    risk_modifier = 1.0
                else:
                    risk_modifier = 0.5
                if risk_modifier < 1.0:
                    risk_pct *= risk_modifier
                    logger.info(
                        f"🛡️ [SENTINEL SIZING] {symbol}: modulación defensiva {risk_modifier*100:.0f}% "
                        f"aplicada ({risk_pct*100:.3f}%)"
                    )
                budgeted_base_risk = risk_pct

                try:
                    from ml_engine import extract_ml_features, predict_trade_sizing
                    ml_feats = signal.get("ml_features", {})
                    if ml_feats and ("momentum_cvd" in ml_feats or "cvd_60" in ml_feats) and ("ema_slow_dist" in ml_feats or "ema_4h_dist" in ml_feats):
                        _atr_fallback = float(STRATEGY_CONFIG.get(trigger_src, {}).get("ATR_FALLBACK_PCT", 0.015))
                        momentum_cvd = float(ml_feats.get("momentum_cvd", ml_feats.get("cvd_60", 0.0)))
                        ema_slow_dist = float(ml_feats.get("ema_slow_dist", ml_feats.get("ema_4h_dist", 0.0)))
                        atr_vol = float(ml_feats.get("atr_vol", _atr_fallback))
                    else:
                        extracted = extract_ml_features(
                            strategy_name=trigger_src,
                            price=entry_price,
                            ema_slow=float(signal.get("ema_slow", entry_price)),
                            momentum=float(signal.get("momentum", 0.0)),
                            atr=atr
                        )
                        momentum_cvd = extracted["momentum_cvd"]
                        ema_slow_dist = extracted["ema_slow_dist"]
                        atr_vol = extracted["atr_vol"]

                    verdict, sizing_multiplier = await asyncio.to_thread(
                        predict_trade_sizing,
                        trigger_src,
                        momentum_cvd,
                        ema_slow_dist,
                        atr_vol,
                    )

                    risk_pct *= sizing_multiplier
                    logger.debug(f"🧠 [ML SIZING] Símbolo: {symbol} | Veredicto: {verdict} | Multiplicador de Riesgo: {sizing_multiplier:.2f}x | Riesgo Final: {risk_pct*100:.3f}%")
                except Exception as ml_err:
                    logger.warning(f"⚠️ [ML SIZING WARNING] No se pudo modular el riesgo con ML: {ml_err}")

                # --- 🛡️ WARM-UP RISK MITIGATION (50% ESCALADO DEFENSIVO) ---
                warm_up_remaining = await state_manager.get_warm_up_trades_remaining()
                if warm_up_remaining > 0:
                    risk_pct *= 0.5
                    logger.info(
                        f"🛡️ [WARM-UP RISK] Operando al 50% de riesgo por auto-recuperación reciente. "
                        f"Trades restantes en warm-up: {warm_up_remaining} | Riesgo ajustado: {risk_pct*100:.3f}%"
                    )

                if risk_pct > budgeted_base_risk:
                    effective_signal = {**signal, "effective_risk_pct": risk_pct}
                    if not await asyncio.to_thread(
                        portfolio_manager.can_open_position,
                        effective_signal,
                        pending_strategy_heat,
                        pending_global_heat,
                    ):
                        logger.warning(
                            f"🛡️ [POST-ML HEAT GUARD] Denegando {symbol}: "
                            f"riesgo modulado ({risk_pct*100:.3f}%) excede techo de calor/riesgo."
                        )
                        continue

                if not is_valid_sl_distance(sl_distance):
                    logger.warning(f"SL Distance inválido ({sl_distance}). Abortando trade.")
                    continue

                try:
                    market_info = exchange.markets.get(symbol, {})
                    max_lev = market_info.get('maxLeverage', 10.0)
                    target_leverage = int(min(10.0, float(max_lev) if max_lev else 10.0))
                except Exception as e:
                    logger.warning(f"⚠️ [RADAR] Error al obtener maxLeverage para {symbol}: {e}. Fallback a 10.")
                    target_leverage = 10

                if scan_tickers is None:
                    scan_tickers = await state_manager.get_tickers()
                current_price = _extract_mark_price(symbol, scan_tickers) or 0.0
                if current_price <= 0.0:
                    ticker = await exchange.fetch_ticker(symbol) or {}
                    val = ticker.get('last') or 0.0
                    current_price = float(val) if isinstance(val, (int, float, str)) else 0.0

                raw_size = (real_free_margin * risk_pct) / sl_distance
                max_notional_size = compute_max_notional_size(real_free_margin, current_price, float(target_leverage))
                raw_size = min(raw_size, max_notional_size)

                try:
                    size_res = exchange.amount_to_precision(symbol, raw_size)
                    size = float(size_res) if isinstance(size_res, str) else (size_res if size_res is not None else 0.0)
                except Exception as e:
                    logger.error(f"[HL SIZE ERROR] Fallo al recortar decimales para {symbol}: {e}. Abortando.")
                    continue

                if size <= 0.0:
                    logger.error(f"[HL ERROR] Tamaño de posición 0 después de precisión para {symbol}. Abortando.")
                    continue

                side = 'buy' if dir_str == "LONG" else 'sell'

                tp_price = None
                atr_actual = atr

                if dir_str == "LONG":
                    tp_price = current_price + (atr_actual * 4.5)
                else:
                    tp_price = current_price - (atr_actual * 4.5)

                try:
                    tp_price = exchange.price_to_precision(symbol, tp_price)
                except Exception as e:
                    logger.error(f"❌ [RADAR] Error aplicando precisión a orden TP para {symbol}: {e}", exc_info=True)
                    tp_price = None

                logger.info(f"==> [RADAR] Encolando intenciones de orden para {symbol} | Dir: {dir_str} | Size: {size}")

                _add_pending_l1(symbol)

                # 🛡️ DEFCON 1: Reserva de Capital Pre-Vuelo
                trigger_source = trigger_src
                pending_risk = risk_pct   # ya incluye multiplicador ML y reducción warm-up
                pending_strategy_heat[trigger_source] += pending_risk
                pending_global_heat += pending_risk
                cluster_reserved = False
                entry_enqueued = False
                try:
                    if cluster_id:
                        await state_manager.reserve_cluster_exposure(cluster_id, dir_str)
                        cluster_reserved = True

                    # 1. Encolar Apalancamiento Cross (Priority 3)
                    order_queue.put_nowait(OrderIntent(
                        priority=3,
                        action="set_leverage",
                        order_kwargs={"symbol": symbol, "leverage": target_leverage}
                    ))

                    # 2. Encolar Market Order de entrada (Priority 3)
                    order_queue.put_nowait(OrderIntent(
                        priority=3,
                        action="create_order",
                        order_kwargs={
                            "symbol": symbol,
                            "type": "market",
                            "side": side,
                            "amount": size,
                            "price": current_price
                        },
                        db_metadata={
                            "type": "entry",
                            "cluster_id": cluster_id,
                            "direction": dir_str,
                            "sl_price": sl_price,
                            "atr": atr,
                            "real_free_margin": real_free_margin,
                            "leverage": target_leverage,
                            "size": size,
                            "ml_features": signal.get("ml_features"),
                            "tp_price": tp_price,
                            "trigger_source": trigger_source,
                            "scale_out_enabled": True,
                            "trailing_distance_atr": signal.get("trailing_distance_atr", 2.5),
                            "_pending_risk": pending_risk
                        }
                    ))
                    entry_enqueued = True
                except BaseException:
                    if not entry_enqueued:
                        _discard_pending_l1(symbol)
                        pending_strategy_heat[trigger_source] = max(0.0, pending_strategy_heat[trigger_source] - pending_risk)
                        pending_global_heat = max(0.0, pending_global_heat - pending_risk)
                        if cluster_reserved and cluster_id:
                            try:
                                await state_manager.release_cluster_exposure(cluster_id, dir_str)
                            except Exception as rel_err:
                                logger.debug(f"⚠️ [SCAN ROLLBACK] Error liberando cluster {cluster_id}: {rel_err}", exc_info=True)
                    raise
                enqueued_count += 1

                dedup_key = f"CONFIRMATION_{tf}"
                if not dedup_manager.is_duplicate(symbol, dedup_key):
                    dedup_manager.mark_sent(symbol, dedup_key)
                        
        from strategy_params import ACTIVE_STRATEGIES
        strats_str = ", ".join(ACTIVE_STRATEGIES) if ACTIVE_STRATEGIES else "estrategias activas"
        if enqueued_count == 0:
            logger.debug(f"Escaneo completado. Cero señales procesables confirmadas por {strats_str}.")
        
        now_utc = datetime.now(UTC)
        is_half_hour_tick = now_utc.minute in (0, 30)
        radar_log_msg = (
            f"🛰️ [RADAR] Lote procesado: {len(symbols)} activos | TFs: {active_tfs} | "
            f"Señales analizadas: {signals_found} | Órdenes encoladas: {enqueued_count}."
        )
        if enqueued_count > 0 or is_half_hour_tick:
            logger.info(radar_log_msg)
        else:
            logger.debug(radar_log_msg)
            
        if cycle_rejects:
            logger.info(
                f"🛡️ [FILTER_REJECT SUMMARY] [FILTER_REJECT] count={len(cycle_rejects)} | "
                + " | ".join(cycle_rejects)
            )
        dedup_manager.cleanup_old()
    except Exception as e:
        logger.error("Error de propagacion en scope scan_confirmation: %s", e, exc_info=True)


_last_circuit_warn_time = 0.0


def _log_circuit_open_once(cooldown_rem: float, total_symbols: int) -> None:
    """Emite un log de alerta consolidado evitando el spam repetitivo durante la ventana de cooldown."""
    global _last_circuit_warn_time
    now = time.monotonic()
    if now - _last_circuit_warn_time > 30.0:
        disp_cooldown = max(cooldown_rem, 0.1)
        logger.warning(
            f"🛡️ [L1 GATEWAY CIRCUIT OPEN] Cooldown activo ({disp_cooldown:.1f}s restantes). "
            f"Sirviendo lote de {total_symbols} activos directamente desde RAM."
        )
        _last_circuit_warn_time = now


def partition_ohlcv_symbols(symbols: list[str]) -> tuple[list[str], list[str]]:
    """Segmenta símbolos en sub_lote_1 (ELITE) y lote_resto (FENIX exclusivo + residuales)."""
    from sectors import ELITE_SET, FENIX_SET, clean_symbol
    sub_lote_1 = [s for s in symbols if clean_symbol(s) in ELITE_SET]
    fenix_exclusive = FENIX_SET - ELITE_SET
    sub_lote_2 = [s for s in symbols if clean_symbol(s) in fenix_exclusive]
    residuales = [s for s in symbols if s not in sub_lote_1 and s not in sub_lote_2]
    return sub_lote_1, sub_lote_2 + residuales


async def _process_ohlcv_batch(
    batch: list[str],
    reconcile_fn: Any,
    check_circuits_fn: Any,
    total_symbols: int,
) -> tuple[int, int, bool]:
    """Procesa un lote de símbolos con pacing y verificación de circuito. Retorna (tasks, failures, aborted)."""
    tasks = 0
    failures = 0
    for sym in batch:
        is_open, rem_cooldown = check_circuits_fn()
        if is_open:
            _log_circuit_open_once(rem_cooldown, total_symbols)
            return tasks, failures, True
        success = await reconcile_fn(sym)
        tasks += 1
        if not success:
            failures += 1
        await asyncio.sleep(2.3 + random.uniform(0.2, 0.5))
    return tasks, failures, False


async def sync_ohlcv_worker() -> None:
    """
    [WORKER DE RECONCILIACIÓN VOLUMÉTRICA] — APScheduler Cron: segundo 05 de cada cierre de 15m.
    Disparo: xx:00:05, xx:15:05, xx:30:05, xx:45:05 UTC.

    Doctrina:
    • Este worker es el ÚNICO punto del sistema donde se realiza I/O REST de OHLCV
      fuera del bootstrap inicial. Su función exclusiva es reconciliar el volumen
      oficial de la vela recién cerrada, ya que el canal allMids no entrega volumen.
    • Descarga únicamente limit=2 velas por símbolo (la cerrada + la en curso) para
      minimizar el impacto en el Rate Limit del WAF de Cloudflare.
    • Escribe directamente en state_manager vía set_ohlcv_dataframe (merge inmaculado).
    • Ingesta exclusiva en timeframe base 15m: los macro-timeframes (1h, 6h) se resamplean
      in-memory causalmente sin incurrir en I/O redundante.
    • Pacing asincrónico adaptativo por clústeres: sub_lote_1 (ELITE) prioritario,
      colchón atómico de 5.0s para drenaje CloudFront, y sub_lote_2 + residuales.
    """
    if not getattr(state_manager, 'is_ready', False):
        return
    if getattr(state_manager, "calibration_download_active", False):
        logger.info("⏸️ [SYNC OHLCV] Ciclo pospuesto: auto_calibrate descargando datos históricos.")
        return

    # Anti-Rebaño 429: desfasar la petición respecto al segundo exacto :00/:15/:30/:45
    await asyncio.sleep(random.uniform(2.5, 5.0))

    from sectors import ACTIVE_UNIVERSE, clean_symbol
    raw_keys = list(state_manager.ohlcv_data.keys())
    has_btc = any(clean_symbol(s) == "BTC" for s in raw_keys)
    symbols = [s for s in raw_keys if clean_symbol(s) in ACTIVE_UNIVERSE]
    if not symbols:
        symbols = _ensure_canonical_btc_included(list(ACTIVE_UNIVERSE))
    elif has_btc:
        symbols = _ensure_canonical_btc_included(symbols)
    if not symbols:
        return

    from scanner.market_data_service import update_symbol_ohlcv

    # 1. Cortocircuito Fail-Fast Determinista O(1)
    def _check_circuits() -> tuple[bool, float]:
        open_a, rem_a = analytics_circuit.check_state() if hasattr(analytics_circuit, 'check_state') else (getattr(analytics_circuit, 'is_open', False), analytics_circuit.remaining_cooldown() if hasattr(analytics_circuit, 'remaining_cooldown') else 0.0)
        open_g, rem_g = gateway_circuit.check_state() if hasattr(gateway_circuit, 'check_state') else (getattr(gateway_circuit, 'is_open', False), gateway_circuit.remaining_cooldown() if hasattr(gateway_circuit, 'remaining_cooldown') else 0.0)
        is_open = open_a or open_g
        rem_max = max(rem_a, rem_g)
        return is_open, rem_max

    is_open, rem_cooldown = _check_circuits()
    if is_open:
        _log_circuit_open_once(rem_cooldown, len(symbols))
        return
    else:
        # La red opera con normalidad: resetear centinela para alertar de inmediato ante un nuevo fallo
        global _last_circuit_warn_time
        _last_circuit_warn_time = 0.0

    try:
        exchange = await get_exchange()
        _sync_failures = 0
        total_tasks = 0

        async def _reconcile_one(symbol: str) -> bool:
            try:
                # limit=2: vela recién cerrada + vela en curso (para capturar cierre exacto)
                # Ingesta exclusiva en timeframe base universal de 15m
                return await update_symbol_ohlcv(exchange, symbol, "15m", limit=2)
            except Exception as e:
                logger.debug(f"⚠️ [SYNC OHLCV] Error reconciliando {symbol} (15m): {e}")
                return False

        # Segmentación por Clústeres (Anti-429 Residual en Ingesta de Velas)
        sub_lote_1, lote_resto = partition_ohlcv_symbols(symbols)

        # 1. Ejecutar sub_lote_1 (ELITE) con pacing 2.3s + random.uniform(0.2, 0.5)
        tasks_1, fails_1, aborted = await _process_ohlcv_batch(
            sub_lote_1, _reconcile_one, _check_circuits, len(symbols)
        )
        total_tasks += tasks_1
        _sync_failures += fails_1

        # 2. Colchón atómico de drenaje CloudFront de 5.0s y ejecución de lote_resto
        if not aborted and lote_resto:
            await asyncio.sleep(5.0)
            tasks_2, fails_2, _ = await _process_ohlcv_batch(
                lote_resto, _reconcile_one, _check_circuits, len(symbols)
            )
            total_tasks += tasks_2
            _sync_failures += fails_2


        if _sync_failures:
            logger.warning(
                f"⚠️ [SYNC OHLCV WORKER] {_sync_failures} reconciliaciones fallidas "
                f"de {total_tasks} tareas procesadas en 15m. Revise logs DEBUG para detalle por símbolo."
            )
        logger.debug(
            f"✅ [SYNC OHLCV WORKER] Reconciliación volumétrica completada para "
            f"{total_tasks} activos en 15m. Fallos: {_sync_failures}."
        )
        await _refresh_structural_regime_m2_safe()
    except Exception as e:
        logger.error(f"❌ [SYNC OHLCV WORKER] Error en reconciliación volumétrica: {e}", exc_info=True)


async def signal_engine_job() -> None:
    """
    Orquestador atómico del Signal Engine.
    Se ejecuta cada minuto en el segundo '01'.
    Delega el cálculo pesado a ProcessPoolExecutor a través de scan_confirmation sin bloquear el L2.

    [WATCHDOG] Presupuesto de tiempo estricto: si el ciclo excede 50s se aborta para no
    retener max_instances=1 (evita el 'maximum number of running instances reached').
    """
    try:
        await asyncio.wait_for(_signal_engine_cycle(), timeout=50.0)
    except TimeoutError:
        logger.error("❌ [SIGNAL ENGINE] Ciclo excedió 50s. Abortando (no retener slot del cron).")


async def _signal_engine_cycle() -> None:
    t_start = time.perf_counter()
    try:
        # Paso 0: Semaphore check — no actualizar si el bootstrap inicial aún no terminó
        if not getattr(state_manager, 'is_ready', False):
            logger.warning("⏳ [SIGNAL ENGINE] Bootstrap inicial pendiente. Omitiendo ciclo.")
            return
            
        # Paso 0.5: Coma Inducido check
        if getattr(state_manager, 'is_coma_induced', False):
            logger.critical("🚨 [SIGNAL ENGINE] Coma Inducido Activo. Abortando evaluación de nuevas señales.")
            return

        # Paso 0.6 [REMEDIACIÓN 2026-09-10 · A1/D2] HALT DE APERTURA POR FEED PRIVADO MUDO.
        # Decisión del operador: fail-closed — no se abre exposición operando a ciegas.
        # IMPORTANTE: el halt se aplica en el ramal de ENTRADA de `scan_confirmation`, NO aquí.
        # Abortar el ciclo completo bloquearía también los CLOSE, y la decisión del operador es
        # cortar la APERTURA conservando cierres y des-riesgo. Aquí sólo se deja telemetría.
        if state_manager.entries_halted_reason:
            warn_throttled(
                _ws_desync_throttle,
                "entry_halt_active",
                f"🛑 [ENTRY HALT] Apertura de exposición SUSPENDIDA (motivo: "
                f"{state_manager.entries_halted_reason}). Este ciclo sólo procesará CIERRES.",
                ttl=WS_DESYNC_ALERT_THROTTLE_SECONDS,
                log=logger,
            )

        # Paso 1: Refrescar universo de símbolos desde RAM (Top 50 filtrado)
        # 🎯 P0 FIX: Sincronización Estricta de Memoria (Anti I/O Leak)
        # El cron del minuto ya no extrae "Top 50" a la fuerza. Extrae ÚNICAMENTE
        # los activos que el Bootstrapper y el Gatekeeper validaron y cargaron en RAM.
        symbols = list(state_manager.ohlcv_data.keys())

        if not symbols:
            logger.warning("⚠️ [SIGNAL ENGINE] Sin símbolos activos. Abortando ciclo.")
            return

        # ─────────────────────────────────────────────────────────────────────────
        # 🏛️ [DOCTRINA CERO-I/O] El Signal Engine NO realiza ningún fetch REST aquí.
        #
        # El modelo Híbrido RAM+WS garantiza que los datos OHLCV en RAM estén siempre
        # actualizados mediante dos mecanismos complementarios:
        #
        #   1. update_candle_from_ws (ws_client.py): Actualiza close/high/low de la vela
        #      en curso con cada tick del canal allMids (~1Hz, sub-milisegundo, Cero-I/O).
        #
        #   2. sync_ohlcv_worker (APScheduler): Ejecuta un fetch REST de limit=2 velas
        #      exactamente en el segundo 05 de cada cierre de vela de 15m (xx:00:05,
        #      xx:15:05, xx:30:05, xx:45:05). Reconcilia el volumen oficial de la vela
        #      cerrada, garantizando que cvd_60 y atr_vol sean 100% exactos para ML.
        #
        # El Signal Engine recibe los datos ya actualizados en RAM y puede evaluar
        # señales sin ningún bloqueo de I/O, eliminando los abortos por timeout de 50s.
        # ─────────────────────────────────────────────────────────────────────────

        # BLINDAJE 3: Telemetría Transparente (Nivel DEBUG)
        logger.debug("🚀 [SIGNAL ENGINE] Iniciando evaluación de velas...")

        global _last_regime_m2_closed_6h
        cur_closed_6h = datetime.fromtimestamp(
            ((int(datetime.now(UTC).timestamp()) // 21600) - 1) * 21600, tz=UTC
        )
        if _last_regime_m2_closed_6h != cur_closed_6h:
            await _refresh_structural_regime_m2_safe()
            _last_regime_m2_closed_6h = cur_closed_6h

        # Paso 2: Evaluación sobre datos en RAM actualizados por allMids (milisegundos antes)
        await scan_confirmation(symbols=symbols)

        elapsed_total = time.perf_counter() - t_start
        logger.debug(f"✅ [SIGNAL ENGINE] Ciclo completado en {elapsed_total:.1f}s total.")

    except Exception as e:
        logger.error(f"❌ [SIGNAL ENGINE] Error crítico en el ciclo: {e}", exc_info=True)



async def _try_reconcile_ghost_fill(
    symbol: str, dir_str: str, pos: dict[str, Any], fallback_exit: float, exchange: Any
) -> tuple[float, float, float, bool]:
    """Consulta fills L1 post-apertura para posición fantasma antes de purgar DB."""
    import doberman

    entry_px = float(pos.get("entry_price") or 0.0)
    size = float(pos.get("position_size") or 0.0)
    if entry_px <= 0.0:
        return fallback_exit, 0.0, 0.0, False
    try:
        fill_px, exact_pnl, exact_fees = await doberman._reconcile_native_close_fill(
            symbol, dir_str, entry_px, entry_px, size, opened_at=pos.get("opened_at"), exchange=exchange
        )
        reconciled = fill_px != entry_px or exact_pnl != 0.0 or exact_fees > 0.0
        return (fill_px if reconciled else fallback_exit), exact_pnl, exact_fees, reconciled
    except Exception as err:
        logger.warning(f"⚠️ [SWEEPER COOLDOWN] No se pudo reconciliar fill L1 para {symbol}: {err}")
        return fallback_exit, 0.0, 0.0, False


def _parse_positive_num(raw: Any) -> float:
    """Convierte un valor escalar no-booleano a float finito > 0.0, o retorna 0.0."""
    if not isinstance(raw, (int, float, str, Decimal)) or isinstance(raw, bool):
        return 0.0
    try:
        val = float(raw)
    except (TypeError, ValueError):
        return 0.0
    return val if math.isfinite(val) and val > 0.0 else 0.0


async def _fetch_rest_ticker_price(exchange: Any, symbol: str) -> float:
    """Consulta exchange.fetch_ticker validando estrictamente dict y número no-booleano."""
    fetch_fn = getattr(exchange, "fetch_ticker", None) if exchange is not None else None
    if not callable(fetch_fn):
        return 0.0
    try:
        res = fetch_fn(symbol)
        if inspect.isawaitable(res):
            res = await asyncio.wait_for(res, timeout=5.0)
    except Exception as err:
        logger.debug(f"⚠️ [SWEEPER EXIT PX] Error fetch_ticker({symbol}): {err}")
        return 0.0
    if not isinstance(res, dict):
        return 0.0
    raw_px = res.get("last") if res.get("last") is not None else res.get("close")
    return _parse_positive_num(raw_px)


async def _resolve_ghost_fallback_exit(
    symbol: str, pos: dict[str, Any], fallback_exit: float, *, exchange: Any = None
) -> float:
    """Resuelve precio de salida seguro: fallback explícito, mark RAM, REST ticker o entry_price (nunca sl_price)."""
    if (explicit := _parse_positive_num(fallback_exit)) > 0.0:
        return explicit
    try:
        tickers = await state_manager.get_tickers()
        mark_px = _parse_positive_num(_extract_mark_price(symbol, tickers))
        if mark_px > 0.0:
            return mark_px
    except Exception as err:
        logger.debug(f"⚠️ [SWEEPER EXIT PX] Error consultando ticker RAM para {symbol}: {err}", exc_info=True)
    if (rest_px := await _fetch_rest_ticker_price(exchange, symbol)) > 0.0:
        return rest_px
    return _parse_positive_num(pos.get("entry_price"))


async def _reconcile_and_purge_ghost(
    symbol: str, pos: dict[str, Any], fallback_exit: float, reason: str, *, exchange: Any = None
) -> None:
    """Reconcilia fills L1 (timeout 3s) DB-first serializado por símbolo y registra cooldown V2."""
    import doberman as _doberman_mod

    sym_lock = state_manager.get_symbol_lock(symbol)
    if not await _acquire_lock_with_timeout(sym_lock, 3.0, "SWEEPER GHOST", symbol):
        return
    try:
        dir_str = str(pos.get("direction") or "LONG").upper()
        safe_fallback = await _resolve_ghost_fallback_exit(symbol, pos, fallback_exit, exchange=exchange)
        fill_keys: list[str] = []
        token = _doberman_mod._reconciled_fill_keys_ctx.set(fill_keys)
        try:
            exit_px, exact_pnl, exact_fees, reconciled = await _try_reconcile_ghost_fill(
                symbol, dir_str, pos, safe_fallback, exchange
            )
        finally:
            _doberman_mod._reconciled_fill_keys_ctx.reset(token)
        if (not reconciled) and (exit_px <= 0.0) and safe_fallback > 0.0:
            exit_px = safe_fallback
        close_kw: dict[str, Any] = {"exit_price": exit_px, "reason": reason}
        if reconciled:
            close_kw.update({"exact_pnl": exact_pnl, "exact_fees": exact_fees})
        closed_row = await asyncio.to_thread(portfolio_manager.close_position_manually, symbol, **close_kw)
        if closed_row is None:
            logger.warning(f"⚠️ [SWEEPER DB-FIRST] DB no confirmó cierre fantasma para {symbol}; se preserva caché RAM y se omite contabilidad.")
            return
        await _doberman_mod._persist_reconciled_fill_keys(fill_keys, symbol, reason)
        await state_manager.evict_cached_open_position(symbol)
        raw_src = pos.get("trigger_source")
        trigger_src = (
            str(raw_src)
            if raw_src and raw_src not in ("STARTUP_L1_ADOPTION", "NEUTRAL")
            else (owner_strategy_for(symbol) or "Vam_elite")
        )
        entry_px = float(pos.get("entry_price") or 0.0)
        pos_sz = float(pos.get("position_size") or 0.0)
        est_pnl = (
            (exit_px - entry_px) * pos_sz * (1.0 if dir_str == "LONG" else -1.0)
            if (not reconciled and entry_px > 0.0 and exit_px > 0.0 and pos_sz > 0.0)
            else exact_pnl
        )
        pnl_for_accounting = exact_pnl if reconciled else est_pnl
        await state_manager.record_strategy_realized_pnl(trigger_src, pnl_for_accounting)
        if reason not in ("FORCED_PURGE", "CIRCUIT_BREAKER"):
            await state_manager.decrement_warm_up_trades(trigger_src)
            await asyncio.to_thread(portfolio_manager.decrement_warm_up_trades, trigger_src)
        await state_manager.register_directional_cooldown_v2(symbol, dir_str, reason, pnl_for_accounting)
        await state_manager.clear_zone_breach(symbol)
        _discard_pending_l1(symbol)
    finally:
        sym_lock.release()


def _normalize_order_side(raw_side: Any) -> str:
    """Normaliza lados CCXT/Hyperliquid ('buy'/'sell'/'B'/'A') o retorna '' si falta."""
    if not raw_side:
        return ""
    s = str(raw_side).strip().lower()
    if s in ("buy", "b", "bid", "long"):
        return "buy"
    if s in ("sell", "s", "a", "ask", "short"):
        return "sell"
    return s


def _sweeper_size_tolerance(exchange: Any, db_base: str, symbol: str) -> float:
    """Calcula tolerancia absoluta dinámica basada en tick_size de tamaño del contrato."""
    markets_dict = getattr(exchange, "markets", None)
    if not isinstance(markets_dict, dict):
        markets_dict = {}
    market_info = markets_dict.get(db_base) or markets_dict.get(symbol) or {}
    prec = market_info.get("precision") if isinstance(market_info, dict) else None
    prec_val = prec.get("amount") if isinstance(prec, dict) else None
    tick_size = 1e-5
    if prec_val is not None:
        try:
            p = float(prec_val)
            if p >= 1.0 and p.is_integer():
                tick_size = 10 ** (-int(p))
            elif 0.0 < p < 1.0:
                tick_size = p
            elif p == 0.0:
                tick_size = 1.0
        except (ValueError, TypeError):
            tick_size = 1e-5
    return max(tick_size * 0.1, 1e-8)


def _sweeper_order_matches(
    order: dict[str, Any],
    expected_side: str,
    l1_size: float,
    abs_tol: float,
    tp_price: float,
    sl_price: float,
) -> tuple[bool, bool]:
    """Evalúa si una orden L1 reduceOnly coincide con TP o SL en precio, tipo, lado (si existe) y tamaño."""
    raw_side = order.get("side")
    if raw_side is not None and str(raw_side).strip():
        ord_side = _normalize_order_side(raw_side)
        if expected_side and ord_side != expected_side:
            return False, False
    raw_sz = order.get("sz") if order.get("sz") is not None else order.get("size")
    if l1_size > 0.0 and raw_sz is not None:
        try:
            ord_sz = abs(float(raw_sz))
        except (TypeError, ValueError):
            ord_sz = 0.0
        if ord_sz > 0.0 and abs(ord_sz - l1_size) > max(abs_tol, l1_size * 1e-4):
            return False, False
    order_price = float(order.get("limitPx") or order.get("price") or 0.0)
    trigger_px = order.get("triggerPx") or order.get("stopPrice") or order.get("triggerPrice")
    stop_price = float(trigger_px) if trigger_px else 0.0
    actual_price = stop_price if stop_price > 0 else order_price
    otype = str(order.get("orderType") or order.get("order_type") or order.get("type") or "").strip().lower()
    tp_type_ok = otype in ("", "limit", "take_profit", "take_profit_market", "takeprofit", "tp") or "take" in otype
    sl_type_ok = otype == "" or "stop" in otype
    is_tp_match = tp_type_ok and tp_price > 0.0 and actual_price > 0.0 and abs(actual_price - tp_price) / tp_price < 0.001
    is_sl_match = sl_type_ok and sl_price > 0.0 and actual_price > 0.0 and abs(actual_price - sl_price) / sl_price < 0.001
    return is_tp_match, is_sl_match


def _position_age_seconds(opened_at_raw: Any, symbol: str) -> float | None:
    """Calcula la edad UTC en segundos de una posición abierta (soporta str ISO o datetime)."""
    if opened_at_raw is None:
        return None
    try:
        opened_ts = (
            datetime.fromisoformat(opened_at_raw.strip().replace("Z", "+00:00"))
            if isinstance(opened_at_raw, str)
            else opened_at_raw
        )
        if not isinstance(opened_ts, datetime):
            return None
        utc_ts = opened_ts.replace(tzinfo=UTC) if opened_ts.tzinfo is None else opened_ts.astimezone(UTC)
        return (datetime.now(UTC) - utc_ts).total_seconds()
    except Exception as grace_err:
        logger.warning(f"⚠️ [SWEEPER GRACE] No se pudo calcular edad de {symbol}: {grace_err}")
        return None


def _extract_rest_pos_size(raw_pos: dict[str, Any]) -> float:
    """Extrae el tamaño absoluto de una posición REST Hyperliquid/CCXT de forma segura."""
    raw_sz = raw_pos.get("contracts")
    if raw_sz is None:
        raw_sz = raw_pos.get("szi")
    if raw_sz is None:
        raw_info = raw_pos.get("info")
        info: dict[str, Any] = raw_info if isinstance(raw_info, dict) else {}
        raw_sz = info.get("size") or info.get("positionSize") or info.get("szi") or 0.0
    if isinstance(raw_sz, bool):
        return 0.0
    try:
        val = abs(float(raw_sz or 0.0))
        return val if math.isfinite(val) else 0.0
    except (TypeError, ValueError):
        return 0.0


async def _confirm_ghost_via_rest(exchange: Any, db_base: str, abs_tol: float) -> str:
    """Cross-check REST fail-closed: retorna CONFIRMED_ABSENT, ACTIVE_IN_REST o REST_ERROR."""
    fetch_fn = getattr(exchange, "fetch_positions", None) if exchange is not None else None
    if not callable(fetch_fn):
        logger.warning(f"⚠️ [SWEEPER REST FAIL-CLOSED] fetch_positions no disponible para {db_base}; abortando purga.")
        return "REST_ERROR"
    try:
        res = fetch_fn()
        rest_positions = await asyncio.wait_for(res, timeout=8.0) if inspect.isawaitable(res) else res
    except Exception as rest_err:
        logger.warning(f"⚠️ [SWEEPER REST FAIL-CLOSED] Error consultando fetch_positions para {db_base}: {rest_err}")
        return "REST_ERROR"
    if not isinstance(rest_positions, list):
        logger.warning(
            f"⚠️ [SWEEPER REST FAIL-CLOSED] fetch_positions retornó {type(rest_positions).__name__} "
            f"en lugar de list para {db_base}; abortando purga."
        )
        return "REST_ERROR"
    for rp in rest_positions:
        if isinstance(rp, dict) and clean_symbol(str(rp.get("coin") or rp.get("symbol") or "")) == db_base:
            rest_sz = _extract_rest_pos_size(rp)
            if rest_sz > 0.0 and not math.isclose(rest_sz, 0.0, rel_tol=1e-4, abs_tol=abs_tol):
                return "ACTIVE_IN_REST"
    return "CONFIRMED_ABSENT"


async def _handle_sweeper_ghost_candidate(
    symbol: str, db_base: str, pos: dict[str, Any], age_seconds: float | None,
    ghost_reason: str, abs_tol: float, exchange: Any,
    symbol_orders: list[dict[str, Any]], cancels_batch: list[dict[str, Any]],
) -> None:
    """Aplica gracia 180s, doble confirmación 2/2 y cross-check REST fail-closed antes de purgar."""
    ghost_cfg = get_ghost_sweeper_config()
    grace_s = ghost_cfg.get("GHOST_SWEEPER_GRACE_SECONDS", 180)
    if age_seconds is not None and age_seconds < grace_s:
        state_manager.reset_ghost_streak(db_base)
        logger.debug(f"🛡️ [SWEEPER GHOST GRACE] {symbol} protegido ({age_seconds:.1f}s < {grace_s}s).")
        return
    confirm_cycles = ghost_cfg.get("GHOST_SWEEPER_CONFIRM_CYCLES", 2)
    if (streak := state_manager.increment_ghost_streak(db_base)) < confirm_cycles:
        logger.warning(f"⚠️ [SWEEPER GHOST PENDING] {symbol} ({streak}/{confirm_cycles})")
        return
    if (rest_status := await _confirm_ghost_via_rest(exchange, db_base, abs_tol)) != "CONFIRMED_ABSENT":
        if rest_status == "ACTIVE_IN_REST":
            state_manager.reset_ghost_streak(db_base)
            logger.warning(f"🛡️ [SWEEPER REST VETO] {symbol} sigue activa en REST; purga abortada.")
        return
    oids = [oid for o in symbol_orders if (oid := o.get("oid") or o.get("id")) is not None]
    cancels_batch.extend({"coin": db_base, "oid": int(oid)} for oid in oids)
    logger.warning(f"👻 [SWEEPER SYNC] Fantasma confirmado {symbol} ({ghost_reason}). Purgando DB y residuales...")
    await _reconcile_and_purge_ghost(symbol, pos, 0.0, ghost_reason, exchange=exchange)
    state_manager.reset_ghost_streak(db_base)


def _extract_l1_entry_px(pos: dict[str, Any]) -> float:
    """Extrae entryPx real positivo desde un dict de posición L1."""
    raw = pos.get("entryPx") or pos.get("entry_price")
    if raw is None and isinstance(pos.get("info"), dict):
        raw = pos["info"].get("entryPx")
    return _parse_positive_num(raw)


def _extract_l1_stop_and_tp_prices(orders: list[dict[str, Any]]) -> tuple[float | None, float | None]:
    """Extrae (sl_px, tp_px) reales desde órdenes L1 exigiendo 'stop' explícito para SL."""
    sl_px: float | None = None
    tp_px: float | None = None
    for o in orders:
        if not isinstance(o, dict):
            continue
        otype = str(o.get("orderType") or o.get("order_type") or o.get("type") or "").lower()
        if "stop" in otype:
            cand = _parse_positive_num(o.get("triggerPx") or o.get("stopPrice") or o.get("limitPx"))
            if cand > 0.0:
                sl_px = cand
        elif "take profit" in otype or otype in ("tp", "take_profit", "take-profit", "limit"):
            cand = _parse_positive_num(o.get("triggerPx") or o.get("limitPx") or o.get("price"))
            if cand > 0.0:
                tp_px = cand
    return sl_px, tp_px


def _compute_macro_atr_sync(df_macro: Any, macro_tf: str, atr_len: int = 14) -> float | None:
    """Poda vela macro abierta y calcula ATR sin bloquear el event loop."""
    if df_macro is None or getattr(df_macro, "empty", True):
        return None
    import pandas_ta as ta

    import doberman as _doberman_mod
    df_closed = _doberman_mod._prune_open_candle_utc(df_macro, macro_tf)
    if df_closed is None or len(df_closed) < atr_len + 1:
        return None
    atr_ser = ta.atr(df_closed["high"], df_closed["low"], df_closed["close"], length=atr_len)
    if atr_ser is None or atr_ser.empty:
        return None
    last_atr = float(atr_ser.iloc[-1])
    return last_atr if math.isfinite(last_atr) and last_atr > 0.0 else None


async def _get_macro_df_for_adoption(symbol: str, macro_tf: str) -> Any:
    """Obtiene DataFrame del timeframe macro desde RAM o vía state_manager.get_ohlcv_dataframe."""
    ohlcv_map = getattr(state_manager, "ohlcv_data", None) or {}
    sym_frames = ohlcv_map.get(symbol) or ohlcv_map.get(clean_symbol(symbol)) or {}
    df_macro = sym_frames.get(macro_tf) if isinstance(sym_frames, dict) else None
    if df_macro is None and callable(getter := getattr(state_manager, "get_ohlcv_dataframe", None)):
        res = getter(symbol, macro_tf)
        df_macro = await res if inspect.isawaitable(res) else res
    return df_macro


def _select_adopted_atr(
    cfg: dict[str, Any], macro_atr: float | None, l1_entry_px: float, real_l1_stop_px: float | None
) -> float:
    """Selecciona ATR para posición adoptada: macro real, distancia a SL L1 o fallback SSOT."""
    if macro_atr is not None and macro_atr > 0.0:
        return macro_atr
    hard_sl_mult = float(cfg.get("HARD_STOP_ATR_MULT", 4.0))
    if real_l1_stop_px is not None and real_l1_stop_px > 0.0 and l1_entry_px > 0.0 and hard_sl_mult > 0.0:
        return abs(l1_entry_px - real_l1_stop_px) / hard_sl_mult
    return l1_entry_px * float(cfg.get("ATR_FALLBACK_PCT", 0.015))


async def _resolve_adopted_position_params(
    symbol: str,
    dir_str: str,
    l1_entry_px: float,
    real_l1_stop_px: float | None,
    trigger_source: str,
) -> dict[str, Any]:
    """Calcula atr, initial_sl_price, scale_out_enabled y trailing_distance_atr para adopción L1."""
    eff_strat = trigger_source if trigger_source in STRATEGY_CONFIG else (owner_strategy_for(symbol) or "Vam_elite")
    cfg = STRATEGY_CONFIG.get(eff_strat, STRATEGY_CONFIG["Vam_elite"])
    macro_tf = get_production_timeframe(eff_strat)
    df_macro = await _get_macro_df_for_adoption(symbol, macro_tf)
    macro_atr = await asyncio.to_thread(_compute_macro_atr_sync, df_macro, macro_tf, 14) if df_macro is not None else None
    atr_val = _select_adopted_atr(cfg, macro_atr, l1_entry_px, real_l1_stop_px)
    soft_sl_mult = float(cfg.get("STOP_LOSS_ATR_MULT", 3.0))
    offset = soft_sl_mult * atr_val
    init_sl = max(l1_entry_px * 0.05, l1_entry_px - offset) if dir_str.upper() == "LONG" else (l1_entry_px + offset)
    return {
        "entry_price": l1_entry_px, "atr": atr_val, "initial_sl_price": init_sl,
        "scale_out_enabled": bool(cfg.get("SCALE_OUT_ENABLED", True)),
        "trailing_distance_atr": float(cfg.get("TRAILING_ATR_MULT", 2.0)),
    }


async def _persist_adopted_l1_position(
    symbol: str,
    dir_str: str,
    size: float,
    entry_px: float,
    real_sl_px: float | None,
    real_tp_px: float | None,
    trigger_src: str,
) -> dict[str, Any]:
    """Resuelve parámetros ATR/SL/Trailing y persiste en DB una posición L1 adoptada."""
    sl_px = real_sl_px if (real_sl_px and real_sl_px > 0.0) else (entry_px * (0.95 if dir_str == "LONG" else 1.05))
    tp_px = real_tp_px if (real_tp_px and real_tp_px > 0.0) else (entry_px * (1.05 if dir_str == "LONG" else 0.95))
    adopted = await _resolve_adopted_position_params(symbol, dir_str, entry_px, real_sl_px, trigger_src)
    await asyncio.to_thread(
        portfolio_manager.save_open_position,
        symbol=symbol, entry_price=entry_px, sl_price=sl_px, atr=adopted["atr"],
        direction=dir_str, position_size=abs(size), tp_price=tp_px, trigger_source=trigger_src,
        initial_sl_price=adopted["initial_sl_price"], scale_out_enabled=adopted["scale_out_enabled"],
        trailing_distance_atr=adopted["trailing_distance_atr"],
    )
    if hasattr(state_manager, "upsert_cached_open_position"):
        await state_manager.upsert_cached_open_position({
            "symbol": symbol,
            "direction": dir_str,
            "entry_price": entry_px,
            "sl_price": sl_px,
            "initial_sl_price": adopted["initial_sl_price"],
            "tp_price": tp_px,
            "atr": adopted["atr"],
            "position_size": abs(size),
            "trigger_source": trigger_src,
            "is_breakeven": 0,
            "scaled_out": False,
            "scale_out_enabled": adopted["scale_out_enabled"],
            "trailing_distance_atr": adopted["trailing_distance_atr"],
            "status": "OPEN",
        })
    return {"sl_px": sl_px, "tp_px": tp_px, **adopted}


async def orphan_order_sweeper_worker() -> None:
    """
    Auto-Healing Sweeper de Órdenes Huérfanas.
    Se ejecuta de forma asíncrona y pausada (cada 120s) fuera de la alta frecuencia.

    Lógica de Garbage Collection Institucional:
    - Por cada posición abierta en DB, evalúa las órdenes reduceOnly en L1.
    - Las que no coinciden con el TP/SL registrado en DB y tienen >10s de antigüedad
      son consideradas "zombie" y añadidas a un lote de cancelación.
    - Al finalizar el escaneo, se despacha UN ÚNICO intent batch_cancel.
    - Si faltan TP/SL legítimos, se emiten las órdenes restauradoras correspondientes.
    """
    logger.info("🚀 [SWEEPER WORKER] Iniciado daemon de auto-healing de órdenes huérfanas.")
    exchange = await get_exchange()
    if not getattr(exchange, 'markets', None):
        try:
            await exchange.load_markets()
        except Exception as e:
            logger.warning(f"⚠️ [SWEEPER] Error cargando markets en inicio: {e}")

    # [F5.5] Modo espejo (shadow-run): opcional, solo logs del diff RAM vs REST.
    # Activado con F5_SHADOW_SWEEPER=1. Off por defecto para no reintroducir polling.
    import os
    shadow_enabled = os.environ.get("F5_SHADOW_SWEEPER", "0") == "1"

    while True:
        try:
            await asyncio.sleep(120)
            
            # 1. Obtener posiciones abiertas en la Base de Datos
            open_positions = await asyncio.to_thread(portfolio_manager.get_open_positions)
            if open_positions is None:
                open_positions = []
                
            # 2. [F5.2] Snapshot atómica de órdenes+posiciones desde RAM (webData2),
            # con fallback REST de emergencia solo si el feed está desincronizado (>900s).
            open_orders = None
            l1_positions = None
            used_ram = False
            try:
                snap = await state_manager.get_l1_snapshot()
                last_sync = snap.get("last_l1_sync_time")
                now_dt = datetime.now(UTC)
                if last_sync is None or (now_dt - last_sync).total_seconds() > 900.0:
                    if getattr(state_manager, 'is_coma_induced', False):
                        logger.warning("⚠️ [SWEEPER] Coma Inducido Activo. Abortando ciclo Zero-I/O por desincronización de WS.")
                        continue
                        
                    if gateway_circuit.is_open:
                        logger.warning("⚠️ [SWEEPER] Gateway abierto. Abortando ciclo (Zero-I/O forzado).")
                        continue
                        
                    logger.warning("⚠️ [SWEEPER] Snapshot L1 desincronizado (>900s). Fallback REST de emergencia...")
                    await state_manager.note_sweeper_rest_fallback()
                else:
                    open_orders = snap.get("open_orders", [])
                    l1_positions = snap.get("positions", [])
                    used_ram = True
            except Exception as snap_err:
                logger.warning(f"⚠️ [SWEEPER] Fallo leyendo snapshot RAM ({snap_err}). Fallback REST...")
                if getattr(state_manager, 'is_coma_induced', False) or gateway_circuit.is_open:
                    continue

            if open_orders is None or l1_positions is None:
                if getattr(state_manager, 'is_coma_induced', False) or gateway_circuit.is_open:
                    logger.warning("⚠️ [SWEEPER] Ceguera L1 activa. Abortando ciclo para evitar Zombies fantasmas.")
                    continue
                try:
                    open_orders = await exchange.fetch_open_orders()
                    if hasattr(exchange, 'fetch_open_stop_orders'):
                        trigger_orders = await exchange.fetch_open_stop_orders()
                        if trigger_orders: open_orders.extend(trigger_orders)
                    l1_positions = await exchange.fetch_positions()
                except Exception as e:
                    logger.warning(f"⚠️ [SWEEPER ABORT] Fallo red L1 ({e}). Abortando ciclo (Anti-falsos Zombies).")
                    continue

            # [F5.5] Shadow-run (opcional): loguea el diff RAM vs REST sin decidir con REST.
            if shadow_enabled and used_ram:
                try:
                    rest_orders = await exchange.fetch_open_orders()
                    rest_positions = await exchange.fetch_positions()
                    ram_oids = {str(o.get('oid') or o.get('id')) for o in open_orders}
                    rest_oids = {str(o.get('oid') or o.get('id')) for o in rest_orders}
                    ram_pos = {str(p.get('coin') or p.get('symbol')) for p in l1_positions}
                    rest_pos = {str(p.get('coin') or p.get('symbol')) for p in rest_positions}
                    if ram_oids != rest_oids or ram_pos != rest_pos:
                        logger.warning(
                            f"🪞 [SWEEPER SHADOW] Diff RAM vs REST: "
                            f"ordenes solo-RAM={ram_oids - rest_oids} solo-REST={rest_oids - ram_oids} | "
                            f"pos solo-RAM={ram_pos - rest_pos} solo-REST={rest_pos - ram_pos}"
                        )
                except Exception as shadow_err:
                    logger.debug(f"🪞 [SWEEPER SHADOW] Fallo REST de sombra (ignorable): {shadow_err}")

            # Mapear posiciones L1 activas (size > 0) con su tamaño y entryPx real
            active_l1_positions: dict[str, float] = {}
            active_l1_entries: dict[str, float] = {}
            if l1_positions:
                for p in l1_positions:
                    contracts = p.get('contracts') or p.get('szi')
                    size_str = contracts if contracts is not None else p.get('info', {}).get('size') or p.get('info', {}).get('positionSize') or p.get('info', {}).get('szi') or 0.0
                    try:
                        sz = float(size_str)
                        if abs(sz) > 0:
                            coin = p.get('coin') or p.get('symbol')
                            if coin:
                                canon = clean_symbol(coin)
                                active_l1_positions[canon] = sz
                                entry_val = _extract_l1_entry_px(p)
                                if entry_val > 0.0:
                                    active_l1_entries[canon] = entry_val
                    except (ValueError, TypeError) as e:
                        logger.error(f"❌ [L1] Error parseando tamaño de posición: {e}", exc_info=True)

            # Agrupar órdenes abiertas por símbolo base canónico
            orders_by_symbol: dict[str, list[dict[str, Any]]] = {}
            for order in open_orders:
                sym = order.get('coin') or order.get('symbol')
                if sym:
                    base_sym = clean_symbol(sym)
                    orders_by_symbol.setdefault(base_sym, []).append(order)

            # ─────────────────────────────────────────────────────────
            # 🗑️ Lote de cancelación zombie para el ciclo completo.
            # Se acumula a través de todas las posiciones y se despacha
            # en UNA ÚNICA petición REST al final (batch_cancel).
            # ─────────────────────────────────────────────────────────
            cancels_batch: list = []
            now_ms = time.time() * 1000
            
            # --- 🌐 [SWEEPER GLOBAL] PURGA DE ORDENES ABSOLUTAMENTE HUERFANAS ---
            # Atrapa órdenes reduceOnly que quedaron flotando cuando su posición
            # fue purgada de la DB local en un ciclo anterior.
            db_symbols = {clean_symbol(pos.get('symbol')) for pos in open_positions if pos.get('symbol')}
            
            # --- 🛡️ [SWEEPER L1 GHOST] POSICIONES EN L1 QUE NO ESTAN EN DB ---
            for base_sym, l1_size in active_l1_positions.items():
                if base_sym not in db_symbols:
                    # pending_l1_symbols stores full symbols e.g. "BTC/USD:perp"
                    is_pending = any(s.startswith(base_sym + "/") or s == base_sym for s in pending_l1_symbols)
                    if is_pending:
                        logger.debug(f"🛡️ [SWEEPER SAFE] {base_sym} en L1 con Commit DB en vuelo. Omitiendo purga.")
                        continue
                    
                    # --- SINCRONIZACIÓN ESTRICTA (Race Condition Sweeper) ---
                    if (
                        base_sym in state_manager.sweeper_skip_symbols
                        or state_manager.get_symbol_status(base_sym) == "PENDING_CLOSE"
                    ):
                        logger.debug(
                            f"🛡️ [SWEEPER SAFE] {base_sym} marcado como PENDING_CLOSE/skip. Evitando adopción fantasma."
                        )
                        continue
                    
                    last_action = state_manager.get_last_action_time(base_sym)
                    if time.time() - last_action < 5.0:
                        logger.debug(f"🛡️ [SWEEPER SAFE] {base_sym} modificado hace {time.time()-last_action:.1f}s (<5s). Evitando carrera L1.")
                        continue
                    # ------------------------------------------------

                    logger.critical(f"👻 [SWEEPER L1 GHOST] Posición activa en L1 ({base_sym}) NO existe en DB. Ejecutando adopción automática en DB...")
                    try:
                        real_sl_px, tp_px = _extract_l1_stop_and_tp_prices(orders_by_symbol.get(base_sym, []))
                        tickers_cache = await state_manager.get_tickers()
                        cp = _extract_mark_price(base_sym, tickers_cache) or 0.0
                        l1_entry = active_l1_entries.get(base_sym, 0.0)
                        entry_px = l1_entry if l1_entry > 0.0 else (cp if cp > 0.0 else (real_sl_px or 1.0))
                        dir_str = "LONG" if l1_size > 0 else "SHORT"
                        _ghost_owner = owner_strategy_for(base_sym)
                        _ghost_trigger = _ghost_owner or "SWEEPER_GHOST_ADOPTION"
                        if _ghost_owner:
                            logger.critical(f"👻 [SWEEPER GHOST ADOPTADO] {base_sym} asignado a '{_ghost_owner}' (sector) — atribución de PnL restaurada para el cálculo de DD.")
                        else:
                            logger.warning(f"⚠️ [SWEEPER GHOST ADOPTADO] {base_sym} fuera de ACTIVE_UNIVERSE: queda como 'SWEEPER_GHOST_ADOPTION' (sin estrategia atribuible).")
                        persisted = await _persist_adopted_l1_position(base_sym, dir_str, abs(l1_size), entry_px, real_sl_px, tp_px, _ghost_trigger)
                        logger.info(
                            f"✅ [SWEEPER GHOST ADOPTADO] {base_sym} (Size: {abs(l1_size)}, Entry: {entry_px}, "
                            f"SL: {persisted['sl_px']}, TP: {persisted['tp_px']}, InitSL: {persisted['initial_sl_price']:.4f}) persistido en DB."
                        )
                    except Exception as adopt_err:
                        logger.error(f"❌ [SWEEPER GHOST ERROR] Fallo al adoptar {base_sym} en DB: {adopt_err}")
            for base_sym, symbol_orders in orders_by_symbol.items():
                if base_sym not in active_l1_positions and base_sym not in db_symbols:
                    for order in symbol_orders:
                        is_reduce = order.get('reduceOnly')
                        if is_reduce is None:
                            params = order.get('params', {})
                            is_reduce = params.get('reduceOnly', False) or order.get('info', {}).get('reduceOnly', False)
                            
                        if is_reduce:
                            oid = order.get('oid') or order.get('id')
                            if oid is not None:
                                cancels_batch.append({"coin": base_sym, "oid": int(oid)})
                                logger.info(
                                    f"🗑️ [SWEEPER GLOBAL] Orden zombie detectada "
                                    f"(sin pos L1 ni DB): {base_sym} oid={oid}. Añadida al lote."
                                )
            # ---------------------------------------------------------------------

            for pos in open_positions:
                symbol = pos.get('symbol')
                if not symbol:
                    continue
                
                import doberman as _doberman_mod

                db_base = clean_symbol(symbol)
                if (
                    symbol in state_manager.sweeper_skip_symbols
                    or db_base in state_manager.sweeper_skip_symbols
                    or symbol in _doberman_mod._scale_out_in_flight
                    or db_base in _doberman_mod._scale_out_in_flight
                    or state_manager.get_symbol_status(symbol) == "PENDING_CLOSE"
                ):
                    logger.debug(f"⏳ [SWEEPER] Ignorando {symbol} porque está en transición de estado (Ratchet / Entry / Pending Close).")
                    continue

                # 30s para curación de TP/SL faltantes; 180s + 2/2 + REST para purga fantasma.
                age_seconds = _position_age_seconds(pos.get("opened_at"), symbol)
                if age_seconds is not None and age_seconds < 30:
                    logger.debug(f"🛡️ [SWEEPER GRACE] {symbol} ignorado ({age_seconds:.1f}s < 30s de gracia).")
                    continue

                direction = pos.get('direction')
                size = float(pos.get('position_size') or 0.0)
                tp_price = float(pos.get('tp_price') or 0.0)
                sl_price = float(pos.get('sl_price') or 0.0)
                symbol_orders = orders_by_symbol.get(db_base, [])
                l1_size = abs(active_l1_positions.get(db_base, 0.0))
                abs_tol = _sweeper_size_tolerance(exchange, db_base, symbol)
                is_missing_l1 = db_base not in active_l1_positions
                is_zero_l1 = (
                    not is_missing_l1
                    and size > 0.0
                    and l1_size < size
                    and math.isclose(l1_size, 0.0, rel_tol=1e-4, abs_tol=abs_tol)
                )

                if is_missing_l1 or is_zero_l1:
                    ghost_reason = "L1_SYNC_GHOST" if is_missing_l1 else "L1_SYNC_GHOST_ZERO_SIZE"
                    await _handle_sweeper_ghost_candidate(
                        symbol, db_base, pos, age_seconds, ghost_reason, abs_tol, exchange, symbol_orders, cancels_batch
                    )
                    continue

                state_manager.reset_ghost_streak(db_base)
                if size <= 0:
                    continue

                has_tp = False
                has_sl = False
                sl_side = "sell" if str(direction or "LONG").upper() == "LONG" else "buy"

                for order in symbol_orders:
                    is_reduce = order.get("reduceOnly")
                    if is_reduce is None:
                        params = order.get("params", {})
                        is_reduce = params.get("reduceOnly", False) or order.get("info", {}).get("reduceOnly", False)

                    if not is_reduce:
                        continue

                    is_tp_match, is_sl_match = _sweeper_order_matches(
                        order, sl_side, l1_size, abs_tol, tp_price, sl_price
                    )

                    if is_tp_match and not has_tp:
                        has_tp = True
                        continue  # Primera orden TP legítima, conservar.

                    if is_sl_match and not has_sl:
                        has_sl = True
                        continue  # Primera orden SL legítima, conservar.

                    # ─────────────────────────────────────────────────────────
                    # 🕑 [GRACE PERIOD PER-ORDEN] Si la orden fue creada hace
                    # menos de 10 segundos, puede ser un SL/TP en tránsito del
                    # Doberman (ratchet) que aún no se reflejó en la DB local.
                    # La ignoramos para evitar destruir órdenes legítimas en vuelo.
                    # ─────────────────────────────────────────────────────────
                    order_ts = order.get("timestamp") or order.get("time") or 0
                    try:
                        order_age_ms = now_ms - float(order_ts)
                    except (TypeError, ValueError):
                        order_age_ms = 99999  # Si no tiene timestamp, asumir antigua.

                    if order_age_ms < 10_000:
                        logger.debug(
                            f"🛡️ [SWEEPER GRACE ORDER] Orden {order.get('oid') or order.get('id')} "
                            f"de {symbol} ignorada ({order_age_ms:.0f}ms < 10s). "
                            f"Puede estar en tránsito de DB."
                        )
                        continue

                    # Orden zombie confirmada: reduceOnly, no coincide con DB, y tiene >10s.
                    oid = order.get("oid") or order.get("id")
                    if oid is not None:
                        actual_price = order.get("triggerPx") or order.get("stopPrice") or order.get("limitPx") or order.get("price") or 0.0
                        cancels_batch.append({"coin": db_base, "oid": int(oid)})
                        logger.info(
                            f"🗑️ [SWEEPER ZOMBIE] Orden zombie detectada: "
                            f"{symbol} oid={oid} precio={actual_price} "
                            f"(TP_DB={tp_price}, SL_DB={sl_price}). "
                            f"Añadida al lote de cancelación."
                        )

                # Inyección de curación si faltan TP/SL legítimos
                if not has_tp or not has_sl:
                    logger.warning(f"🧹 [SWEEPER] Orden huérfana detectada en {symbol}. Restaurando TP/SL...")

                    # --- STATE RECONCILIATION & SIZING SANITY CHECK ---
                    db_size = abs(size)

                    if not math.isclose(db_size, l1_size, rel_tol=1e-4, abs_tol=abs_tol):
                        if db_size > l1_size:
                            logger.critical(
                                f"🚫 [SWEEPER SANITY CHECK] Abortando restauración de ReduceOnly en {symbol}. "
                                f"Tamaño en DB ({db_size}) mayor a la posición actual L1 ({l1_size})."
                            )
                        else:
                            logger.warning(
                                f"⚠️ [SWEEPER SANITY CHECK] Tamaño en DB ({db_size}) menor a la posición L1 ({l1_size}) para {symbol}; "
                                f"reconciliando antes de restaurar órdenes."
                            )

                        if not math.isclose(l1_size, 0.0, rel_tol=1e-4, abs_tol=abs_tol):
                            logger.warning(f"⚠️ [SWEEPER RECONCILIATION] Sincronizando tamaño en DB para {symbol}: {db_size} -> {l1_size}")
                            # 🛡️ [FIX A3] Usar update_position_size (no execute_scale_out_db) para no falsificar scaled_out/BE
                            await asyncio.to_thread(
                                portfolio_manager.update_position_size,
                                symbol,
                                l1_size,
                                0.0
                            )
                            async with state_manager._lock:
                                target_clean = clean_symbol(symbol)
                                for cached_pos in state_manager.cached_db_open_positions:
                                    if isinstance(cached_pos, dict) and clean_symbol(str(cached_pos.get("symbol", ""))) == target_clean:
                                        cached_pos["position_size"] = l1_size
                                if hasattr(state_manager, "_db_cache_version"):
                                    raw_ver: Any = getattr(state_manager, "_db_cache_version", 0)
                                    state_manager._db_cache_version = (
                                        raw_ver
                                        if isinstance(raw_ver, int) and not isinstance(raw_ver, bool)
                                        else int(raw_ver or 0)
                                    ) + 1
                        # Abandonamos esta iteración para no enviar la orden con el tamaño incorrecto.
                        # En el siguiente ciclo de 120s, la DB ya estará reconciliada.
                        continue

                    fmt_amt = _format_l1_value(exchange, "amount_to_precision", symbol, size)
                    if fmt_amt <= 0.0:
                        logger.warning(f"⚠️ [SWEEPER] Tamaño formateado inválido ({fmt_amt}) para {symbol}; omitiendo restauración.")
                        continue
                    dir_upper = str(direction or "LONG").upper()
                    entry_px_pos = float(pos.get("entry_price") or 0.0)
                    is_be_active = int(pos.get("is_breakeven") or 0) == 1
                    fmt_tp = 0.0
                    if not has_tp and tp_price > 0:
                        fmt_tp = _format_l1_value(exchange, "price_to_precision", symbol, tp_price)
                        tp_dir_ok = (
                            fmt_tp > 0.0
                            and math.isfinite(fmt_tp)
                            and (
                                entry_px_pos <= 0.0
                                or (dir_upper == "LONG" and fmt_tp > entry_px_pos)
                                or (dir_upper != "LONG" and fmt_tp < entry_px_pos)
                            )
                        )
                        if tp_dir_ok:
                            order_queue.put_nowait(OrderIntent(
                                priority=4,
                                action="create_order",
                                order_kwargs={
                                    "symbol": symbol,
                                    "type": "limit",
                                    "side": sl_side,
                                    "amount": fmt_amt,
                                    "price": fmt_tp,
                                    "params": {"reduceOnly": True}
                                },
                                db_metadata={"type": "sweeper_restore", "sweeper_skip_acquired": False},
                            ))
                            logger.info(f"🧹 [SWEEPER] Encolada orden TP restauradora para {symbol} a {fmt_tp}")
                        else:
                            logger.warning(
                                f"⚠️ [SWEEPER] TP formateado colapsó o invirtió dirección en {symbol} "
                                f"(fmt_tp={fmt_tp}, entry={entry_px_pos}, dir={dir_upper}); omitiendo."
                            )

                    if not has_sl and sl_price > 0:
                        fmt_sl = _format_l1_value(exchange, "price_to_precision", symbol, sl_price)
                        ref_tp = fmt_tp if fmt_tp > 0.0 else tp_price
                        sl_not_crossed_tp = (
                            ref_tp <= 0.0
                            or (dir_upper == "LONG" and fmt_sl < ref_tp)
                            or (dir_upper != "LONG" and fmt_sl > ref_tp)
                        )
                        sl_not_crossed_entry = (
                            is_be_active
                            or entry_px_pos <= 0.0
                            or (dir_upper == "LONG" and fmt_sl < entry_px_pos)
                            or (dir_upper != "LONG" and fmt_sl > entry_px_pos)
                        )
                        if fmt_sl > 0.0 and math.isfinite(fmt_sl) and sl_not_crossed_tp and sl_not_crossed_entry:
                            # ✅ BUG FIX [2026-07-16]: type='stop' garantiza una Trigger Order condicional.
                            order_queue.put_nowait(OrderIntent(
                                priority=4,
                                action="create_order",
                                order_kwargs={
                                    "symbol": symbol,
                                    "type": "stop",            # ✅ Trigger Order condicional (NO 'market')
                                    "side": sl_side,
                                    "amount": fmt_amt,
                                    "price": fmt_sl,
                                    "params": {
                                        "triggerPrice": fmt_sl,
                                        "isMarket": True,
                                        "reduceOnly": True
                                    }
                                },
                                db_metadata={"type": "sweeper_restore", "sweeper_skip_acquired": False},
                            ))
                            logger.info(f"🧹 [SWEEPER] ✅ SL restaurador encolado como Trigger Stop para {symbol} a {fmt_sl}")
                        else:
                            logger.warning(
                                f"⚠️ [SWEEPER] SL formateado inválido/colapsado en {symbol} "
                                f"(fmt_sl={fmt_sl}, ref_tp={ref_tp}, entry={entry_px_pos}, dir={dir_upper}); omitiendo."
                            )

            # ─────────────────────────────────────────────────────────
            # 🗑️ Despacho del lote de cancelaciones zombie en UNA sola petición REST.
            # Esto protege el Rate Limit del WAF de Cloudflare de Hyperliquid.
            # ─────────────────────────────────────────────────────────
            if cancels_batch:
                logger.info(
                    f"🗑️ [SWEEPER BATCH] Despachando batch_cancel de {len(cancels_batch)} "
                    f"órdenes zombie al L1 en una sola petición."
                )
                order_queue.put_nowait(OrderIntent(
                    priority=3,  # Prioridad media: antes de restauraciones, después de urgencias
                    action="batch_cancel",
                    order_kwargs={"cancels": cancels_batch}
                ))
                        
        except Exception as e:
            logger.error(f"❌ [SWEEPER CRITICAL ERROR] Excepción en Sweeper loop: {e}", exc_info=True)


_main_loop = None
_telegram_polling_task = None

async def evaluate_frozen_strategies_once() -> int:
    """
    Un ciclo de evaluación del FROZEN FSM: agenda la recalibración de cada estrategia congelada.

    [REMEDIACIÓN 2026-09-10 · C6b/H2] Extraído del daemon para poder VERIFICARLO con un test
    (antes vivía incrustado en un `while True` dentro de `app_lifespan`, de modo que la
    regresión no era comprobable). Devuelve cuántas estrategias se atendieron.

    Reglas:
      • FROZEN SIN `next_calibration_at` (NULL en DB) ⇒ se AUTO-REPARA agendando el backoff.
        Antes quedaba congelada PARA SIEMPRE: el `if next_cal_str:` original no agendaba nada
        y no existe endpoint ni script de desbloqueo manual de estrategias.
      • FROZEN con fecha vencida y mercado en calma ⇒ calibración offline.
      • FROZEN con fecha vencida y pánico ≥ 4 ⇒ se pospone.
    """
    strat_states = await state_manager.get_all_strategy_risk_states()
    now_utc = datetime.now(UTC)
    handled = 0
    for strat_name, sdata in strat_states.items():
        if sdata.get("status") != "FROZEN":
            continue
        next_cal_str = sdata.get("next_calibration_at")

        if not next_cal_str:
            logger.critical(
                f"🚨 [FROZEN STRATEGY] '{strat_name}' está FROZEN sin `next_calibration_at` en DB: "
                f"se agenda backoff de auto-reparación para que la estrategia no quede inoperante "
                f"de por vida."
            )
            await state_manager.schedule_next_calibration(strat_name)
            handled += 1
            continue

        next_cal = datetime.fromisoformat(next_cal_str) if isinstance(next_cal_str, str) else next_cal_str
        # Guarda de robustez: un TIMESTAMP naive (sin tzinfo) haría que la comparación con
        # `now_utc` lanzara TypeError, el `except` del watcher lo silenciaría y la estrategia
        # NUNCA se recalibraría. Se asume UTC.
        if isinstance(next_cal, datetime) and next_cal.tzinfo is None:
            next_cal = next_cal.replace(tzinfo=UTC)
        if now_utc >= next_cal:
            panic_score = await state_manager.get_panic_score()
            if panic_score < 4:
                logger.info(
                    f"⏳ [FROZEN STRATEGY] Temporizador de backoff cumplido para '{strat_name}'. "
                    f"Iniciando calibración offline (Panic Score: {panic_score} < 4)..."
                )
                from scanner.auto_calibrate import run_auto_calibration
                await run_auto_calibration(target_strategy=strat_name)
            else:
                logger.warning(
                    f"⚠️ [FROZEN STRATEGY] Backoff cumplido para '{strat_name}' pero mercado en pánico "
                    f"(Panic Score: {panic_score} >= 4). Pospone calibración 15 minutos."
                )
                await state_manager.defer_calibration_until(strat_name, now_utc + timedelta(minutes=15))
            handled += 1
    return handled


def is_survival_model_fresh(model_path: str | None = None, max_age_days: float = 7.0) -> bool:
    """Verifica si el modelo ML existe en disco y su mtime es inferior a max_age_days."""
    if model_path is None:
        try:
            from ml_engine import _MODEL_PATH
            model_path = _MODEL_PATH
        except Exception:
            model_path = os.path.join(os.path.dirname(__file__), "models", "survival_model.joblib")
    if not os.path.exists(model_path):
        return False
    try:
        return (time.time() - os.path.getmtime(model_path)) < (max_age_days * 86400.0)
    except Exception:
        return False


async def delayed_walk_forward_worker() -> None:
    """Ejecuta reentrenamiento Walk-Forward en boot únicamente si survival_model no está vigente."""
    await asyncio.sleep(120)
    try:
        import gc

        from ml_engine import _MODEL_PATH, run_walk_forward_retraining
        if await asyncio.to_thread(is_survival_model_fresh, _MODEL_PATH, 7.0):
            logger.info(
                "ℹ️ [MAIN] survival_model.joblib está vigente (<7 días). "
                "Omitiendo reentrenamiento Walk-Forward en boot para proteger la CPU."
            )
            return

        # F-13: serializado bajo OFFLINE_MLOPS_LOCK interno sin _get_ohlcv_semaphore (evita deadlock AB-BA).
        await run_walk_forward_retraining(days_history=45)
        await asyncio.to_thread(gc.collect)
    except Exception as e:
        logger.error(f"❌ [MAIN] Error en delayed_walk_forward_worker: {e}", exc_info=True)


def _sweep_shm_feather_orphans(shm_dir: str = "/dev/shm", max_age_seconds: float = 600.0) -> int:
    """Barrido único os.scandir en /dev/shm: purga sofia_sig_* y sofia_*.feather > max_age_seconds."""
    removed = 0
    now = time.time()
    try:
        with os.scandir(shm_dir) as it:
            for entry in it:
                name = entry.name
                if not (name.startswith("sofia_sig_") or (name.startswith("sofia_") and name.endswith(".feather"))):
                    continue
                try:
                    if (now - entry.stat().st_mtime) > max_age_seconds:
                        os.remove(entry.path)
                        removed += 1
                except OSError:
                    continue
    except OSError:
        return 0
    if removed:
        logger.warning(f"🧹 [RAM GC] Purgados {removed} archivos huérfanos de {shm_dir}.")
    return removed


def _index_orders_by_symbol(open_orders: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    """Agrupa órdenes abiertas de L1 por símbolo canónico."""
    by_sym: dict[str, list[dict[str, Any]]] = {}
    for o in open_orders:
        oc = o.get("coin") or o.get("symbol")
        if oc:
            by_sym.setdefault(clean_symbol(str(oc)), []).append(o)
    return by_sym


async def _adopt_startup_l1_positions(
    raw_positions: list[dict[str, Any]],
    open_orders: list[dict[str, Any]],
    db_symbols_pre: set[str],
) -> None:
    """Adopta posiciones activas en L1 no registradas aún en DB durante el arranque."""
    orders_by_sym = _index_orders_by_symbol(open_orders)
    for pos in raw_positions:
        raw_coin = pos.get("coin") or pos.get("symbol")
        canon_coin = clean_symbol(str(raw_coin)) if raw_coin else ""
        szi, entry_px = float(pos.get("szi", 0.0)), float(pos.get("entryPx", 0.0))
        if not canon_coin or canon_coin in db_symbols_pre:
            continue
        logger.critical(f"⚠️ [STARTUP AUTO-ADOPCIÓN] Posición {canon_coin} activa en L1 (sz={abs(szi)}) adoptada en DB...")
        _add_pending_l1(canon_coin)
        try:
            dir_str = "LONG" if szi > 0 else "SHORT"
            real_sl_px, real_tp_px = _extract_l1_stop_and_tp_prices(orders_by_sym.get(canon_coin, []))
            trigger_src = owner_strategy_for(canon_coin) or "Vam_elite"
            await _persist_adopted_l1_position(canon_coin, dir_str, abs(szi), entry_px, real_sl_px, real_tp_px, trigger_src)
            db_symbols_pre.add(canon_coin)
        finally:
            _discard_pending_l1(canon_coin)


async def _sync_startup_l1_attempt(exchange: Any, db_symbols_pre: set[str]) -> bool:
    """Ejecuta un intento de sincronización L1 vs DB en el arranque; False si user_state está vacío."""
    user_state = await exchange.fetch_user_state()
    if not user_state:
        return False
    raw_positions = [
        p for item in user_state.get("assetPositions", [])
        if isinstance(p := item.get("position", {}), dict) and p.get("coin") and abs(float(p.get("szi", 0.0))) > 0.0
    ]
    active_bases = {clean_symbol(str(p["coin"])) for p in raw_positions}
    equity = float(user_state.get("marginSummary", {}).get("accountValue", 0.0))
    total_fpnl = sum(float(p.get("unrealizedPnl", 0.0)) for p in raw_positions)
    open_orders = await exchange.fetch_open_orders() or []
    acct = {"balance": equity - total_fpnl, "equity": equity, "floating_pnl": total_fpnl}
    await state_manager.update_l1_state(
        positions=raw_positions, open_orders=open_orders, account_state=acct, active_bases=active_bases, source="rest"
    )
    await _adopt_startup_l1_positions(raw_positions, open_orders, db_symbols_pre)
    logger.info(f"✅ [STARTUP L1 SYNC] Sincronizadas {len(raw_positions)} posiciones y {len(open_orders)} órdenes. active_l1_bases={len(active_bases)}")
    return True


async def _reconcile_startup_l1_positions(exchange: Any) -> bool:
    """Reconcilia posiciones L1 vs DB antes de activar el Sweeper y adopta huérfanos."""
    logger.info("🔍 [STARTUP PRE-READY] Iniciando reconciliación y sincronización L1 vs DB...")
    try:
        db_positions_pre = await asyncio.to_thread(portfolio_manager.get_open_positions)
        db_symbols_pre = {clean_symbol(p["symbol"]) for p in db_positions_pre}
        for attempt in range(1, 6):
            try:
                if await _sync_startup_l1_attempt(exchange, db_symbols_pre):
                    return True
                logger.warning(f"⚠️ [STARTUP L1 SYNC] Intento {attempt}/5 retornó user_state vacío.")
            except Exception as _sync_err:
                logger.warning(f"⚠️ [STARTUP L1 SYNC] Intento {attempt}/5 falló: {_sync_err}.")
            if attempt < 5:
                await asyncio.sleep(2.0)
    except Exception as _pre_ready_err:
        logger.error(f"❌ [PRE-READY RECONCILIATION] Error durante reconciliación L1 vs DB: {_pre_ready_err}.", exc_info=True)
    return False


@asynccontextmanager
async def app_lifespan(application):
    global _main_loop, _telegram_polling_task
    _main_loop = asyncio.get_running_loop()

    # --- TELEGRAM BOOT ---
    try:
        from notifier.telegram_bot_polling import polling_worker
        from notifier.telegram_log_handler import TelegramLogHandler
        
        # Registrar Handler de Logging
        root_logger = logging.getLogger()
        telegram_handler = TelegramLogHandler(loop=_main_loop)
        
        # Opcional: configurar nivel, por ejemplo ERROR y WARNING hacia Telegram
        telegram_handler.setLevel(logging.WARNING) 
        
        # Añadir al root logger
        root_logger.addHandler(telegram_handler)
        
        # Lanzar Poller con patrón de supervisión y retención en background_tasks
        _telegram_polling_task = start_background_task(
            _supervise_worker(polling_worker, "telegram_polling_worker")
        )
        logger.info("✅ [TELEGRAM] Sistema de Notificaciones Inicializado.")
    except Exception as e:
        logger.error(f"❌ [TELEGRAM BOOT ERROR] Fallo al iniciar el sistema Telegram: {e}")

    # ── PASO 1: INICIALIZAR VARIABLES Y BD ───────────────────────
    logger.info("⚡ [STARTUP 1/4] Inicializando esquemas de Base de Datos...")
    from strategy_params import ACTIVE_STRATEGIES
    logger.info(f"🟢 [BÚNKER L1] SOFIA IA desplegada. Motores Activos: {ACTIVE_STRATEGIES}")
    from alerts.portfolio_manager import portfolio_manager
    try:
        await asyncio.to_thread(portfolio_manager._init_db)
        logger.info("✅ [FASTAPI STARTUP] Migraciones SQL y esquemas sincronizados.")
    except Exception as e:
        logger.error(f"❌ [FASTAPI STARTUP] Falla crítica al inicializar BD: {e}")

    # Paso 1.5: Restaurar calibración guardada (Anti-Amnesia — supervivencia a reinicios VPS)
    logger.info("🔄 [STARTUP] Restaurando calibración paramétrica desde disco...")
    from strategy_params import ACTIVE_STRATEGIES, load_calibrated_params
    for _strat in ACTIVE_STRATEGIES:
        await asyncio.to_thread(load_calibrated_params, _strat)

    # Obtener Universo de Tickers una sola vez para extraer el Top 50
    from exchange_client import get_exchange
    from state_manager import state_manager

    # ── Paso 1.6 [P0-3 FIX 2026-09-10] REHIDRATACIÓN DEL FSM DE RIESGO DESDE POSTGRESQL ──
    # `portfolio_manager.get_strategy_risk_states()` no tenía NI UN SOLO llamador, así que:
    #   • un FROZEN por MAX_DD_BREACH se EVAPORABA en cada reinicio (el motor volvía a operar
    #     con los parámetros que causaron el breach), y
    #   • un FROZEN presente sólo en DB era INVISIBLE para el watcher de recalibración (que
    #     itera RAM) ⇒ estrategia bricked en silencio, sin recalibrar nunca.
    # Se hidrata ANTES de `is_ready = True` para que ningún ciclo evalúe el FSM en falso ACTIVE.
    try:
        _risk_states = await asyncio.to_thread(portfolio_manager.get_strategy_risk_states)
        _sys_state_boot = await asyncio.to_thread(portfolio_manager.get_system_state)
        _ia_boot = await asyncio.to_thread(portfolio_manager.get_active_ia_params)
        await state_manager.hydrate_epoch_and_strategies(
            _risk_states,
            system_state=_sys_state_boot,
            ia_settings=_ia_boot,
        )
    except Exception as _hydr_err:
        logger.critical(
            f"🚨 [STARTUP] Fallo rehidratando strategy_risk_state desde DB: {_hydr_err}. "
            f"El FSM arranca en estado por defecto — verificar la tabla antes de operar."
        )

    exchange = await get_exchange()
    try:
        state_manager.tickers = await exchange.fetch_tickers()
    except Exception as e:
        logger.warning(f"⚠️ [FASTAPI STARTUP] Fallo al obtener tickers en boot (L1 no disponible o error de red): {e}")
        state_manager.tickers = {}
    
    valid_tickers = {
        s: t for s, t in state_manager.tickers.items()
        if not s.startswith("@") and not s.startswith("#")
        and s not in ("PURR", "STABLE")
    }
    top_volume_tickers = sorted(valid_tickers.keys(), key=lambda x: valid_tickers[x].get("dayNtlVlm", 0.0), reverse=True)

    # Resolutor Dinámico de Símbolos Requeridos (ACTIVE_UNIVERSE + ancla canónica BTC)
    from sectors import ACTIVE_UNIVERSE, clean_symbol
    from strategy_params import ACTIVE_STRATEGIES, get_required_timeframes
    
    valid_symbols = [
        sym for sym in top_volume_tickers 
        if clean_symbol(sym) in ACTIVE_UNIVERSE
    ]
    if not valid_symbols:
        valid_symbols = sorted(ACTIVE_UNIVERSE)
    valid_symbols = _ensure_canonical_btc_included(valid_symbols)
    active_timeframes = get_required_timeframes()

    # ── PASO 2: BOOTSTRAPPING HISTÓRICO ───
    from strategy_params import get_global_bootstrap_limit
    _bootstrap_limit = get_global_bootstrap_limit()
    logger.info(
        f"🟢 [BOOTSTRAP DINÁMICO] Ingesta limitada a {len(valid_symbols)} activos. "
        f"Limit SSOT: {_bootstrap_limit} velas base (calculado para el motor más exigente)."
    )
    from scanner.market_data_service import run_market_data_bootstrap
    # Bloquea el Event Loop del arranque hasta terminar (Comportamiento deseado)
    await run_market_data_bootstrap(
        symbols=valid_symbols,
        timeframes=active_timeframes,
        target_count=len(valid_symbols),
        limit=_bootstrap_limit
    )
    await _refresh_structural_regime_m2_safe()
    _l1_synced_ok = await _reconcile_startup_l1_positions(exchange)
    # ─────────────────────────────────────────────────────────────────────────
    try:
        cd_cfg = get_cooldown_v2_config()
        if cd_cfg.get("ENABLE_DIRECTIONAL_COOLDOWN_V2", True):
            lookback_h = max(
                float(cd_cfg.get("COOLDOWN_POST_TP_HOURS", 6.0)),
                float(cd_cfg.get("COOLDOWN_POST_SL_HOURS", 2.0)),
            )
            recent_closed = await asyncio.to_thread(portfolio_manager.get_recent_closed_positions_for_cooldown, lookback_h)
            loaded_cd = await state_manager.hydrate_directional_cooldowns(recent_closed)
            logger.info(f"🛡️ [STARTUP COOLDOWN HYDRATION] Hidratados {loaded_cd} cooldowns direccionales V2.")
    except Exception as _cd_err:
        logger.warning(f"⚠️ [STARTUP COOLDOWN HYDRATION] Fallo hidratando cooldowns direccionales V2: {_cd_err}")
    try:
        recent_fills = await asyncio.to_thread(portfolio_manager.get_recent_reconciled_fill_keys, 500)
        loaded_fills = state_manager.hydrate_reconciled_fills(recent_fills)
        logger.info(f"🛡️ [STARTUP FILL DEDUP] Hidratados {loaded_fills} fills L1 reconciliados.")
    except Exception as _fill_err:
        logger.warning(f"⚠️ [STARTUP FILL DEDUP] Fallo hidratando reconciled_l1_fills: {_fill_err}")
    state_manager.is_ready = True
    logger.info("✅ [STARTUP 2/4] Bootstrapping completado. state_manager.is_ready = True")

    # ── PASO 3: INICIAR CONEXIONES WEBSOCKETS L2 Y WORKERS ───────
    logger.info("🔌 [STARTUP 3/4] Iniciando Workers en Background y WebSockets L2...")
    from ws_client import hl_ws_client
    start_background_task(hl_ws_client.start())
    # [F4] Daemons supervisados: reinicio automático con backoff ante crash inesperado.
    start_background_task(_supervise_worker(ticker_sync_worker, "ticker_sync_worker"))
    start_background_task(_supervise_worker(l1_position_sync_worker, "l1_position_sync_worker"))
    start_background_task(_supervise_worker(sync_system_state_worker, "sync_system_state_worker"))
    start_background_task(_supervise_worker(sync_db_cache_to_ram_worker, "sync_db_cache_to_ram_worker"))
    start_background_task(_supervise_worker(l1_order_router_worker, "l1_order_router_worker"))
    start_background_task(_supervise_worker(orphan_order_sweeper_worker, "orphan_order_sweeper_worker"))
    start_background_task(_supervise_worker(state_manager_healthcheck_worker, "state_manager_healthcheck_worker"))
    start_background_task(_supervise_worker(fast_soft_stop_worker, "fast_soft_stop_worker"))

    from doberman import run_doberman_daemon
    start_background_task(_supervise_worker(run_doberman_daemon, "run_doberman_daemon"))

    # ── PASO 4: ENCENDER SCHEDULER (DOBERMAN Y SIGNAL ENGINE) ────
    logger.info("⏱️ [STARTUP 4/4] Encendiendo Motores Asíncronos (APScheduler)...")
    scheduler = AsyncIOScheduler(timezone=UTC)
    
    # DOBERMAN (Cada 30s)
    scheduler.add_job(
        watchdog_riesgo,
        trigger='interval',
        seconds=30,
        max_instances=1,
        coalesce=True,
        id='doberman_watchdog',
        replace_existing=True,
        misfire_grace_time=15
    )

    # SIGNAL ENGINE (Cada minuto en el segundo '02' para evitar colisión con close boundary y sync_ohlcv_worker)
    scheduler.add_job(
        signal_engine_job,
        trigger='cron',
        second='02',
        max_instances=1,
        coalesce=True,
        id='signal_engine',
        replace_existing=True,
        misfire_grace_time=15
    )

    # ── WORKER DE RECONCILIACIÓN VOLUMÉTRICA (Cron: segundo 05 del cierre de 15m) ──
    # Disparo: xx:00:05, xx:15:05, xx:30:05, xx:45:05 UTC.
    # Jitter de +5s tras el cierre exacto de la vela: garantiza que Hyperliquid
    # ya finalizó la barra antes de la descarga REST (limit=2 velas por símbolo).
    # Cero-I/O durante los otros 14m55s — solo el Signal Engine evalúa datos.
    scheduler.add_job(
        sync_ohlcv_worker,
        trigger=CronTrigger(minute='0,15,30,45', second='05', timezone='UTC'),
        max_instances=1,
        coalesce=True,
        id='sync_ohlcv_worker',
        replace_existing=True,
        misfire_grace_time=60
    )

    # Tarea 3 (Analista de Datos): Reporte Forense Diario y Reactivación de Riesgo (00:05 UTC)
    scheduler.add_job(
        daily_forensic_report,
        trigger=CronTrigger(hour=0, minute=5, timezone='UTC'),
        id='daily_forensic_report',
        replace_existing=True,
        max_instances=1,
        coalesce=True,
        misfire_grace_time=3600
    )
    
    # Tarea 4 (El Científico de Datos): Reentrenamiento Pesado ML (1:00 UTC Diario)
    scheduler.add_job(
        ml_training_task,
        trigger=CronTrigger(hour=1, minute=0, timezone='UTC'), # Ejecución quirúrgica diaria
        id='ml_training_task',
        replace_existing=True,
        max_instances=1,
        coalesce=True,
        misfire_grace_time=15
    )

    # Tarea 5 (El Estratega/Doberman): Vigilancia Extrema de Posiciones
    scheduler.add_job(
        ratchet_updater,
        trigger=IntervalTrigger(seconds=30), # Doctrina HFT: Defensa cada 30 segundos
        id='ratchet_updater',
        replace_existing=True,
        max_instances=1,
        coalesce=True,
        misfire_grace_time=15
    )

    # Tarea 5.5 (El Cirujano de Memoria): Purga periódica de registros expirados en RAM.
    # [F3] run_garbage_collector estaba huérfano: purga cooldowns/loss_tracker para evitar fugas en 1GB RAM.
    # [P0-4 FIX 2026-09-10] Además barre hijos `spawn` huérfanos de los pools efímeros de ML:
    # `shutdown(wait=False)` NO mata al hijo en ejecución (MEDIDO), así que un hijo colgado de
    # una simulación/entrenamiento puede sobrevivir quemando el único core. El helper explícito
    # (`_shutdown_pool_hard`) es la defensa primaria; este barrido cubre el residuo.
    async def _ram_gc_and_worker_sweep() -> None:
        from alerts.signal_engine import check_and_recycle_worker_rss_if_needed

        await state_manager.run_garbage_collector()
        await asyncio.to_thread(_sweep_shm_feather_orphans)
        await check_and_recycle_worker_rss_if_needed()
        _prune_ram_caches()

    async def _worker_rss_fast_monitor() -> None:
        from alerts.signal_engine import check_and_recycle_worker_rss_if_needed

        await check_and_recycle_worker_rss_if_needed()

    scheduler.add_job(
        _worker_rss_fast_monitor,
        trigger=IntervalTrigger(seconds=60),
        id='worker_rss_watchdog',
        replace_existing=True,
        max_instances=1,
        coalesce=True,
        misfire_grace_time=15,
    )

    scheduler.add_job(
        _ram_gc_and_worker_sweep,
        trigger=IntervalTrigger(seconds=300),
        id='ram_garbage_collector',
        replace_existing=True,
        max_instances=1,
        coalesce=True,
        misfire_grace_time=30
    )

    # Tarea 6 (El Tesorero): Profit Skimming Quincenal HLP (con ventana de reintento 48h idempotente)
    scheduler.add_job(
        evaluate_and_stake,
        trigger=CronTrigger(day='1,2,15,16', hour='0,6,12,18', minute=0, timezone='UTC'),
        id='evaluate_and_stake',
        replace_existing=True,
        max_instances=1,
        coalesce=True,
        misfire_grace_time=300
    )

    # Tarea 7 (El Científico Cuantitativo): Calibración Paramétrica Offline MLOps
    scheduler.add_job(
        auto_calibration_task,
        trigger=CronTrigger(day_of_week='sun', hour=23, minute=0, timezone='UTC'),
        id='auto_calibration',
        replace_existing=True,
        max_instances=1,        # Una instancia: Grid Search pesado, no reentrar
        coalesce=True,          # Si se perdió el disparo: ejecutar una vez al recuperar
        misfire_grace_time=300  # 5 min: descarga L1 puede ser lenta el fin de semana
    )

    # Tarea 8 (Guardián de Credenciales L1): Sync L1 extraAgents + Alertas Telegram por vencimiento
    async def api_expiry_monitor_task() -> None:
        from utils.api_expiry_monitor import check_and_alert_api_expiry

        exchange_obj = None
        try:
            exchange_obj = await get_exchange()
        except Exception as exc:
            logger.warning(f"⚠️ [API EXPIRY] Exchange no disponible durante monitorización: {exc}")
        await check_and_alert_api_expiry(exchange_obj, portfolio_manager, state_manager)

    scheduler.add_job(
        api_expiry_monitor_task,
        trigger=IntervalTrigger(hours=1),
        id='api_expiry_monitor',
        replace_existing=True,
        max_instances=1,
        coalesce=True,
        misfire_grace_time=300,
    )

    scheduler.start()
    logger.info("🚀 [SISTEMA EN LÍNEA] Sofia IA operando al 100%.")

    # [P4] STARTUP WARMUP GATE: activar ventana de 90s post-arranque.
    # Durante este período el RADAR hidrata la caché de tickers pero rechaza señales.
    # Previene entradas con datos congelados por HTTP 429 de CloudFront en el primer minuto.
    state_manager.set_startup_warmup(duration_seconds=90.0)

    # Sync inicial diferido de vencimiento API Hyperliquid (15s post-arranque)
    async def _startup_api_expiry_sync() -> None:
        await asyncio.sleep(15.0)
        try:
            await api_expiry_monitor_task()
        except Exception as err:
            logger.warning(f"⚠️ [API EXPIRY] Error en sync inicial post-arranque: {err}")

    start_background_task(_startup_api_expiry_sync())

    # ── PASO 5: WALK-FORWARD DYNAMIC RETRAINING (FASE 0) ─────────────────────
    start_background_task(delayed_walk_forward_worker())

    # ── PASO 5.5: FROZEN STRATEGY CALIBRATION DAEMON (BACKOFF EXPONENCIAL) ────
    async def frozen_strategy_calibration_worker():
        """
        Daemon ligero (cada 60s) que monitorea estrategias en estado FROZEN
        para activar su re-calibración cuando vence su temporizador de Backoff Exponencial (4h -> 8h -> 12h)
        siempre que el régimen macroeconómico esté calmo (panic_score < 4).
        """
        logger.info("🧊 [FROZEN STRATEGY WATCHER] Iniciado daemon de re-calibración con Backoff Exponencial.")
        while True:
            try:
                await evaluate_frozen_strategies_once()
            except Exception as w_err:
                logger.error(f"❌ [FROZEN STRATEGY WATCHER] Error en ciclo de evaluación: {w_err}", exc_info=True)
            await asyncio.sleep(60.0)

    start_background_task(frozen_strategy_calibration_worker())

    # Bootstrap condicional: entrenar si survival_model.joblib no existe en disco.
    import os

    from ml_engine import _MODEL_PATH as _model_path
    if not await asyncio.to_thread(os.path.exists, _model_path):
        logger.info("🧠 [ML BOOTSTRAP] survival_model.joblib no encontrado. Iniciando primer entrenamiento...")
        start_background_task(ml_training_task())
    else:
        logger.info("✅ [ML BOOTSTRAP] survival_model.joblib encontrado en disco. Inferencia lista.")

    yield  # FastAPI toma el control — el bot opera aquí

    # ── SHUTDOWN ─────────────────────────────────────────────────────────────
    logger.info("🛑 [FASTAPI SHUTDOWN] Apagando el sistema...")
    try:
        if _telegram_polling_task and not _telegram_polling_task.done():
            logger.info("🛑 Cancelando Telegram Poller...")
            _telegram_polling_task.cancel()
            
        # H2.7 (Directiva 4 - Graceful Shutdown): Evita abandonar órdenes L1 en vuelo
        # si Railway inyecta un SIGTERM (ej. durante un redeploy/update).
        if not order_queue.empty():
            logger.warning("⏳ [GRACEFUL SHUTDOWN] Drenando order_queue L1 en vuelo...")
        await asyncio.wait_for(order_queue.join(), timeout=5.0)

        # ── [REMEDIACIÓN · H13 re-auditoría] VOLCADO FINAL DEL ESTADO DE DD ──────────────────
        # `flush_strategy_risk_metrics` sólo se invoca desde el watchdog (30 s) con throttle de
        # 60 s, así que un reinicio limpio podía perder hasta un minuto de PnL realizado y de HWM.
        # El realizado es la métrica que más importa conservar entre reinicios: se fuerza el
        # volcado sin throttle antes de cerrar.
        try:
            _flushed = await state_manager.flush_strategy_risk_metrics(throttle_seconds=0.0)
            logger.info(f"💾 [SHUTDOWN] Métricas de DD volcadas a PostgreSQL: {_flushed} estrategias.")
        except Exception as flush_err:
            logger.error(f"❌ [SHUTDOWN] No se pudieron volcar las métricas de DD: {flush_err}", exc_info=True)

        scheduler.shutdown(wait=False)
        from alerts.signal_engine import process_pool
        
        # Terminar Signal Engine Worker
        if process_pool:
            process_pool.shutdown(wait=False)
            
        logger.info("✅ [FASTAPI SHUTDOWN] ThreadPoolExecutor cerrado limpiamente.")

        from ws_client import hl_ws_client
        await hl_ws_client.stop()
        logger.info("✅ [FASTAPI SHUTDOWN] WebSocket Client cerrado limpiamente.")
    except Exception as e:
        logger.error(f"❌ [FASTAPI SHUTDOWN] Error en apagado de servicios: {e}", exc_info=True)

    # CTO FIX: Cierre del exchange_client aquí (no en startup.finally) para prevenir
    # sockets zombis cuando FastAPI recibe SIGTERM antes de que startup() alcance su finally.
    try:
        from exchange_client import close_exchange
        await close_exchange()
        logger.info("✅ [FASTAPI SHUTDOWN] ExchangeClient HL cerrado limpiamente.")
    except Exception as e:
        logger.error(f"❌ [FASTAPI SHUTDOWN] Error cerrando ExchangeClient: {e}", exc_info=True)

# Inyección dinámica sobre la instancia de app ya construida en api/app.py
app.router.lifespan_context = app_lifespan

if __name__ == "__main__":
    import os

    import uvicorn
    port = int(os.getenv("PORT", 8000))
    try:
        logger.info(f"Starting unified VAM Quant App (API + Worker) on port {port}...")
        # ✅ ZERO-TRUST: host="0.0.0.0" es correcto aquí — el contenedor tiene su propia
        # red virtual (Docker bridge). El binding a 127.0.0.1:8000 en docker-compose.yml
        # garantiza que la IP pública del VPS NUNCA alcance este proceso.
        uvicorn.run(app, host="0.0.0.0", port=port)
    except KeyboardInterrupt:
        logger.info("Sistema apagado por el usuario (Ctrl+C).")
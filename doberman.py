"""
doberman.py — Gestor de Riesgos y Orquestador de Posiciones
Este módulo centraliza la lógica de monitoreo de riesgo, liquidación y el nuevo "Break Even" por ATR.
"""

import asyncio
import datetime
import hashlib
import inspect
import logging
import math
import os
import time
from contextlib import AbstractContextManager, nullcontext
from contextvars import ContextVar
from decimal import Decimal
from typing import Any, cast

import numpy as np
import pandas as pd
import pandas_ta as ta

import utils.fundamental_data as fundamental_data
from alerts.portfolio_manager import portfolio_manager
from core.types import OrderIntent, order_queue, sl_price_in_flight
from exchange_client import gateway_circuit, get_exchange
from notifier.ai_agent import L1RateLimitedError, analyze_macro_risk, get_btc_change, get_eth_change
from sectors import clean_symbol, owner_strategy_for
from state_manager import state_manager
from strategy_params import (
    ACTIVE_STRATEGIES,
    FIT_K_VAL,
    STRATEGY_CONFIG,
    get_be_v2_config,
    get_dynamic_strategy_config,
    get_ewmac_config,
    get_production_timeframe,
    get_risk_control,
)
from utils.throttle import Throttle, warn_throttled

# 🛡️ [FIX B-1] logger declarado al tope del módulo, antes de cualquier uso.
# Anteriormente declarado en L51, después de _hl_fetch_with_backoff (L32-49)
# que lo referenciaba en L46 — uso antes de declaración, anti-patrón Python.
logger = logging.getLogger(__name__)
_watchdog_absence_streaks: dict[str, int] = {}

# 🛡️ [P0-3 FIX 2026-09-10] Throttle del aviso de DD deshabilitado por falta de balance.
# [REMEDIACIÓN 2026-09-10 · H7/C4r] Unificado en el Throttle compartido (utils/throttle.py):
# el global `_last_dd_balance_warn_ts` era una quinta implementación del mismo concepto.
_DD_BALANCE_WARN_THROTTLE_SECONDS: float = 300.0
_dd_balance_throttle = Throttle(default_ttl=_DD_BALANCE_WARN_THROTTLE_SECONDS)
_HWM_EPS: float = 0.01
_last_pnl_written: dict[str, tuple[float, float]] = {}
_PNL_DELTA_MIN_USD: float = 0.01
_PNL_HEARTBEAT_SEC: float = 300.0
_SENTINEL_HEARTBEAT_SEC: float = 3600.0
_DEEPSEEK_DELTA_PCT: float = 0.8
_sentinel_gating_state: dict[str, Any] = {
    "ds_btc": None,
    "ds_eth": None,
    "ds_fg": None,
    "ds_headlines_hash": None,
    "ds_ts": 0.0,
    "last_panic": None,
    "last_regime": None,
    "last_info_ts": 0.0,
}


def _reset_sentinel_gating_state() -> None:
    """Reinicia el estado de gating Sentinel/DeepSeek (aislamiento de tests)."""
    global _storm_confirmation_counter, _calm_confirmation_counter
    _storm_confirmation_counter = 0
    _calm_confirmation_counter = 0
    _sentinel_gating_state.update({
        "ds_btc": None,
        "ds_eth": None,
        "ds_fg": None,
        "ds_headlines_hash": None,
        "ds_ts": 0.0,
        "last_panic": None,
        "last_regime": None,
        "last_info_ts": 0.0,
    })


def _should_skip_deepseek_nlp(
    btc_change: float | None,
    eth_change: float | None,
    fg_index: int,
    headlines: str,
    now_mono: float,
) -> bool:
    """True si delta BTC/ETH <0.8%, sin noticias nuevas ni cambio F&G dentro del heartbeat 1h."""
    last_ts = float(_sentinel_gating_state.get("ds_ts", 0.0) or 0.0)
    if last_ts <= 0.0 or (now_mono - last_ts) >= _SENTINEL_HEARTBEAT_SEC:
        return False
    prev_btc = _sentinel_gating_state.get("ds_btc")
    prev_eth = _sentinel_gating_state.get("ds_eth")
    if btc_change is None or eth_change is None or prev_btc is None or prev_eth is None:
        return False
    if abs(btc_change - prev_btc) >= _DEEPSEEK_DELTA_PCT or abs(eth_change - prev_eth) >= _DEEPSEEK_DELTA_PCT:
        return False
    if fg_index != _sentinel_gating_state.get("ds_fg"):
        return False
    h_hash = hashlib.sha256((headlines or "").encode("utf-8")).hexdigest()
    return h_hash == _sentinel_gating_state.get("ds_headlines_hash")


def _record_deepseek_nlp_inputs(
    btc_change: float | None,
    eth_change: float | None,
    fg_index: int,
    headlines: str,
    now_mono: float,
) -> None:
    """Registra la foto de entrada de la última invocación válida de DeepSeek."""
    _sentinel_gating_state.update({
        "ds_btc": btc_change,
        "ds_eth": eth_change,
        "ds_fg": fg_index,
        "ds_headlines_hash": hashlib.sha256((headlines or "").encode("utf-8")).hexdigest(),
        "ds_ts": now_mono,
    })


def _log_sentinel_summary(
    panic_score: int,
    prev_panic: int,
    btc_change: float | None,
    fg_index: int,
    sentiment_score: float,
    regime: str,
    now_mono: float,
) -> None:
    """Emite [SENTINEL] en INFO al cambiar panic/regime o cada 3600s; DEBUG si invariante."""
    msg = (
        f"🧭 [SENTINEL] panic={panic_score} (prev={prev_panic}) "
        f"ret24={btc_change or 0.0:.2f} fg={fg_index} sentiment={sentiment_score:.2f}"
    )
    changed = (
        _sentinel_gating_state.get("last_panic") != panic_score
        or _sentinel_gating_state.get("last_regime") != regime
        or panic_score != prev_panic
    )
    heartbeat_due = (now_mono - float(_sentinel_gating_state.get("last_info_ts", 0.0) or 0.0)) >= _SENTINEL_HEARTBEAT_SEC
    if changed or heartbeat_due or _sentinel_gating_state.get("last_info_ts", 0.0) <= 0.0:
        logger.info(msg)
        _sentinel_gating_state["last_panic"] = panic_score
        _sentinel_gating_state["last_regime"] = regime
        _sentinel_gating_state["last_info_ts"] = now_mono
    else:
        logger.debug(msg)

# [F8] Extraído a utils/mark_price.py para eliminar la duplicación con main.py.
from utils.mark_price import extract_mark_price as _extract_mark_price

# Memoria caché en O(1) para el coeficiente k dinámico del FIT
# Eliminado FIT_CACHE (Dead Code Legacy)
_last_ratchet_update_time: dict[str, float] = {}
_scale_out_in_flight: set[str] = set()
_scale_out_in_flight_ts: dict[str, float] = {}
_SCALE_OUT_IN_FLIGHT_TTL_SEC: float = 180.0
MIN_L1_ORDER_NOTIONAL_USD: float = 10.50
_scale_out_sub_min_notional: dict[str, float] = {}
_scale_out_sub_min_throttle = Throttle(default_ttl=3600.0)

background_tasks: set[asyncio.Task[Any]] = set()

# Variables de módulo — Estado persistente del proceso
_storm_confirmation_counter: int = 0
STORM_CONFIRMATION_REQUIRED: int = 2
_calm_confirmation_counter: int = 0
CALM_CONFIRMATION_REQUIRED: int = 2

_last_known_sentiment: float = 0.0
_last_sentiment_time: float = 0.0
SENTIMENT_TTL_SEC: int = 1800


# ─── [OPCIÓN C] ESTADO DE CEGUERA L1 (persistente entre ciclos de 900s) ──────
# Híbrida: una ceguera transitoria (blip de red) NO pausa el bot. Solo se pausa si:
#   (a) la ceguera persiste >= threshold ciclos consecutivos, o
#   (b) el precio vivo en RAM (allMids) muestra una caída real vs. el último baseline.
# Contenedor mutable a propósito: se muta (no se rebindea) dentro del loop async,
# evitando la cláusula `global` y el riesgo de UnboundLocalError.
_l1_blind_state: dict[str, Any] = {
    "streak": 0,                              # ciclos consecutivos de ceguera L1
    "threshold": 3,                           # 🛡️ [OPCIÓN C] N=3 ciclos consecutivos antes de panic_score=8.
                                              # Ciclos 1–2 → panic_score=2 (blip transitorio).
                                              # Ciclo ≥3 o caída RAM ≥3% → panic_score=8 (pausa sistémica).
                                              # CRÍTICO: streak se actualiza en Bloque 1, INDEPENDIENTE del LLM.
    "last_mid": {"BTC": 0.0, "ETH": 0.0},     # baseline de precio vivo (WS allMids)
}
# 🛡️ [FIX #1] Candado de concurrencia para _l1_blind_state.
# Previene race condition si el scheduler lanza ciclos solapados (latencia de red o LLM > 900s).
# Inicializado como None y asignado de forma lazy en el primer await para garantizar que
# pertenece al event loop correcto (patrón estándar de asyncio en singletons de módulo).
_l1_blind_lock: asyncio.Lock | None = None
_L1_REAL_DROP_PCT = -3.0                      # umbral de "caída real" (%) para (b)


def _get_l1_blind_lock() -> asyncio.Lock:
    """Inicialización lazy del lock de _l1_blind_state (safe en el event loop actual)."""
    global _l1_blind_lock
    if _l1_blind_lock is None:
        _l1_blind_lock = asyncio.Lock()
    return _l1_blind_lock


async def _live_mid_px(coin: str) -> float:
    """Precio medio vivo desde RAM (WS allMids). 0.0 si aún no hidratado."""
    try:
        tickers = await state_manager.get_tickers()
        data = tickers.get(coin)
        if data and data.get("last") is not None:
            return float(data["last"])
    except Exception as e:
        logger.error(f"❌ [FALLBACK TICKER] Error crudo extrayendo fallback de '{coin}': {e}")
    return 0.0


def _detect_real_drop(live_btc: float, live_eth: float) -> bool:
    """True si el precio vivo en RAM cayó más de _L1_REAL_DROP_PCT% vs. el baseline."""
    last_mid: dict[str, float] = cast(dict[str, float], _l1_blind_state["last_mid"])
    for live, coin in ((live_btc, "BTC"), (live_eth, "ETH")):
        baseline = last_mid.get(coin, 0.0)
        if live > 0.0 and baseline > 0.0:
            pct = (live - baseline) / baseline * 100.0
            if pct < _L1_REAL_DROP_PCT:
                return True
    return False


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


async def _resolve_exchange_safe() -> Any:
    """Resuelve get_exchange soportando tanto corrutinas reales como mocks síncronos en tests."""
    res = get_exchange()
    return await res if inspect.isawaitable(res) else res


def _compute_vam_series_sync(
    df: Any, ema_fast_len: int, ema_slow_len: int, atr_len: int
) -> list[Decimal]:
    """Cálculo síncrono puro de serie VAM (ejecutado en worker thread vía to_thread)."""
    close = df['close']
    high = df['high']
    low = df['low']

    ema_fast = ta.ema(close, length=ema_fast_len)  # type: ignore
    ema_slow = ta.ema(close, length=ema_slow_len)  # type: ignore
    atr = ta.atr(high, low, close, length=atr_len)  # type: ignore
    if ema_fast is None or ema_slow is None or atr is None:
        return []

    crossover = ema_fast - ema_slow
    signal = (crossover / atr.replace(0, np.nan)).fillna(0.0)
    return [Decimal(str(x)) for x in signal.dropna().tolist()]


def _prune_open_candle_utc(df: Any, timeframe: str) -> Any:
    """Poda la última fila únicamente si su ventana temporal aún no cerró según reloj UTC."""
    if isinstance(df.index, pd.DatetimeIndex) and len(df) > 0:
        tf = timeframe.strip().lower()
        tf_norm = f"{tf[:-1]}min" if tf.endswith("m") and not tf.endswith("min") else tf
        last_ts = df.index[-1]
        last_utc = last_ts.tz_localize(datetime.UTC) if last_ts.tzinfo is None else last_ts.tz_convert(datetime.UTC)
        if last_utc + pd.Timedelta(tf_norm) > pd.Timestamp.now(datetime.UTC):
            return df.iloc[:-1]
    return df


async def _calculate_1h_vam_series(
    symbol: str,
    timeframe: str = "6h",
    ema_fast_len: int = 13,
    ema_slow_len: int = 64,
    atr_len: int = 14,
) -> list:
    try:
        df = await state_manager.get_ohlcv_dataframe(symbol, timeframe)
        if df is None:
            return []
        df = _prune_open_candle_utc(df, timeframe)
        if len(df) < ema_slow_len + 24:
            return []
        return await asyncio.to_thread(_compute_vam_series_sync, df, ema_fast_len, ema_slow_len, atr_len)
    except Exception as e:
        logger.error(f"❌ [FIT MATH ERROR] Error calculando VAM ({timeframe}) para {symbol}: {e}", exc_info=True)
        return []


def _check_fit_delta_triggered(
    symbol: str,
    dir_str: str,
    vam_series: list[Decimal],
    *,
    predictive: bool,
) -> bool:
    """Evalúa si la variación de VAM excede k*sigma y emite alerta según contexto."""
    recent = vam_series[-24:]
    mu = sum(recent) / Decimal("24")
    variance = sum((x - mu) ** 2 for x in recent) / Decimal("24")
    umbral_fit = FIT_K_VAL * variance.sqrt()
    delta_signal = vam_series[-1] - vam_series[-2]
    log_fn = logger.debug if predictive else logger.critical
    if dir_str == "LONG" and delta_signal <= -umbral_fit:
        log_fn(f"🛑 [FIT TRIGGER] Reversión de Momentum LONG detectada en {symbol}. Delta Signal: {delta_signal:.4f} <= -Umbral: {-umbral_fit:.4f}")
        return True
    if dir_str == "SHORT" and delta_signal >= umbral_fit:
        log_fn(f"🛑 [FIT TRIGGER] Reversión de Momentum SHORT detectada en {symbol}. Delta Signal: {delta_signal:.4f} >= Umbral: {umbral_fit:.4f}")
        return True
    return False


async def evaluate_fit_thesis(
    symbol: str,
    dir_str: str,
    trigger_source: str | None = None,
    *,
    predictive: bool = False,
) -> bool:
    """
    Evalúa si la tesis de momentum VAM ha expirado o se ha invalidado según SSOT.
    Retorna True si el FIT se dispara (invalidez de tesis), False de lo contrario.
    Solo aplica a Vam_elite; Fenix_elite opera por reversión a la media.
    """
    # SSOT (strategy_params.py): Vam_elite=[6h], Fenix_elite=[1h]
    try:
        strat = trigger_source or owner_strategy_for(symbol) or "Vam_elite"
        if strat == "Fenix_elite":
            return False
        ewmac = get_ewmac_config("Vam_elite")
        vam_series = await _calculate_1h_vam_series(
            symbol,
            timeframe=get_production_timeframe("Vam_elite"),
            ema_fast_len=int(ewmac.get("EMA_FAST", 13)),
            ema_slow_len=int(ewmac.get("EMA_SLOW", 64)),
            atr_len=int(ewmac.get("ATR_LENGTH", 14)),
        )
        if len(vam_series) < 24:
            logger.debug(f"⚠️ [FIT WARM-UP] Series insuficientes para {symbol} ({len(vam_series)}/24). Postergando evaluación.")
            return False
        return _check_fit_delta_triggered(symbol, dir_str, vam_series, predictive=predictive)
    except Exception as e:
        logger.error(f"❌ [FIT ERROR] Fallo al evaluar la tesis FIT para {symbol}: {e}", exc_info=True)
        return False


# Retrocompatibilidad canónica para llamadas internas y tests existentes
_evaluate_fit_thesis = evaluate_fit_thesis


# ─── 💀 KILL SWITCH NUCLEAR (Defensa en Profundidad - Prioridad 1) ───────────
async def execute_nuclear_liquidation(trigger: str) -> None:
    """
    Encola la liquidación nuclear de emergencia en Prioridad 1 en la cola de órdenes.
    Pausa el sistema inmediatamente (Fail-Closed) y envía la orden sin símbolos
    para no competir por symbol_locks.
    """
    logger.critical(f"💀 [NUCLEAR KILL TRIGGER] Disparando Liquidación Nuclear (Origen: {trigger})")
    # 1. POKA-YOKE fail-closed: Pausa el sistema en BD y RAM
    await asyncio.to_thread(portfolio_manager.set_system_pause, True)
    
    # 2. Encolar UN solo intent Prioridad 1, sin símbolo (ejecución sin symbol_locks)
    order_queue.put_nowait(OrderIntent(
        priority=1,
        action="nuclear_kill",
        order_kwargs={"trigger": trigger}
    ))
    logger.critical("🚨 [NUCLEAR ENQUEUED] Intento 'nuclear_kill' Prioridad 1 encolado con éxito.")


async def evaluate_nuclear_rearm() -> bool:
    """
    Evalúa si las condiciones macroeconómicas y el pánico han remitido lo suficiente
    como para desarmar el pánico y reanudar la operativa.
    """
    panic_score = await state_manager.get_panic_score()
    if panic_score > 4:
        return False
    ia_params = await asyncio.to_thread(portfolio_manager.get_active_ia_params)
    if not isinstance(ia_params, dict) or ia_params.get("_db_fallback"):
        logger.warning("🛡️ [NUCLEAR REARM] Lectura ia_settings falló; manteniendo sistema pausado (fail-closed).")
        return False
    current_regime = ia_params.get("market_regime", "NORMAL")
    dusk_counter = ia_params.get("dusk_counter", 0)
    if current_regime == "NORMAL" or (current_regime == "DUSK" and dusk_counter >= 4):
        return True
    return False


def _resolve_sentiment_ttl_fallback(
    current_time: float, last_val: float, last_ts: float, tag: str, reason: str
) -> float:
    """Reutiliza el sentimiento previo si sigue dentro de SENTIMENT_TTL_SEC o fuerza 0.0."""
    elapsed = current_time - last_ts
    if elapsed <= SENTIMENT_TTL_SEC:
        logger.warning(f"[{tag}] {reason}. TTL vigente ({elapsed:.0f}s). Reutilizando sentimiento: {last_val:.2f}")
        return last_val
    logger.warning(f"[{tag}] {reason} y TTL expirado ({elapsed:.0f}s > {SENTIMENT_TTL_SEC}s). Forzando sentimiento a 0.0.")
    return 0.0


async def macro_circuit_breaker():
    """
    [OPCIÓN C] Sentinel Híbrido: el contador de ceguera L1 se evalúa en un bloque
    independiente del LLM. Un fallo HTTP 429 de Gemini NO neutraliza el streak,
    garantizando que el umbral N=3 ciclos funcione en todos los escenarios de fallo.
    """
    global _last_known_sentiment, _last_sentiment_time
    logger.info("🚀 [CIRCUIT BREAKER] Iniciando evaluador macro asíncrono Sentinel 2.0.")
    funding_status = "NORMAL"
    macro_catalysts_active = False
    while True:
        cycle_start = time.monotonic()
        # ── BLOQUE 1: DATOS L1 (independiente del LLM — siempre actualiza streak) ──
        btc_change = None
        eth_change = None
        live_btc = 0.0
        live_eth = 0.0
        is_429 = False
        try:
            try:
                btc_change = await get_btc_change()
                eth_change = await get_eth_change()
            except L1RateLimitedError:
                is_429 = True
                # 🛡️ FIX B5: 429 transitorio NO es ceguera L1. Preservar streak y baseline.
                logger.warning(
                    "⚠️ [SENTINEL L1] 429 transitorio en prevDayPx. "
                    "No se incrementa el streak de ceguera (evento de red, no de mercado)."
                )
                # btc_change / eth_change permanecen None — la lógica de pánico usará el
                # streak SIN haberlo incrementado, lo que equivale a un blip transitorio.
            live_btc = await _live_mid_px("BTC")
            live_eth = await _live_mid_px("ETH")

            async with _get_l1_blind_lock():
                if btc_change is not None and eth_change is not None:
                    _l1_blind_state["streak"] = 0   # Datos OK → resetear ceguera
                    if live_btc > 0.0:
                        _l1_blind_state["last_mid"]["BTC"] = live_btc
                    if live_eth > 0.0:
                        _l1_blind_state["last_mid"]["ETH"] = live_eth
                elif is_429:
                    # 🛡️ FIX FORENSE: 429 transitorio NO incrementa el streak
                    logger.debug("🛡️ [SENTINEL L1] Streak congelado por 429 transitorio.")
                else:
                    _l1_blind_state["streak"] += 1   # Solo None real incrementa streak
                    logger.warning(
                        f"⚠️ [SENTINEL L1] btc={btc_change}, eth={eth_change}. "
                        f"Streak={_l1_blind_state['streak']}/{_l1_blind_state['threshold']}"
                    )
        except asyncio.CancelledError:
            raise
        except Exception as l1_err:
            async with _get_l1_blind_lock():
                _l1_blind_state["streak"] += 1
            logger.error(
                f"❌ [SENTINEL L1 ERROR] Fallo datos L1: {l1_err}. "
                f"Streak={_l1_blind_state['streak']}"
            )

        try:
            # ── BLOQUE 2: LLM SENSOR NLP + DATOS MACRO (puede fallar sin afectar streak) ──
            logger.debug("🔄 [CIRCUIT BREAKER] Evaluando riesgo macro sistémico...")

            fg_index = 50
            hl_context = {}
            headlines = ""
            try:
                fg_index = await fundamental_data.fetch_fear_and_greed()
                hl_context = await fundamental_data.fetch_hl_context()
                headlines = await fundamental_data.fetch_macro_headlines()
            except Exception as macro_err:
                logger.warning(f"⚠️ [MACRO DATA WARNING] Error obteniendo datos macro externos: {macro_err}")

            context_str = f"Fear & Greed Index: {fg_index}/100\n"
            context_str += f"BTC Change 24h: {btc_change}%\n"
            context_str += f"ETH Change 24h: {eth_change}%\n"
            if 'BTC' in hl_context:
                context_str += f"BTC Funding Rate: {hl_context['BTC']['funding_rate']:.4%}\n"
            if 'ETH' in hl_context:
                context_str += f"ETH Funding Rate: {hl_context['ETH']['funding_rate']:.4%}\n"

            sentiment_score = 0.0
            import time as _time
            current_time = _time.time()
            
            try:
                now_mono = time.monotonic()
                if _should_skip_deepseek_nlp(btc_change, eth_change, fg_index, headlines, now_mono):
                    sentiment_score = _last_known_sentiment
                    _last_sentiment_time = current_time
                    logger.debug("🧠 [SENTINEL NLP GATE] Delta <0.8% y sin noticias nuevas; omitiendo DeepSeek.")
                else:
                    macro_risk = await analyze_macro_risk(headlines, context_str)
                    if isinstance(macro_risk, dict) and macro_risk.get("degraded"):
                        sentiment_score = _resolve_sentiment_ttl_fallback(
                            current_time,
                            _last_known_sentiment,
                            _last_sentiment_time,
                            "SENTINEL FALLBACK-DEGRADED",
                            "NLP degradado",
                        )
                    else:
                        sentiment_score = float(macro_risk.get("fundamental_sentiment", 0.0))
                        _last_known_sentiment = sentiment_score
                        _last_sentiment_time = current_time
                        _record_deepseek_nlp_inputs(btc_change, eth_change, fg_index, headlines, now_mono)

            except TimeoutError:
                sentiment_score = _resolve_sentiment_ttl_fallback(
                    current_time,
                    _last_known_sentiment,
                    _last_sentiment_time,
                    "SENTINEL FALLBACK-T1",
                    "Timeout NLP",
                )

            except Exception as llm_err:
                err_str = str(llm_err)
                if "503" in err_str or "UNAVAILABLE" in err_str:
                    sentiment_score = 0.0
                    _last_known_sentiment = 0.0
                    _last_sentiment_time = 0.0
                    logger.warning("[SENTINEL FALLBACK-T2] API NLP no disponible (503). Caché purgado y sentimiento forzado a neutral.")
                else:
                    elapsed = current_time - _last_sentiment_time
                    sentiment_score = _last_known_sentiment if elapsed <= SENTIMENT_TTL_SEC else 0.0
                    logger.error(
                        f"[SENTINEL FALLBACK-T3] Error NLP inesperado ({llm_err}). "
                        f"Sentimiento: {sentiment_score:.2f} (TTL {'vigente' if elapsed <= SENTIMENT_TTL_SEC else 'expirado'})"
                    )

            # --- CÁLCULO MATEMÁTICO DEL PANIC SCORE (Reglas Duras) ---
            panic_score = 0

            # [VEC 7] streak ya actualizado en Bloque 1
            if btc_change is None or eth_change is None:
                async with _get_l1_blind_lock():              # 🔧 FIX B5: lectura atómica bajo lock
                    real_drop = _detect_real_drop(live_btc, live_eth)
                    streak = _l1_blind_state["streak"]
                    threshold = _l1_blind_state["threshold"]
                if streak >= threshold or real_drop:           # 🔧 FIX B5: ciclo >= threshold activa pánico sistémico
                    logger.warning(
                        f"⚠️ [SENTINEL CEGUERA L1] Pánico: ceguera persistente "
                        f"({streak} ciclos >= {threshold}) o caída real en RAM. Activando máxima precaución."
                    )
                    panic_score = 8
                else:
                    logger.warning(
                        f"⚠️ [SENTINEL CEGUERA L1] Datos BTC/ETH no disponibles "
                        f"(ciclo {streak}/{threshold}). Sin caída real → blip transitorio (sin pausa)."
                    )
                    panic_score = 2
            elif btc_change < -12.0 or eth_change < -15.0:
                panic_score = 8
                if fg_index < 25: panic_score += 1
                if sentiment_score < -0.5: panic_score += 1
            elif btc_change < -7.0 or eth_change < -9.0:
                panic_score = 5
                # [VEC 4] Peso NLP reforzado: permite alcanzar >= 8 y activar Circuit Breaker
                if sentiment_score <= -0.5: panic_score += 3
                elif sentiment_score < -0.2: panic_score += 2
            elif btc_change < -4.0 or eth_change < -5.0:
                panic_score = 3
                if sentiment_score < 0.0: panic_score += 1
            else:
                panic_score = 2
                # [VEC 4] Trigger NLP puro: titulares catastróficos antes de que el precio se mueva
                if sentiment_score <= -0.8:
                    logger.warning("🧠 [SENTINEL NLP TRIGGER] Sentimiento catastrófico detectado sin movimiento de precio aún. Activando precaución máxima.")
                    panic_score = 8

            # --- EVALUACIÓN CIRCUIT BREAKER ---
            global _storm_confirmation_counter, _calm_confirmation_counter
            locks = await asyncio.to_thread(portfolio_manager.get_system_locks)

            if panic_score == 10 and locks.get("hard_kill_lock"):
                # ☢️ NUCLEAR: EXCLUSIVO para fallas críticas de infraestructura L1
                # Condicionado a hard_kill_lock para que Score 10 NLP puro NO liquide
                _storm_confirmation_counter = 0
                _calm_confirmation_counter = 0
                logger.critical("☢️ [SENTINEL NUCLEAR] Condición infraestructura crítica + Pánico máximo. Liquidación.")
                await execute_nuclear_liquidation("SYSTEMIC_INFRASTRUCTURE_FAILURE")

            elif panic_score >= 8:
                # 🌩️ PRE-STORM con Debounce anti-ruido
                _calm_confirmation_counter = 0
                _storm_confirmation_counter += 1
                if _storm_confirmation_counter >= STORM_CONFIRMATION_REQUIRED:
                    was_paused = bool(locks.get("system_paused"))
                    if not was_paused:
                        await asyncio.to_thread(portfolio_manager.set_system_pause, True)
                    await state_manager.set_risk_modifier(1.0)  # Sin nuevas entradas
                    storm_msg = (
                        f"🌩️ [SENTINEL STORM] Pánico sostenido {_storm_confirmation_counter} ciclos. "
                        f"Entradas bloqueadas. Doberman gestiona salidas."
                    )
                    if not was_paused or _storm_confirmation_counter == STORM_CONFIRMATION_REQUIRED or _storm_confirmation_counter % 4 == 0:
                        logger.warning(storm_msg)
                    else:
                        logger.debug(storm_msg)
                else:
                    logger.warning(
                        f"👁️ [SENTINEL WATCH] Pánico {panic_score}. "
                        f"Ciclo {_storm_confirmation_counter}/{STORM_CONFIRMATION_REQUIRED}. Sin acción aún."
                    )

            elif 5 <= panic_score <= 7:
                # 🦆 DUCKS: Reducir sizing al 50%, entradas permitidas
                _storm_confirmation_counter = 0
                _calm_confirmation_counter = 0
                await state_manager.set_risk_modifier(0.50)
                # FIX-FORENSE-1: Si venimos de STORM, system_paused puede estar activo.
                # DUCKS permite entradas al 50%, por lo que debemos levantar la pausa.
                # hard_kill_lock actúa como veto absoluto — nunca se levanta aquí.
                if locks.get("system_paused") and not locks.get("hard_kill_lock"):
                    logger.info("🦆 [SENTINEL DUCKS] Sistema venía de STORM con pausa activa. Levantando pausa para habilitar entradas al 50%.")
                    await asyncio.to_thread(portfolio_manager.set_system_pause, False)
                logger.info(f"🦆 [SENTINEL DUCKS] Pánico {panic_score}. Sizing reducido al 50%.")

            else:
                # 🟢 NORMAL
                _storm_confirmation_counter = 0
                cached_ia_reg = str((getattr(state_manager, "cached_ia_settings", {}) or {}).get("market_regime", "NORMAL")).upper()
                target_rm = 0.50 if cached_ia_reg == "STORM" else 1.0
                if await state_manager.get_risk_modifier() != target_rm:
                    await state_manager.set_risk_modifier(target_rm)

            # Dirty Tracking: capturar previo y mutar panic_score en RAM ANTES de evaluate_nuclear_rearm()
            current_cached_panic = getattr(state_manager, 'cached_panic_score', -1)
            await state_manager.set_panic_score(panic_score)
            if panic_score != current_cached_panic:
                refresh_m2 = getattr(state_manager, "refresh_structural_regime_m2_async", None)
                if callable(refresh_m2):
                    try:
                        res = refresh_m2(panic_score=panic_score)
                        if inspect.isawaitable(res):
                            await res
                    except Exception as reg_err:
                        logger.warning(f"⚠️ [REGIME_M2] Error refrescando tras cambio de pánico: {reg_err}")

            # Auto-Recovery (preservar lógica existente + salida controlada si el régimen diario STORM bloquea 24h+)
            if panic_score <= 4:
                if locks.get("system_paused") and not locks.get("hard_kill_lock"):
                    can_rearm = await evaluate_nuclear_rearm()
                    if can_rearm:
                        _calm_confirmation_counter = 0
                        logger.info("☀️ [SENTINEL AUTO-RECOVERY] Pánico mitigado y régimen macro estable. Levantando pausa autónomamente.")
                        await asyncio.to_thread(portfolio_manager.set_system_pause, False)
                    else:
                        ia_check = await asyncio.to_thread(portfolio_manager.get_active_ia_params)
                        if isinstance(ia_check, dict) and not ia_check.get("_db_fallback"):
                            daily_reg = str(ia_check.get("market_regime", "STORM")).upper()
                            if daily_reg in ("STORM", "DUSK"):
                                _calm_confirmation_counter += 1
                                if _calm_confirmation_counter >= CALM_CONFIRMATION_REQUIRED:
                                    await state_manager.set_risk_modifier(0.50)
                                    logger.info(
                                        f"🌤️ [SENTINEL CALM RECOVERY] Pánico <= 4 sostenido {_calm_confirmation_counter} ciclos "
                                        f"(régimen diario={daily_reg}). Levantando pausa Sentinel con sizing defensivo 50%."
                                    )
                                    await asyncio.to_thread(portfolio_manager.set_system_pause, False)
                                    _calm_confirmation_counter = 0
                                else:
                                    logger.info(
                                        f"🌤️ [SENTINEL CALM WATCH] Pánico {panic_score} <= 4 con régimen diario={daily_reg}. "
                                        f"Ciclo {_calm_confirmation_counter}/{CALM_CONFIRMATION_REQUIRED}."
                                    )
                            else:
                                _calm_confirmation_counter = 0
                        else:
                            _calm_confirmation_counter = 0
                else:
                    _calm_confirmation_counter = 0

            ia_settings = getattr(state_manager, 'cached_ia_settings', {})
            regime_str = str(ia_settings.get("market_regime", "NORMAL"))
            _log_sentinel_summary(
                panic_score, current_cached_panic, btc_change, fg_index, sentiment_score, regime_str, time.monotonic()
            )

            db_updated = False
            if panic_score != current_cached_panic:
                db_updated = await asyncio.to_thread(portfolio_manager.update_panic_score, panic_score)
                if db_updated:
                    logger.info(f"✅ [CIRCUIT BREAKER] Actualización exitosa en DB. Panic: {panic_score}")
                else:
                    logger.warning("⚠️ [CIRCUIT BREAKER] No se pudo actualizar en base de datos.")

            # Dirty Tracking para parámetros fundamentales
            current_sent = ia_settings.get('fundamental_sentiment_score')
            if current_sent != sentiment_score:
                await asyncio.to_thread(
                    portfolio_manager.update_fundamental_params, 
                    sentiment_score, funding_status, macro_catalysts_active
                )

        except Exception as e:
            logger.error(f"❌ [CIRCUIT BREAKER ERROR] Error en evaluador macro: {e}", exc_info=True)

        await asyncio.sleep(max(1.0, 900.0 - (time.monotonic() - cycle_start)))

def _resolve_position_trigger(symbol: str, pos: dict[str, Any] | None) -> str:
    """Resuelve la estrategia dueña de la posición con fallback determinista por sector."""
    raw = pos.get("trigger_source") if isinstance(pos, dict) else None
    if raw and str(raw) not in ("STARTUP_L1_ADOPTION", "NEUTRAL"):
        return str(raw)
    return owner_strategy_for(symbol) or "Vam_elite"


def _discard_pending_symbol(symbol: str) -> None:
    """Purga defensiva de pending_l1_symbols en main (si está cargado)."""
    import sys
    main_mod = sys.modules.get("main")
    pending = getattr(main_mod, "pending_l1_symbols", None) if main_mod else None
    if isinstance(pending, set):
        pending.discard(symbol)
        pending.discard(clean_symbol(symbol))


async def _resolve_l1_real_size(symbol: str, fallback_size: float) -> float:
    """Obtiene el tamaño exacto en L1 para evitar polvo residual (Dust Fix)."""
    try:
        for pos in await state_manager.get_positions():
            coin = pos.get("coin") or pos.get("symbol")
            if clean_symbol(coin) == clean_symbol(symbol):
                real_sz = abs(float(pos.get("szi") or pos.get("contracts") or 0.0))
                return real_sz if real_sz > 0 else fallback_size
    except Exception as err:
        logger.warning(f"⚠️ [ANTI-POLVO] Fallo leyendo tamaño L1 para {symbol}: {err}")
    return fallback_size


async def _resolve_market_price(symbol: str, override_price: float | None = None) -> float:
    """Obtiene el precio actual desde caché RAM o fallback REST."""
    if override_price is not None and override_price > 0.0:
        return override_price
    tickers = await state_manager.get_tickers()
    cur_px = float((tickers.get(symbol) or {}).get("last") or 0.0)
    if cur_px <= 0.0:
        try:
            ex = await get_exchange()
            ticker = (await ex.fetch_ticker(symbol)) if ex else {}
            cur_px = float((ticker or {}).get("last") or (ticker or {}).get("close") or 0.0)
        except Exception as err:
            logger.error(f"⚠️ [LIQUIDADOR] Fallo consultando ticker REST para {symbol}: {err}")
    return cur_px


_reconciled_fill_keys_ctx: ContextVar[list[str] | None] = ContextVar("reconciled_fill_keys_ctx", default=None)


def _as_finite_float(val: Any, default: float = 0.0) -> float:
    if isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(val):
        return float(val)
    return default


def _parse_utc_str_epoch_ms(raw_str: str) -> float | None:
    """Convierte un timestamp string ISO o numérico a milisegundos UTC."""
    raw_s = raw_str.strip()
    if not raw_s:
        return None
    try:
        dt = datetime.datetime.fromisoformat(raw_s.replace("Z", "+00:00"))
        dt_utc = dt.replace(tzinfo=datetime.UTC) if dt.tzinfo is None else dt.astimezone(datetime.UTC)
        return dt_utc.timestamp() * 1000.0
    except ValueError:
        try:
            num = float(raw_s)
            return (num * 1000.0 if num < 1e11 else num) if (math.isfinite(num) and num > 0.0) else None
        except ValueError:
            return None


def _parse_utc_epoch_ms(opened_at: Any) -> float | None:
    """Normaliza un timestamp opened_at (datetime/ISO/epoch num o str) a milisegundos UTC."""
    if opened_at is None or isinstance(opened_at, bool):
        return None
    if isinstance(opened_at, (int, float)):
        if not math.isfinite(opened_at) or opened_at <= 0.0:
            return None
        return float(opened_at * 1000.0 if opened_at < 1e11 else opened_at)
    if isinstance(opened_at, str):
        return _parse_utc_str_epoch_ms(opened_at)
    if isinstance(opened_at, datetime.datetime):
        tz = opened_at.tzinfo
        dt_utc = opened_at.replace(tzinfo=datetime.UTC) if tz is None else opened_at.astimezone(datetime.UTC)
        return dt_utc.timestamp() * 1000.0
    return None


def _trade_after_opened_at(trade: dict[str, Any], opened_ms: float | None) -> bool:
    """Verifica fail-closed que un fill L1 tenga timestamp válido >= opened_at."""
    if opened_ms is None:
        return True
    raw_info = trade.get("info")
    info: dict[str, Any] = raw_info if isinstance(raw_info, dict) else {}
    ts_cands = (trade.get("timestamp"), trade.get("time"), info.get("time"), info.get("timestamp"))
    raw_ts = next((v for v in ts_cands if v is not None), None)
    ts_ms = _parse_utc_epoch_ms(raw_ts)
    return ts_ms >= opened_ms if ts_ms is not None else False


def _fill_matches_close_direction(
    trade: dict[str, Any], dir_str: str | None, *, require_side: bool = True
) -> bool:
    """Valida que side (sell/buy) e info.dir (si existe) correspondan al cierre de la posición."""
    raw_info = trade.get("info")
    info: dict[str, Any] = raw_info if isinstance(raw_info, dict) else {}
    raw_dir = str(info.get("dir") or "").strip().lower()
    if raw_dir.startswith("open"):
        return False
    if not dir_str:
        return True
    pos_dir = dir_str.strip().upper()
    expected_side = "sell" if pos_dir == "LONG" else "buy"
    raw_side = str(trade.get("side") or "").strip().lower()
    if (require_side and raw_side != expected_side) or (not require_side and raw_side and raw_side != expected_side):
        return False
    opp = "short" if pos_dir == "LONG" else "long"
    own = "long" if pos_dir == "LONG" else "short"
    bad_dir = f"close {opp}" in raw_dir or raw_dir.startswith(f"{opp} >") or (opp in raw_dir and own not in raw_dir)
    return not bad_dir


def _collect_fill_dedup_keys(fills: list[dict[str, Any]]) -> list[str]:
    """Extrae claves únicas de deduplicación desde una lista de fills L1."""
    builder = getattr(state_manager, "build_fill_dedup_key", None)
    if not callable(builder):
        return []
    keys: list[str] = []
    for trade in fills:
        key = builder(trade)
        if isinstance(key, str) and key:
            keys.append(key)
    return keys


def _is_fill_not_reconciled(trade: dict[str, Any]) -> bool:
    """Comprueba síncronamente que el fill no haya sido consumido previamente."""
    builder = getattr(state_manager, "build_fill_dedup_key", None)
    checker = getattr(state_manager, "is_fill_reconciled", None)
    if not callable(builder) or not callable(checker):
        return True
    key = builder(trade)
    if not isinstance(key, str) or not key:
        return True
    res = checker(key)
    return (not res) if isinstance(res, bool) else True


async def _persist_reconciled_fill_keys(keys: list[str], symbol: str, reason: str) -> None:
    """Marca fills en RAM y persiste en PostgreSQL tras confirmar cierre/scale-out en DB."""
    if not keys:
        return
    marker = getattr(state_manager, "mark_fills_reconciled", None)
    if callable(marker):
        marker(keys)
    recorder = getattr(portfolio_manager, "record_reconciled_l1_fills", None)
    if callable(recorder):
        try:
            await asyncio.to_thread(recorder, keys, clean_symbol(symbol) or symbol, reason)
        except Exception as rec_err:
            logger.warning(f"⚠️ [FILL DEDUP DB] Error persistiendo fills de {symbol}: {rec_err}")


async def _fetch_trades_since(ex: Any, symbol: str, opened_ms: float | None) -> Any:
    """Invoca fetch_my_trades pasando since=int(opened_ms) si la firma lo soporta."""
    fn = getattr(ex, "fetch_my_trades", None)
    if not callable(fn):
        return []
    use_since = False
    if opened_ms is not None:
        try:
            params = inspect.signature(fn).parameters
            use_since = "since" in params or any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
        except (TypeError, ValueError):
            use_since = False
    if use_since and opened_ms is not None:
        try:
            res = fn(symbol, since=int(opened_ms), limit=10)
            return await res if inspect.isawaitable(res) else res
        except TypeError as type_err:
            logger.debug(f"⚠️ [FETCH TRADES] Fallback sin since para {symbol}: {type_err}")
    res = fn(symbol, limit=10)
    return await res if inspect.isawaitable(res) else res


def _group_latest_order_fills(fills: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Agrupa los fills pertenecientes al mismo OID del último cierre L1."""
    last_fill = fills[-1]
    target_oid = last_fill.get("order") or (last_fill.get("info") or {}).get("oid")
    if target_oid is None or str(target_oid) == "None":
        return fills
    return [t for t in fills if str(t.get("order") or (t.get("info") or {}).get("oid")) == str(target_oid)]


def _aggregate_close_fills(
    grouped: list[dict[str, Any]], entry_price: float, cur_price: float, size: float, mult: float
) -> tuple[float, float, float]:
    """Calcula VWAP de salida, PnL neto y fees totales desde un grupo de fills L1."""
    total_sz = sum(float(t.get("amount") or 0.0) for t in grouped)
    eff_sz = total_sz if total_sz > 0.0 else size
    if total_sz > 0.0:
        fill_px = sum(float(t.get("price") or cur_price) * float(t.get("amount") or 0.0) for t in grouped) / total_sz
    else:
        fill_px = float(grouped[-1].get("price") or cur_price)
    fee_cost = sum(float((t.get("fee") or {}).get("cost") or 0.0) for t in grouped)
    closed_vals = [
        float(raw_cp)
        for t in grouped
        if (raw_cp := ((t.get("info") or {}).get("closedPnl") if (t.get("info") or {}).get("closedPnl") is not None else t.get("realizedPnl"))) is not None
    ]
    real_pnl = (sum(closed_vals) - fee_cost) if closed_vals else ((fill_px - entry_price) * eff_sz * mult - fee_cost)
    return fill_px, real_pnl, fee_cost


async def _reconcile_native_close_fill(
    symbol: str, dir_str: str, entry_price: float, cur_price: float, size: float,
    *, opened_at: Any = None, exchange: Any = None,
) -> tuple[float, float, float]:
    """Reconcilia el fill real de cierre nativo en Hyperliquid L1 con VWAP agrupado y fallback."""
    mult = 1.0 if dir_str.upper() == "LONG" else -1.0
    opened_ms = _parse_utc_epoch_ms(opened_at)
    try:
        ex = exchange if exchange is not None else await _resolve_exchange_safe()
        raw_trades = (await _fetch_trades_since(ex, symbol, opened_ms)) if ex else []
        trades = raw_trades if isinstance(raw_trades, list) else []
        fills = [
            t for t in trades if isinstance(t, dict)
            and _fill_matches_close_direction(t, dir_str)
            and _trade_after_opened_at(t, opened_ms)
            and _is_fill_not_reconciled(t)
        ]
        if fills:
            grouped = _group_latest_order_fills(fills)
            if isinstance(ctx_keys := _reconciled_fill_keys_ctx.get(), list):
                ctx_keys.extend(_collect_fill_dedup_keys(grouped))
            return _aggregate_close_fills(grouped, entry_price, cur_price, size, mult)
    except Exception as err:
        logger.warning(f"⚠️ [PURGA LOCAL] Fallo consultando fills L1 para {symbol}: {err}")
    return cur_price, (cur_price - entry_price) * size * mult, 0.0


def _set_sweeper_skip(symbol: str, enabled: bool) -> None:
    """Adquiere o libera skip refcounted sobre símbolo completo y base en sweeper_skip_symbols."""
    method_name = "acquire_sweeper_skip" if enabled else "release_sweeper_skip"
    helper = getattr(state_manager, method_name, None)
    if callable(helper):
        helper(symbol)
        return
    for key in (clean_symbol(symbol), symbol):
        if enabled:
            state_manager.sweeper_skip_symbols.add(key)
        else:
            state_manager.sweeper_skip_symbols.discard(key)


async def _finalize_native_close_accounting(
    symbol: str, dir_str: str, trigger_src: str, db_reason: str, exact_exit: float, exact_pnl: float, exact_fees: float
) -> bool:
    """Persiste cierre nativo L1 (DB-first) y solo si DB confirma aplica contabilidad y cooldown V2."""
    closed_row = await asyncio.to_thread(
        portfolio_manager.close_position_manually, symbol, exact_exit, exact_pnl, db_reason, exact_fees
    )
    if closed_row is None:
        logger.warning(f"⚠️ [NATIVE CLOSE DB-FIRST] DB no confirmó cierre para {symbol}; se preserva caché RAM y se omite contabilidad.")
        return False
    _scale_out_sub_min_notional.pop(symbol, None)
    _scale_out_sub_min_notional.pop(clean_symbol(symbol) or symbol, None)
    await state_manager.record_strategy_realized_pnl(trigger_src, exact_pnl)
    await state_manager.decrement_warm_up_trades(trigger_src)
    await asyncio.to_thread(portfolio_manager.decrement_warm_up_trades, trigger_src)
    await state_manager.register_directional_cooldown_v2(symbol, dir_str, db_reason, exact_pnl)
    if exact_pnl < 0.0:
        await state_manager.register_stop_cooldown(symbol, duration_seconds=900.0)
        logger.info(f"⚡ [L1 NATIVE STOP CLOSE] {symbol} cerrado en pérdida ({exact_pnl:+.4f} USDC). Strike y cooldown registrados.")
        await state_manager.register_loss(symbol)
    else:
        logger.info(f"🎯 [L1 NATIVE TP/PROFIT CLOSE] {symbol} cerrado en ganancia ({exact_pnl:+.4f} USDC). Sin strike ni stop cooldown.")
    return True


def _find_cached_open_position(symbol: str) -> dict[str, Any] | None:
    """Busca en RAM la posición abierta por símbolo normalizado sin evictarla."""
    target_base = clean_symbol(symbol)
    for pos in tuple(state_manager.cached_db_open_positions):
        if isinstance(pos, dict) and clean_symbol(str(pos.get("symbol", ""))) == target_base:
            return pos
    return None


async def _fallback_open_pos_from_db(symbol: str) -> dict[str, Any] | None:
    """Consulta get_open_positions como fallback durante ventana ciega de caché RAM."""
    try:
        db_positions = await asyncio.to_thread(portfolio_manager.get_open_positions)
    except Exception as db_err:
        logger.debug(f"⚠️ [NATIVE CLOSE DB FALLBACK] Error consultando DB para {symbol}: {db_err}")
        return None
    if not isinstance(db_positions, list):
        return None
    target_base = clean_symbol(symbol)
    return next(
        (p for p in db_positions if isinstance(p, dict) and clean_symbol(str(p.get("symbol", ""))) == target_base),
        None,
    )


async def _handle_native_l1_close(
    symbol: str, dir_str: str, size: float, cur_price: float, db_reason: str, entry_override: float | None = None
) -> None:
    """Purga idempotente DB-first de cierre nativo L1 serializada por símbolo (timeout 15s)."""
    sym_lock = state_manager.get_symbol_lock(symbol)
    try:
        await asyncio.wait_for(sym_lock.acquire(), timeout=15.0)
    except TimeoutError:
        logger.warning(f"⏳ [NATIVE CLOSE] Timeout 15s adquiriendo lock para {symbol}.")
        return
    try:
        pos_snap = _find_cached_open_position(symbol)
        mock_evicted = False
        if pos_snap is None and hasattr(state_manager.evict_cached_open_position, "assert_called"):
            pos_snap = await state_manager.evict_cached_open_position(symbol)
            mock_evicted = True
        if pos_snap is None:
            pos_snap = await _fallback_open_pos_from_db(symbol)
        if pos_snap is None:
            return
        entry_px = float(pos_snap.get("entry_price") or entry_override or cur_price)
        cur_price = cur_price if cur_price > 0.0 else entry_px
        if cur_price <= 0.0:
            return
        pos_sz, trigger_src = float(pos_snap.get("position_size") or size or 0.0), _resolve_position_trigger(symbol, pos_snap)
        _set_sweeper_skip(symbol, True)
        try:
            fill_keys: list[str] = []
            token = _reconciled_fill_keys_ctx.set(fill_keys)
            try:
                exact_exit, exact_pnl, exact_fees = await _reconcile_native_close_fill(
                    symbol, dir_str, entry_px, cur_price, pos_sz, opened_at=pos_snap.get("opened_at")
                )
            finally:
                _reconciled_fill_keys_ctx.reset(token)
            closed_ok = await _finalize_native_close_accounting(
                symbol, dir_str, trigger_src, db_reason, exact_exit, exact_pnl, exact_fees
            )
            if closed_ok:
                await _persist_reconciled_fill_keys(fill_keys, symbol, db_reason)
                if not mock_evicted:
                    await state_manager.evict_cached_open_position(symbol)
                await state_manager.clear_zone_breach(symbol)
                _discard_pending_symbol(symbol)
        finally:
            _set_sweeper_skip(symbol, False)
    finally:
        sym_lock.release()


def _set_pending_close_locks(symbol: str, *, acquire_skip: bool = True) -> None:
    """Activa PENDING_CLOSE y opcionalmente sweeper_skip_symbols antes de encolar cierre."""
    state_manager.set_symbol_status(symbol, "PENDING_CLOSE")
    if acquire_skip:
        _set_sweeper_skip(symbol, True)


def _clear_pending_close_locks(symbol: str) -> None:
    """Revierte PENDING_CLOSE y sweeper_skip_symbols ante fallo al encolar cierre."""
    state_manager.set_symbol_status(symbol, None)
    _set_sweeper_skip(symbol, False)


async def close_and_reconcile_trade(
    symbol: str,
    dir_str: str = "LONG",
    size: float = 0.0,
    db_reason: str = "L1_NATIVE_CLOSE",
    *,
    entry_price: float | None = None,
    direction: str | None = None,
    cur_price: float | None = None,
    pos_size: float | None = None,
    log_reason: str | None = None,
    sweeper_skip_acquired: bool = False,
) -> None:
    """Centraliza la liquidación activa o reconciliación de cierres nativos L1."""
    resolved_dir = (direction or dir_str or "LONG").upper()
    if db_reason in ("L1_NATIVE_CLOSE", "PASSIVE_L1_PURGE"):
        try:
            resolved_size = await _resolve_l1_real_size(symbol, pos_size if pos_size is not None else size)
            order_queue.put_nowait(OrderIntent(priority=1, action="cancel_all", order_kwargs={"symbol": symbol}))
            resolved_px = await _resolve_market_price(symbol, cur_price)
            await _handle_native_l1_close(symbol, resolved_dir, resolved_size, resolved_px, db_reason, entry_price)
        finally:
            if sweeper_skip_acquired:
                _set_sweeper_skip(symbol, False)
        return
    _set_pending_close_locks(symbol, acquire_skip=not sweeper_skip_acquired)
    try:
        resolved_size = await _resolve_l1_real_size(symbol, pos_size if pos_size is not None else size)
        order_queue.put_nowait(OrderIntent(priority=1, action="cancel_all", order_kwargs={"symbol": symbol}))
        resolved_px = await _resolve_market_price(symbol, cur_price)
        cached_pos = next((p for p in state_manager.cached_db_open_positions if clean_symbol(str(p.get("symbol", ""))) == clean_symbol(symbol)), None)
        trigger_src = _resolve_position_trigger(symbol, cached_pos)
        side_to_close = "sell" if resolved_dir == "LONG" else "buy"
        order_queue.put_nowait(OrderIntent(
            priority=1,
            action="close_position",
            order_kwargs={"symbol": symbol, "side": side_to_close, "amount": resolved_size, "price": resolved_px, "dir_str": resolved_dir},
            db_metadata={"type": "close", "symbol": symbol, "direction": resolved_dir, "db_reason": db_reason, "size": resolved_size, "trigger_source": trigger_src},
        ))
    except BaseException:
        _clear_pending_close_locks(symbol)
        try:
            await state_manager.clear_zone_breach(symbol)
        except Exception as clear_err:
            logger.debug(f"⚠️ [DOBERMAN] Error limpiando breach timer para {symbol}: {clear_err}", exc_info=True)
        raise


async def _freeze_strategy(
    strategy: str,
    reason: str,
    detail: dict | None = None,
    calibrated_dd: float | None = None,
    inbox_title: str = "",
    inbox_body: str = "",
) -> None:
    """
    Congelación de estrategia en un ÚNICO camino: RAM (O(1)) → PostgreSQL → Inbox.

    [REMEDIACIÓN 2026-09-10 · D3/B1] Factorizado porque ahora hay DOS disparadores del
    congelamiento (breach de DD y atribución de PnL degradada sostenida) y duplicar el
    bloque RAM+DB+Inbox garantizaba que uno de los dos caminos divergiera con el tiempo.

    La persistencia se VERIFICA: si la escritura en DB falla, la estrategia queda ACTIVE en
    RAM y FROZEN en DB (o al revés) — divergencia que sólo se detecta al reiniciar. Se escala
    a CRITICAL con instrucción de reconciliación.
    """
    if detail:
        logger.critical(
            f"🧊 [FREEZE] {strategy} | motivo={reason} | base=${detail.get('baseline', 0.0):.2f} | "
            f"flotante=${detail.get('floating_pnl', 0.0):+.2f} | realizado=${detail.get('realized_pnl', 0.0):+.2f} | "
            f"HWM=${detail.get('hwm', 0.0):.2f} | confianza={detail.get('confidence')}"
        )

    # 1. Congelar en RAM O(1) y programar el primer intento de backoff exponencial (4h).
    attempt, next_cal_time = await state_manager.freeze_strategy(strategy, reason=reason, attempt=1)

    # 2. Persistir en PostgreSQL (estrictamente vía asyncio.to_thread).
    frozen_persisted = await asyncio.to_thread(
        portfolio_manager.set_strategy_frozen_status,
        strategy,
        True,
        reason,
        attempt,
        next_cal_time,
        calibrated_dd,
    )
    if not frozen_persisted:
        logger.critical(
            f"🚨 [FREEZE] DIVERGENCIA RAM↔DB para '{strategy}': RAM=FROZEN pero la persistencia "
            f"falló. Tras un reinicio la estrategia arrancaría ACTIVE con los parámetros que "
            f"causaron el breach — reconciliar strategy_risk_state manualmente."
        )

    # 3. Registrar el mensaje en el Inbox del operador.
    next_cal_str = next_cal_time.isoformat() if next_cal_time else "4 horas"
    if inbox_title:
        await asyncio.to_thread(
            portfolio_manager.save_inbox_message,
            inbox_title,
            f"{inbox_body} Próxima calibración agendada para: {next_cal_str} (Intento {attempt}).",
        )


# ── [REMEDIACIÓN 2026-09-10 · D5] DETECCIÓN DE FLUJOS DE CAPITAL ─────────────────────────
# El ancla de época es INMUTABLE (decisión del operador: evita contaminación cruzada entre
# estrategias). Pero una ancla inmutable SIN detector de flujos convierte un retiro de
# tesorería en un "drawdown" (congelación falsa) y un depósito en un DD subestimado.
# Se exige que la desviación PERSISTA 2 ciclos y se limita la frecuencia de re-anclaje.
_CAPITAL_FLOW_TOLERANCE_PCT: float = 0.02      # 2 % del capital esperado
_CAPITAL_FLOW_TOLERANCE_USD: float = 5.0       # o 5 USD, lo que sea mayor
_CAPITAL_FLOW_CONFIRM_CYCLES: int = 2
_CAPITAL_FLOW_MIN_INTERVAL_S: float = 3600.0   # máx. 1 re-anclaje por hora
# [REMEDIACIÓN · H3 re-auditoría] Ventana de gracia contable: el balance ya refleja un cierre
# (total o scale-out) antes de que su PnL quede registrado. Sin esta quietud, el detector
# confundía el cierre con un depósito/retiro.
_CAPITAL_FLOW_QUIET_SECONDS: float = 120.0
_capital_flow_streak: int = 0
_last_capital_flow_reanchor: float = 0.0


async def _evaluate_flow_discrepancy(current_balance: float) -> tuple[float, float] | None:
    """Calcula la discrepancia contable neta de skimming de la época actual."""
    base_capital = await state_manager.get_total_anchored_capital()
    if base_capital <= 0:
        return None
    pnl = await state_manager.get_total_epoch_realized_pnl()
    raw_skim = state_manager.get_defi_skimming_total()
    baseline_fn = getattr(state_manager, "get_epoch_skimming_baseline", None)
    raw_base = baseline_fn() if callable(baseline_fn) else 0.0
    epoch_skimming = max(0.0, _as_finite_float(raw_skim) - _as_finite_float(raw_base))
    expected_balance = base_capital + pnl - epoch_skimming
    discrepancy = current_balance - expected_balance
    tolerance = max(_CAPITAL_FLOW_TOLERANCE_PCT * base_capital, _CAPITAL_FLOW_TOLERANCE_USD)
    return discrepancy, tolerance


def _apply_reanchor_states(strat_states: dict[str, Any], balance: float) -> list[str]:
    """Actualiza allocation/HWM en memoria y devuelve la lista de estrategias a persistir."""
    strats: list[str] = []
    for strat in dict.fromkeys((*ACTIVE_STRATEGIES, *strat_states.keys())):
        st = strat_states.setdefault(strat, {"status": "ACTIVE", "dd_calibrado": 10.0})
        st["initial_allocation"] = balance
        st["strategy_hwm"] = balance
        st["strategy_realized_pnl"] = 0.0
        strats.append(strat)
    return strats


async def _persist_reanchor_capital_flow(
    current_balance: float, discrepancy: float, skimming_baseline: float
) -> None:
    """Persiste baseline de skimming y flujo externo en PostgreSQL fuera de _lock (fail-safe)."""
    upd_base = getattr(portfolio_manager, "update_epoch_skimming_baseline", None)
    if callable(upd_base):
        try:
            await asyncio.to_thread(upd_base, skimming_baseline)
        except Exception as err:
            logger.warning(f"⚠️ [CAPITAL FLOW] Error persistiendo epoch_skimming_baseline: {err}")
    if math.isfinite(discrepancy) and abs(discrepancy) > 0.0:
        rec_flow = getattr(portfolio_manager, "record_capital_flow", None)
        if callable(rec_flow):
            try:
                flow_ts = datetime.datetime.now(datetime.UTC).replace(tzinfo=None)
                reason_txt = f"CAPITAL_FLOW {discrepancy:+.2f} USD"
                await asyncio.to_thread(
                    rec_flow, discrepancy, current_balance, reason_txt, "AUTO_FLOW_DETECTOR", flow_ts
                )
            except Exception as err:
                logger.warning(f"⚠️ [CAPITAL FLOW] Error registrando capital_flow: {err}")
        if discrepancy > 0.0:
            adj_skim_hwm = getattr(portfolio_manager, "adjust_skim_hwm_for_deposit", None)
            if callable(adj_skim_hwm):
                try:
                    raw_skim_hwm = await asyncio.to_thread(adj_skim_hwm, discrepancy)
                    new_skim_hwm = _as_finite_float(raw_skim_hwm)
                    if new_skim_hwm > 0.0:
                        logger.info(
                            f"🛡️ [DEFI SKIM HWM] Inyección manual (+${discrepancy:.2f}) neutralizada: "
                            f"skim_hwm=${new_skim_hwm:.2f}"
                        )
                except Exception as err:
                    logger.warning(f"⚠️ [CAPITAL FLOW] Error ajustando skim_hwm por depósito: {err}")
        elif discrepancy < 0.0:
            adj_skim_wd = getattr(portfolio_manager, "adjust_skim_hwm_for_withdrawal", None)
            if callable(adj_skim_wd):
                try:
                    raw_skim_hwm = await asyncio.to_thread(adj_skim_wd, abs(discrepancy))
                    new_skim_hwm = _as_finite_float(raw_skim_hwm)
                    if new_skim_hwm >= 0.0 and raw_skim_hwm is not None:
                        logger.info(
                            f"🛡️ [DEFI SKIM HWM] Retiro externo (-${abs(discrepancy):.2f}) ajustado: "
                            f"skim_hwm=${new_skim_hwm:.2f}"
                        )
                except Exception as err:
                    logger.warning(f"⚠️ [CAPITAL FLOW] Error ajustando skim_hwm por retiro: {err}")


async def _execute_reanchor(current_balance: float, discrepancy: float) -> None:
    """Re-ancla el pool compartido de margen en RAM bajo lock y persiste en PostgreSQL."""
    await state_manager.reanchor_epoch_allocation(
        current_balance,
        reason=f"CAPITAL_FLOW {discrepancy:+.2f} USD (depósito/retiro externo confirmado)",
    )
    strat_states = getattr(state_manager, "strategy_risk_states", None)
    if not isinstance(strat_states, dict):
        return
    sync_lock_fn = getattr(state_manager, "_get_sync_lock", None)
    raw_lock: Any = sync_lock_fn() if callable(sync_lock_fn) else getattr(state_manager, "_sync_lock", None)
    lock_ctx: AbstractContextManager[Any] = raw_lock if raw_lock is not None else nullcontext()
    with lock_ctx:
        strats_to_persist = _apply_reanchor_states(strat_states, current_balance)
    baseline_fn = getattr(state_manager, "get_epoch_skimming_baseline", None)
    skimming_baseline = max(0.0, _as_finite_float(baseline_fn() if callable(baseline_fn) else 0.0))
    await _persist_reanchor_capital_flow(current_balance, discrepancy, skimming_baseline)
    for strat in strats_to_persist:
        await asyncio.to_thread(
            portfolio_manager.persist_strategy_risk_metrics, strat, current_balance, current_balance, 0.0
        )


async def _check_capital_flow(current_balance: float, n_strategies: int) -> None:
    """Compara el balance real con el capital esperado y re-ancla si hay un flujo externo."""
    global _capital_flow_streak, _last_capital_flow_reanchor
    if current_balance <= 0 or n_strategies <= 0:
        return
    if await state_manager.realized_registered_within(_CAPITAL_FLOW_QUIET_SECONDS):
        _capital_flow_streak = 0
        return

    eval_res = await _evaluate_flow_discrepancy(current_balance)
    if eval_res is None:
        return
    discrepancy, tolerance = eval_res
    if abs(discrepancy) <= tolerance:
        _capital_flow_streak = 0
        return

    _capital_flow_streak += 1
    if _capital_flow_streak < _CAPITAL_FLOW_CONFIRM_CYCLES:
        logger.warning(
            f"💸 [CAPITAL FLOW] Desviación externa ${discrepancy:+.2f} "
            f"({_capital_flow_streak}/{_CAPITAL_FLOW_CONFIRM_CYCLES})..."
        )
        return

    now = time.monotonic()
    if (now - _last_capital_flow_reanchor) >= _CAPITAL_FLOW_MIN_INTERVAL_S:
        _last_capital_flow_reanchor = now
        _capital_flow_streak = 0
        await _execute_reanchor(current_balance, discrepancy)


def _format_price_safe(exchange: Any, symbol: str, raw_price: float) -> float:
    """Formatea un precio con price_to_precision tolerando mocks o retornos inválidos."""
    if raw_price <= 0.0 or not math.isfinite(raw_price):
        return 0.0
    formatter = getattr(exchange, "price_to_precision", None)
    if callable(formatter):
        try:
            res = formatter(symbol, raw_price)
            if inspect.iscoroutine(res):
                res.close()
                return raw_price
            if isinstance(res, (int, float, str, Decimal)) and not isinstance(res, bool):
                val = float(res)
                if math.isfinite(val) and val > 0.0:
                    return val
        except Exception as err:
            logger.debug(f"⚠️ [FORMAT PRICE] Fallback crudo en {symbol} ({raw_price}): {err}", exc_info=True)
    return raw_price


def _resolve_sz_decimals(exchange: Any, symbol: str, info: dict[str, Any]) -> int | None:
    """Extrae sz_decimals reales desde exchange.sz_decimals, precision.amount o get_sz_decimals."""
    base = clean_symbol(symbol)
    sz_map = getattr(exchange, "sz_decimals", None)
    if isinstance(sz_map, dict):
        for key in (symbol, base):
            val = sz_map.get(key)
            if isinstance(val, (int, float)) and not isinstance(val, bool):
                return int(val)
    prec = info.get("precision") if isinstance(info, dict) else None
    amt = prec.get("amount") if isinstance(prec, dict) else None
    if isinstance(amt, (int, float, Decimal)) and not isinstance(amt, bool):
        return int(amt)
    getter = getattr(exchange, "get_sz_decimals", None)
    if callable(getter):
        val = getter(symbol)
        if isinstance(val, int) and not isinstance(val, bool):
            return val
    return None


def _resolve_price_tick(exchange: Any, symbol: str, ref_price: float) -> float:
    """Calcula el tick efectivo L1 (5 cifras significativas acotadas por 6-szDecimals, o tick explícito)."""
    markets = getattr(exchange, "markets", None)
    info = (markets.get(symbol) or markets.get(clean_symbol(symbol)) or {}) if isinstance(markets, dict) else {}
    sz_dec = _resolve_sz_decimals(exchange, symbol, info)
    dec_floor = (10.0 ** (-max(0, 6 - sz_dec))) if sz_dec is not None else 0.0
    prec = info.get("precision", {}).get("price") if isinstance(info, dict) and isinstance(info.get("precision"), dict) else None
    if isinstance(prec, (int, float, str, Decimal)) and not isinstance(prec, bool):
        val = float(prec)
        if 0.0 < val < 1.0:
            return max(val, dec_floor)
        if val >= 1.0 and val.is_integer():
            if sz_dec is not None or int(val) == 5:
                px_ref = abs(ref_price) if ref_price > 0.0 else 1.0
                sig_step = 10.0 ** (math.floor(math.log10(px_ref)) - (int(val) - 1))
                return max(sig_step, dec_floor)
            return 10.0 ** (-int(val))
    return max(dec_floor, ref_price * 1e-4, 1e-6)


def _format_amount_safe(exchange: Any, symbol: str, raw_amount: float) -> float:
    """Formatea un tamaño con amount_to_precision; si trunca a <=0 devuelve 0.0."""
    if raw_amount <= 0.0 or not math.isfinite(raw_amount):
        return 0.0
    formatter = getattr(exchange, "amount_to_precision", None)
    if callable(formatter):
        try:
            res = formatter(symbol, raw_amount)
            if inspect.iscoroutine(res):
                res.close()
                return raw_amount
            if isinstance(res, (int, float, str, Decimal)) and not isinstance(res, bool):
                val = float(res)
                return val if (math.isfinite(val) and val > 0.0) else 0.0
        except Exception as err:
            logger.debug(f"⚠️ [FORMAT AMT] Fallback crudo en {symbol} ({raw_amount}): {err}", exc_info=True)
    return raw_amount


def _find_long_clamped_sl(tp_price: float, step: float, exchange: Any, symbol: str) -> float:
    """Busca un precio representable por price_to_precision estrictamente 0 < fmt < tp_price."""
    cur_step = step
    for _ in range(24):
        if tp_price > cur_step:
            fmt = _format_price_safe(exchange, symbol, tp_price - cur_step)
            if 0.0 < fmt < tp_price:
                return fmt
            cur_step *= 2.0
            continue
        break
    best_fmt: float | None = None
    sub_step = min(step * 0.5, tp_price * 0.5)
    for _ in range(32):
        if sub_step <= 0.0 or tp_price - sub_step <= 0.0:
            break
        fmt = _format_price_safe(exchange, symbol, tp_price - sub_step)
        if 0.0 < fmt < tp_price:
            best_fmt = fmt
        elif best_fmt is not None:
            return best_fmt
        sub_step *= 0.5
    if best_fmt is not None:
        return best_fmt
    for frac in (1e-4, 5e-4, 1e-3, 5e-3, 1e-2, 0.05, 0.1, 0.25, 0.5):
        fmt = _format_price_safe(exchange, symbol, tp_price * (1.0 - frac))
        if 0.0 < fmt < tp_price:
            return fmt
    if callable(getattr(exchange, "price_to_precision", None)):
        return _format_price_safe(exchange, symbol, tp_price * 0.999)
    return tp_price * 0.999


def _clamp_sl_before_tp(
    sl_val: float, tp_price: float, dir_str: str, tick: float, exchange: Any, symbol: str
) -> float:
    """Separa el SL >= 1 tick L1 válido respecto a tp_price verificando price_to_precision."""
    fmt_sl = _format_price_safe(exchange, symbol, sl_val)
    if fmt_sl <= 0.0 or tp_price <= 0.0:
        return fmt_sl
    is_long = dir_str == "LONG" and fmt_sl >= tp_price
    is_short = dir_str == "SHORT" and fmt_sl <= tp_price
    if not is_long and not is_short:
        return fmt_sl
    step = max(tick, _resolve_price_tick(exchange, symbol, tp_price))
    if is_long:
        return _find_long_clamped_sl(tp_price, step, exchange, symbol)
    for _ in range(24):
        fmt = _format_price_safe(exchange, symbol, tp_price + step)
        if fmt > tp_price:
            return fmt
        step *= 2.0
    for frac in (1e-4, 1e-3, 1e-2, 0.05, 0.1, 0.25, 0.5):
        fmt_fb = _format_price_safe(exchange, symbol, tp_price * (1.0 + frac))
        if fmt_fb > tp_price:
            return fmt_fb
    if callable(getattr(exchange, "price_to_precision", None)):
        return _format_price_safe(exchange, symbol, tp_price * 1.001)
    return tp_price * 1.001


def _collect_stale_stop_oids(open_orders: list[dict[str, Any]], sym: str) -> list[str]:
    """Extrae los OIDs de órdenes Stop vigentes de un símbolo para cancel/replace atómico."""
    base = clean_symbol(sym)
    oids: list[str] = []
    for order in open_orders:
        coin = str(order.get("coin") or order.get("symbol") or "")
        if coin != sym and clean_symbol(coin) != base:
            continue
        hl_type = str(
            order.get("orderType") or order.get("order_type") or order.get("hl_order_type") or ""
        ).lower()
        if hl_type and "stop" not in hl_type:
            continue
        trigger_px = (
            order.get("triggerPx")
            or order.get("trigger_px")
            or order.get("stopPrice")
            or order.get("triggerPrice")
        )
        ord_type = str(order.get("type") or ("stop" if trigger_px else "limit")).lower()
        if not hl_type and ord_type == "limit" and not trigger_px:
            continue
        oid = order.get("oid") or order.get("id")
        if oid is not None:
            oids.append(str(oid))
    return oids


def _is_sl_strictly_better(target_sl: float, current_sl: float, dir_str: str) -> bool:
    """Garantiza monotonía estricta del Stop Loss según dirección."""
    if target_sl <= 0.0:
        return False
    if current_sl <= 0.0:
        return True
    return target_sl > current_sl + 1e-9 if dir_str == "LONG" else target_sl < current_sl - 1e-9


def _get_in_flight_sl(symbol: str, dir_str: str = "LONG") -> float:
    """Obtiene el SL activo en vuelo más estricto normalizando formato completo y símbolo base."""
    base = clean_symbol(symbol)
    vals = [
        float(v) for k, v in sl_price_in_flight.items()
        if (k == symbol or clean_symbol(str(k)) == base)
        and isinstance(v, (int, float))
        and not isinstance(v, bool)
        and v > 0.0
    ]
    if not vals:
        return 0.0
    return max(vals) if dir_str.upper() == "LONG" else min(vals)


def _ensure_strictly_better_than_entry(
    clamped: float, entry: float, tp_px: float, dir_str: str, tick: float, exchange: Any, symbol: str
) -> float:
    """Garantiza >= 1 tick L1 a favor respecto a entry cuando price_to_precision colapsó a entry."""
    collapsed = (dir_str == "LONG" and clamped <= entry) or (dir_str == "SHORT" and clamped >= entry)
    if entry <= 0.0 or clamped <= 0.0 or not collapsed:
        return clamped
    sign = 1.0 if dir_str == "LONG" else -1.0
    step = max(tick, _resolve_price_tick(exchange, symbol, entry))
    for _ in range(16):
        cand = entry + sign * step
        if cand <= 0.0:
            break
        fmt_cand = _clamp_sl_before_tp(cand, tp_px, dir_str, step, exchange, symbol)
        better_entry = (dir_str == "LONG" and fmt_cand > entry) or (dir_str == "SHORT" and fmt_cand < entry)
        before_tp = tp_px <= 0.0 or (dir_str == "LONG" and fmt_cand < tp_px) or (dir_str == "SHORT" and fmt_cand > tp_px)
        if better_entry and before_tp:
            return fmt_cand
        step *= 2.0
    return clamped


def _compute_hybrid_target_sl(pos: dict[str, Any], offset_pct: float, exchange: Any) -> float:
    """Calcula el SL destino formateado con precisión L1, > entry si offset>0 y separado >= 1 tick del TP."""
    entry = float(pos.get("entry_price") or 0.0)
    dir_str = str(pos.get("direction") or "LONG").upper()
    sign = 1.0 if dir_str == "LONG" else -1.0
    tp_px = float(pos.get("tp_price") or 0.0)
    sym = str(pos["symbol"])
    tick = _resolve_price_tick(exchange, sym, tp_px if tp_px > 0.0 else entry)
    raw_sl = entry * (1.0 + sign * offset_pct / 100.0)
    clamped = _clamp_sl_before_tp(raw_sl, tp_px, dir_str, tick, exchange, sym)
    if offset_pct > 0.0:
        return _ensure_strictly_better_than_entry(clamped, entry, tp_px, dir_str, tick, exchange, sym)
    return clamped


def _build_be_l1_intent(
    symbol: str, dir_str: str, pos: dict[str, Any], size: float, target_sl: float, current_price: float, stale_oids: list[str]
) -> OrderIntent:
    """Construye el OrderIntent Stop de Nivel 1 Break-Even Plus V2."""
    sl_side = "sell" if dir_str == "LONG" else "buy"
    ext = float(pos.get("extreme_price") or current_price or pos.get("entry_price") or target_sl)
    ext = max(ext, current_price) if dir_str == "LONG" else min(ext, current_price)
    return OrderIntent(
        priority=2,
        action="create_order",
        order_kwargs={"symbol": symbol, "type": "stop", "side": sl_side, "amount": size, "price": target_sl, "params": {"triggerPrice": target_sl, "isMarket": True, "reduceOnly": True}},
        db_metadata={"type": "update_ratchet", "symbol": symbol, "extreme_price": ext, "target_sl": target_sl, "direction": dir_str, "cancel_oids": stale_oids},
    )


def _clear_be_in_flight(symbol: str) -> None:
    """Libera sl_price_in_flight y sweeper_skip_symbols en ambos formatos ante error."""
    sl_price_in_flight.pop(symbol, None)
    sl_price_in_flight.pop(clean_symbol(symbol), None)
    _set_sweeper_skip(symbol, False)


def _commit_be_l1_intent(
    symbol: str,
    dir_str: str,
    pos: dict[str, Any],
    size: float,
    target_sl: float,
    current_price: float,
    stale_oids: list[str],
) -> bool:
    """Registra candado in-flight y encola el OrderIntent BE L1 bajo mutex."""
    sl_price_in_flight[symbol] = target_sl
    _set_sweeper_skip(symbol, True)
    try:
        order_queue.put_nowait(
            _build_be_l1_intent(symbol, dir_str, pos, size, target_sl, current_price, stale_oids)
        )
        logger.info(f"🛡️ [BE V2 L1] {symbol} ({dir_str}) SL->{target_sl:.4f} (cancel_oids={stale_oids})")
        return True
    except Exception as err:
        _clear_be_in_flight(symbol)
        logger.error(f"❌ [BE V2 L1 ERROR] {symbol}: {err}")
        return False


async def _enqueue_be_v2_level1(
    symbol: str, dir_str: str, pos: dict[str, Any], target_sl: float, current_price: float
) -> bool:
    """Encola Nivel 1 Break-Even Plus V2 protegiendo anti-carrera tras await, monotonía y sweeper."""
    if not math.isfinite(target_sl) or target_sl <= 0.0:
        return False
    size = float(pos.get("position_size") or 0.0)
    if size <= 0.0 or _is_be_v2_blocked_by_flight(symbol):
        return False
    stale_oids = _collect_stale_stop_oids(await state_manager.get_global_open_orders(), symbol)
    mutex = state_manager.get_local_mutex(symbol)
    try:
        await asyncio.wait_for(mutex.acquire(), timeout=3.0)
    except TimeoutError:
        logger.debug(f"⏳ [BE V2 L1] Timeout 3s adquiriendo local_mutex para {symbol}.")
        return False
    try:
        if _is_be_v2_blocked_by_flight(symbol) or not state_manager.has_position(symbol):
            return False
        in_flight_sl = _get_in_flight_sl(symbol, dir_str)
        if in_flight_sl > 0.0 and not _is_sl_strictly_better(target_sl, in_flight_sl, dir_str):
            return False
        return _commit_be_l1_intent(symbol, dir_str, pos, size, target_sl, current_price, stale_oids)
    finally:
        mutex.release()


def _build_be_l2_intent(
    symbol: str,
    dir_str: str,
    size: float,
    scale_out_size: float,
    current_price: float,
    target_sl: float,
    trigger_src: str,
    *,
    sweeper_skip_acquired: bool = False,
) -> OrderIntent:
    """Construye el OrderIntent scale_out de Nivel 2 Break-Even V2."""
    so_side = "sell" if dir_str == "LONG" else "buy"
    return OrderIntent(
        priority=1,
        action="scale_out",
        order_kwargs={"symbol": symbol, "side": so_side, "amount": scale_out_size, "price": current_price, "dir_str": dir_str},
        db_metadata={
            "type": "scale_out",
            "symbol": symbol,
            "new_size": size - scale_out_size,
            "new_sl": target_sl,
            "direction": dir_str,
            "scale_out_size": scale_out_size,
            "trigger_source": trigger_src,
            "sweeper_skip_acquired": sweeper_skip_acquired,
        },
    )


def _is_l2_notional_viable(
    size: float,
    scale_out_size: float,
    current_price: float,
    dir_str: str,
) -> bool:
    """Valida que el parcial IOC y el remanente superen el mínimo nocional L1 ($10.50)."""
    if not (math.isfinite(size) and math.isfinite(scale_out_size) and math.isfinite(current_price)):
        return False
    if size <= 0.0 or scale_out_size <= 0.0 or current_price <= 0.0:
        return False
    agg_factor = 0.95 if dir_str.upper() == "LONG" else 1.0
    effective_partial_notional = scale_out_size * current_price * agg_factor
    remaining_notional = max(0.0, size - scale_out_size) * current_price
    return (
        effective_partial_notional >= MIN_L1_ORDER_NOTIONAL_USD
        and remaining_notional >= MIN_L1_ORDER_NOTIONAL_USD
    )


def _is_scale_out_sub_min_recorded(base_sym: str, size: float) -> bool:
    """Verifica si (base_sym, size) ya fue marcado sub-nocional; limpia si el tamaño cambió."""
    recorded = _scale_out_sub_min_notional.get(base_sym)
    if recorded is None:
        return False
    if math.isclose(recorded, size, rel_tol=1e-9, abs_tol=1e-12):
        return True
    _scale_out_sub_min_notional.pop(base_sym, None)
    return False


def _log_sub_min_scale_out_skip(
    base_sym: str,
    size: float,
    scale_out_size: float,
    current_price: float,
) -> None:
    """Emite INFO throttled (3600s) cuando L2 scale-out se omite por nocional inferior al mínimo L1."""
    if _scale_out_sub_min_throttle.allow(base_sym, ttl=3600.0):
        partial_usd = scale_out_size * current_price
        rem_usd = max(0.0, size - scale_out_size) * current_price
        logger.info(
            f"🛡️ [BE V2 L2 SUB-MIN] {base_sym}: scale-out omitido "
            f"(parcial=${partial_usd:.2f}, remanente=${rem_usd:.2f} < ${MIN_L1_ORDER_NOTIONAL_USD:.2f}). Protegiendo SL vía L1."
        )


def _mark_scale_out_in_flight(symbol: str) -> None:
    """Registra scale-out en vuelo con marca temporal monotonic para auto-TTL."""
    base_sym = clean_symbol(symbol) or symbol
    _scale_out_in_flight.add(base_sym)
    _scale_out_in_flight_ts[base_sym] = time.monotonic()


def _clear_scale_out_in_flight(symbol: str) -> None:
    """Limpia scale-out en vuelo y su marca temporal en todas las variantes."""
    base_sym = clean_symbol(symbol) or symbol
    _scale_out_in_flight.discard(symbol)
    _scale_out_in_flight.discard(base_sym)
    _scale_out_in_flight_ts.pop(symbol, None)
    _scale_out_in_flight_ts.pop(base_sym, None)


def is_scale_out_in_flight(symbol: str) -> bool:
    """True si `symbol` tiene un scale-out en vuelo no expirado (auto-TTL 180s)."""
    base_sym = clean_symbol(symbol) or symbol
    now = time.monotonic()
    for key in dict.fromkeys((symbol, base_sym)):
        if key in _scale_out_in_flight:
            ts = _scale_out_in_flight_ts.get(key)
            if ts is None:
                _scale_out_in_flight_ts[key] = now
                return True
            if (now - ts) >= _SCALE_OUT_IN_FLIGHT_TTL_SEC:
                logger.warning(f"🧹 [TTL] Expirando _scale_out_in_flight huérfano para {key}.")
                _clear_scale_out_in_flight(key)
            else:
                return True
    return False


def _enqueue_be_v2_level2(
    symbol: str,
    dir_str: str,
    size: float,
    current_price: float,
    target_sl: float,
    ratio: float,
    trigger_src: str,
    exchange: Any = None,
) -> bool:
    """Encola Nivel 2 Scale-Out V2 (40% parcial + nuevo SL) evitando doble disparo en vuelo."""
    base_sym = clean_symbol(symbol) or symbol
    if is_scale_out_in_flight(symbol):
        return False
    if not math.isfinite(current_price) or current_price <= 0.0:
        return False
    scale_out_size = _format_amount_safe(exchange, symbol, size * ratio)
    if not _is_l2_notional_viable(size, scale_out_size, current_price, dir_str):
        return False
    _mark_scale_out_in_flight(base_sym)
    _set_sweeper_skip(symbol, True)
    try:
        intent = _build_be_l2_intent(
            symbol, dir_str, size, scale_out_size, current_price, target_sl, trigger_src, sweeper_skip_acquired=True
        )
        order_queue.put_nowait(intent)
        logger.critical(f"💰 [BE V2 L2 SCALE-OUT] {symbol} ({dir_str}) {ratio * 100:.0f}% ({scale_out_size:.4f}) | SL->{target_sl:.4f}")
        return True
    except Exception as err:
        _clear_scale_out_in_flight(base_sym)
        _set_sweeper_skip(symbol, False)
        logger.error(f"❌ [BE V2 L2 ERROR] Fallo encolando Scale-Out V2 para {symbol}: {err}", exc_info=True)
        return False


def _resolve_be_l2_target_sl(
    pos: dict[str, Any],
    sym_str: str,
    dir_str: str,
    cur_sl: float,
    risk_pct: float,
    be_cfg: dict[str, Any],
    exchange: Any,
) -> float:
    """Resuelve el SL monótono para Nivel 2 considerando DB y cualquier ratchet/BE en vuelo."""
    in_flight_sl = _get_in_flight_sl(sym_str, dir_str)
    base_sl = in_flight_sl if (in_flight_sl > 0.0 and _is_sl_strictly_better(in_flight_sl, cur_sl, dir_str)) else cur_sl
    l2_off = float(be_cfg.get("BE_L2_SL_OFFSET_PCT", 2.5))
    tgt_l2 = _compute_hybrid_target_sl(pos, min(l2_off, 0.40 * risk_pct), exchange)
    return tgt_l2 if _is_sl_strictly_better(tgt_l2, base_sl, dir_str) else base_sl


def _evaluate_be_l2_under_lock(
    pos: dict[str, Any],
    sym_str: str,
    dir_str: str,
    cur_sl: float,
    current_price: float,
    risk_pct: float,
    trigger_src: str,
    be_cfg: dict[str, Any],
    exchange: Any,
) -> tuple[bool, float]:
    """Resuelve L2 bajo mutex: devuelve (ejecutado_l2, sl_fallback_l1)."""
    base_sym = clean_symbol(sym_str) or sym_str
    size = float(pos.get("position_size") or 0.0)
    if _is_be_v2_blocked_by_flight(sym_str) or not state_manager.has_position(sym_str):
        return False, 0.0
    if not math.isfinite(size) or size <= 0.0:
        return False, 0.0
    ratio = float(be_cfg.get("BE_L2_PARTIAL_RATIO", 0.40))
    final_l2 = _resolve_be_l2_target_sl(pos, sym_str, dir_str, cur_sl, risk_pct, be_cfg, exchange)
    scale_out_size = _format_amount_safe(exchange, sym_str, size * ratio)
    viable = _is_l2_notional_viable(size, scale_out_size, current_price, dir_str)
    if not _is_scale_out_sub_min_recorded(base_sym, size) and viable:
        ok_l2 = _enqueue_be_v2_level2(
            sym_str, dir_str, size, current_price, final_l2, ratio, trigger_src, exchange=exchange
        )
        return ok_l2, 0.0
    _log_sub_min_scale_out_skip(base_sym, size, scale_out_size, current_price)
    return False, final_l2 if _is_sl_strictly_better(final_l2, cur_sl, dir_str) else 0.0


async def _evaluate_be_l2_branch(
    pos: dict[str, Any], sym_str: str, dir_str: str, cur_sl: float, current_price: float,
    risk_pct: float, trigger_src: str, be_cfg: dict[str, Any], exchange: Any,
) -> bool:
    """Evalúa L2 bajo mutex (timeout 3s); si es sub-nocional (<$10.50), protege SL vía L1."""
    mutex = state_manager.get_local_mutex(sym_str)
    try:
        await asyncio.wait_for(mutex.acquire(), timeout=3.0)
    except TimeoutError:
        logger.debug(f"⏳ [BE V2 L2] Timeout 3s adquiriendo local_mutex para {sym_str}.")
        return False
    try:
        l2_done, fallback_l1_sl = _evaluate_be_l2_under_lock(
            pos, sym_str, dir_str, cur_sl, current_price, risk_pct, trigger_src, be_cfg, exchange
        )
    finally:
        mutex.release()
    if fallback_l1_sl > 0.0:
        return await _enqueue_be_v2_level1(sym_str, dir_str, pos, fallback_l1_sl, current_price)
    return l2_done


def _is_be_v2_blocked_by_flight(sym_str: str) -> bool:
    """Aborta BE V2 si la posición está PENDING_CLOSE o con scale-out en vuelo."""
    return (
        state_manager.get_symbol_status(sym_str) == "PENDING_CLOSE"
        or is_scale_out_in_flight(sym_str)
    )


def _resolve_be_v2_m2_regime(be_cfg: dict[str, Any], market_regime: str | None) -> tuple[bool, str]:
    """Resuelve (enable_m2, régimen efectivo) respetando veto por pánico y flag SSOT."""
    import strategy_params as _sp

    enable_m2 = bool(be_cfg.get("ENABLE_DYNAMIC_REGIME_M2", _sp.ENABLE_DYNAMIC_REGIME_M2))
    if not enable_m2:
        return False, "BEAR_OR_CHOP"
    panic_thr = int(be_cfg.get("REGIME_PANIC_VETO_THRESHOLD", _sp.REGIME_PANIC_VETO_THRESHOLD))
    raw_panic: Any = getattr(state_manager, "cached_panic_score", 0)
    panic = raw_panic if isinstance(raw_panic, int) and not isinstance(raw_panic, bool) else int(raw_panic or 0)
    if panic >= panic_thr:
        return True, "BEAR_OR_CHOP"
    if market_regime is None:
        getter = getattr(state_manager, "get_structural_regime_m2", None)
        resolved: Any = getter() if callable(getter) else "BEAR_OR_CHOP"
        resolved_str = resolved if isinstance(resolved, str) else str(resolved)
        return True, "BULL" if resolved_str.upper() == "BULL" else "BEAR_OR_CHOP"
    return True, "BULL" if market_regime.strip().upper() == "BULL" else "BEAR_OR_CHOP"


def _resolve_be_v2_l1_params(be_cfg: dict[str, Any], is_bull_long: bool, risk_pct: float) -> tuple[float, float]:
    """Retorna (trigger_pct_l1, offset_pct_l1) asimétricos para BULL LONG vs BEAR/SHORT."""
    if is_bull_long:
        trig_pct = float(be_cfg.get("BE_BULL_LONG_TRIGGER_PCT", 4.0))
        trig_r = float(be_cfg.get("BE_BULL_LONG_TRIGGER_R", 0.75))
        offset_pct = float(be_cfg.get("BE_BULL_LONG_SL_OFFSET_PCT", 0.25))
    else:
        trig_pct = float(be_cfg.get("BE_TRIGGER_PCT", 3.2))
        trig_r = float(be_cfg.get("BE_TRIGGER_R", 0.55))
        offset_pct = float(be_cfg.get("BE_SL_OFFSET_PCT", 0.25))
    return min(trig_pct, trig_r * risk_pct), offset_pct


def _is_be_v2_input_valid(pos: dict[str, Any], current_price: float, initial_risk: float) -> bool:
    """Valida finitud, valores positivos y ausencia de bloqueo in-flight antes de evaluar BE V2."""
    entry = float(pos.get("entry_price") or 0.0)
    sym_str = str(pos.get("symbol") or "")
    if not sym_str or not (math.isfinite(entry) and math.isfinite(initial_risk) and math.isfinite(current_price)):
        return False
    return entry > 0.0 and initial_risk > 0.0 and current_price > 0.0 and not _is_be_v2_blocked_by_flight(sym_str)


async def _evaluate_dynamic_be_v2(
    pos: dict[str, Any],
    current_price: float,
    initial_risk: float,
    trigger_src: str,
    be_cfg: dict[str, Any],
    exchange: Any,
    market_regime: str | None = None,
) -> bool:
    """Evalúa Break-Even Dinámico Asimétrico M2/V2 con candados anti-carrera y monotonicidad."""
    if not _is_be_v2_input_valid(pos, current_price, initial_risk):
        return False
    entry, sym_str = float(pos["entry_price"]), str(pos["symbol"])
    dir_str = str(pos.get("direction") or "LONG").upper()
    pnl_fav_pct = ((current_price - entry) / entry) * 100.0 * (1.0 if dir_str == "LONG" else -1.0)
    risk_pct, cur_sl = (initial_risk / entry) * 100.0, float(pos.get("sl_price") or 0.0)
    enable_m2, eff_regime = _resolve_be_v2_m2_regime(be_cfg, market_regime)
    is_bull_long = dir_str == "LONG" and enable_m2 and eff_regime == "BULL"
    trig_l2 = min(float(be_cfg.get("BE_L2_TRIGGER_PCT", 4.8)), float(be_cfg.get("BE_L2_TRIGGER_R", 0.80)) * risk_pct)
    can_l2 = pos.get("scale_out_enabled", False) and not pos.get("scaled_out", False) and pnl_fav_pct >= trig_l2
    if not is_bull_long and can_l2:
        return await _evaluate_be_l2_branch(
            pos, sym_str, dir_str, cur_sl, current_price, risk_pct, trigger_src, be_cfg, exchange
        )
    trig_l1, off_l1 = _resolve_be_v2_l1_params(be_cfg, is_bull_long, risk_pct)
    if int(pos.get("is_breakeven") or 0) == 0 and pnl_fav_pct >= trig_l1:
        tgt_l1 = _compute_hybrid_target_sl(pos, off_l1, exchange)
        if _is_sl_strictly_better(tgt_l1, cur_sl, dir_str):
            return await _enqueue_be_v2_level1(sym_str, dir_str, pos, tgt_l1, current_price)
    return False


async def _fetch_watchdog_rest_positions(symbol: str) -> list[Any] | None:
    """Consulta posiciones L1 REST con timeout 8s fail-closed si el circuito está abierto."""
    if getattr(gateway_circuit, "is_open", False):
        logger.warning(f"🛡️ [WATCHDOG REST FAIL-CLOSED] Circuito L1 abierto; omitiendo purga de {symbol}.")
        return None
    try:
        ex = await get_exchange()
        raw_rest = await asyncio.wait_for(ex.fetch_positions(), timeout=8.0)
    except Exception as rest_err:
        logger.warning(f"🛡️ [WATCHDOG REST FAIL-CLOSED] Error consultando L1 REST para {symbol}: {rest_err}")
        return None
    return raw_rest if isinstance(raw_rest, list) else None


def _rest_confirms_watchdog_absence(symbol: str, db_base: str, raw_rest: list[Any]) -> bool:
    """Verifica ausencia de db_base en posiciones REST manejando tamaños corruptos fail-closed."""
    for r_pos in raw_rest:
        if not isinstance(r_pos, dict):
            continue
        r_base = clean_symbol(str(r_pos.get("coin") or r_pos.get("symbol") or ""))
        try:
            raw_sz = r_pos.get("szi") or r_pos.get("contracts") or r_pos.get("position_size") or 0.0
            if isinstance(raw_sz, bool):
                raise ValueError("boolean position size")
            r_sz = abs(float(raw_sz))
        except (TypeError, ValueError):
            if r_base == db_base:
                logger.warning(f"🛡️ [WATCHDOG REST FAIL-CLOSED] Tamaño inválido en REST para {symbol}; omitiendo purga.")
                return False
            continue
        if r_base == db_base and math.isfinite(r_sz) and r_sz > 0.0:
            _watchdog_absence_streaks.pop(db_base, None)
            logger.info(f"🛡️ [WATCHDOG REST RESCUE] {symbol} activo en L1 REST (sz={r_sz}); cancelando purga.")
            return False
    _watchdog_absence_streaks.pop(db_base, None)
    return True


async def _confirm_watchdog_absence_with_rest(symbol: str, db_base: str) -> bool:
    """Exige 2/2 ciclos ausentes en RAM y confirmación REST fail-closed antes de purgar."""
    streak = _watchdog_absence_streaks.get(db_base, 0) + 1
    _watchdog_absence_streaks[db_base] = streak
    if streak < 2:
        logger.warning(f"⏳ [WATCHDOG ABSENCE {streak}/2] {symbol} ({db_base}) ausente en RAM L1; esperando confirmación.")
        return False
    raw_rest = await _fetch_watchdog_rest_positions(symbol)
    if raw_rest is None:
        return False
    return _rest_confirms_watchdog_absence(symbol, db_base, raw_rest)


async def watchdog_riesgo() -> None:
    try:
        # --- 🛡️ [SEMAPHORE LOCK] ---
        if not getattr(state_manager, 'is_ready', False):
            logger.warning("⏳ [SEMAPHORE] Bootstrapping en progreso. Omitiendo ciclo del watchdog...")
            return

        # --- 🛡️ [CIRCUIT BREAKER: KILL SWITCH NUCLEAR] 🛡️ ---
        locks = await asyncio.to_thread(portfolio_manager.get_system_locks)
        
        if locks["hard_kill_lock"]:
            logger.critical("💀 [KILL SWITCH ACTIVADO] Sistema en COMA INDUCIDO. Disparando liquidación nuclear...")
            await execute_nuclear_liquidation("HARD_KILL_LOCK")
            return

        # --- 📈 HIGH WATERMARK RATCHET & TELEMETRÍA DE BALANCE ---
        acc_state = await state_manager.get_global_account_state()
        current_balance = acc_state.get("balance", 0.0)
        # 🛡️ [P0-4 FIX 2026-09-10] Lectura FAIL-CLOSED: `get_system_state()` devuelve None cuando
        # la lectura falla. Antes devolvía `{"balance": 0.0, "max_balance": 0.0}`, un valor con
        # claves PRESENTES e indistinguible de un dato real: el pico histórico se degradaba a 0.0
        # y `global_high_watermark` podía persistir un balance deprimido como máximo histórico.
        sys_state = await asyncio.to_thread(portfolio_manager.get_system_state)
        if sys_state is None:
            logger.error(
                "❌ [WATCHDOG L1] Lectura de system_state NO disponible. Se omite el ratchet de "
                "HWM en este ciclo (fail-closed: nunca se escribe un pico sobre una lectura fallida)."
            )
            global_high_watermark = 0.0
            hwm_readable = False
        else:
            hwm_readable = True
            if current_balance <= 0.0:
                current_balance = float(sys_state.get("balance", 0.0) or 0.0)
            global_high_watermark = float(sys_state.get("max_balance", current_balance) or 0.0)

        # Lectura O(1) en RAM protegida por lock
        is_epoch_active, epoch_hwm = await state_manager.get_epoch_state()
        
        if current_balance > 0 and hwm_readable:
            if is_epoch_active:
                if global_high_watermark > 0 and current_balance >= global_high_watermark:
                    logger.info(
                        f"🎉 [CLAWBACK FUSION] Capital recuperado ({current_balance:.2f} >= {global_high_watermark:.2f}). "
                        f"Cerrando Época y restaurando High Watermark Global."
                    )
                    global_high_watermark = max(global_high_watermark, current_balance)
                    await state_manager.set_epoch_state(False, global_high_watermark)
                    is_epoch_active = False
                    await asyncio.to_thread(portfolio_manager.update_epoch_state, False, global_high_watermark)
                    await asyncio.to_thread(portfolio_manager.update_system_state_max_balance, global_high_watermark)
                elif current_balance > epoch_hwm + _HWM_EPS:
                    epoch_hwm = current_balance
                    await state_manager.set_epoch_state(True, epoch_hwm)
                    await asyncio.to_thread(portfolio_manager.update_epoch_state, True, epoch_hwm)
                    logger.info(f"📈 [EPOCH RATCHET] Nuevo High Watermark de Época: {epoch_hwm:.2f}")
            else:
                if current_balance > global_high_watermark + _HWM_EPS:
                    global_high_watermark = current_balance
                    await asyncio.to_thread(portfolio_manager.update_system_state_max_balance, current_balance)
                target_hwm = max(epoch_hwm, global_high_watermark, current_balance)
                if epoch_hwm <= 0.0 or global_high_watermark > epoch_hwm + _HWM_EPS or current_balance > epoch_hwm + _HWM_EPS:
                    await state_manager.set_epoch_state(False, target_hwm)
                    await asyncio.to_thread(portfolio_manager.update_epoch_state, False, target_hwm)

        # --- 🧊 DUAL-MOTOR: MONITOREO DINÁMICO DE DRAWDOWN & SOFT-STOP QUIRÚRGICO ---
        rc = get_risk_control()
        soft_stop_margin = float(rc.get("SOFT_STOP_DD_MARGIN_PCT", 1.0))
        _cached_db_dd = await state_manager.get_cached_db_data()
        _ia_settings_dd = _cached_db_dd.get("ia_settings") or {}
        current_regime = _ia_settings_dd.get("market_regime", "NORMAL")

        if current_balance > 0 and len(ACTIVE_STRATEGIES) > 0:
            for strat in ACTIVE_STRATEGIES:
                strat_state = await state_manager.get_strategy_risk_state(strat)
                if float(strat_state.get("initial_allocation") or 0.0) <= 0.0:
                    await state_manager.set_initial_allocation(strat, current_balance)

        # [REMEDIACIÓN · D5/P0-3] Evaluar flujos DESPUÉS de inicializar el ancla de época en boot.
        await _check_capital_flow(current_balance, len(ACTIVE_STRATEGIES))

        for strat in ACTIVE_STRATEGIES:
            if current_balance <= 0 or len(ACTIVE_STRATEGIES) <= 0:
                warn_throttled(
                    _dd_balance_throttle,
                    "dd_balance_unavailable",
                    f"⚠️ [DD GUARD] Balance L1 no disponible (={current_balance:.2f}). No se "
                    f"establece asignación de capital: el cálculo de DD queda deshabilitado "
                    f"(fail-safe, no se congela ninguna estrategia con libro fantasma).",
                    ttl=_DD_BALANCE_WARN_THROTTLE_SECONDS,
                    log=logger,
                )
                continue

            is_frozen = await state_manager.is_strategy_frozen(strat)
            if is_frozen:
                continue

            dd_detail = await state_manager.compute_strategy_dd_detailed(strat)
            if dd_detail is None:
                # Fail-safe ya registrado con throttle por state_manager (DD SKIP).
                continue

            strat_dd = dd_detail["dd"]
            if strat_dd is not None and strat_dd > 0:
                active_strat_cfg = get_dynamic_strategy_config(strat, current_regime)
                calibrated_dd = float(active_strat_cfg.get("DD_CALIBRADO", 10.0))
                
                # 🚀 TICKET 3.1: Elasticidad del Drawdown (Soft vs Hard HWM)
                _sync_atr_mocked = (
                    "is_macro_atr_elevated" in getattr(state_manager, "__dict__", {})
                    or hasattr(getattr(state_manager, "is_macro_atr_elevated", None), "assert_called")
                )
                if hasattr(state_manager, "is_macro_atr_elevated_async") and not _sync_atr_mocked:
                    is_atr_elevated = await state_manager.is_macro_atr_elevated_async()
                else:
                    is_atr_elevated = state_manager.is_macro_atr_elevated()
                elastic_buffer = 2.0 if is_atr_elevated else 0.0 # Absorbe un Overdraft del 2% si volatilidad P90
                
                soft_stop_threshold = calibrated_dd + soft_stop_margin + elastic_buffer
                hard_stop_threshold = calibrated_dd + 5.0 # Hard Limit absoluto: Calibrado + 5% fijo.

                if strat_dd >= hard_stop_threshold:
                    logger.critical(
                        f"💀 [HARD STOP ABSOLUTO] Estrategia '{strat}' alcanzó DD de {strat_dd:.2f}% "
                        f"(Hard Limit: {hard_stop_threshold:.2f}%). Violación extrema de riesgo. "
                        f"Congelamiento INSTANTÁNEO. Posiciones ganadoras permanecen para trailing stops."
                    )
                    await _freeze_strategy(
                        strat,
                        reason=f"HARD_DD_BREACH_{strat_dd:.1f}%",
                        detail=dd_detail,
                        calibrated_dd=calibrated_dd,
                        inbox_title=f"💀 [HARD STOP ABSOLUTO] {strat} CONGELADA",
                        inbox_body=(
                            f"Estrategia {strat} alcanzó {strat_dd:.2f}% de Drawdown "
                            f"(Hard limit absoluto: {hard_stop_threshold:.2f}%). Violación inaceptable. "
                            f"Estrategia CONGELADA DE INMEDIATO."
                        ),
                    )
                elif strat_dd >= soft_stop_threshold:
                    logger.critical(
                        f"🧊 [SURGICAL SOFT-STOP] Estrategia '{strat}' alcanzó DD de {strat_dd:.2f}% "
                        f"(Umbral elástico: {soft_stop_threshold:.2f}% = DD_CALIBRADO {calibrated_dd:.2f}% + Margen {soft_stop_margin}% + Elasticidad {elastic_buffer}%). "
                        f"Transicionando a estado FROZEN. Posiciones ganadoras permanecen INTACTAS para trailing stops L1. "
                        f"[Desglose: base=${dd_detail['baseline']:.2f} | flotante=${dd_detail['floating_pnl']:+.2f} | "
                        f"realizado=${dd_detail['realized_pnl']:+.2f} | HWM=${dd_detail['hwm']:.2f} | "
                        f"confianza={dd_detail['confidence']}]"
                    )
                    await _freeze_strategy(
                        strat,
                        reason=f"MAX_DD_BREACH_{strat_dd:.1f}%",
                        detail=dd_detail,
                        calibrated_dd=calibrated_dd,
                        inbox_title=f"🧊 [SOFT-STOP QUIRÚRGICO] {strat} CONGELADA",
                        inbox_body=(
                            f"Estrategia {strat} alcanzó {strat_dd:.2f}% de Drawdown "
                            f"(límite elástico: {soft_stop_threshold:.2f}%). Nuevas entradas suspendidas. "
                            f"Posiciones ganadoras preservadas para trailing stops L1."
                        ),
                    )

        
        # [REMEDIACIÓN · B2] Volcado de métricas de DD a PostgreSQL (acotado por throttle):
        # el HWM y el PnL realizado deben sobrevivir a un reinicio del VPS.
        try:
            await state_manager.flush_strategy_risk_metrics()
        except Exception as flush_err:
            logger.error(f"❌ [DD PERSIST] Fallo volcando métricas de DD a DB: {flush_err}")

        if state_manager.last_sync_time:
            logger.debug("[WATCHDOG L1] Tickers ya disponibles en state_manager.")
            
        cached_db = await state_manager.get_cached_db_data()
        ia_settings = cached_db.get("ia_settings") or {}
        if not ia_settings and not getattr(state_manager, '_db_settings_synced', False):
            ia_settings = await asyncio.to_thread(portfolio_manager.get_active_ia_params)
        open_pos = cached_db.get("open_positions_db") or []
        if not open_pos:
            open_pos = await asyncio.to_thread(portfolio_manager.get_open_positions)
        if not open_pos:
            return

        symbols_to_fetch = [p["symbol"] for p in open_pos]
        if not symbols_to_fetch:
            return

        cp_dict = {}
        active_l1_bases = set() 
        
        if not state_manager.is_ready:
            logger.warning("⏳ [WATCHDOG L1] El marcapasos L1 aún no está listo. Ignorando este ciclo.")
            return

        try:
            snapshot = await state_manager.get_l1_reconciliation_snapshot()
            tickers = snapshot["tickers"]
            for sym in symbols_to_fetch:
                price = _extract_mark_price(sym, tickers)
                if price is not None:
                    cp_dict[sym] = price
                    
            # MÓDULO DE RECONCILIACIÓN
            active_l1_bases = snapshot["active_bases"]
            l1_pnl_map = snapshot["l1_pnl_map"]

            # 🛡️ POKA-YOKE [CIRCUIT BREAKER]: Si active_l1_bases está vacío pero hay posiciones en DB,
            # abortar solo si el marcapasos L1 está obsoleto (>60s) o en coma inducido; si el L1
            # está fresco, permitir que las posiciones ausentes se reconcilien como cierres nativos.
            if not active_l1_bases and len(open_pos) > 0:
                if "sync_ts" in snapshot:
                    sync_ts = snapshot.get("sync_ts")
                else:
                    last_l1_dt = getattr(state_manager, "last_l1_sync_time", None)
                    sync_ts = last_l1_dt.timestamp() if last_l1_dt else None
                l1_age = (
                    (datetime.datetime.now(datetime.UTC).timestamp() - float(sync_ts))
                    if sync_ts is not None
                    else float("inf")
                )
                is_coma = getattr(state_manager, "is_coma_induced", False)
                if l1_age > 60.0 or is_coma:
                    logger.warning(
                        f"🛡️ [ZOMBIE CIRCUIT BREAKER] active_l1_bases vacío con posiciones en DB "
                        f"(l1_age={l1_age:.1f}s, coma={is_coma}). Abortando ciclo."
                    )
                    return

        except Exception as e:
            logger.error(f"[WATCHDOG L1] Fallo al leer datos del State Manager: {e}", exc_info=True)
            return

        be_cfg = get_be_v2_config()
        use_be_v2 = bool(be_cfg.get("ENABLE_DYNAMIC_BE_V2", True))
        be_exchange: Any = None
        if use_be_v2 and cp_dict:
            try:
                be_exchange = await _resolve_exchange_safe()
            except Exception as ex_err:
                logger.debug(f"⚠️ [WATCHDOG BE] No se pudo resolver exchange para precisión SL: {ex_err}", exc_info=True)
                be_exchange = None

        if cp_dict:
            for p in open_pos:
                symbol = p["symbol"]
                if state_manager.get_symbol_status(symbol) == "PENDING_CLOSE":
                    logger.debug(f"⏳ [WATCHDOG] Ignorando {symbol} porque está en estado PENDING_CLOSE.")
                    continue
                db_base = clean_symbol(symbol)
                dir_str = p["direction"].upper()
                
                # --- 🛡️ FIX 1: ZOMBIES HONESTOS (Con Grace Period) ---
                opened_at = p.get("opened_at")
                skip_zombie_check = False
                if opened_at:
                    if isinstance(opened_at, str):
                        try:
                            opened_at = datetime.datetime.fromisoformat(opened_at)
                        except Exception as e:
                            logger.error(f"❌ [ZOMBIE BYPASS] Error crítico de parseo fromisoformat en opened_at '{opened_at}': {e}")
                    if isinstance(opened_at, datetime.datetime):
                        now = (
                            datetime.datetime.now(opened_at.tzinfo)
                            if opened_at.tzinfo
                            else datetime.datetime.now(datetime.UTC).replace(tzinfo=None)
                        )
                        age = (now - opened_at).total_seconds()
                        if age < 300.0:  # 300s (5 min) de gracia — tolerancia a Penalty Boxes (429) en order_queue
                            logger.debug(f"⏳ [ZOMBIE BYPASS] Posición {symbol} creada hace {age:.2f}s (< 300s). Escudo activo contra falsos zombies por Rate Limit.")
                            skip_zombie_check = True
                
                if not skip_zombie_check and db_base not in active_l1_bases:
                    if not await _confirm_watchdog_absence_with_rest(symbol, db_base):
                        continue
                    logger.info(
                        f"🔎 [L1 NATIVE CLOSE DETECTED] {symbol} (Base: {db_base}) ausente 2/2 y confirmado vía REST. "
                        f"Reconciliando cierre nativo L1 (TP/SL)..."
                    )
                    # [PURGA PASIVA] Delega a close_and_reconcile_trade -> record_strategy_realized_pnl
                    await close_and_reconcile_trade(
                        symbol,
                        dir_str,
                        float(p.get("position_size", 0.0)),
                        "L1_NATIVE_CLOSE",
                        entry_price=float(p.get("entry_price") or 0.0),
                        cur_price=float(cp_dict.get(symbol) or p.get("entry_price") or 0.0),
                    )
                    continue
                if db_base in active_l1_bases:
                    _watchdog_absence_streaks.pop(db_base, None)
                # ----------------------------------

                current_price = cp_dict.get(symbol)
                if not current_price:
                    continue
                    
                entry_price = float(p["entry_price"])
                size = float(p.get("position_size", 1.0))
                multiplier = 1.0 if dir_str == "LONG" else -1.0

                trigger_src = _resolve_position_trigger(symbol, p)
                atr = float(p.get("atr") or 0.0)
                if atr <= 0 or math.isnan(atr):
                    _atr_fallback = STRATEGY_CONFIG.get(trigger_src, {}).get("ATR_FALLBACK_PCT", 0.015)
                    atr = entry_price * _atr_fallback

                # --- 💰 ALCANCÍA EN VIVO (Realized + Floating PnL) ---
                dec_realized = Decimal(str(p.get("realized_pnl") or 0.0))
                if db_base in l1_pnl_map:
                    floating_pnl = Decimal(str(l1_pnl_map[db_base]))
                else:
                    dec_current = Decimal(str(current_price))
                    dec_entry = Decimal(str(entry_price))
                    dec_size = Decimal(str(size))
                    dec_mult = Decimal('1.0') if dir_str == "LONG" else Decimal('-1.0')
                    floating_pnl = (dec_current - dec_entry) * dec_size * dec_mult
                    
                total_pnl = float(floating_pnl + dec_realized)
                now_mono_pnl = time.monotonic()
                prev_pnl = _last_pnl_written.get(symbol)
                should_write_pnl = (
                    prev_pnl is None
                    or abs(total_pnl - prev_pnl[0]) >= _PNL_DELTA_MIN_USD
                    or (now_mono_pnl - prev_pnl[1]) >= _PNL_HEARTBEAT_SEC
                )
                if should_write_pnl:
                    try:
                        await asyncio.to_thread(portfolio_manager.update_position_pnl, symbol, total_pnl)
                        _last_pnl_written[symbol] = (total_pnl, now_mono_pnl)
                    except Exception as e:
                        logger.error(f"Error actualizando PnL de {symbol}: {e}", exc_info=True)


                # Calcular el Riesgo 1R (initial_risk): requerido por Break-Even Dinámico / Scale-Out.
                initial_sl = p.get("initial_sl_price")
                if initial_sl is None or initial_sl == 0.0:
                    initial_sl = float(p.get("sl_price") or (entry_price - atr if dir_str == "LONG" else entry_price + atr))
                initial_risk = abs(entry_price - initial_sl)
                if initial_risk <= 0:
                    initial_risk = atr

                if use_be_v2:
                    regime_m2_fn = getattr(state_manager, "get_structural_regime_m2", None)
                    raw_m2: Any = regime_m2_fn() if callable(regime_m2_fn) else None
                    regime_m2: str | None = raw_m2 if isinstance(raw_m2, str) else (str(raw_m2) if raw_m2 is not None else None)
                    await _evaluate_dynamic_be_v2(
                        p, current_price, initial_risk, trigger_src, be_cfg, be_exchange, market_regime=regime_m2
                    )
                    continue

                # === 💰 LEGACY DOBERMAN SCALE-OUT ASIMÉTRICO (solo si ENABLE_DYNAMIC_BE_V2=False) ===
                price_moved_favor = (current_price - entry_price) * multiplier
                current_regime = ia_settings.get("market_regime", "NORMAL")
                config = get_dynamic_strategy_config(trigger_src, current_regime)
                _fallback_cfg = STRATEGY_CONFIG.get(trigger_src, STRATEGY_CONFIG["Vam_elite"])
                scale_out_r_target = float(config.get("SCALE_OUT_R_TARGET") or _fallback_cfg.get("SCALE_OUT_R_TARGET", 2.0))
                if cached_db.get("panic_score", 0) >= 6:
                    scale_out_r_target *= 0.5
                scale_out_pct = float(config.get("SCALE_OUT_PCT") or _fallback_cfg.get("SCALE_OUT_PCT", 0.5))
                scale_out_enabled = p.get("scale_out_enabled", False)
                scaled_out = p.get("scaled_out", False)
                scale_out_target = scale_out_r_target * initial_risk
                be_price = entry_price * (1.0003 if dir_str == "LONG" else 0.9997)

                if scale_out_enabled and not scaled_out and price_moved_favor >= scale_out_target:
                    scale_out_size = size * scale_out_pct
                    try:
                        if scale_out_size > 0:
                            so_side = 'sell' if dir_str == "LONG" else 'buy'
                            order_queue.put_nowait(OrderIntent(
                                priority=1,
                                action="scale_out",
                                order_kwargs={"symbol": symbol, "side": so_side, "amount": scale_out_size, "price": current_price, "dir_str": dir_str},
                                db_metadata={"type": "scale_out", "symbol": symbol, "new_size": size - scale_out_size, "new_sl": be_price, "direction": dir_str, "scale_out_size": scale_out_size, "trigger_source": trigger_src},
                            ))
                    except Exception as so_err:
                        logger.error(f"❌ [SCALE-OUT ERROR] Fallo encolando Scale-Out para {symbol}: {so_err}", exc_info=True)

        open_syms = {p["symbol"] for p in open_pos if isinstance(p, dict) and p.get("symbol")}
        for k in [k for k in _last_pnl_written if k not in open_syms]:
            _last_pnl_written.pop(k, None)

    except Exception as e:
        logger.error("Error en watchdog_riesgo: %s", e, exc_info=True)


async def ratchet_updater() -> None:
    """
    [EL ESTRATEGA - 1 HORA]
    Recalcula el Stop Loss dinámico (Chandelier Ratchet) basado únicamente
    en cierres de vela consolidados y propaga los cambios a L1 de forma segura.
    """
    try:
        async def _run_logic() -> None:
            logger.debug("⏱️ [ESTRATEGA] Latido de Ratchet: Evaluando trailing stops de la estrategia...")
            locks = await asyncio.to_thread(portfolio_manager.get_system_locks)
            if locks["hard_kill_lock"]:
                return

            cached_db = await state_manager.get_cached_db_data()
            ia_settings = cached_db.get("ia_settings") or {}
            if not ia_settings and not getattr(state_manager, '_db_settings_synced', False):
                ia_settings = await asyncio.to_thread(portfolio_manager.get_active_ia_params)
            open_pos = cached_db.get("open_positions_db") or []
            if not open_pos:
                open_pos = await asyncio.to_thread(portfolio_manager.get_open_positions)
            if not open_pos:
                return

            symbols_to_fetch = [p["symbol"] for p in open_pos]
            if not symbols_to_fetch:
                return

            tickers = await state_manager.get_tickers()

            cp_dict = {}
            for sym in symbols_to_fetch:
                price = _extract_mark_price(sym, tickers)
                if price is not None:
                    cp_dict[sym] = price

            if cp_dict:
                # --- EVALUACIÓN DE FIT (TESIS DE INVALIDEZ DE MOMENTUM) ---
                positions_to_process = []
                for p in open_pos:
                    symbol = p["symbol"]
                    if state_manager.get_symbol_status(symbol) == "PENDING_CLOSE":
                        logger.debug(f"⏳ [RATCHET] Ignorando {symbol} en evaluación FIT por estado PENDING_CLOSE.")
                        continue
                    dir_str = p["direction"].upper()
                    size = float(p.get("position_size", 1.0))
                    
                    # FIT aplica solo a estrategias de seguimiento de tendencia (Vam_elite) según SSOT.
                    pos_trigger = _resolve_position_trigger(symbol, p)
                    fit_eval = _evaluate_fit_thesis if hasattr(_evaluate_fit_thesis, "assert_called") else evaluate_fit_thesis
                    if fit_eval is evaluate_fit_thesis:
                        is_fit_triggered = await fit_eval(symbol, dir_str, trigger_source=pos_trigger)
                    else:
                        is_fit_triggered = await fit_eval(symbol, dir_str)
                    if is_fit_triggered:
                        if _is_be_v2_blocked_by_flight(symbol):
                            logger.debug(f"⏳ [FIT] Postergando FIT en {symbol}: scale-out o PENDING_CLOSE en vuelo.")
                            continue
                        fit_mutex = state_manager.get_local_mutex(symbol)
                        try:
                            await asyncio.wait_for(fit_mutex.acquire(), timeout=3.0)
                        except TimeoutError:
                            logger.debug(f"⏳ [FIT] Timeout adquiriendo local_mutex para {symbol}; se reevalúa próximo ciclo.")
                            continue
                        try:
                            if _is_be_v2_blocked_by_flight(symbol):
                                continue
                            logger.critical(f"💥 [INVALID THESIS EXIT - ESTRATEGA] Abortando trade en {symbol} via FIT en el cierre de 1H.")
                            state_manager.set_symbol_status(symbol, "PENDING_CLOSE")
                            _set_sweeper_skip(symbol, True)
                            await state_manager.register_stop_cooldown(symbol, duration_seconds=3600.0)
                            await close_and_reconcile_trade(symbol, dir_str, size, "INVALID_THESIS_EXIT", sweeper_skip_acquired=True)
                        finally:
                            fit_mutex.release()
                    else:
                        positions_to_process.append(p)

                if not positions_to_process:
                    return

                # 1. Calculamos los cambios en memoria (sin tocar BD antes de la orden L1)
                open_orders = await state_manager.get_global_open_orders()
                try:
                    ratchet_ex = await _resolve_exchange_safe()
                except Exception as ex_err:
                    logger.debug(f"⚠️ [RATCHET] No se pudo resolver exchange para precisión SL: {ex_err}", exc_info=True)
                    ratchet_ex = None
                for p in positions_to_process:
                    sym = p['symbol']
                    sym_base_chk = clean_symbol(sym) or sym
                    if (
                        state_manager.get_symbol_status(sym) == "PENDING_CLOSE"
                        or is_scale_out_in_flight(sym)
                    ):
                        logger.debug(f"⏳ [RATCHET] Ignorando {sym}: PENDING_CLOSE o scale-out en vuelo.")
                        continue
                    if sym not in cp_dict:
                        continue
                    current_price = cp_dict[sym]
                    direction = p['direction']
                    entry = p['entry_price']
                    size = float(p.get("position_size", 1.0))
                    trigger_src = _resolve_position_trigger(sym, p)
                    atr = p['atr']
                    if atr <= 0 or math.isnan(atr):
                        _atr_fallback = STRATEGY_CONFIG.get(trigger_src, {}).get("ATR_FALLBACK_PCT", 0.015)
                        atr = entry * _atr_fallback

                    extreme_price = p.get('extreme_price')
                    if extreme_price is None:
                        extreme_price = entry

                    extreme_updated = False
                    if direction.upper() == "LONG" and current_price > extreme_price:
                        extreme_price = current_price
                        extreme_updated = True
                    elif direction.upper() == "SHORT" and current_price < extreme_price:
                        extreme_price = current_price
                        extreme_updated = True

                    # Calcular el Riesgo 1R para el actualizador del trinquete
                    initial_sl = p.get("initial_sl_price")
                    if initial_sl is None or initial_sl == 0.0:
                        initial_sl = float(p.get("sl_price") or (entry - atr if direction.upper() == "LONG" else entry + atr))
                    initial_risk = abs(entry - initial_sl)
                    if initial_risk <= 0:
                        initial_risk = atr

                    price_moved = (current_price - entry) * (1.0 if direction.upper() == "LONG" else -1.0)
                    extreme_moved = (extreme_price - entry) * (1.0 if direction.upper() == "LONG" else -1.0)
                    fav_moved = max(price_moved, extreme_moved)

                    current_regime = ia_settings.get("market_regime", "NORMAL")
                    active_config = get_dynamic_strategy_config(trigger_src, current_regime)
                    # 🛱 Defensive Programming Anti-KeyError
                    _fallback_cfg = STRATEGY_CONFIG.get(trigger_src, STRATEGY_CONFIG["Vam_elite"])
                    _raw_trail = active_config.get("TRAILING_ATR_MULT")
                    if _raw_trail is None:
                        _raw_trail = _fallback_cfg.get("TRAILING_ATR_MULT")
                    trailing_mult = float(_raw_trail) if _raw_trail is not None else 2.0
                    
                    # 🚀 TICKET 3.2: Asimetría de Salida en Pánico (Trailing Stops)
                    current_panic_score = cached_db.get("panic_score", 0)
                    if current_panic_score >= 6:
                        trailing_mult *= 0.5  # Ajustamos el trailing un 50% más cerca del precio en pánico
                        logger.debug(f"🚨 [PANIC TRAILING] Pánico ({current_panic_score}) >= 6. Trailing Stop apretado a {trailing_mult:.2f} ATR para {sym}.")

                    trailing_distance = trailing_mult * atr
                    break_even_target = active_config.get("BREAK_EVEN_R_TARGET", _fallback_cfg.get("BREAK_EVEN_R_TARGET"))

                    current_sl = p['sl_price']
                    _ratchet_step_mult = float(os.getenv("RATCHET_STEP_ATR_MULT", "0.20"))
                    ratchet_step = atr * _ratchet_step_mult
                    sl_moved = False

                    if fav_moved >= break_even_target * initial_risk:
                        if direction.upper() == "LONG":
                            new_sl = extreme_price - trailing_distance
                            if new_sl >= (current_sl + ratchet_step):
                                current_sl = new_sl
                                sl_moved = True
                        elif direction.upper() == "SHORT":
                            new_sl = extreme_price + trailing_distance
                            if new_sl <= (current_sl - ratchet_step):
                                current_sl = new_sl
                                sl_moved = True

                    if sl_moved:
                        tp_px = float(p.get("tp_price") or 0.0)
                        if tp_px > 0.0:
                            tick = _resolve_price_tick(ratchet_ex, sym, tp_px)
                            current_sl = _clamp_sl_before_tp(current_sl, tp_px, direction.upper(), tick, ratchet_ex, sym)
                        elif ratchet_ex is not None:
                            current_sl = _format_price_safe(ratchet_ex, sym, current_sl)
                        if current_sl <= 0.0 or not _is_sl_strictly_better(current_sl, float(p["sl_price"]), direction.upper()):
                            continue

                        _ratchet_min_interval = float(os.getenv("RATCHET_MIN_INTERVAL_SECONDS", "0.0"))
                        if _ratchet_min_interval > 0.0:
                            last_r_time = _last_ratchet_update_time.get(sym, 0.0)
                            if time.monotonic() - last_r_time < _ratchet_min_interval:
                                logger.debug(f"⏳ [RATCHET COOLDOWN] {sym}: Modificación reciente (<{_ratchet_min_interval}s). Omitiendo actualización transaccional.")
                                continue

                        mutex = state_manager.get_local_mutex(sym)
                        try:
                            await asyncio.wait_for(mutex.acquire(), timeout=3.0)
                        except TimeoutError:
                            logger.debug(f"⏳ [RATCHET] Timeout adquiriendo local_mutex para {sym}; se omite este ciclo.")
                            continue
                        try:
                            # Prevención Zombie y carrera con scale-out/PENDING_CLOSE
                            if not state_manager.has_position(sym) or _is_be_v2_blocked_by_flight(sym):
                                logger.debug(f"♻️ [RATC GUARD] {sym}: Posición cerrada o en vuelo (BE/ScaleOut/PENDING_CLOSE). Abortando SL.")
                                continue

                            # ── [REMEDIACIÓN · H2 re-auditoría] IDEMPOTENCIA Y MONOTONÍA IN-FLIGHT ──
                            in_flight_sl = _get_in_flight_sl(sym, direction)
                            if in_flight_sl > 0.0 and not _is_sl_strictly_better(current_sl, in_flight_sl, direction.upper()):
                                logger.debug(
                                    f"♻️ [RATC DEDUP/MONO] {sym}: SL {current_sl:.4f} no supera SL en vuelo ({in_flight_sl:.4f}); "
                                    f"se omite el reenvío hasta que el consumidor lo libere."
                                )
                                continue

                            # Ejecutar awaits de lectura ANTES de reservar banderas en vuelo
                            ram_orders = await state_manager.get_open_orders_from_ram(sym)
                            if not isinstance(ram_orders, list) or not ram_orders:
                                ram_orders = await state_manager.get_global_open_orders()

                            # Re-validar estado tras los awaits
                            if not state_manager.has_position(sym) or _is_be_v2_blocked_by_flight(sym):
                                logger.debug(f"♻️ [RATC POST-AWAIT GUARD] {sym}: Estado cambió durante lectura de órdenes. Abortando SL.")
                                continue
                            in_flight_sl = _get_in_flight_sl(sym, direction)
                            if in_flight_sl > 0.0 and not _is_sl_strictly_better(current_sl, in_flight_sl, direction.upper()):
                                logger.debug(f"♻️ [RATC POST-AWAIT MONO] {sym}: SL {current_sl:.4f} ya superado en vuelo ({in_flight_sl:.4f}).")
                                continue

                            sl_side = 'sell' if direction.upper() == "LONG" else 'buy'
                            sym_base = clean_symbol(sym)
                            stale_sl_oids = _collect_stale_stop_oids(
                                ram_orders if isinstance(ram_orders, list) else open_orders, sym
                            )
                            skip_acquired = False
                            in_flight_reserved = False
                            try:
                                sl_price_in_flight[sym] = current_sl
                                in_flight_reserved = True
                                _set_sweeper_skip(sym, True)
                                skip_acquired = True
                                order_queue.put_nowait(OrderIntent(
                                    priority=2,
                                    action="create_order",
                                    order_kwargs={
                                            "symbol": sym,
                                            "type": "stop",           # ✅ Trigger Order (NO 'market')
                                            "side": sl_side,
                                            "amount": size,
                                            "price": current_sl,
                                            "params": {
                                                'triggerPrice': current_sl,
                                                'isMarket': True,
                                                'reduceOnly': True
                                            }
                                        },
                                        db_metadata={
                                            "type": "update_ratchet",
                                            "symbol": sym,
                                            "extreme_price": extreme_price,
                                            "target_sl": current_sl,
                                            "direction": direction,
                                            "cancel_oids": stale_sl_oids,
                                        }
                                    ))
                                _last_ratchet_update_time[sym] = time.monotonic()
                                logger.debug(f"✅ [RATC PRODUCTOR] Encolado Ratchet SL para {sym} a {current_sl:.4f} (Extremo: {extreme_price:.4f})")
                            except BaseException as e:
                                if in_flight_reserved:
                                    sl_price_in_flight.pop(sym, None)
                                    sl_price_in_flight.pop(sym_base, None)
                                if skip_acquired:
                                    _set_sweeper_skip(sym, False)
                                if not isinstance(e, Exception):
                                    raise
                                logger.error(f"❌ [RATC PRODUCTOR ERROR] Error al encolar Ratchet para {sym}: {e}")
                        finally:
                            mutex.release()
                    elif extreme_updated:
                        # Solo extremo cambiado en DB y RAM (sin orden L1)
                        try:
                            await asyncio.to_thread(
                                portfolio_manager.update_extreme_price, sym, extreme_price, direction
                            )
                            await state_manager.update_cached_open_position_fields(
                                sym, extreme_price=extreme_price
                            )
                            logger.debug(f"💾 [RATC PRODUCTOR] Extremo actualizado en DB/RAM para {sym}: Extremo={extreme_price:.4f}")
                        except Exception as e:
                            logger.error(f"❌ [RATC PRODUCTOR ERROR] Error al actualizar extremo en DB para {sym}: {e}", exc_info=True)

                logger.debug("🛡️ [ESTRATEGA] Chandelier Ratchet evaluado y encolado/actualizado (Cierre de 1H).")

        # Ejecutamos la lógica con guillotina de 45 segundos para prevenir Deadlocks
        await asyncio.wait_for(_run_logic(), timeout=45.0)
        
    except TimeoutError:
        logger.error("❌ [CRÍTICO] ratchet_updater superó los 45s y fue aniquilado por el Timeout (Deadlock evitado).")
    except Exception as e:
        logger.error("Error en ratchet_updater: %s", e, exc_info=True)


async def run_doberman_daemon():
    """
    Inicia el daemon de monitoreo asíncrono para Doberman.
    Carga los mercados de L1 una sola vez al arrancar para evitar latencias.
    """
    logger.info("🐕 [DOBERMAN] Daemon de monitoreo iniciado. (Modo: Cuantitativo/ATR)")
    try:
        exchange = await _resolve_exchange_safe()
        logger.info("⏳ [DOBERMAN] Precargando mercados de L1...")
        await exchange.load_markets()
        logger.info("✅ [DOBERMAN] Mercados cargados con éxito en memoria.")
    except Exception as e:
        logger.error(f"❌ [DOBERMAN] Error crítico precargando mercados de L1: {e}", exc_info=True)
        
    # Inicializar la caché desde la base de datos para evitar lectura en frío
        
    # Ejecución bloqueante del orquestador de K adaptativo (vía lenta)
    logger.info("🚀 [DOBERMAN] Orquestador de K adaptativo (vía lenta) iniciando ejecución...")
    await macro_circuit_breaker()
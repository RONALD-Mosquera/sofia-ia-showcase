"""
scanner/vam12.py — Momentum & Crossover Engine (EWMAC)
"""

import logging
import math
import time  # noqa: F401
from typing import Any

import pandas as pd
import pandas_ta as ta

from strategy_params import STRATEGY_CONFIG
from utils.throttle import Throttle, warn_throttled

logger = logging.getLogger(__name__)
    
def _normalize_df_index(df: pd.DataFrame) -> pd.DataFrame:
    """
    Normaliza el índice del DataFrame a DatetimeIndex UTC.
    Previene el Pandas Index Alignment Trap en joins post-resample.
    Función DRY compartida por analyze() y get_vectorized_signals().
    """
    df_out = df.copy()
    if not isinstance(df_out.index, pd.DatetimeIndex):
        if 'timestamp' in df_out.columns:
            df_out['timestamp'] = pd.to_datetime(df_out['timestamp'], unit='ms')
            df_out.set_index('timestamp', inplace=True)
        elif 'timestamp_ms' in df_out.columns:
            df_out['timestamp_ms'] = pd.to_datetime(df_out['timestamp_ms'], unit='ms')
            df_out.set_index('timestamp_ms', inplace=True)
        else:
            df_out.index = pd.to_datetime(df_out.index, unit='ms')
    if isinstance(df_out.index, pd.DatetimeIndex):
        if df_out.index.tz is None:
            df_out.index = df_out.index.tz_localize('UTC')
        elif str(df_out.index.tz) != 'UTC':
            df_out.index = df_out.index.tz_convert('UTC')
    return df_out

def _normalize_tf_rule(tf_resample: Any) -> str:
    """Normaliza la regla de resampleo Pandas sin deprecaciones."""
    if isinstance(tf_resample, (int, float)) or (isinstance(tf_resample, str) and tf_resample.isdigit()):
        return f"{int(tf_resample)}h"
    tf_s = str(tf_resample)
    if tf_s in ("15m", "15min"):
        return "15min"
    if tf_s.lower() in ("1d", "d"):
        return "1D"
    return tf_s


def _resample_causal(df_proc: pd.DataFrame, tf_resample: str) -> pd.DataFrame:
    """Resamplea causalmente (closed='left', label='left') si la base es menor al target."""
    tf_norm = _normalize_tf_rule(tf_resample)
    if len(df_proc) >= 2:
        try:
            idx_dt = pd.DatetimeIndex(df_proc.index)
            median_sec = pd.Series(idx_dt).diff().dt.total_seconds().median() or 0.0
            target_sec = pd.to_timedelta(tf_norm).total_seconds()
            if median_sec >= target_sec * 0.95:
                return df_proc.copy()
        except (ValueError, TypeError, KeyError):
            pass
    return (
        df_proc.resample(tf_norm, closed="left", label="left")
        .agg({"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"})
        .dropna()
    )


def _select_last_closed_row(df_proc: pd.DataFrame, d_macro: pd.DataFrame, tf_resample: str) -> pd.Series | None:
    """Retorna la última fila macro cerrada sin doble-shift si el último bucket está completo."""
    if d_macro.empty:
        return None
    base_td = pd.Timedelta(0)
    if len(df_proc) >= 2 and isinstance(df_proc.index, pd.DatetimeIndex):
        med = pd.Series(df_proc.index).diff().median()
        if isinstance(med, pd.Timedelta) and not pd.isna(med) and med > pd.Timedelta(0):
            base_td = med
    macro_td = pd.to_timedelta(_normalize_tf_rule(tf_resample))
    last_base_end = df_proc.index[-1] + base_td
    if last_base_end >= (d_macro.index[-1] + macro_td):
        return d_macro.iloc[-1]
    return d_macro.iloc[-2] if len(d_macro) >= 2 else None

def get_vectorized_signals(
    df: pd.DataFrame,
    strategy_name: str = "Vam_elite",
    symbol: str = "UNKNOWN",
    timeframe_resample: str | None = None,
    ema_fast: int | None = None,
    ema_slow: int | None = None,
    atr_length: int | None = None,
    adx_length: int | None = None,
    vam_threshold: float | None = None,
    adx_threshold: float | None = None,
    stop_loss_atr_mult: float | None = None,
    close_signal_threshold: float | None = None,
    shift_signals: bool = True
) -> pd.DataFrame:
    """
    Calcula los indicadores y señales vectorizados de VAM-1.2 de forma estrictamente causal.
    
    ⚠️ ALERTA DE SEGURIDAD (ANTI LOOK-AHEAD BIAS):
    - Todos los cálculos son causales (solo miran hacia atrás).
    - Si shift_signals=True (por defecto para backtesting), aplica .shift(1) a las señales
      y métricas macro antes de propagarlas al marco temporal base con ffill().
    """
    if symbol == "UNKNOWN" and not df.empty and 'symbol' in df.columns:
        symbol = str(df['symbol'].iloc[0])
    try:
        from strategy_params import (
            STRATEGY_CONFIG,
            get_ewmac_config,
            get_production_timeframe,
        )
        
        if timeframe_resample is None:
            timeframe_resample = get_production_timeframe(strategy_name)
            
        if isinstance(timeframe_resample, (int, float)):
            timeframe_resample = f"{int(timeframe_resample)}h"
        elif isinstance(timeframe_resample, str) and timeframe_resample.isdigit():
            timeframe_resample = f"{timeframe_resample}h"
            
        if timeframe_resample == '15m':
            timeframe_resample = '15min'
            
        ewmac_cfg = get_ewmac_config(strategy_name)
        strat_cfg = STRATEGY_CONFIG.get(strategy_name, {})
        
        ema_fast_len = ema_fast if ema_fast is not None else ewmac_cfg.get("EMA_FAST", 13)
        ema_slow_len = ema_slow if ema_slow is not None else ewmac_cfg.get("EMA_SLOW", 64)
        atr_len = atr_length if atr_length is not None else ewmac_cfg.get("ATR_LENGTH", 14)
        adx_len = adx_length if adx_length is not None else ewmac_cfg.get("ADX_LENGTH", 14)
        
        vam_thresh = float(vam_threshold if vam_threshold is not None else strat_cfg.get("VAM_THRESHOLD", 0.20))
        adx_thresh = float(adx_threshold if adx_threshold is not None else strat_cfg.get("ADX_THRESHOLD", 22.0))
        sl_mult = float(stop_loss_atr_mult if stop_loss_atr_mult is not None else strat_cfg.get("STOP_LOSS_ATR_MULT", 2.0))
        close_thresh = float(close_signal_threshold if close_signal_threshold is not None else strat_cfg.get("CLOSE_SIGNAL_THRESHOLD", 0.20))

        # Asegurar DatetimeIndex UTC vía helper
        df_proc = _normalize_df_index(df)

        # Resample causal a macro temporalidad
        d_macro = _resample_causal(df_proc, timeframe_resample)

        min_candles = max(ema_slow_len + 5, 45)
        if len(d_macro) < min_candles:
            # [P0-5 FIX 2026-09-10] Antes era un `logger.warning` SIN throttle dentro del bucle
            # de permutaciones × símbolo del hyper_optimizer: decenas de líneas por segundo
            # (incidente 2026-09-09 16:33). Se enruta por el throttler con TTL para conservar
            # la señal de diagnóstico sin inundar la consola ni el Inbox de Telegram.
            _vam_throttler.log_once(
                f"VECTORIZED_ASFIXIA_{strategy_name}_{timeframe_resample}_{symbol}",
                f"[VAM12 VECTORIZED ASFIXIA] {symbol} - {strategy_name} | TF: {timeframe_resample} | "
                f"Velas macro: {len(d_macro)} | Mínimo: {min_candles} | "
                f"Velas base: {len(df_proc)} | → DataFrame vacío devuelto. "
                f"Histórico base insuficiente: hacen falta ~{min_candles} velas macro."
            )
            return pd.DataFrame(index=df_proc.index)

        # Indicadores causales (solo miran hacia atrás)
        d_macro['ema_fast'] = ta.ema(d_macro['close'], length=ema_fast_len)  # type: ignore
        d_macro['ema_slow'] = ta.ema(d_macro['close'], length=ema_slow_len)  # type: ignore
        d_macro['atr'] = ta.atr(d_macro['high'], d_macro['low'], d_macro['close'], length=atr_len)  # type: ignore
        
        adx_df = ta.adx(d_macro['high'], d_macro['low'], d_macro['close'], length=adx_len)  # type: ignore
        adx_col = f'ADX_{adx_len}'
        if adx_df is not None and not adx_df.empty and adx_col in adx_df.columns:
            d_macro['adx'] = adx_df[adx_col]
        elif adx_df is not None and not adx_df.empty and 'ADX_14' in adx_df.columns:
            d_macro['adx'] = adx_df['ADX_14']
        else:
            d_macro['adx'] = 0.0
        d_macro['adx'] = d_macro['adx'].fillna(0)

        # Crossover EWMAC normalizado por ATR
        atr_safe = d_macro['atr'].fillna(0.0)
        d_macro['signal'] = ((d_macro['ema_fast'] - d_macro['ema_slow']) / atr_safe.where(atr_safe > 1e-8)).fillna(0.0)

        d_macro['long_signal'] = (d_macro['signal'] > vam_thresh) & (d_macro['adx'] > adx_thresh)
        d_macro['short_signal'] = (d_macro['signal'] < -vam_thresh) & (d_macro['adx'] > adx_thresh)
        d_macro['close_signal'] = d_macro['signal'].abs() < close_thresh

        # Trailing stop base
        d_macro['base_sl_long'] = d_macro['close'] - (d_macro['atr'] * sl_mult)
        d_macro['base_sl_short'] = d_macro['close'] + (d_macro['atr'] * sl_mult)

        cols_to_extract = [
            'long_signal', 'short_signal', 'close_signal', 'signal', 
            'atr', 'adx', 'ema_fast', 'ema_slow', 'base_sl_long', 'base_sl_short'
        ]
        
        d_macro_out = d_macro[cols_to_extract]
        d_aligned = d_macro_out.shift(1) if shift_signals else d_macro_out
        if shift_signals:
            d_aligned = d_aligned.reindex(df_proc.index.union(d_aligned.index)).ffill().reindex(df_proc.index)
            df_merged = df_proc.join(d_aligned, how='left')
        else:
            df_merged = df_proc.join(d_aligned, how='left').ffill()

        df_merged['long_signal'] = df_merged['long_signal'].fillna(False).astype(bool)
        df_merged['short_signal'] = df_merged['short_signal'].fillna(False).astype(bool)
        df_merged['close_signal'] = df_merged['close_signal'].fillna(False).astype(bool)
        df_merged['atr_shifted'] = df_merged['atr']
        
        return df_merged
    except Exception as e:
        logger.exception(f"Error calculando señales vectorizadas VAM en {timeframe_resample}")
        raise RuntimeError(f"VAM-1.2 Vectorization failed for TF {timeframe_resample}") from e


class ThrottledLogger:
    """
    Emite cada clave como máximo una vez por ventana temporal (TTL).

    [P0-5 FIX 2026-09-10] Antes la caché no expiraba NUNCA: una asfixia de histórico se
    registraba una sola vez por símbolo y el motor quedaba mudo para siempre, de modo que
    un apagón permanente de señales era indistinguible de "mercado tranquilo". Con TTL el
    problema reaparece periódicamente sin volver a inundar la consola.

    [REMEDIACIÓN 2026-09-10 · H7/C4r] Se conserva la clase (la usa este módulo y los tests)
    pero la implementación delega en el Throttle ÚNICO de `utils/throttle.py`: había cinco
    implementaciones divergentes del mismo concepto repartidas por el sistema.
    """

    def __init__(self, ttl_seconds: float = 900.0):
        # [CORREGIDO · Pyrefly] `ttl_seconds: float` por anotación: `float()` sobraba.
        self._ttl = ttl_seconds
        self._throttle = Throttle(default_ttl=self._ttl)
        # Alias compatible con la telemetría/inspección previa.
        self._cache: dict[str, float] = self._throttle.seen

    def log_once(self, key, msg):
        warn_throttled(self._throttle, key, msg, ttl=self._ttl, log=logger)

_vam_throttler = ThrottledLogger()

_DEFAULT_EWMAC_CFG: dict[str, int] = {"EMA_FAST": 13, "EMA_SLOW": 64, "ATR_LENGTH": 14, "ADX_LENGTH": 14}


def _resolve_timeframe(timeframe_resample: str | None, strategy_name: str) -> str | None:
    """Resuelve el timeframe SSOT (sin fallback silencioso) y normaliza '15m' -> '15min'."""
    if timeframe_resample is None:
        try:
            from strategy_params import get_production_timeframe
            timeframe_resample = get_production_timeframe(strategy_name)
        except Exception as e:  # noqa: BLE001
            logger.error(
                f"[VAM12] Error resolviendo timeframe de producción para '{strategy_name}': {e}. "
                f"Abortando para evitar fallback silencioso a 4h."
            )
            return None
    return "15min" if timeframe_resample == "15m" else timeframe_resample


def _load_ewmac_cfg(strategy_name: str) -> dict[str, Any]:
    """Carga la config EWMAC SSOT; ante fallo usa los defaults institucionales."""
    try:
        from strategy_params import get_ewmac_config
        return dict(get_ewmac_config(strategy_name))
    except Exception:  # noqa: BLE001
        return dict(_DEFAULT_EWMAC_CFG)


def _adx_series(d: pd.DataFrame, adx_len: int) -> pd.Series:
    """ADX vectorizado con fallback a la columna ADX_14 o a 0.0 si no hay datos."""
    adx_df = ta.adx(d['high'], d['low'], d['close'], length=adx_len)  # type: ignore
    if adx_df is None or adx_df.empty:
        return pd.Series(0.0, index=d.index)
    col = f'ADX_{adx_len}' if f'ADX_{adx_len}' in adx_df.columns else 'ADX_14'
    if col not in adx_df.columns:
        return pd.Series(0.0, index=d.index)
    return adx_df[col].fillna(0)


def _compute_vam_indicators(d: pd.DataFrame, cfg: dict[str, Any]) -> pd.DataFrame:
    """Calcula EMAs, ATR y ADX (vectorizado) y descarta filas con warm-up incompleto."""
    close, high, low = d['close'], d['high'], d['low']
    d['ema_fast'] = ta.ema(close, length=cfg.get("EMA_FAST", 13))  # type: ignore
    d['ema_slow'] = ta.ema(close, length=cfg.get("EMA_SLOW", 64))  # type: ignore
    d['atr'] = ta.atr(high, low, close, length=cfg.get("ATR_LENGTH", 14))  # type: ignore
    d['ADX'] = _adx_series(d, int(cfg.get("ADX_LENGTH", 14)))
    d.dropna(inplace=True)
    return d


def _compute_vam_signals(d: pd.DataFrame, vam_threshold: float, sl_mult: float) -> pd.DataFrame:
    """Señal EWMAC normalizada por ATR + trailing stop de trinquete por bloque direccional."""
    atr_nz = d['atr'].where(d['atr'] != 0.0)
    d['signal'] = ((d['ema_fast'] - d['ema_slow']) / atr_nz).fillna(0.0)
    d['direction_state'] = (
        pd.Series('NEUTRAL', index=d.index)
        .mask(d['signal'] > vam_threshold, 'LONG')
        .mask(d['signal'] < -vam_threshold, 'SHORT')
    )
    d['base_sl_long'] = d['close'] - d['atr'] * sl_mult
    d['base_sl_short'] = d['close'] + d['atr'] * sl_mult
    d['trade_block'] = (d['direction_state'] != d['direction_state'].shift()).cumsum()  # type: ignore
    d['trailing_sl_long'] = d.groupby('trade_block')['base_sl_long'].cummax()
    d['trailing_sl_short'] = d.groupby('trade_block')['base_sl_short'].cummin()
    return d


def _resolve_direction(
    sig: float, adx: float, vam_threshold: float, adx_threshold: float, symbol: str
) -> str:
    """Dirección final aplicando el Escudo ADX (lateralidad => NEUTRAL)."""
    direction = "LONG" if sig > vam_threshold else "SHORT" if sig < -vam_threshold else "NEUTRAL"
    if direction != "NEUTRAL" and adx <= adx_threshold:
        logger.debug(
            f"[FILTRO ADX] Señal {direction} ignorada para {symbol}. "
            f"Mercado lateral (ADX: {adx:.2f} <= {adx_threshold})"
        )
        return "NEUTRAL"
    return direction


def _safe_atr(last: pd.Series, strategy_name: str) -> float:
    """ATR de la última vela cerrada; fallback porcentual SSOT si es NaN o <= 0."""
    atr_value = float(last['atr'])
    if math.isnan(atr_value) or atr_value <= 0:
        fallback = float(STRATEGY_CONFIG.get(strategy_name, {}).get("ATR_FALLBACK_PCT", 0.015))
        return float(last['close']) * fallback
    return atr_value


def _build_vam_result(
    last: pd.Series, direction: str, live_price: float, ctx: dict[str, Any], close_thr: float
) -> dict[str, Any]:
    """Contrato de interfaz unificado (consumido por signal_engine.py)."""
    sig = float(last['signal'])
    stop = {"LONG": last['trailing_sl_long'], "SHORT": last['trailing_sl_short']}.get(direction, 0.0)
    return {
        "symbol": ctx["symbol"],
        "direction": direction,
        "entry_price": live_price,
        "stop_loss": float(stop),
        "trailing_stop": float(stop),
        "strategy": f"VAM-1.2 ({ctx['ema_fast']}/{ctx['ema_slow']} {ctx['timeframe'].upper()})",
        "signal_type": "EWMAC_CROSS",
        "timeframe": ctx["timeframe"],
        "long_signal": direction == "LONG", "short_signal": direction == "SHORT",
        "close_signal": abs(sig) < close_thr,
        "sl_long": float(last['trailing_sl_long']), "sl_short": float(last['trailing_sl_short']),
        "atr_value": ctx["atr_value"], "momentum": abs(sig), "signed_signal": sig,
        "ema_slow": float(last['ema_slow']),
    }


def _prepare_vam_frame(df: pd.DataFrame, tf: str, cfg: dict[str, Any], name: str, symbol: str) -> tuple[pd.DataFrame, pd.DataFrame] | None:
    """Normaliza, resamplea causalmente y valida la profundidad mínima de velas macro."""
    df_proc = _normalize_df_index(df)
    d = _resample_causal(df_proc, tf)
    min_candles = max(int(cfg.get("EMA_SLOW", 64)) + 5, 45)
    if len(d) >= min_candles:
        return df_proc, d
    _vam_throttler.log_once(
        f"{name}_{symbol}_{tf}",
        f"[VAM12 ASFIXIA] {name} | {symbol} | TF: {tf} | Velas macro disponibles: {len(d)} | "
        f"Mínimo requerido: {min_candles}. → Descarte estrangulado para prevenir SPAM de I/O."
    )
    return None


def _last_closed_bar(
    df: pd.DataFrame, tf: str, cfg: dict[str, Any], name: str, symbol: str, thr: float, sl_mult: float
) -> tuple[pd.Series, float] | None:
    """Última vela macro CERRADA sin doble-shift y último close observado (precio live de respaldo)."""
    prepared = _prepare_vam_frame(df, tf, cfg, name, symbol)
    if prepared is None:
        return None
    df_proc, d = prepared
    d = _compute_vam_indicators(d, cfg)
    if d.empty:
        return None
    d = _compute_vam_signals(d, thr, sl_mult)
    last = _select_last_closed_row(df_proc, d, tf)
    if last is None or pd.isna(last.get('signal')):
        return None
    return last, float(d['close'].iloc[-1])


def analyze(
    df: pd.DataFrame,
    vam_threshold: float,
    symbol: str = "",
    strategy_name: str = "Vam_elite",
    timeframe_resample: str | None = None,
    adx_threshold: float = 22.0,
    stop_loss_atr_mult: float = 3.0,
    close_signal_threshold: float = 0.2,
    current_price: float | None = None,
) -> dict[str, Any]:
    """
    Evalúa la estrategia VAM-1.2 resampleando velas a la temporalidad indicada.
    Aplica cruces EWMAC dinámicos (SSOT) y Trailing Stop en formato Trinquete.
    Causal: se evalúa la última vela macro CERRADA (.shift(1)), nunca la vela en formación.
    """
    try:
        tf = _resolve_timeframe(timeframe_resample, strategy_name)
        if tf is None:
            return {}
        cfg = _load_ewmac_cfg(strategy_name)
        bar = _last_closed_bar(df, tf, cfg, strategy_name, symbol, vam_threshold, stop_loss_atr_mult)
        if bar is None:
            return {}
        last, latest_close = bar
        direction = _resolve_direction(float(last['signal']), float(last.get('ADX', 0.0)), vam_threshold, adx_threshold, symbol)
        live_p = current_price if current_price is not None and current_price > 0 else latest_close
        ctx = {"symbol": symbol, "timeframe": tf, "ema_fast": cfg.get("EMA_FAST", 13),
               "ema_slow": cfg.get("EMA_SLOW", 64), "atr_value": _safe_atr(last, strategy_name)}
        return _build_vam_result(last, direction, live_p, ctx, close_signal_threshold)
    except Exception as e:  # noqa: BLE001
        logger.error(f"Error fatal vectorizando VAM-1.2 en {timeframe_resample}: {e}", exc_info=True)
        return {}

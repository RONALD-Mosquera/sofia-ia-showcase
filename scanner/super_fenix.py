"""
scanner/super_fenix.py — Estrategia Cuantitativa de Reversión a la Media en Tendencia (Fenix_elite).
100% Vectorizada, 0-Hardcode (SSOT), Causal (.shift(1)) y con Filtro Anti-Falling Knife.
"""

import logging
import math
from typing import Any

import pandas as pd
import pandas_ta as ta

from scanner.vam12 import _resample_causal, _select_last_closed_row
from strategy_params import (
    STRATEGY_CONFIG,
    get_fenix_indicator_config,
    get_production_timeframe,
)

logger = logging.getLogger(__name__)


def _normalize_df_index(df: pd.DataFrame) -> pd.DataFrame:
    """Normaliza el índice del DataFrame a DatetimeIndex UTC de forma segura."""
    df_out = df.copy()
    if not isinstance(df_out.index, pd.DatetimeIndex):
        ts_col = "timestamp" if "timestamp" in df_out.columns else "timestamp_ms"
        if ts_col in df_out.columns:
            df_out[ts_col] = pd.to_datetime(df_out[ts_col], unit="ms", utc=True)
            df_out.set_index(ts_col, inplace=True)
        else:
            df_out.index = pd.to_datetime(df_out.index, unit="ms", utc=True)
    elif df_out.index.tz is None:
        df_out.index = df_out.index.tz_localize("UTC")
    elif str(df_out.index.tz) != "UTC":
        df_out.index = df_out.index.tz_convert("UTC")
    return df_out


def _extract_adx_series(d: pd.DataFrame, adx_len: int) -> pd.Series:
    """Calcula y extrae la serie ADX vectorizada sin valores nulos."""
    adx_df = ta.adx(d["high"], d["low"], d["close"], length=adx_len)  # type: ignore[arg-type]
    adx_col = f"ADX_{adx_len}"
    if adx_df is not None and not adx_df.empty:
        if adx_col in adx_df.columns:
            return adx_df[adx_col].fillna(0.0).astype(float)
        if "ADX_14" in adx_df.columns:
            return adx_df["ADX_14"].fillna(0.0).astype(float)
    return pd.Series(0.0, index=d.index, dtype=float)


def _compute_fenix_indicators(d: pd.DataFrame, ind_cfg: dict[str, Any], atr_fb: float) -> pd.DataFrame:
    """Calcula EMAs, RSI, ATR, ADX y bandas de soporte/resistencia de forma vectorizada."""
    close, high, low = d["close"].astype(float), d["high"].astype(float), d["low"].astype(float)
    fast_len, slow_len = int(ind_cfg.get("EMA_FAST", 50)), int(ind_cfg.get("EMA_SLOW", 144))
    rsi_len, atr_len, adx_len = int(ind_cfg.get("RSI_LENGTH", 14)), int(ind_cfg.get("ATR_LENGTH", 14)), int(ind_cfg.get("ADX_LENGTH", 14))
    sup_win, trl_win = int(ind_cfg.get("SR_WINDOW", 20)), int(ind_cfg.get("TRAILING_SR_WINDOW", 5))
    d["ema_fast"] = close.ewm(span=fast_len, adjust=False).mean()
    d["ema_slow"] = close.ewm(span=slow_len, adjust=False).mean()
    rsi_s = ta.rsi(close, length=rsi_len)  # type: ignore[arg-type]
    d["rsi"] = rsi_s.fillna(50.0) if rsi_s is not None else pd.Series(50.0, index=d.index)
    atr_s = ta.atr(high, low, close, length=atr_len)  # type: ignore[arg-type]
    d["atr"] = atr_s.fillna(close * atr_fb) if atr_s is not None else close * atr_fb
    d["adx"] = _extract_adx_series(d, adx_len)
    d["support"] = low.rolling(window=sup_win, min_periods=1).min()
    d["resistance"] = high.rolling(window=sup_win, min_periods=1).max()
    d["trailing_support"] = low.rolling(window=trl_win, min_periods=1).min()
    d["trailing_resistance"] = high.rolling(window=trl_win, min_periods=1).max()
    return d


def _compute_fenix_sl_and_signal(
    d: pd.DataFrame,
    sl_mult: float,
    atr_fb: float,
) -> pd.DataFrame:
    """Calcula señal firmada y niveles base de Stop Loss en pandas puro tipado."""
    close = d["close"]
    safe_atr = d["atr"].where(d["atr"] > 1e-8, close * atr_fb)
    bull_sig = (d["ema_fast"] - close) / safe_atr
    bear_sig = (close - d["ema_fast"]) / safe_atr
    d["signal"] = bull_sig.where(d["cycle"] == "bull", bear_sig)
    atr_offset = safe_atr * sl_mult
    d["base_sl_long"] = pd.concat([d["trailing_support"], close - atr_offset], axis=1).min(axis=1, skipna=False)
    d["base_sl_short"] = pd.concat([d["trailing_resistance"], close + atr_offset], axis=1).max(axis=1, skipna=False)
    return d


def _compute_fenix_signals(
    d: pd.DataFrame,
    ind_cfg: dict[str, Any],
    rsi_thresh: float,
    prox_pct: float,
    adx_cap: float,
    sl_mult: float,
    atr_fb: float,
) -> pd.DataFrame:
    """Evalúa condiciones vectorizadas de entrada y salida con filtro Anti-Falling Knife."""
    close, open_p, rsi = d["close"], d["open"], d["rsi"]
    cheap_lvl, exp_lvl = float(ind_cfg.get("RSI_CHEAP_LEVEL", 30.0)), float(ind_cfg.get("RSI_EXPENSIVE_LEVEL", 70.0))
    d["cycle"] = pd.Series("bear", index=d.index).mask(close > d["ema_slow"], "bull")
    d["rsi_state"] = pd.Series("neutral", index=d.index).mask(rsi < cheap_lvl, "cheap").mask(rsi > exp_lvl, "expensive")
    bull_dip = (d["cycle"] == "bull") & (rsi < rsi_thresh) & (close <= d["support"] * (1.0 + prox_pct))
    bear_rip = (d["cycle"] == "bear") & (rsi > (100.0 - rsi_thresh)) & (close >= d["resistance"] * (1.0 - prox_pct))
    d["long_signal"] = bull_dip & (close > open_p) & (d["adx"] < adx_cap)
    d["short_signal"] = bear_rip & (close < open_p) & (d["adx"] < adx_cap)
    bull_exit = (d["cycle"] == "bull") & ((close >= d["ema_fast"]) | (rsi > exp_lvl))
    bear_exit = (d["cycle"] == "bear") & ((close <= d["ema_fast"]) | (rsi < cheap_lvl))
    d["close_signal"] = bull_exit | bear_exit
    return _compute_fenix_sl_and_signal(d, sl_mult, atr_fb)


def _resolve_fenix_params(
    strategy_name: str,
    ema_fast: int | None,
    ema_slow: int | None,
    fenix_rsi_threshold: float | None,
    support_proximity_pct: float | None,
    adx_exhaustion_cap: float | None,
    stop_loss_atr_mult: float | None,
) -> tuple[dict[str, Any], float, float, float, float, float]:
    """Resuelve parámetros desde el SSOT aplicando overrides opcionales."""
    ind_cfg = get_fenix_indicator_config(strategy_name)
    strat_cfg = STRATEGY_CONFIG.get(strategy_name, {})
    if ema_fast is not None:
        ind_cfg["EMA_FAST"] = ema_fast
    if ema_slow is not None:
        ind_cfg["EMA_SLOW"] = ema_slow
    rsi_t = float(fenix_rsi_threshold if fenix_rsi_threshold is not None else strat_cfg.get("FENIX_RSI_THRESHOLD", 35.0))
    prox = float(support_proximity_pct if support_proximity_pct is not None else strat_cfg.get("SUPPORT_PROXIMITY_PCT", 0.02))
    adx_c = float(adx_exhaustion_cap if adx_exhaustion_cap is not None else strat_cfg.get("ADX_EXHAUSTION_CAP", 38.0))
    sl_m = float(stop_loss_atr_mult if stop_loss_atr_mult is not None else strat_cfg.get("STOP_LOSS_ATR_MULT", 2.5))
    atr_fb = float(strat_cfg.get("ATR_FALLBACK_PCT", 0.015))
    return ind_cfg, rsi_t, prox, adx_c, sl_m, atr_fb


def _compute_macro_4h_filter(df_proc: pd.DataFrame, ind_cfg: dict[str, Any]) -> pd.Series:
    """Calcula vectorialmente el filtro de tendencia macro en 4h con causalidad estricta."""
    d_4h = _resample_causal(df_proc, "4h")
    if len(d_4h) < 20:
        return pd.Series(True, index=df_proc.index, dtype=bool)
    slow_len = int(ind_cfg.get("EMA_SLOW", 144))
    close_4h = d_4h["close"].astype(float)
    ema_slow_4h = close_4h.ewm(span=slow_len, adjust=False).mean()
    macro_bull_4h = (close_4h > ema_slow_4h).shift(1).rename("macro_bull")
    aligned = macro_bull_4h.reindex(df_proc.index.union(macro_bull_4h.index)).ffill().reindex(df_proc.index)
    return aligned.fillna(True).astype(bool)


def _evaluate_macro_4h_scalar(df_proc: pd.DataFrame, ind_cfg: dict[str, Any]) -> bool:
    """Evalúa escalarmente la tendencia macro en 4h sobre la última vela cerrada sin doble-shift."""
    d_4h = _resample_causal(df_proc, "4h")
    if len(d_4h) < 20:
        return True
    slow_len = int(ind_cfg.get("EMA_SLOW", 144))
    close_4h = d_4h["close"].astype(float)
    d_4h = d_4h.assign(macro_bull=(close_4h > close_4h.ewm(span=slow_len, adjust=False).mean()))
    last_row = _select_last_closed_row(df_proc, d_4h, "4h")
    return bool(last_row["macro_bull"]) if (last_row is not None and not pd.isna(last_row["macro_bull"])) else True


_VEC_COLS: list[str] = [
    "long_signal", "short_signal", "close_signal", "signal", "atr", "adx",
    "ema_fast", "ema_slow", "rsi", "support", "resistance",
    "trailing_support", "trailing_resistance", "cycle", "rsi_state",
    "base_sl_long", "base_sl_short",
]


def _project_macro_signals(
    df_proc: pd.DataFrame,
    d_macro: pd.DataFrame,
    shift_signals: bool,
    macro_filter: pd.Series | None = None,
) -> pd.DataFrame:
    """Proyecta señales de macro timeframe a la serie base alineando causalmente."""
    d_out = d_macro[_VEC_COLS].shift(1) if shift_signals else d_macro[_VEC_COLS]
    if shift_signals:
        d_aligned = d_out.reindex(df_proc.index.union(d_out.index)).ffill().reindex(df_proc.index)
        df_merged = df_proc.join(d_aligned, how="left")
    else:
        df_merged = df_proc.join(d_out, how="left").ffill()
    for b_col in ("long_signal", "short_signal", "close_signal"):
        df_merged[b_col] = df_merged[b_col].fillna(False).astype(bool)
    if macro_filter is not None:
        df_merged["long_signal"] = df_merged["long_signal"] & macro_filter
    df_merged["atr_shifted"] = df_merged["atr"]
    return df_merged


def get_vectorized_signals(
    df: pd.DataFrame,
    strategy_name: str = "Fenix_elite",
    symbol: str = "UNKNOWN",
    timeframe_resample: str | None = None,
    ema_fast: int | None = None,
    ema_slow: int | None = None,
    fenix_rsi_threshold: float | None = None,
    support_proximity_pct: float | None = None,
    adx_exhaustion_cap: float | None = None,
    stop_loss_atr_mult: float | None = None,
    shift_signals: bool = True,
    use_macro_filter: bool = False,
) -> pd.DataFrame:
    """Calcula indicadores y señales vectorizadas de Fenix_elite con causalidad estricta (.shift(1))."""
    if df.empty:
        return pd.DataFrame(index=df.index)
    tf_res = timeframe_resample or get_production_timeframe(strategy_name)
    ind_cfg, rsi_t, prox, adx_c, sl_m, atr_fb = _resolve_fenix_params(
        strategy_name, ema_fast, ema_slow, fenix_rsi_threshold, support_proximity_pct, adx_exhaustion_cap, stop_loss_atr_mult
    )
    df_proc = _normalize_df_index(df)
    d_macro = _resample_causal(df_proc, tf_res)
    if len(d_macro) < int(ind_cfg.get("SR_WINDOW", 20)):
        return pd.DataFrame(index=df_proc.index)
    d_macro = _compute_fenix_indicators(d_macro, ind_cfg, atr_fb)
    d_macro = _compute_fenix_signals(d_macro, ind_cfg, rsi_t, prox, adx_c, sl_m, atr_fb)
    macro_filter = _compute_macro_4h_filter(df_proc, ind_cfg) if use_macro_filter else None
    return _project_macro_signals(df_proc, d_macro, shift_signals, macro_filter)


def _extract_fenix_signed_signal(last: pd.Series, close_val: float, atr_val: float) -> float:
    """Extrae la señal con signo consistente con _compute_fenix_signals y backtest_unified."""
    if "signal" in last and not pd.isna(last["signal"]):
        return float(last["signal"])
    if atr_val <= 1e-8:
        return 0.0
    ema_f = float(last["ema_fast"])
    return (ema_f - close_val) / atr_val if str(last["cycle"]) == "bull" else (close_val - ema_f) / atr_val


def _build_analyze_dict(
    last: pd.Series,
    live_price: float,
    sl_mult: float,
    atr_fb: float,
) -> dict[str, Any]:
    """Construye el contrato de salida unificado de Super Fénix."""
    close_val = float(last["close"])
    atr_val = float(last["atr"]) if not pd.isna(last["atr"]) and float(last["atr"]) > 0 else close_val * atr_fb
    is_short = bool(last["short_signal"]) or str(last["cycle"]) == "bear"
    sl_raw = float(last["base_sl_short"]) if is_short else float(last["base_sl_long"])
    fb_sl = close_val * (1.0 + sl_mult * atr_fb) if is_short else max(close_val * 0.01, close_val * (1.0 - sl_mult * atr_fb))
    stop_loss = max(sl_raw, close_val * 0.01) if (math.isfinite(sl_raw) and sl_raw > 0.0) else fb_sl
    mom = abs(close_val - float(last["ema_fast"])) / atr_val if atr_val > 1e-8 else 0.0
    signed_sig = _extract_fenix_signed_signal(last, close_val, atr_val)
    return {
        "atr": atr_val, "adx": float(last["adx"]), "ema_fast": float(last["ema_fast"]), "ema_slow": float(last["ema_slow"]),
        "ema_50": float(last["ema_fast"]), "ema_200": float(last["ema_slow"]), "rsi": float(last["rsi"]),
        "support": float(last["support"]), "resistance": float(last["resistance"]),
        "trailing_support": float(last["trailing_support"]), "trailing_resistance": float(last["trailing_resistance"]),
        "cycle": str(last["cycle"]), "rsi_state": str(last["rsi_state"]), "current_price": live_price,
        "stop_loss": stop_loss, "momentum": mom, "signed_signal": signed_sig,
        "long_signal": bool(last["long_signal"]), "short_signal": bool(last["short_signal"]), "close_signal": bool(last["close_signal"]),
    }


def _prepare_resampled_fenix_df(df: pd.DataFrame, tf_res: str, min_candles: int) -> tuple[pd.DataFrame, pd.DataFrame] | None:
    """Normaliza y resamplea el DataFrame verificando el umbral mínimo de velas."""
    if df is None or len(df) < 30:
        return None
    df_proc = _normalize_df_index(df)
    d = _resample_causal(df_proc, tf_res)
    return (df_proc, d) if len(d) >= min_candles else None


def _closed_fenix_row(
    df_proc: pd.DataFrame, d: pd.DataFrame, tf_res: str, params: tuple[Any, ...]
) -> tuple[pd.DataFrame, pd.Series | None]:
    """Calcula indicadores/señales Fénix y devuelve la última fila macro cerrada (o None)."""
    ind_cfg, rsi_t, prox, adx_c, sl_m, atr_fb = params
    d_sig = _compute_fenix_signals(_compute_fenix_indicators(d, ind_cfg, atr_fb), ind_cfg, rsi_t, prox, adx_c, sl_m, atr_fb)
    last = _select_last_closed_row(df_proc, d_sig, tf_res)
    if last is not None and pd.isna(last["ema_slow"]):
        last = None
    return d_sig, last


def analyze(
    df: pd.DataFrame,
    symbol: str,
    current_price: float | None = None,
    fenix_rsi_threshold: float | None = None,
    strategy_name: str = "Fenix_elite",
    timeframe_resample: str | None = None,
    support_proximity_pct: float | None = None,
    adx_exhaustion_cap: float | None = None,
    stop_loss_atr_mult: float | None = None,
    ema_fast: int | None = None,
    ema_slow: int | None = None,
    use_macro_filter: bool = False,
) -> dict[str, Any]:
    """Evalúa Super Fénix sobre la última vela cerrada sin doble-shift ni números mágicos."""
    try:
        tf_res = timeframe_resample or get_production_timeframe(strategy_name)
        params = _resolve_fenix_params(
            strategy_name, ema_fast, ema_slow, fenix_rsi_threshold, support_proximity_pct, adx_exhaustion_cap, stop_loss_atr_mult
        )
        prep = _prepare_resampled_fenix_df(df, tf_res, int(params[0].get("SR_WINDOW", 20)) + 2)
        if prep is None:
            return {}
        df_proc, d = prep
        d, last = _closed_fenix_row(df_proc, d, tf_res, params)
        if last is None:
            return {}
        live_p = current_price if current_price is not None and current_price > 0 else float(d["close"].iloc[-1])
        res = _build_analyze_dict(last, live_p, params[4], params[5])
        if use_macro_filter and not _evaluate_macro_4h_scalar(df_proc, params[0]):
            res["long_signal"] = False
        return res
    except Exception as e:  # noqa: BLE001
        logger.error("Error en analyze (Super Fénix) para %s: %s", symbol, e, exc_info=True)
        return {}

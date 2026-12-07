"""
alerts/risk_filter_v2.py — Filtros Cuantitativos V2 y Guardia EWMAC < 4h.

Módulo puro sin I/O para evaluar compuertas de entrada (SHORT / LONG Vam_elite /
LONG Fenix_elite anti-cuchillo) y bloqueo temprano de cierres EWMAC_REVERSAL.
"""

from __future__ import annotations

import math
from datetime import UTC, datetime
from typing import Any

import numpy as np
import pandas as pd

from sectors import ELITE_SET, clean_symbol
from strategy_params import get_dynamic_regime_m2_config


def _to_finite_float(val: Any) -> float | None:
    """Convierte a float finito o devuelve None ante bool, None, NaN, Inf o no-numéricos."""
    if val is None or isinstance(val, bool):
        return None
    try:
        parsed = float(val)
    except (TypeError, ValueError):
        return None
    return parsed if math.isfinite(parsed) else None


def _extract_finite_features(features: dict[str, Any] | None) -> tuple[dict[str, float] | None, str]:
    """Valida presencia y finitud de las 6 features requeridas (fail-closed)."""
    if not features or not isinstance(features, dict):
        return None, "COLD_START_EMPTY_FEATURES"
    keys = (
        "f5_rsi_value",
        "ema_4h_dist",
        "f6_support_prox",
        "f4_macro_stretch",
        "f1_trend_strength",
        "f2_momentum_score",
    )
    parsed: dict[str, float] = {}
    for key in keys:
        num = _to_finite_float(features.get(key))
        if num is None:
            return None, "INVALID_NONFINITE_FEATURES"
        parsed[key] = num
    return parsed, "OK"


def _evaluate_short_filters_v2(vals: dict[str, float], cfg: dict[str, Any]) -> tuple[bool, str]:
    """Evalúa compuertas V2 anti-sobreextensión para señales SHORT."""
    if vals["f5_rsi_value"] < float(cfg["SHORT_MIN_RSI"]):
        return False, f"SHORT_OVERSOLD_RSI({vals['f5_rsi_value']:.2f}<{cfg['SHORT_MIN_RSI']})"
    if vals["ema_4h_dist"] < float(cfg["SHORT_MIN_EMA_DIST"]):
        return False, f"SHORT_OVEREXTENDED_EMA({vals['ema_4h_dist']:.2f}<{cfg['SHORT_MIN_EMA_DIST']})"
    if vals["f6_support_prox"] < float(cfg["SHORT_MIN_SUPPORT_PROX"]):
        return False, f"SHORT_AT_SUPPORT({vals['f6_support_prox']:.4f}<{cfg['SHORT_MIN_SUPPORT_PROX']})"
    if vals["f4_macro_stretch"] < float(cfg["SHORT_MIN_MACRO_STRETCH"]):
        return False, f"SHORT_MACRO_STRETCH({vals['f4_macro_stretch']:.2f}<{cfg['SHORT_MIN_MACRO_STRETCH']})"
    return True, "OK"


def _evaluate_fenix_long_filters_v2(vals: dict[str, float], cfg: dict[str, Any]) -> tuple[bool, str]:
    """Guardia anti-'cuchillo cayendo' para entradas LONG de mean-reversion en Fenix_elite."""
    min_ema = float(cfg.get("FENIX_LONG_MIN_EMA_DIST", -1.5))
    min_macro = float(cfg.get("FENIX_LONG_MIN_MACRO_STRETCH", -4.0))
    max_macro = float(cfg["LONG_MAX_MACRO_STRETCH"])
    if vals["ema_4h_dist"] < min_ema:
        return False, f"FENIX_LONG_BELOW_EMA({vals['ema_4h_dist']:.2f}<{min_ema})"
    if not (min_macro <= vals["f4_macro_stretch"] <= max_macro):
        return False, f"FENIX_LONG_EXTREME_STRETCH({vals['f4_macro_stretch']:.2f})"
    return True, "OK"


def _evaluate_vam_long_filters_v2(vals: dict[str, float], cfg: dict[str, Any]) -> tuple[bool, str]:
    """Evalúa compuertas V2 de tendencia saludable para entradas LONG en Vam_elite."""
    if vals["f2_momentum_score"] <= 0.0:
        return False, f"LONG_NEG_MOMENTUM({vals['f2_momentum_score']:.4f}<=0)"
    if not (float(cfg["LONG_MIN_RSI"]) <= vals["f5_rsi_value"] <= float(cfg["LONG_MAX_RSI"])):
        return False, f"LONG_RSI_OUT_OF_BAND({vals['f5_rsi_value']:.2f})"
    if not (float(cfg["LONG_MIN_EMA_DIST"]) <= vals["ema_4h_dist"] <= float(cfg["LONG_MAX_EMA_DIST"])):
        return False, f"LONG_EMA_DIST_INVALID({vals['ema_4h_dist']:.2f}%)"
    if vals["f1_trend_strength"] < float(cfg["LONG_MIN_ADX"]):
        return False, f"LONG_WEAK_TREND({vals['f1_trend_strength']:.2f}<{cfg['LONG_MIN_ADX']})"
    if vals["f4_macro_stretch"] > float(cfg["LONG_MAX_MACRO_STRETCH"]):
        return False, f"LONG_BUYING_TOP({vals['f4_macro_stretch']:.2f}>{cfg['LONG_MAX_MACRO_STRETCH']})"
    return True, "OK"


def resolve_effective_filter_v2_cfg(
    cfg: dict[str, Any],
    market_regime: str | None = None,
) -> dict[str, Any]:
    """Resuelve los techos efectivos de entrada V2 según régimen estructural M2."""
    eff = dict(cfg)
    if bool(eff.get("ENABLE_DYNAMIC_REGIME_M2", False)) and (market_regime or "").strip().upper() == "BULL":
        eff["LONG_MAX_EMA_DIST"] = float(eff.get("BULL_LONG_MAX_EMA_DIST", 9.5))
        eff["LONG_MAX_RSI"] = float(eff.get("BULL_LONG_MAX_RSI", 74.0))
        eff["LONG_MAX_MACRO_STRETCH"] = float(eff.get("BULL_LONG_MAX_MACRO_STRETCH", 5.5))
    return eff


def evaluate_entry_filters_v2(
    symbol: str,
    direction: str,
    trigger_source: str,
    features: dict[str, Any] | None,
    cfg: dict[str, Any],
    *,
    market_regime: str | None = None,
) -> tuple[bool, str]:
    """Evalúa filtros cuantitativos V2 por estrategia y dirección con guarda anti-NaN."""
    _ = symbol
    vals, status = _extract_finite_features(features)
    if vals is None:
        return False, status
    eff_cfg = resolve_effective_filter_v2_cfg(cfg, market_regime)
    dir_u = (direction or "").upper()
    if dir_u == "SHORT":
        return _evaluate_short_filters_v2(vals, eff_cfg)
    if dir_u == "LONG":
        if trigger_source == "Fenix_elite" and not eff_cfg.get("FILTER_V2_APPLY_LONG_TO_FENIX", False):
            return _evaluate_fenix_long_filters_v2(vals, eff_cfg)
        return _evaluate_vam_long_filters_v2(vals, eff_cfg)
    return True, "OK"


def _resolve_expected_closed_6h(now_utc: datetime | pd.Timestamp | None) -> pd.Timestamp:
    """Retorna el timestamp UTC de apertura de la última vela 6H 100% cerrada."""
    if now_utc is None:
        ref_ts = pd.Timestamp.now(tz="UTC")
    else:
        ref_ts = pd.Timestamp(now_utc)
        ref_ts = ref_ts.tz_localize("UTC") if ref_ts.tzinfo is None else ref_ts.tz_convert("UTC")
    return ref_ts.floor("6h") - pd.Timedelta(hours=6)


def _normalize_close_series_utc(df: Any) -> pd.Series | None:
    """Extrae la serie de cierre con DatetimeIndex UTC ordenado y deduplicado."""
    if not isinstance(df, pd.DataFrame) or df.empty or "close" not in df.columns:
        return None
    if isinstance(df.index, pd.DatetimeIndex):
        idx = df.index.tz_localize("UTC") if df.index.tz is None else df.index.tz_convert("UTC")
    elif "timestamp" in df.columns:
        idx = pd.DatetimeIndex(pd.to_datetime(df["timestamp"], unit="ms", utc=True))
    elif "timestamp_ms" in df.columns:
        idx = pd.DatetimeIndex(pd.to_datetime(df["timestamp_ms"], unit="ms", utc=True))
    else:
        return None
    close_vals = pd.to_numeric(df["close"], errors="coerce").to_numpy(dtype=np.float64)
    series = pd.Series(close_vals, index=idx).dropna().sort_index()
    return series[~series.index.duplicated(keep="last")]


def _extract_6h_ema_snapshot(
    df: Any,
    expected_closed_6h: pd.Timestamp,
) -> tuple[float, float, float] | None:
    """Resamplea causalmente a 6H y valida frescura, >=65 velas y finitud de close/EMA13/EMA64."""
    close_s = _normalize_close_series_utc(df)
    if close_s is None or close_s.empty:
        return None
    s_6h = close_s.resample("6h", label="left", closed="left").last().dropna()
    s_6h = s_6h[s_6h.index <= expected_closed_6h]
    if s_6h.empty or s_6h.index[-1] != expected_closed_6h or len(s_6h) < 65:
        return None
    ema13 = s_6h.ewm(span=13, adjust=False, min_periods=13).mean()
    ema64 = s_6h.ewm(span=64, adjust=False, min_periods=64).mean()
    c_val, e13_val, e64_val = float(s_6h.iloc[-1]), float(ema13.iloc[-1]), float(ema64.iloc[-1])
    if not (math.isfinite(c_val) and math.isfinite(e13_val) and math.isfinite(e64_val)):
        return None
    return c_val, e13_val, e64_val


def _index_ohlcv_by_canonical(ohlcv_by_symbol: dict[str, Any] | None) -> dict[str, Any]:
    """Indexa DataFrames por símbolo canónico priorizando claves exactamente canónicas."""
    out: dict[str, Any] = {}
    for raw_sym, df in (ohlcv_by_symbol or {}).items():
        canon = clean_symbol(raw_sym)
        if canon and (canon not in out or raw_sym == canon):
            out[canon] = df
    return out


def _evaluate_elite_breadth_6h(
    normalized: dict[str, Any],
    expected_closed_6h: pd.Timestamp,
) -> tuple[float, float, int]:
    """Calcula breadth (close > EMA64) y missing_ratio sobre ELITE_SET en el cierre 6H."""
    total = max(len(ELITE_SET), 1)
    bull_count, valid_count, missing_count = 0, 0, 0
    for sym in ELITE_SET:
        snap = _extract_6h_ema_snapshot(normalized.get(sym), expected_closed_6h)
        if snap is None:
            missing_count += 1
            continue
        valid_count += 1
        if snap[0] > snap[2]:
            bull_count += 1
    breadth = (bull_count / valid_count) if valid_count > 0 else 0.0
    return breadth, (missing_count / total), valid_count


def _build_regime_result(
    state: str,
    btc_ok: bool,
    breadth: float,
    missing_ratio: float,
    expected_closed_6h: pd.Timestamp,
    panic_score: int,
) -> dict[str, Any]:
    """Construye el payload estructural M2 garantizando breadth finito."""
    safe_breadth = breadth if math.isfinite(breadth) else 0.0
    return {
        "state": state,
        "btc_ok": btc_ok,
        "breadth": safe_breadth,
        "missing_ratio": missing_ratio,
        "closed_bar_ts": expected_closed_6h,
        "panic_score": panic_score,
    }


def evaluate_structural_regime_6h(
    ohlcv_by_symbol: dict[str, Any] | None,
    *,
    panic_score: int = 0,
    now_utc: datetime | pd.Timestamp | None = None,
    cfg: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Clasifica el régimen estructural 6H causal ('BULL' vs 'BEAR_OR_CHOP') fail-closed."""
    eff_cfg = cfg if cfg is not None else get_dynamic_regime_m2_config()
    expected_6h = _resolve_expected_closed_6h(now_utc)
    normalized = _index_ohlcv_by_canonical(ohlcv_by_symbol)
    btc_snap = _extract_6h_ema_snapshot(normalized.get("BTC"), expected_6h)
    if btc_snap is None:
        return _build_regime_result("BEAR_OR_CHOP", False, 0.0, 1.0, expected_6h, panic_score)
    btc_ok = btc_snap[0] > btc_snap[2] and btc_snap[1] > btc_snap[2]
    breadth, missing_ratio, valid_count = _evaluate_elite_breadth_6h(normalized, expected_6h)
    if valid_count == 0 or missing_ratio > 0.30:
        return _build_regime_result("BEAR_OR_CHOP", btc_ok, 0.0, missing_ratio, expected_6h, panic_score)
    enabled = bool(eff_cfg.get("ENABLE_DYNAMIC_REGIME_M2", True))
    panic_thr = int(eff_cfg.get("REGIME_PANIC_VETO_THRESHOLD", 6))
    min_breadth = float(eff_cfg.get("REGIME_BULL_MIN_BREADTH", 0.50))
    is_bull = enabled and panic_score < panic_thr and btc_ok and breadth >= min_breadth
    return _build_regime_result(
        "BULL" if is_bull else "BEAR_OR_CHOP", btc_ok, breadth, missing_ratio, expected_6h, panic_score
    )


def _normalize_utc_datetime(raw_dt: Any) -> datetime | None:
    """Convierte datetime o string ISO (naive o con tz) a datetime consciente en UTC."""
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
    return dt_obj.replace(tzinfo=UTC) if dt_obj.tzinfo is None else dt_obj.astimezone(UTC)


def _compute_live_pnl_pct(pos_info: dict[str, Any], mark_price: float | None) -> float | None:
    """Calcula el PnL porcentual vivo desde mark_price o fallback seguro sin lanzar excepciones."""
    entry = _to_finite_float(pos_info.get("entry_price"))
    mark = _to_finite_float(mark_price)
    dir_u = str(pos_info.get("direction") or "LONG").upper()
    mult = 1.0 if dir_u == "LONG" else -1.0
    if entry is not None and entry > 0.0 and mark is not None and mark > 0.0:
        return ((mark - entry) / entry) * 100.0 * mult
    pnl_usd = _to_finite_float(pos_info.get("pnl"))
    size = _to_finite_float(pos_info.get("position_size"))
    if entry is not None and entry > 0.0 and size is not None and size > 0.0 and pnl_usd is not None:
        return (pnl_usd / (entry * size)) * 100.0
    return None


def should_block_early_ewmac_reversal(
    pos_info: dict[str, Any],
    mark_price: float | None,
    *,
    now_utc: datetime | None = None,
    min_hold_hours: float = 4.0,
    bypass_loss_pct: float = -1.2,
) -> bool:
    """Bloquea cierres tempranos EWMAC_REVERSAL (< min_hold_hours) salvo pérdida severa o BE activo."""
    if not isinstance(pos_info, dict) or not pos_info:
        return False
    if int(pos_info.get("is_breakeven") or 0) == 1:
        return False
    opened_dt = _normalize_utc_datetime(pos_info.get("opened_at"))
    if opened_dt is None:
        return False
    ref_now = _normalize_utc_datetime(now_utc) if now_utc is not None else datetime.now(UTC)
    if ref_now is None or ((ref_now - opened_dt).total_seconds() / 3600.0) >= min_hold_hours:
        return False
    live_pnl_pct = _compute_live_pnl_pct(pos_info, mark_price)
    if live_pnl_pct is None or live_pnl_pct <= bypass_loss_pct:
        return False
    return True

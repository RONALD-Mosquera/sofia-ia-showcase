"""
alerts/lorentzian_engine.py — Motor de Clasificación y Filtro Espacial KNN
Basado en Distancia de Lorentzian para veto de señales con histórico de pérdidas.
"""
import json
import logging
import math
from typing import Any

import numpy as np
import pandas as pd
import pandas_ta as ta

logger = logging.getLogger(__name__)


def compute_f3_volatility_norm_15m(df: pd.DataFrame) -> pd.Series:
    """Calcula f3_volatility_norm causal en 15m ((ATR14 / close) * 100) sin enmascarar NaNs."""
    if df is None or df.empty:
        return pd.Series(dtype=float)
    closes = pd.to_numeric(df["close"], errors="coerce").astype(float)
    safe_close = closes.where(closes > 0.0)
    atr = ta.atr(df["high"], df["low"], df["close"], length=14)  # type: ignore
    if atr is None or atr.empty:
        return pd.Series(np.nan, index=df.index, dtype=float)
    res = (pd.to_numeric(atr, errors="coerce").astype(float) / safe_close) * 100.0
    return res.replace([np.inf, -np.inf], np.nan)


def _parse_finite_feature_vector(feats: Any, feature_names: list[str]) -> list[float] | None:
    """Valida presencia y finitud (math.isfinite) de cada feature para el KNN lorentziano."""
    if not isinstance(feats, dict) or not feats:
        return None
    row: list[float] = []
    for fname in feature_names:
        if fname not in feats:
            return None
        raw = feats[fname]
        if raw is None or isinstance(raw, bool):
            return None
        try:
            val = float(raw)
        except (TypeError, ValueError):
            return None
        if not math.isfinite(val):
            return None
        row.append(val)
    return row


def _resolve_history_label(entry: dict[str, Any]) -> int:
    """Normaliza la etiqueta histórica a +1 (win) o -1 (loss) tolerando NaN/None."""
    pnl_raw = entry.get("pnl")
    if pnl_raw is not None and not isinstance(pnl_raw, bool):
        try:
            pnl_val = float(pnl_raw)
            return 1 if (math.isfinite(pnl_val) and pnl_val > 0.0) else -1
        except (ValueError, TypeError):
            return -1
    label_raw = entry.get("label")
    return 1 if label_raw == 1 else -1


def _lorentzian_knn_loss_count(
    X_hist: np.ndarray, y_hist: np.ndarray, v_current: np.ndarray, n_neighbors: int
) -> int:
    """Normaliza por Z-Score dinámico y cuenta vecinos perdedores usando Distancia Lorentziana."""
    means = X_hist.mean(axis=0)  # type: ignore
    stds = X_hist.std(axis=0)  # type: ignore
    stds[stds == 0] = 1e-9
    X_hist_norm = (X_hist - means) / stds
    v_curr_norm = (v_current - means) / stds
    abs_diff = np.abs(X_hist_norm - v_curr_norm)
    distances = np.sum(np.log1p(abs_diff), axis=1)
    k_indices = np.argsort(distances)[:n_neighbors]  # type: ignore
    return int(np.sum(y_hist[k_indices] == -1))  # type: ignore


def _extract_history_row(entry: Any, feature_names: list[str]) -> tuple[list[float], int] | None:
    """Extrae una fila histórica saneada con features finitas y etiqueta binaria."""
    if not isinstance(entry, dict):
        return None
    feats = entry.get("ml_features") or entry.get("features", {})
    if isinstance(feats, str):
        try:
            feats = json.loads(feats)
        except Exception:
            return None
    row_vals = _parse_finite_feature_vector(feats, feature_names)
    if row_vals is None:
        return None
    return row_vals, _resolve_history_label(entry)

class LorentzianEngine:
    def __init__(self, n_neighbors: int = 5, veto_threshold: int = 4):
        """
        Motor de clasificación KNN con Distancia de Lorentzian.
        :param n_neighbors: Número de vecinos a evaluar (K).
        :param veto_threshold: Mínimo de vecinos perdedores para aplicar veto.
                               Default=4 (4/5 → consensó relajado post-Forense 2026-08-26).
                               Valor anterior=5 (5/5 → consensó absoluto, sobre-restrictivo).
        """
        self.n_neighbors = n_neighbors
        # [P3] VETO THRESHOLD: configurable desde SSOT (strategy_params.IA_CONFIG_SECTOR)
        # Default=4 → veta cuando 4 de 5 vecinos perdieron (permite entradas en lateralidad).
        self.veto_threshold = veto_threshold
        self.features = [
            "f1_trend_strength",
            "f2_momentum_score",
            "f3_volatility_norm",
            "f4_macro_stretch",
            "f5_rsi_value",
            "f6_support_prox"
        ]
        
    def _populate_trend_momentum(self, temp_df: pd.DataFrame, safe_close: pd.Series) -> None:
        """Calcula ADX, momentum nominal, momentum porcentual y volatilidad ATR vectorizados."""
        adx_df = ta.adx(temp_df["high"], temp_df["low"], temp_df["close"], length=14)  # type: ignore
        temp_df["f1_trend_strength"] = (
            adx_df["ADX_14"] if (adx_df is not None and not adx_df.empty and "ADX_14" in adx_df) else np.nan
        )
        temp_df["f2_momentum_score"] = ta.mom(temp_df["close"], length=10)  # type: ignore
        prev_close = safe_close.shift(10)
        mom_pct = ((safe_close - prev_close) / prev_close) * 100.0
        temp_df["f2_momentum_pct"] = mom_pct.replace([np.inf, -np.inf], np.nan)
        temp_df["f3_volatility_norm"] = compute_f3_volatility_norm_15m(temp_df)

    def _populate_macro_support(self, temp_df: pd.DataFrame, safe_close: pd.Series) -> None:
        """Calcula stretch contra EMA200, RSI y proximidad a soporte vectorizados."""
        ema200 = ta.ema(temp_df["close"], length=200) if len(temp_df) >= 200 else None  # type: ignore
        safe_ema = ema200.where(ema200 > 0) if (ema200 is not None and not ema200.empty) else None
        temp_df["f4_macro_stretch"] = ((safe_close - safe_ema) / safe_ema * 100.0) if safe_ema is not None else np.nan
        rsi_val = ta.rsi(temp_df["close"], length=14)  # type: ignore
        temp_df["f5_rsi_value"] = rsi_val if (rsi_val is not None and not rsi_val.empty) else np.nan
        rolling_min = temp_df["low"].rolling(window=min(50, len(temp_df))).min()
        temp_df["f6_support_prox"] = (safe_close - rolling_min) / safe_close * 100.0

    def _calculate_features(self, df: pd.DataFrame) -> pd.DataFrame:
        """Extrae las 6 dimensiones espaciales KNN + f2_momentum_pct vectorizada y libre de NaN/Inf."""
        if df is None or len(df) < 14:
            return pd.DataFrame()
        temp_df = df.copy()
        safe_close = temp_df["close"].where(temp_df["close"] > 0)
        self._populate_trend_momentum(temp_df, safe_close)
        self._populate_macro_support(temp_df, safe_close)
        valid_cols = [c for c in self.features if c in temp_df.columns]
        temp_df[valid_cols] = temp_df[valid_cols].replace([np.inf, -np.inf], np.nan)
        return temp_df.dropna(subset=valid_cols)

    def get_current_features(self, df: pd.DataFrame) -> dict[str, float]:
        """Extrae el vector actual (6 claves KNN + f2_momentum_pct informativa)."""
        feat_df = self._calculate_features(df)
        if len(feat_df) == 0:
            return {}
        last_row = feat_df.iloc[-1]
        out: dict[str, float] = {k: float(last_row[k]) for k in self.features}
        if not all(math.isfinite(v) for v in out.values()):
            return {}
        mom_pct = float(last_row.get("f2_momentum_pct", np.nan))
        if math.isfinite(mom_pct):
            out["f2_momentum_pct"] = mom_pct
        return out

    def evaluate_signal(
        self,
        current_features: dict,
        historical_data: list | None = None,
        *,
        is_warmup: bool | None = None,
    ) -> bool:
        """Calcula distancias lorentzianas con fail-closed post-warmup y exención cold-start."""
        from strategy_params import LORENTZIAN_FAIL_OPEN

        if is_warmup is True and not current_features:
            return True
        fail_policy = False if is_warmup is False else LORENTZIAN_FAIL_OPEN
        try:
            if not historical_data or len(historical_data) < self.n_neighbors:
                return True
            curr_vec = _parse_finite_feature_vector(current_features, self.features)
            if curr_vec is None:
                logger.error("Faltan features o hay valores no finitos en current_features.")
                return fail_policy
            parsed = [row for entry in historical_data if (row := _extract_history_row(entry, self.features)) is not None]
            if len(parsed) < self.n_neighbors:
                return True
            X_hist = np.array([r[0] for r in parsed], dtype=float)
            y_hist = np.array([r[1] for r in parsed], dtype=int)
            loss_count = _lorentzian_knn_loss_count(X_hist, y_hist, np.array(curr_vec, dtype=float), self.n_neighbors)
            return loss_count < self.veto_threshold
        except Exception as e:
            logger.critical(f"🚨 [LORENTZIAN CRITICAL] Error en evaluate_signal: {e} (FAIL_OPEN={fail_policy})", exc_info=True)
            return fail_policy

# [P3] INSTANCIA SINGLETON — Configuración post-Forense 2026-08-26
# n_neighbors=5 (K mantenido para robustez estadística)
# veto_threshold=4 (relajado de 5 → 4: permite gradiente de confianza en régimen lateral)
lorentzian_engine = LorentzianEngine(n_neighbors=5, veto_threshold=4)

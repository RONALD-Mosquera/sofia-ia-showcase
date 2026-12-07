"""
strategy_params.py - Configuración Paramétrica Centralizada de Producción (SSOT)
"""
import copy
import hashlib
import math
import os
import threading as _threading
from datetime import UTC as _UTC
from datetime import datetime as _datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

# 🛡️ Candado Concurrente SSOT institucional para mutaciones y lecturas atómicas inter-thread
_SSOT_LOCK: _threading.RLock = _threading.RLock()

# --- 0. Control de Estrategias y Riesgo Sistémico ---
# Límite global institucional de posiciones/trades simultáneos (Momentum Culling SSOT)
GLOBAL_MAX_TRADES: int = 13

# Límite máximo de posiciones por estrategia para equidad multi-motor
MAX_STRATEGY_TRADES: int = 6

# Límite máximo determinista de posiciones en la misma dirección por clúster correlacionado
MAX_CORRELATED_POSITIONS: int = 2
MAX_CORRELATED_POSITIONS_FROZEN_ROUTING: int = 3

# ─── Oráculo ML: Frescura y Acotamiento de Sizing (SSOT) ───
ML_MODEL_MAX_AGE_DAYS: int = 21
ML_SIZING_MIN_MULT: float = 0.75
ML_SIZING_MAX_MULT: float = 1.50

# Límites SSOT de dimensionamiento nocional máximo por trade
MAX_MARGIN_PCT_PER_TRADE: float = 0.50
DEFAULT_BACKTEST_LEVERAGE: float = 10.0


def _parse_positive_finite(val: Any) -> float | None:
    """Convierte un escalar a float finito > 0.0 rechazando bool/NaN/Inf/<=0."""
    if isinstance(val, bool) or val is None:
        return None
    try:
        flt = float(val)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(flt) or flt <= 0.0:
        return None
    return flt


def compute_max_notional_size(
    equity: float,
    price: float,
    leverage: float = DEFAULT_BACKTEST_LEVERAGE,
) -> float:
    """Calcula el tamaño máximo en unidades base acotado al 50% de margen * leverage."""
    eq_f = _parse_positive_finite(equity)
    px_f = _parse_positive_finite(price)
    lev_f = _parse_positive_finite(leverage)
    if eq_f is None or px_f is None or lev_f is None:
        return 0.0
    max_units = (eq_f * MAX_MARGIN_PCT_PER_TRADE * lev_f) / px_f
    return max_units if math.isfinite(max_units) and max_units > 0.0 else 0.0


def passes_institutional_barriers(
    pf: Any,
    dd: Any,
    trades: Any,
    min_pf: Any,
    max_dd_limit: Any,
    min_trades: Any,
) -> bool:
    """Evalúa barreras institucionales (con compuerta estricta para muestra 4..5 trades)."""
    if any(isinstance(v, bool) for v in (pf, dd, trades, min_pf, max_dd_limit, min_trades)):
        return False
    try:
        pf_f, dd_f = float(pf), float(dd)
        min_pf_f, max_dd_f = float(min_pf), float(max_dd_limit)
        trades_i, min_trades_i = int(trades), int(min_trades)
    except (TypeError, ValueError):
        return False
    if not all(math.isfinite(v) for v in (pf_f, dd_f, min_pf_f, max_dd_f)):
        return False
    if trades_i < 4 or trades_i < min_trades_i or pf_f < min_pf_f or dd_f > max_dd_f:
        return False
    if trades_i < 6:
        return pf_f >= max(min_pf_f, 1.50) and dd_f <= min(max_dd_f, 5.0)
    return True

# Motores activos en Producción (Bi-Motor Institucional)
ACTIVE_STRATEGIES: list[str] = ["Vam_elite", "Fenix_elite"]


def get_effective_cluster_limit(
    strategy_name: str,
    risk_states: dict[str, Any] | None = None,
) -> int:
    """Retorna 2 en operación bi-motor normal y 3 si algún motor par activo está FROZEN."""
    if not risk_states:
        return MAX_CORRELATED_POSITIONS
    has_frozen_peer = any(
        s_name != strategy_name and (risk_states.get(s_name) or {}).get("status") == "FROZEN"
        for s_name in ACTIVE_STRATEGIES
    )
    return MAX_CORRELATED_POSITIONS_FROZEN_ROUTING if has_frozen_peer else MAX_CORRELATED_POSITIONS

# Anclas Macro innegociables para Sentinel Veto y ML Oracle (No negociables)
MACRO_ANCHORS = {'BTC', 'ETH'}

# ─── Control de Resiliencia de Motores ML y Señales (SSOT) ───
# Política ante excepción crítica en KNN Lorentzian post-warmup: False=Fail-closed (cold-start <200 velas exento en signal_engine)
LORENTZIAN_FAIL_OPEN: bool = False

# Coeficiente multiplicador sigma para umbral FIT en VAM (SSOT)
FIT_K_VAL: Decimal = Decimal('1.8')

# 🗂️ Segmentación de Clústeres Semánticos (SSOT)
# Memes purgados definitivamente del sistema en favor de activos institucionales
MEME_CLUSTERS: dict[str, str] = {}

ELITE_CLUSTERS: dict[str, str] = {
    # CLUSTER_MAJORS (6 activos)
    "ETH": "CLUSTER_MAJORS",
    "BNB": "CLUSTER_MAJORS",
    "BCH": "CLUSTER_MAJORS",
    "XRP": "CLUSTER_MAJORS",
    "ADA": "CLUSTER_MAJORS",
    "TRX": "CLUSTER_MAJORS",
    # CLUSTER_ALT_L1 (7 activos)
    "AVAX": "CLUSTER_ALT_L1",
    "SUI": "CLUSTER_ALT_L1",
    "APT": "CLUSTER_ALT_L1",
    "NEAR": "CLUSTER_ALT_L1",
    "SEI": "CLUSTER_ALT_L1",
    "INJ": "CLUSTER_ALT_L1",
    "KAS": "CLUSTER_ALT_L1",
    # CLUSTER_DEFI_SPECIALTY (6 activos)
    "AAVE": "CLUSTER_DEFI_SPECIALTY",
    "KAITO": "CLUSTER_DEFI_SPECIALTY",
    "HYPE": "CLUSTER_DEFI_SPECIALTY",
    "ZEC": "CLUSTER_DEFI_SPECIALTY",
    "XMR": "CLUSTER_DEFI_SPECIALTY",
    "XLM": "CLUSTER_DEFI_SPECIALTY",
}

FENIX_CLUSTERS: dict[str, str] = {
    # CLUSTER_FENIX_CORE (3 activos)
    "FET": "CLUSTER_FENIX_CORE",
    "RSR": "CLUSTER_FENIX_CORE",
    "SUPER": "CLUSTER_FENIX_CORE",
    # CLUSTER_FENIX_L1 (3 activos)
    "IO": "CLUSTER_FENIX_L1",
    "HBAR": "CLUSTER_FENIX_L1",
    "ZK": "CLUSTER_FENIX_L1",
    # CLUSTER_FENIX_DEFI (2 activos)
    "UNI": "CLUSTER_FENIX_DEFI",
    "LINK": "CLUSTER_FENIX_DEFI",
}
MEMES_SET: frozenset[str] = frozenset()
ELITE_SET: set[str] = set(ELITE_CLUSTERS.keys())
FENIX_SET: set[str] = set(FENIX_CLUSTERS.keys())

# Matriz de Requerimientos Mínimos de Ingesta por Estrategia (Base-Timeframe-Only)
STRATEGY_TIMEFRAME_REQUIREMENTS: dict[str, list[str]] = {
    "Vam_elite": ["15m"],
    "Fenix_elite": ["15m"],
}

# Configuración Maestra Asimétrica (Bi-Motor Institucional)
STRATEGY_CONFIG: dict[str, dict[str, Any]] = {
    "Vam_elite": {
        "DD_CALIBRADO": 10.0,
        "MAX_HEAT_PCT": 0.10,
        "BASE_RISK": 0.015,
        "MAX_CORRELATED_POSITIONS": 2,
        "STOP_LOSS_ATR_MULT": 3.0,
        "HARD_STOP_ATR_MULT": 4.0,
        "TIME_IN_ZONE_THRESHOLD_SEC": 30.0,
        "SCALE_OUT_PCT": 0.5,
        "SCALE_OUT_R_TARGET": 2.0,
        "BREAK_EVEN_R_TARGET": 1.0,
        "TRAILING_ATR_MULT": 2.0,
        "VAM_THRESHOLD": 0.10,
        "ADX_THRESHOLD": 18.0,
        "CLOSE_SIGNAL_THRESHOLD": 0.02,
        "ATR_FALLBACK_PCT": 0.015,
        "CALIBRATION_MIN_PF": 1.00,
        "CALIBRATION_MAX_DD_PCT": 18.0,
        "CALIBRATION_MIN_TRADES": 10,
    },
    "Fenix_elite": {
        "DD_CALIBRADO": 10.0,
        "MAX_HEAT_PCT": 0.08,
        "BASE_RISK": 0.01,
        "MAX_CORRELATED_POSITIONS": 2,
        "HARD_STOP_ATR_MULT": 4.0,
        "TIME_IN_ZONE_THRESHOLD_SEC": 25.0,
        "CALIBRATION_MIN_PF": 1.10,
        "CALIBRATION_MAX_DD_PCT": 15.0,
        "CALIBRATION_MIN_TRADES": 10,
        "FENIX_RSI_THRESHOLD": 35.0,
        "SUPPORT_PROXIMITY_PCT": 0.015,
        "ADX_EXHAUSTION_CAP": 38.0,
        "STOP_LOSS_ATR_MULT": 3.0,
        "TRAILING_ATR_MULT": 1.5,
        "BREAK_EVEN_R_TARGET": 0.8,
        "SCALE_OUT_R_TARGET": 1.5,
        "SCALE_OUT_PCT": 0.50,
        "CLOSE_SIGNAL_THRESHOLD": 0.02,
        "ATR_FALLBACK_PCT": 0.015,
    },
}

# 🏛️ Configuración EWMAC por Sector / Estrategia (SSOT)
EWMAC_CONFIG: dict[str, dict[str, int | float]] = {
    "Vam_elite": {
        "EMA_FAST": 13,
        "EMA_SLOW": 64,
        "ATR_LENGTH": 14,
        "ADX_LENGTH": 14,
    },
}

# 🔥 Configuración de Indicadores Super Fénix (SSOT)
FENIX_INDICATOR_CONFIG: dict[str, dict[str, int | float]] = {
    "Fenix_elite": {
        "EMA_FAST": 50,
        "EMA_SLOW": 200,
        "RSI_LENGTH": 14,
        "ATR_LENGTH": 14,
        "ADX_LENGTH": 14,
        "SR_WINDOW": 20,
        "TRAILING_SR_WINDOW": 5,
        "RSI_CHEAP_LEVEL": 30.0,
        "RSI_EXPENSIVE_LEVEL": 70.0,
    },
}

# 🤖 Configuración IA / ML y Filtro Lorentziano por Sector
IA_CONFIG_SECTOR: dict[str, dict[str, Any]] = {
    "Vam_elite": {
        "KNN_NEIGHBORS": 5,
        # [P3] VETO THRESHOLD relajado: 4/5 en vez de 5/5 (post-Forense 2026-08-26)
        # Permite gradiente de confianza en régimen lateral. Valor anterior: 5 (absoluto).
        "KNN_VETO_THRESHOLD": 4,
        "ML_MIN_TRADES_TRAIN": 10,
        "ML_RISK_OFFSET": 0.35,
    },
    "Fenix_elite": {
        "KNN_NEIGHBORS": 5,
        "KNN_VETO_THRESHOLD": 4,
        "ML_MIN_TRADES_TRAIN": 10,
        "ML_RISK_OFFSET": 0.35,
    },
}

# Fallback / Default para compatibilidad heredada
IA_CONFIG: dict[str, Any] = {
    "KNN_NEIGHBORS": 5,
    "ML_MIN_TRADES_TRAIN": 100,
    "ML_RISK_OFFSET": 0.35,
}

# ⏱️ Macro Timeframe de Producción por Estrategia
PRODUCTION_TIMEFRAME: dict[str, str] = {
    "Vam_elite": "6h",
    "Fenix_elite": "1h",
}

# 🔍 Espacio de Búsqueda para Optimización de Hiperparámetros (Grid Search)
OPTIMIZATION_GRID: dict[str, dict[str, list[Any]]] = {
    "Vam_elite": {
        "EMA_FAST": [13, 16],
        "EMA_SLOW": [55, 64],
        "TIMEFRAME": ["6h"],
        "ADX_THRESHOLD": [18.0, 22.0],
        "VAM_THRESHOLD": [0.1, 0.15],
        "TRAILING_ATR_MULT": [1.5, 2.0],
        "STOP_LOSS_ATR_MULT": [2.0, 3.0],
        "BREAK_EVEN_R_TARGET": [1.0],
        "SCALE_OUT_R_TARGET": [2.0],
        "SCALE_OUT_PCT": [0.5],
        "CLOSE_SIGNAL_THRESHOLD": [0.02, 0.05],
    },
    "Fenix_elite": {
        "EMA_SLOW": [144, 200],
        "TIMEFRAME": ["1h"],
        "FENIX_RSI_THRESHOLD": [30.0, 35.0],
        "SUPPORT_PROXIMITY_PCT": [0.015, 0.02],
        "STOP_LOSS_ATR_MULT": [2.5, 3.0],
        "TRAILING_ATR_MULT": [1.5, 2.0],
        "BREAK_EVEN_R_TARGET": [0.8, 1.0],
        "SCALE_OUT_R_TARGET": [1.5, 2.0],
        "SCALE_OUT_PCT": [0.50],
        "CLOSE_SIGNAL_THRESHOLD": [0.02],
    },
}

# 🏛️ La Matriz de Estados de 3 Niveles (Regime-Switching FSM)
REGIME_OVERRIDES: dict[str, dict[str, Any]] = {
    "NORMAL": {
        "GLOBAL_EMERGENCY_HEAT": 0.2,
        "Vam_elite": {
            "MAX_HEAT_PCT": 0.1,
        },
        "Fenix_elite": {
            "MAX_HEAT_PCT": 0.08,
        },
    },
    "DUSK": {
        "GLOBAL_EMERGENCY_HEAT": 0.15,
        "Vam_elite": {
            "MAX_HEAT_PCT": 0.05,
            "VAM_THRESHOLD": 0.35,
        },
        "Fenix_elite": {
            "MAX_HEAT_PCT": 0.04,
            "FENIX_RSI_THRESHOLD": 28.0,
        },
    },
    "STORM": {
        "GLOBAL_EMERGENCY_HEAT": 0.05,
        "Vam_elite": {
            "MAX_HEAT_PCT": 0.05,
            "VAM_THRESHOLD": 0.6,
        },
        "Fenix_elite": {
            "MAX_HEAT_PCT": 0.0,
            "FENIX_RSI_THRESHOLD": 15.0,
        },
    },
}

# ─── Control de Riesgo Institucional y Barreras MLOps (SSOT) ───────────────────
RISK_CONTROL_CONFIG: dict[str, Any] = {
    "CALIBRATION_MIN_PF": 1.1,             # [MANDATO] Barrera Mínima de Profit Factor
    "CALIBRATION_MAX_DD_PCT": 18.0,        # [MANDATO] Límite absoluto de DD% permitido
    "CALIBRATION_MIN_TRADES": 30,          # [MANDATO] Muestra mínima de trades para calibración válida
    "SOFT_STOP_DD_MARGIN_PCT": 1.0,        # Holgura (Ej: si calibrado es 12%, congela al 13%)
    "NUCLEAR_PANIC_THRESHOLD": 8,          # Disparador global L1 (Venta de emergencia)
    "BACKOFF_INITIAL_HOURS": 4.0,          # Intento 1 de calibración (4h)
    "BACKOFF_SECOND_HOURS": 8.0,           # Intento 2 de calibración (8h)
    "BACKOFF_MAX_HOURS": 12.0,             # Intento 3+ de calibración (12h)
}

def get_risk_control(strategy_name: str | None = None) -> dict[str, Any]:
    """
    Retorna el control de riesgo institucional (SSOT).
    Fetch O(1) sin condicionales: si se especifica strategy_name, actualiza las barreras
    directamente desde STRATEGY_CONFIG respetando los valores maestros de fallback.
    """
    rc = RISK_CONTROL_CONFIG.copy()
    if strategy_name:
        strat_cfg = STRATEGY_CONFIG.get(strategy_name, {})
        for k in ("CALIBRATION_MIN_PF", "CALIBRATION_MAX_DD_PCT", "CALIBRATION_MIN_TRADES"):
            if k in strat_cfg:
                rc[k] = strat_cfg[k]
    return rc

def get_backoff_hours(attempt: int) -> float:
    """
    Retorna el tiempo de backoff exponencial SSOT según el intento de calibración fallido.
    Intento <= 1: 4.0h | Intento == 2: 8.0h | Intento >= 3: 12.0h
    """
    rc = get_risk_control()
    if attempt <= 1:
        return float(rc.get("BACKOFF_INITIAL_HOURS", 4.0))
    elif attempt == 2:
        return float(rc.get("BACKOFF_SECOND_HOURS", 8.0))
    return float(rc.get("BACKOFF_MAX_HOURS", 12.0))


def get_global_emergency_heat(current_regime: str) -> float:
    regime = current_regime.upper() if current_regime else "NORMAL"
    if regime not in REGIME_OVERRIDES:
        regime = "NORMAL"
    
    val = REGIME_OVERRIDES[regime].get("GLOBAL_EMERGENCY_HEAT", 0.45)
    if isinstance(val, (float, int)):
        return float(val)
    return 0.45

def get_dynamic_strategy_config(strategy_name: str, current_regime: str) -> dict:
    with _SSOT_LOCK:
        if strategy_name not in STRATEGY_CONFIG:
            return {}

        regime = current_regime.upper() if current_regime else "NORMAL"
        if regime not in REGIME_OVERRIDES:
            regime = "NORMAL"
            
        base_config = STRATEGY_CONFIG[strategy_name].copy()
        
        # 🛡️ Vector 1: Respetar techo explícito de NORMAL en REGIME_OVERRIDES (p. ej. Fenix_elite=0.08)
        # a DD_CALIBRADO base (10.0%), preservando escalado dinámico si DD_CALIBRADO > 10.0%.
        calibrated_dd = float(base_config.get("DD_CALIBRADO", 10.0))
        normal_override_heat = (REGIME_OVERRIDES.get("NORMAL", {}).get(strategy_name, {}) or {}).get("MAX_HEAT_PCT")
        base_heat = (
            float(normal_override_heat)
            if normal_override_heat is not None
            else float(base_config.get("MAX_HEAT_PCT", 0.10))
        )
        calibrated_heat = max(base_heat, calibrated_dd / 100.0) if calibrated_dd > 10.0 else base_heat
        base_config["MAX_HEAT_PCT"] = calibrated_heat

        overrides = REGIME_OVERRIDES[regime].get(strategy_name, {})
        
        # Merge overrides into base_config
        if isinstance(overrides, dict):
            for k, v in overrides.items():
                if k == "MAX_HEAT_PCT":
                    # En NORMAL escala a al menos calibrated_heat; en DUSK/STORM modula proporcionalmente
                    if regime == "NORMAL":
                        base_config[k] = max(float(v), calibrated_heat)
                    elif regime == "DUSK":
                        base_config[k] = min(float(v), calibrated_heat * 0.5)
                    elif regime == "STORM":
                        base_config[k] = min(float(v), calibrated_heat * 0.5 if strategy_name == "Vam_elite" else 0.0)
                    else:
                        base_config[k] = float(v)
                else:
                    base_config[k] = v
            
        return base_config

def get_required_timeframes() -> list[str]:
    """
    Resuelve dinámicamente el conjunto de timeframes base necesarios
    en función de las estrategias activas.
    Ya no exige macros pre-descargados porque vam12.py resamplea causalmente.
    """
    required_tf = set()
    for strat in ACTIVE_STRATEGIES:
        tfs = STRATEGY_TIMEFRAME_REQUIREMENTS.get(strat, ["15m"])
        required_tf.update(tfs)
    return sorted(required_tf)

def get_ewmac_config(strategy_name: str) -> dict[str, int | float]:
    """Retorna los periodos y longitudes de EWMAC para la estrategia solicitada."""
    with _SSOT_LOCK:
        if strategy_name in EWMAC_CONFIG:
            return EWMAC_CONFIG[strategy_name].copy()
        return EWMAC_CONFIG.get("Vam_elite", {"EMA_FAST": 13, "EMA_SLOW": 64, "ATR_LENGTH": 14, "ADX_LENGTH": 14}).copy()

def get_fenix_indicator_config(strategy_name: str = "Fenix_elite") -> dict[str, int | float]:
    """Retorna los periodos y umbrales de indicadores para Super Fénix (SSOT)."""
    with _SSOT_LOCK:
        if strategy_name in FENIX_INDICATOR_CONFIG:
            return FENIX_INDICATOR_CONFIG[strategy_name].copy()
        return FENIX_INDICATOR_CONFIG["Fenix_elite"].copy()

def get_ia_config(strategy_name: str) -> dict[str, Any]:
    """Retorna los parámetros de Machine Learning y KNN para la estrategia solicitada."""
    with _SSOT_LOCK:
        if strategy_name in IA_CONFIG_SECTOR:
            return IA_CONFIG_SECTOR[strategy_name].copy()
        return IA_CONFIG.copy()

def get_production_timeframe(strategy_name: str) -> str:
    """Retorna el macro-timeframe configurado en producción para la estrategia."""
    return PRODUCTION_TIMEFRAME.get(strategy_name, "4h")

# Tabla de conversión: cuántas velas de 15m equivalen a 1 vela macro
_TF_TO_15M_MULTIPLIER: dict[str, int] = {
    "15m":  1,
    "15min": 1,
    "30m":  2,
    "1h":   4,
    "2h":   8,
    "4h":   16,
    "6h":   24,
    "8h":   32,
    "12h":  48,
    "1d":   96,
}

def get_bootstrap_limit(strategy_name: str, safety_margin: float = 1.3) -> int:
    """
    Calcula el número MÍNIMO de velas base (15m) que el bootstrapper debe descargar
    para garantizar que vam12.py o super_fenix.py tengan suficientes velas macro post-resample.
    """
    if strategy_name in FENIX_INDICATOR_CONFIG:
        fenix_ind = get_fenix_indicator_config(strategy_name)
        ema_slow = int(fenix_ind.get("EMA_SLOW", 200))
    else:
        ewmac = get_ewmac_config(strategy_name)
        ema_slow = int(ewmac.get("EMA_SLOW", 64))
    min_macro_candles = ema_slow + 10

    macro_tf = get_production_timeframe(strategy_name)
    multiplier = _TF_TO_15M_MULTIPLIER.get(macro_tf.lower(), 4)

    raw_limit = min_macro_candles * multiplier * safety_margin
    return max(500, math.ceil(raw_limit))

def get_global_bootstrap_limit() -> int:
    """
    Retorna el límite de bootstrap global: el MÁXIMO entre todas las estrategias activas.
    Este valor único se pasa a run_market_data_bootstrap() para cubrir al motor más exigente.
    """
    return max(get_bootstrap_limit(strat) for strat in ACTIVE_STRATEGIES)

def get_optimization_grid(
    strategy_name: str,
    use_ml: bool = False,
    use_lorentzian: bool = False,
    timeframe_fixed: str | None = None
) -> dict[str, list[Any]]:
    """
    Retorna la cuadrícula de hiperparámetros para Grid Search.
    Si timeframe_fixed está definido, restringe el TIMEFRAME a dicho valor.
    """
    base_grid = OPTIMIZATION_GRID.get(strategy_name, OPTIMIZATION_GRID["Vam_elite"])
    grid: dict[str, list[Any]] = {k: list(v) for k, v in base_grid.items()}
    
    if timeframe_fixed:
        grid["TIMEFRAME"] = [timeframe_fixed]
        
    if use_lorentzian:
        grid["KNN_NEIGHBORS"] = [5]
        
    if use_ml:
        grid["ML_RISK_OFFSET"] = [0.35, 0.50]
        grid["ML_MIN_TRADES_TRAIN"] = [50, 100]
        
    return grid


# ─── SSOT GUARD — Calibración Paramétrica Offline MLOps ───────────────────────
import json as _json
import logging as _logging
import os as _os
import time as _time
from pathlib import Path as _Path

_ssot_logger = _logging.getLogger(__name__)

_IMMUTABLE_KEYS: frozenset = frozenset({
    "MAX_HEAT_PCT",                 # Gobernada por REGIME_OVERRIDES / DD_CALIBRADO — no por Grid Search
    "BASE_RISK",                    # Riesgo base: mandato de Junta Directiva
    "MAX_CORRELATED_POSITIONS",     # Límite térmico por clúster: escudo de supervivencia
    "HARD_STOP_ATR_MULT",           # Escudo de vida catastrófico en L1
    "TIME_IN_ZONE_THRESHOLD_SEC",   # Umbral de permanencia anti-mecha en RAM
    "CALIBRATION_MIN_PF",           # Barrera institucional de Profit Factor
    "CALIBRATION_MAX_DD_PCT",        # Barrera institucional de Drawdown
    "CALIBRATION_MIN_TRADES",       # [MANDATO SSOT] Muestra mínima de trades inmutable
    "SOFT_STOP_DD_MARGIN_PCT",       # Margen de holgura inmutable
    "NUCLEAR_PANIC_THRESHOLD",       # Umbral de pánico L1 inmutable
})

def get_params_path(strategy_name: str) -> Path:
    """API pública — retorna la ruta JSON de calibración de la estrategia."""
    base = Path(__file__).parent / "api" / "data"
    base.mkdir(parents=True, exist_ok=True)
    return base / f"best_params_{strategy_name}.json"

def _coerce_value_strict(orig_type: type, value: Any, key: str) -> Any:
    """Coerce un valor al tipo original validando contra NaN/Infinity."""
    if orig_type is bool:
        return bool(value)
    if orig_type in (int, float):
        f_val = float(value)
        if math.isnan(f_val) or math.isinf(f_val):
            raise ValueError(f"NaN or Infinity not allowed for {key}")
        return int(f_val) if orig_type is int else f_val
    return orig_type(value)

def _update_section_safe(target: dict[str, Any], new_params: dict[str, Any], label: str) -> bool:
    """Actualiza in-place un sub-diccionario SSOT ignorando claves inmutables o inválidas."""
    changed = False
    valid_keys = set(target.keys())
    for key, value in new_params.items():
        if key in _IMMUTABLE_KEYS or key not in valid_keys:
            continue
        orig_type = type(target[key])
        try:
            target[key] = _coerce_value_strict(orig_type, value, key)
            changed = True
        except (ValueError, TypeError) as err:
            _ssot_logger.error(f"[SSOT GUARD] Type mismatch en {label}.{key}: {err}")
    return changed

def apply_calibrated_params(strategy_name: str, new_params: dict) -> bool:
    """
    Escritura atómica in-place sobre STRATEGY_CONFIG, EWMAC_CONFIG, FENIX_INDICATOR_CONFIG e IA_CONFIG_SECTOR.
    Garantías SSOT: no modifica STRATEGY_TIMEFRAME_REQUIREMENTS, no escribe _IMMUTABLE_KEYS, y rechaza NaN/Inf.
    Protegido concurrentemente por _SSOT_LOCK (threading.RLock).
    """
    with _SSOT_LOCK:
        if strategy_name not in STRATEGY_CONFIG:
            _ssot_logger.warning(f"[SSOT GUARD] Estrategia desconocida '{strategy_name}'. Rechazado.")
            return False
        changed = _update_section_safe(STRATEGY_CONFIG[strategy_name], new_params, strategy_name)
        if strategy_name in EWMAC_CONFIG:
            changed = _update_section_safe(EWMAC_CONFIG[strategy_name], new_params, f"EWMAC.{strategy_name}") or changed
        if strategy_name in FENIX_INDICATOR_CONFIG:
            changed = _update_section_safe(FENIX_INDICATOR_CONFIG[strategy_name], new_params, f"FENIX.{strategy_name}") or changed
        if strategy_name in IA_CONFIG_SECTOR:
            changed = _update_section_safe(IA_CONFIG_SECTOR[strategy_name], new_params, f"IA.{strategy_name}") or changed
        if changed:
            _ssot_logger.info(f"✅ [SSOT] Parámetros de '{strategy_name}' actualizados en RAM.")
        return changed

def export_calibrated_overrides_snapshot() -> tuple[str, dict[str, dict[str, Any]]]:
    """Exporta snapshot serializable inmutable (hash, payload) del estado SSOT calibrado bajo _SSOT_LOCK."""
    with _SSOT_LOCK:
        payload: dict[str, dict[str, Any]] = {
            "STRATEGY_CONFIG": copy.deepcopy(STRATEGY_CONFIG),
            "EWMAC_CONFIG": copy.deepcopy(EWMAC_CONFIG),
            "FENIX_INDICATOR_CONFIG": copy.deepcopy(FENIX_INDICATOR_CONFIG),
            "IA_CONFIG_SECTOR": copy.deepcopy(IA_CONFIG_SECTOR),
        }
    encoded = _json.dumps(payload, sort_keys=True, default=str).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest(), payload


def apply_calibrated_overrides_snapshot(snapshot_hash: str, payload: dict[str, Any]) -> bool:
    """Aplica in-place un snapshot SSOT en el worker hijo bajo _SSOT_LOCK sin I/O ni logs INFO."""
    if not snapshot_hash or not isinstance(payload, dict):
        return False
    sections: tuple[tuple[str, dict[str, dict[str, Any]]], ...] = (
        ("STRATEGY_CONFIG", STRATEGY_CONFIG),
        ("EWMAC_CONFIG", EWMAC_CONFIG),
        ("FENIX_INDICATOR_CONFIG", FENIX_INDICATOR_CONFIG),
        ("IA_CONFIG_SECTOR", IA_CONFIG_SECTOR),
    )
    with _SSOT_LOCK:
        for sec_name, target_root in sections:
            sec_data = payload.get(sec_name)
            if not isinstance(sec_data, dict):
                continue
            for strat, vals in sec_data.items():
                if strat in target_root and isinstance(vals, dict):
                    _update_section_safe(target_root[strat], vals, f"{sec_name}.{strat}")
                    if sec_name == "STRATEGY_CONFIG" and isinstance(vals.get("calibrated_params"), dict):
                        target_root[strat]["calibrated_params"] = dict(vals["calibrated_params"])
    return True


def _is_calibration_timestamp_fresh(saved: dict[str, Any], max_age_days: float = 10.0) -> bool:
    """Valida que calibrated_at exista, sea ISO válido y no exceda max_age_days."""
    raw_ts = saved.get("calibrated_at") if isinstance(saved, dict) else None
    if not isinstance(raw_ts, str) or not raw_ts.strip():
        return False
    try:
        dt = _datetime.fromisoformat(raw_ts.strip().replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=_UTC)
        age_sec = (_datetime.now(_UTC) - dt.astimezone(_UTC)).total_seconds()
        return -300.0 <= age_sec <= (max_age_days * 86400.0)
    except (TypeError, ValueError):
        return False


def _atomic_write_json(path: _Path, data: dict[str, Any]) -> bool:
    """Escritura atómica de diccionario a JSON vía sufijo .tmp y os.replace."""
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".json.tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            _json.dump(data, f, indent=2)
        _os.replace(tmp, path)
        return True
    except Exception as err:  # noqa: BLE001
        _ssot_logger.warning("⚠️ [SSOT LOADER] Error escribiendo archivo rescatado: %s", err)
        return False


def _rescue_from_database(strategy_name: str, path: _Path) -> dict[str, Any] | None:
    """Rescata calibración desde PostgreSQL si falta en disco (Lazy Import seguro)."""
    try:
        from alerts.portfolio_manager import portfolio_manager
        json_str = portfolio_manager.get_strategy_calibration_json(strategy_name)
    except Exception as db_err:  # noqa: BLE001
        _ssot_logger.warning("⚠️ [SSOT LOADER] Error conectando a PostgreSQL para rescate: %s", db_err)
        return None

    if not json_str:
        _ssot_logger.info("ℹ️ [SSOT LOADER] Sin calibración en DB para '%s'. Usando base.", strategy_name)
        return None

    try:
        saved = _json.loads(json_str)
        if isinstance(saved, dict) and saved.get("params"):
            if not _is_calibration_timestamp_fresh(saved):
                _ssot_logger.warning(
                    "⚠️ [SSOT LOADER] Calibración de BD para '%s' descartada por antigüedad/sin timestamp.",
                    strategy_name,
                )
                return None
            _atomic_write_json(path, saved)
            _ssot_logger.info("🛡️ [SSOT LOADER] Calibración rescatada de PostgreSQL para '%s'.", strategy_name)
            return saved
    except Exception as parse_err:  # noqa: BLE001
        _ssot_logger.warning("⚠️ [SSOT LOADER] JSON corrupto en DB para '%s': %s", strategy_name, parse_err)
    return None


def _freeze_boot_strategy(strategy_name: str, pf: float, dd: float, trades: int) -> None:
    """Aplica freeze sincronizado ante fallo en barreras durante el boot."""
    try:
        from state_manager import state_manager
        state_manager.freeze_strategy_sync(
            strategy_name,
            reason=f"BOOT_BARRIER_FAILURE (PF={pf:.2f}, DD={dd:.2f}%, Trades={trades})",
            attempt=1,
        )
    except Exception as freeze_err:  # noqa: BLE001
        _ssot_logger.error("❌ [SSOT LOADER] Error congelando '%s' en boot: %s", strategy_name, freeze_err)


def _resolve_payload_barriers(strategy_name: str, saved: dict[str, Any]) -> tuple[float, float, int] | None:
    """Extrae y aplica clamping duro sobre calibration_barriers con null-safety."""
    rc = get_risk_control(strategy_name)
    base_pf = float(rc.get("CALIBRATION_MIN_PF", 1.0))
    base_dd = float(rc.get("CALIBRATION_MAX_DD_PCT", 18.0))
    base_trades = int(rc.get("CALIBRATION_MIN_TRADES", 10))
    cb = saved.get("calibration_barriers")
    if not isinstance(cb, dict):
        return base_pf, base_dd, base_trades
    try:
        raw_pf, raw_dd, raw_trades = cb.get("min_pf"), cb.get("max_dd_pct"), cb.get("min_trades")
        eff_pf = float(raw_pf) if raw_pf is not None else base_pf
        eff_dd = float(raw_dd) if raw_dd is not None else base_dd
        eff_trades = int(raw_trades) if raw_trades is not None else base_trades
        if isinstance(raw_pf, bool) or isinstance(raw_dd, bool) or isinstance(raw_trades, bool):
            raise ValueError("boolean barrier value")
        if not (math.isfinite(eff_pf) and math.isfinite(eff_dd)):
            raise ValueError("non-finite barrier value")
    except (TypeError, ValueError) as cb_err:
        _ssot_logger.warning("⚠️ [SSOT LOADER] calibration_barriers corrupto para '%s': %s.", strategy_name, cb_err)
        return None
    return max(min(base_pf, 1.02), eff_pf), min(base_dd + 15.0, eff_dd), max(4, eff_trades)


def _parse_saved_calibration_metrics(saved: dict[str, Any]) -> tuple[float, float, float, int] | None:
    """Extrae y valida tipo/finitud de fitness, pf, max_dd y trades del payload."""
    raw_fit = saved.get("fitness") if saved.get("fitness") is not None else saved.get("score")
    raw_pf, raw_dd, raw_trades = saved.get("pf"), saved.get("max_dd"), saved.get("trades")
    if any(isinstance(v, bool) for v in (raw_fit, raw_pf, raw_dd, raw_trades)):
        return None
    try:
        fitness = float(raw_fit if raw_fit is not None else 0.0)
        pf = float(raw_pf if raw_pf is not None else 0.0)
        max_dd = float(raw_dd if raw_dd is not None else 99.0)
        trades = int(raw_trades if raw_trades is not None else 0)
    except (TypeError, ValueError):
        return None
    if not all(math.isfinite(v) for v in (fitness, pf, max_dd)):
        return None
    return fitness, pf, max_dd, trades


def _validate_calibration_payload(strategy_name: str, saved: dict[str, Any]) -> bool:
    """Valida métricas institucionales (fitness, PF, DD, trades) y congela si fallan."""
    metrics = _parse_saved_calibration_metrics(saved)
    barriers = _resolve_payload_barriers(strategy_name, saved)
    if metrics is None or barriers is None:
        _freeze_boot_strategy(strategy_name, 0.0, 99.0, 0)
        return False
    fitness, pf, max_dd, trades = metrics
    min_pf, max_dd_limit, min_trades = barriers
    if fitness <= 0.0 or not passes_institutional_barriers(pf, max_dd, trades, min_pf, max_dd_limit, min_trades):
        _ssot_logger.warning(
            f"⚠️ [SSOT LOADER] Calibración de '{strategy_name}' rechazada por barreras: "
            f"Score {fitness} | PF {pf} (Min {min_pf}) | DD {max_dd}% (Max {max_dd_limit}%) | "
            f"Trades {trades} (Min {min_trades}). Activando FROZEN anti-amnesia en boot."
        )
        _freeze_boot_strategy(strategy_name, pf, max_dd, trades)
        return False
    return True


def _read_local_calibration(path: _Path, strategy_name: str) -> dict[str, Any] | None:
    """Lee archivo local descartándolo si excede 10 días por calibrated_at o mtime."""
    try:
        if (_time.time() - _os.path.getmtime(path)) > 10 * 86400:
            _ssot_logger.warning("⚠️ [SSOT LOADER] Calibración de '%s' descartada (>10 días).", strategy_name)
            return None
        with open(path, encoding="utf-8") as f:
            saved = _json.load(f)
        if isinstance(saved, dict) and "calibrated_at" in saved and not _is_calibration_timestamp_fresh(saved):
            _ssot_logger.warning("⚠️ [SSOT LOADER] Calibración local '%s' con calibrated_at >10 días.", strategy_name)
            return None
        return saved
    except Exception as e:  # noqa: BLE001
        _ssot_logger.error("❌ [SSOT LOADER] Error leyendo %s: %s", path.name, e)
        return None


def load_calibrated_params(strategy_name: str) -> bool:
    """
    Restaura parámetros desde disco tras un reinicio del VPS.
    Llamado en el bootstrap de main.py (Paso 1.5) antes de iniciar los Workers.
    Protección Forense & Anti-Amnesia: Si el archivo guardado tiene fitness <= 0.0,
    PF < CALIBRATION_MIN_PF (1.1) o DD > CALIBRATION_MAX_DD_PCT (18.0%), se rechaza
    y se fuerza inmediatamente el estado FROZEN en RAM durante el boot.
    """
    path = get_params_path(strategy_name)
    saved = _read_local_calibration(path, strategy_name) if path.exists() else None
    if saved is None:
        saved = _rescue_from_database(strategy_name, path)
    if saved is None or not _validate_calibration_payload(strategy_name, saved):
        return False

    params = saved.get("params", {})
    if "DD_CALIBRADO" not in params and "max_dd" in saved:
        params["DD_CALIBRADO"] = float(saved["max_dd"])
    with _SSOT_LOCK:
        if strategy_name in STRATEGY_CONFIG:
            STRATEGY_CONFIG[strategy_name]["calibrated_params"] = dict(params)
        applied = apply_calibrated_params(strategy_name, params)
    if applied:
        _ssot_logger.info("✅ [SSOT LOADER] '%s' restaurado con éxito.", strategy_name)
    return applied

def get_base_tf(strategy_name: str | None) -> str:
    """
    Resuelve dinámicamente el timeframe base de ingesta para la estrategia
    consultando STRATEGY_TIMEFRAME_REQUIREMENTS (SSOT).
    Fallback universal: '15m' para Hyperliquid DEX L1.
    """
    if strategy_name and strategy_name in STRATEGY_TIMEFRAME_REQUIREMENTS:
        reqs = STRATEGY_TIMEFRAME_REQUIREMENTS[strategy_name]
        if reqs:
            return reqs[0]
    return '15m'

def build_final_params(strategy_name: str, params: dict) -> dict:
    """
    Construye el diccionario final fusionando la configuración base, indicadores, ia, y los parámetros del grid.
    Filtra TIMEFRAME ya que no debe propagarse silenciosamente si no es persistible.
    """
    base_cfg = get_dynamic_strategy_config(strategy_name, "NORMAL").copy()
    if strategy_name in FENIX_INDICATOR_CONFIG:
        base_ind = get_fenix_indicator_config(strategy_name).copy()
    else:
        base_ind = get_ewmac_config(strategy_name).copy()
    base_ia = get_ia_config(strategy_name).copy()
    
    final_params: dict[str, Any] = {}
    final_params.update(base_cfg)
    final_params.update(base_ind)
    final_params.update(base_ia)
    
    grid_params = {k: v for k, v in params.items() if k != "TIMEFRAME"}
    final_params.update(grid_params)
    
    return final_params

def _compute_max_exit_by_pid(trades: list[dict]) -> dict[Any, Any]:
    """Calcula la fecha de salida máxima por position_id para evitar liberación prematura de slot."""
    max_exit: dict[Any, Any] = {}
    for trade in trades:
        pid = trade.get("position_id")
        if pid is None:
            continue
        exit_ts = trade["exit_time"]
        if pid not in max_exit or exit_ts > max_exit[pid]:
            max_exit[pid] = exit_ts
    return max_exit


def _has_culling_capacity(
    active_slots: list[tuple[Any, dict]],
    trade: dict,
    max_trades: int,
    max_strategy_trades: int,
) -> bool:
    """Valida capacidad global y cupo por estrategia para un nuevo trade."""
    if len(active_slots) >= max_trades:
        return False
    strat = trade.get("trigger_source") or trade.get("strategy")
    if strat is None:
        return True
    strat_active = sum(
        1 for _, t in active_slots if (t.get("trigger_source") or t.get("strategy")) == strat
    )
    return strat_active < max_strategy_trades


def _try_accept_culling_trade(
    trade: dict,
    active_slots: list[tuple[Any, dict]],
    accepted_pids: set[Any],
    max_exit_by_pid: dict[Any, Any],
    limits: tuple[int, int],
    culled_trades: list[dict],
) -> None:
    """Acepta o descarta un trade individual preservando unicidad por position_id."""
    pid = trade.get("position_id")
    if pid is not None and (bool(trade.get("is_partial", False)) or pid in accepted_pids):
        if pid in accepted_pids:
            culled_trades.append(trade)
        return
    if _has_culling_capacity(active_slots, trade, limits[0], limits[1]):
        culled_trades.append(trade)
        eff_exit = max_exit_by_pid.get(pid, trade["exit_time"]) if pid is not None else trade["exit_time"]
        active_slots.append((eff_exit, trade))
        if pid is not None:
            accepted_pids.add(pid)


def apply_momentum_culling(
    trades: list[dict],
    max_trades: int = GLOBAL_MAX_TRADES,
    max_strategy_trades: int = MAX_STRATEGY_TRADES,
) -> list[dict]:
    """Filtra trades concurrentes con límite global/motor evitando doble slot en parciales."""
    if not trades:
        return []
    max_exit_by_pid = _compute_max_exit_by_pid(trades)
    sorted_trades = sorted(
        trades,
        key=lambda x: (x["entry_time"], -x.get("adx", 0), bool(x.get("is_partial", False))),
    )
    culled_trades: list[dict] = []
    active_slots: list[tuple[Any, dict]] = []
    accepted_pids: set[Any] = set()
    for trade in sorted_trades:
        active_slots = [slot for slot in active_slots if slot[0] > trade["entry_time"]]
        _try_accept_culling_trade(
            trade, active_slots, accepted_pids, max_exit_by_pid, (max_trades, max_strategy_trades), culled_trades
        )
    return culled_trades


def get_strategy_id(strategy_name: str) -> float:
    """
    Identificador numérico determinista institucional de la estrategia (SSOT).
    Solo mapea 'Vam_elite' (386.0) y 'Fenix_elite' (777.0).
    Lanza ValueError si la estrategia es 'Vam_meme' o desconocida.
    """
    if strategy_name == "Vam_meme":
        raise ValueError("Estrategia 'Vam_meme' ha sido purgada definitivamente del sistema.")
    if strategy_name == "Vam_elite":
        return 386.0
    if strategy_name == "Fenix_elite":
        return 777.0
    raise ValueError(f"Estrategia desconocida: '{strategy_name}'")


# ─── Plan de Optimización Cuantitativa V2 (SSOT + Feature Flags) ───
def _env_bool(name: str, default: bool) -> bool:
    """Lee un booleano desde variables de entorno con fallback seguro."""
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def _env_float(name: str, default: float) -> float:
    """Lee un float finito desde variables de entorno con fallback seguro."""
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        val = float(raw)
        return val if math.isfinite(val) else default
    except (TypeError, ValueError):
        return default


def _env_int(name: str, default: int) -> int:
    """Lee un entero desde variables de entorno con fallback seguro."""
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        return int(raw.strip())
    except (TypeError, ValueError):
        return default


ENABLE_DYNAMIC_REGIME_M2: bool = _env_bool("ENABLE_DYNAMIC_REGIME_M2", True)
REGIME_BULL_MIN_BREADTH: float = _env_float("REGIME_BULL_MIN_BREADTH", 0.50)
REGIME_PANIC_VETO_THRESHOLD: int = _env_int("REGIME_PANIC_VETO_THRESHOLD", 6)

ENABLE_VAM_FILTERS_V2: bool = _env_bool("ENABLE_VAM_FILTERS_V2", True)
FILTER_V2_SHADOW_MODE: bool = _env_bool("FILTER_V2_SHADOW_MODE", False)
FILTER_V2_APPLY_LONG_TO_FENIX: bool = _env_bool("FILTER_V2_APPLY_LONG_TO_FENIX", False)

SHORT_MIN_RSI: float = _env_float("SHORT_MIN_RSI", 30.0)
SHORT_MIN_EMA_DIST: float = _env_float("SHORT_MIN_EMA_DIST", -10.0)
SHORT_MIN_SUPPORT_PROX: float = _env_float("SHORT_MIN_SUPPORT_PROX", 0.35)
SHORT_MIN_MACRO_STRETCH: float = _env_float("SHORT_MIN_MACRO_STRETCH", -5.0)

LONG_MIN_RSI: float = _env_float("LONG_MIN_RSI", 48.0)
LONG_MAX_RSI: float = _env_float("LONG_MAX_RSI", 68.0)
LONG_MIN_EMA_DIST: float = _env_float("LONG_MIN_EMA_DIST", 0.0)
LONG_MAX_EMA_DIST: float = _env_float("LONG_MAX_EMA_DIST", 6.0)
LONG_MIN_ADX: float = _env_float("LONG_MIN_ADX", 20.0)
LONG_MAX_MACRO_STRETCH: float = _env_float("LONG_MAX_MACRO_STRETCH", 3.5)
BULL_LONG_MAX_EMA_DIST: float = _env_float("BULL_LONG_MAX_EMA_DIST", 9.5)
BULL_LONG_MAX_RSI: float = _env_float("BULL_LONG_MAX_RSI", 74.0)
BULL_LONG_MAX_MACRO_STRETCH: float = _env_float("BULL_LONG_MAX_MACRO_STRETCH", 5.5)
FENIX_LONG_MIN_EMA_DIST: float = _env_float("FENIX_LONG_MIN_EMA_DIST", -1.5)
FENIX_LONG_MIN_MACRO_STRETCH: float = _env_float("FENIX_LONG_MIN_MACRO_STRETCH", -4.0)

ENABLE_DIRECTIONAL_COOLDOWN_V2: bool = _env_bool("ENABLE_DIRECTIONAL_COOLDOWN_V2", True)
COOLDOWN_POST_TP_HOURS: float = _env_float("COOLDOWN_POST_TP_HOURS", 6.0)
COOLDOWN_POST_SL_HOURS: float = _env_float("COOLDOWN_POST_SL_HOURS", 2.0)
COOLDOWN_PULLBACK_MAX_EMA_DIST: float = _env_float("COOLDOWN_PULLBACK_MAX_EMA_DIST", 3.5)
COOLDOWN_PULLBACK_RSI_MIN: float = _env_float("COOLDOWN_PULLBACK_RSI_MIN", 40.0)
COOLDOWN_PULLBACK_RSI_MAX: float = _env_float("COOLDOWN_PULLBACK_RSI_MAX", 60.0)
COOLDOWN_PULLBACK_MIN_ELAPSED_MINUTES: float = _env_float("COOLDOWN_PULLBACK_MIN_ELAPSED_MINUTES", 90.0)

ENABLE_DYNAMIC_BE_V2: bool = _env_bool("ENABLE_DYNAMIC_BE_V2", True)
BE_TRIGGER_PCT: float = _env_float("BE_TRIGGER_PCT", 3.2)
BE_TRIGGER_R: float = _env_float("BE_TRIGGER_R", 0.55)
BE_SL_OFFSET_PCT: float = _env_float("BE_SL_OFFSET_PCT", 0.25)
BE_L2_TRIGGER_PCT: float = _env_float("BE_L2_TRIGGER_PCT", 4.8)
BE_L2_TRIGGER_R: float = _env_float("BE_L2_TRIGGER_R", 0.80)
BE_L2_PARTIAL_RATIO: float = _env_float("BE_L2_PARTIAL_RATIO", 0.40)
BE_L2_SL_OFFSET_PCT: float = _env_float("BE_L2_SL_OFFSET_PCT", 2.5)
BE_BULL_LONG_TRIGGER_R: float = _env_float("BE_BULL_LONG_TRIGGER_R", 0.75)
BE_BULL_LONG_TRIGGER_PCT: float = _env_float("BE_BULL_LONG_TRIGGER_PCT", 4.0)
BE_BULL_LONG_SL_OFFSET_PCT: float = _env_float("BE_BULL_LONG_SL_OFFSET_PCT", 0.25)

ENABLE_EWMAC_AGE_GUARD: bool = _env_bool("ENABLE_EWMAC_AGE_GUARD", True)
EWMAC_MIN_HOLD_HOURS: float = _env_float("EWMAC_MIN_HOLD_HOURS", 4.0)
EWMAC_BYPASS_LOSS_PCT: float = _env_float("EWMAC_BYPASS_LOSS_PCT", -1.2)

GHOST_SWEEPER_GRACE_SECONDS: int = _env_int("GHOST_SWEEPER_GRACE_SECONDS", 180)
GHOST_SWEEPER_CONFIRM_CYCLES: int = _env_int("GHOST_SWEEPER_CONFIRM_CYCLES", 2)


def get_dynamic_regime_m2_config() -> dict[str, Any]:
    """Retorna la configuración activa del clasificador de régimen M2 desde SSOT."""
    return {
        "ENABLE_DYNAMIC_REGIME_M2": ENABLE_DYNAMIC_REGIME_M2,
        "REGIME_BULL_MIN_BREADTH": REGIME_BULL_MIN_BREADTH,
        "REGIME_PANIC_VETO_THRESHOLD": REGIME_PANIC_VETO_THRESHOLD,
    }


def get_filter_v2_config() -> dict[str, Any]:
    """Retorna la configuración activa de filtros cuantitativos V2 desde SSOT."""
    return {
        "ENABLE_DYNAMIC_REGIME_M2": ENABLE_DYNAMIC_REGIME_M2,
        "ENABLE_VAM_FILTERS_V2": ENABLE_VAM_FILTERS_V2,
        "FILTER_V2_SHADOW_MODE": FILTER_V2_SHADOW_MODE,
        "FILTER_V2_APPLY_LONG_TO_FENIX": FILTER_V2_APPLY_LONG_TO_FENIX,
        "SHORT_MIN_RSI": SHORT_MIN_RSI,
        "SHORT_MIN_EMA_DIST": SHORT_MIN_EMA_DIST,
        "SHORT_MIN_SUPPORT_PROX": SHORT_MIN_SUPPORT_PROX,
        "SHORT_MIN_MACRO_STRETCH": SHORT_MIN_MACRO_STRETCH,
        "LONG_MIN_RSI": LONG_MIN_RSI,
        "LONG_MAX_RSI": LONG_MAX_RSI,
        "LONG_MIN_EMA_DIST": LONG_MIN_EMA_DIST,
        "LONG_MAX_EMA_DIST": LONG_MAX_EMA_DIST,
        "LONG_MIN_ADX": LONG_MIN_ADX,
        "LONG_MAX_MACRO_STRETCH": LONG_MAX_MACRO_STRETCH,
        "BULL_LONG_MAX_EMA_DIST": BULL_LONG_MAX_EMA_DIST,
        "BULL_LONG_MAX_RSI": BULL_LONG_MAX_RSI,
        "BULL_LONG_MAX_MACRO_STRETCH": BULL_LONG_MAX_MACRO_STRETCH,
        "FENIX_LONG_MIN_EMA_DIST": FENIX_LONG_MIN_EMA_DIST,
        "FENIX_LONG_MIN_MACRO_STRETCH": FENIX_LONG_MIN_MACRO_STRETCH,
    }


def get_cooldown_v2_config() -> dict[str, Any]:
    """Retorna la configuración activa de cooldown direccional V2 desde SSOT."""
    return {
        "ENABLE_DIRECTIONAL_COOLDOWN_V2": ENABLE_DIRECTIONAL_COOLDOWN_V2,
        "COOLDOWN_POST_TP_HOURS": COOLDOWN_POST_TP_HOURS,
        "COOLDOWN_POST_SL_HOURS": COOLDOWN_POST_SL_HOURS,
        "COOLDOWN_PULLBACK_MAX_EMA_DIST": COOLDOWN_PULLBACK_MAX_EMA_DIST,
        "COOLDOWN_PULLBACK_RSI_MIN": COOLDOWN_PULLBACK_RSI_MIN,
        "COOLDOWN_PULLBACK_RSI_MAX": COOLDOWN_PULLBACK_RSI_MAX,
        "COOLDOWN_PULLBACK_MIN_ELAPSED_MINUTES": COOLDOWN_PULLBACK_MIN_ELAPSED_MINUTES,
    }


def get_be_v2_config() -> dict[str, Any]:
    """Retorna la configuración activa de Break-Even dinámico híbrido V2 desde SSOT."""
    return {
        "ENABLE_DYNAMIC_REGIME_M2": ENABLE_DYNAMIC_REGIME_M2,
        "REGIME_PANIC_VETO_THRESHOLD": REGIME_PANIC_VETO_THRESHOLD,
        "ENABLE_DYNAMIC_BE_V2": ENABLE_DYNAMIC_BE_V2,
        "BE_TRIGGER_PCT": BE_TRIGGER_PCT,
        "BE_TRIGGER_R": BE_TRIGGER_R,
        "BE_SL_OFFSET_PCT": BE_SL_OFFSET_PCT,
        "BE_L2_TRIGGER_PCT": BE_L2_TRIGGER_PCT,
        "BE_L2_TRIGGER_R": BE_L2_TRIGGER_R,
        "BE_L2_PARTIAL_RATIO": BE_L2_PARTIAL_RATIO,
        "BE_L2_SL_OFFSET_PCT": BE_L2_SL_OFFSET_PCT,
        "BE_BULL_LONG_TRIGGER_R": BE_BULL_LONG_TRIGGER_R,
        "BE_BULL_LONG_TRIGGER_PCT": BE_BULL_LONG_TRIGGER_PCT,
        "BE_BULL_LONG_SL_OFFSET_PCT": BE_BULL_LONG_SL_OFFSET_PCT,
    }


def get_ewmac_guard_config() -> dict[str, Any]:
    """Retorna la configuración activa de la guardia EWMAC < 4h desde SSOT."""
    return {
        "ENABLE_EWMAC_AGE_GUARD": ENABLE_EWMAC_AGE_GUARD,
        "EWMAC_MIN_HOLD_HOURS": EWMAC_MIN_HOLD_HOURS,
        "EWMAC_BYPASS_LOSS_PCT": EWMAC_BYPASS_LOSS_PCT,
    }


def get_ghost_sweeper_config() -> dict[str, int]:
    """Retorna la configuración activa anti-falsos-fantasmas del Sweeper desde SSOT."""
    return {
        "GHOST_SWEEPER_GRACE_SECONDS": GHOST_SWEEPER_GRACE_SECONDS,
        "GHOST_SWEEPER_CONFIRM_CYCLES": GHOST_SWEEPER_CONFIRM_CYCLES,
    }



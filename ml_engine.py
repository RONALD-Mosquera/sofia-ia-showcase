"""
Motor de ML predictivo para calcular la probabilidad de supervivencia (Survival Rate)
de una señal y modular dinámicamente el multiplicador de tamaño de posición.

ARQUITECTURA INSTITUCIONAL BULLETPROOF (MLOps):
- SSOT Feature Extractor: extract_ml_features() con saneamiento safe_compute() anti-NaN/Inf.
- Mapeo Ordinal Denso: STRATEGY_MAP para cortes limpios en árboles de decisión.
- Sandbox 100% en RAM: fit_survival_model() permite entrenamiento sin tocar disco.
- Inyección de Dependencias: predict_survival_probability() acepta model_instance en RAM.
- Regularización estricta: max_depth=3, min_samples_leaf=5, n_estimators=100, random_state=42.
- Umbral Muestral Mínimo: 100 trades reales antes de modular riesgo (fallback neutral 1.0x).
"""
import asyncio
import gc
import hashlib
import json
import logging
import math
import multiprocessing as mp
import os
import threading
import uuid
import warnings
from concurrent.futures import ProcessPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import joblib
import numpy as np
import pyarrow.feather as feather
from sklearn.ensemble import RandomForestClassifier

from strategy_params import (
    ACTIVE_STRATEGIES,
    IA_CONFIG,
    ML_MODEL_MAX_AGE_DAYS,
    ML_SIZING_MAX_MULT,
    ML_SIZING_MIN_MULT,
    STRATEGY_CONFIG,
    get_strategy_id,
)
from utils.mlops_lock import (
    OFFLINE_MLOPS_LOCK,
    shutdown_process_pool_sync,
    unlink_feather_sync,
)
from utils.mlops_lock import (
    get_offline_mlops_lock as get_offline_mlops_lock,
)
from utils.throttle import Throttle, warn_throttled

# El executor de procesos se instancia de forma local para evitar corrupciones de estado (BrokenProcessPool).

warnings.filterwarnings("ignore", category=Warning, module="sklearn.*")

logger = logging.getLogger(__name__)


def _resolve_model_path() -> str:
    """Resuelve ruta canónica ML priorizando ML_MODEL_PATH y montaje /data/history."""
    env_model_path = os.getenv("ML_MODEL_PATH", "").strip()
    if env_model_path:
        env_path = Path(env_model_path)
        env_path.parent.mkdir(parents=True, exist_ok=True)
        return str(env_path)
    durable_base = "/data/history"
    if os.path.exists(durable_base) and os.path.ismount(durable_base) and os.access(durable_base, os.W_OK):
        durable_dir = Path(durable_base) / "models"
        durable_dir.mkdir(parents=True, exist_ok=True)
        return str(durable_dir / "survival_model.joblib")
    return str(Path(__file__).resolve().parent / "models" / "survival_model.joblib")


# Ruta canónica del modelo persistido en disco
_MODEL_PATH = _resolve_model_path()

# Número mínimo de trades históricos cerrados para proceder con el reentrenamiento.
# Si hay menos, se usa el multiplicador neutral (0.5 + 0.5 = 1.0x) hasta acumular más datos.
_MIN_TRADES_FOR_TRAINING = IA_CONFIG.get("ML_MIN_TRADES_TRAIN", 100)

# [P2] GUARDRAIL ROC-AUC (Parche Forense Bug Crítico #2)
# Un modelo con AUC < umbral invierte matemáticamente la señal predictiva.
# Por debajo de este valor el modelo es RECHAZADO y no se persiste en disco.
# Umbral: 0.55 (Margen robusto determinado empíricamente en producción).
ML_MIN_AUC_THRESHOLD: float = 0.55

# Features en orden estricto — deben coincidir entre entrenamiento e inferencia.
_FEATURE_NAMES = ["src_code", "momentum_cvd", "ema_slow_dist", "atr_vol"]

# ── [P0-4 FIX 2026-09-10] Presupuestos DUROS para los pools efímeros de ML ────────────────
# Antes NINGUNO de los dos pools de este módulo tenía timeout: un hijo colgado retenía el
# único slot y el trabajo se encolaba en silencio, mientras `shutdown(wait=False)` dejaba
# vivo al proceso (medido: `is_alive()=True` tras el reciclado).
#   • ENTRENAMIENTO: RandomForest(100) + cross_val_score(3) sobre ~2.300 muestras ⇒ ~60 s
#     medidos en el VPS; 600 s da un margen de 10× sin bloquear el turno de nadie.
#   • SIMULACIÓN walk-forward: barrido multi-símbolo de 45 días sobre 37 activos ⇒ el paso
#     más caro del sistema; 900 s es el mismo presupuesto que ya usa `auto_calibrate`.
_ML_POOL_BUDGET_SECONDS: float = float(os.getenv("ML_POOL_BUDGET_SECONDS", "600.0"))
_ML_SIM_POOL_BUDGET_SECONDS: float = float(os.getenv("ML_SIM_POOL_BUDGET_SECONDS", "900.0"))

# Variable global para Caché en Memoria RAM (Fase 1)
_CACHED_MODEL: dict[str, Any] | None = None
# 🛡️ [FIX P0-A] RLock para proteger _CACHED_MODEL de race conditions durante hot-reload.
# threading.RLock (re-entrante) es compatible con contextos síncronos y async-to-thread.
# Previene que predict_survival_probability() lea un dict parcialmente construido
# mientras retrain_survival_model() escribe el nuevo modelo.
_CACHED_MODEL_RLOCK: threading.RLock = threading.RLock()
_STALE_MODEL_KEY: tuple[str, float] | None = None
_ml_stale_throttle: Throttle = Throttle(3600.0)




def safe_compute(
    value: Any,
    default: float = 0.0,
    min_val: float | None = None,
    max_val: float | None = None
) -> float:
    """
    Convierte de forma segura NaNs, Infs o None a un float acotado y limpio.
    Previene caídas de scikit-learn y protege ante precios sub-satoshi o desconexiones.
    """
    try:
        if value is None:
            return default
        f_val = float(value)
        if np.isnan(f_val) or np.isinf(f_val):
            return default
        clean_val = float(np.nan_to_num(f_val, nan=default, posinf=default, neginf=default))
        if min_val is not None or max_val is not None:
            low = min_val if min_val is not None else -np.inf
            high = max_val if max_val is not None else np.inf
            return float(np.clip(clean_val, low, high))
        return clean_val
    except (ValueError, TypeError):
        return default


def extract_ml_features(
    strategy_name: str,
    price: float,
    ema_slow: float | None = None,
    momentum: float = 0.0,
    atr: float | None = None,
    *,
    ema_4h: float | None = None
) -> dict[str, float]:
    """
    Extractor canónico (SSOT) de features para ML.
    Garantiza consistencia absoluta (cero Train-Serve Skew) entre backtest,
    optimización, generador de señales y enrutador L1.
    Soporta ema_4h como alias backward-compatible para ema_slow.
    """
    effective_ema = ema_slow if ema_slow is not None else ema_4h
    from strategy_params import STRATEGY_CONFIG
    _strat_cfg = STRATEGY_CONFIG.get(strategy_name, STRATEGY_CONFIG.get("Vam_elite", {}))
    atr_fallback = float(_strat_cfg.get("ATR_FALLBACK_PCT", 0.015))
    
    p = safe_compute(price, default=0.0, min_val=0.0)
    ema = safe_compute(effective_ema, default=p, min_val=0.0)
    mom = safe_compute(momentum, default=0.0)
    atr_v = safe_compute(atr, default=(p * atr_fallback if p > 0 else 0.0), min_val=0.0)

    ema_dist_pct = safe_compute(((p - ema) / ema * 100.0) if ema > 0 else 0.0, default=0.0, min_val=-100.0, max_val=500.0)
    atr_vol = safe_compute((atr_v / p) if p > 0 else atr_fallback, default=atr_fallback, min_val=0.0001, max_val=1.0)

    return {
        "src_code": get_strategy_id(strategy_name),
        "momentum_cvd": mom,
        "ema_slow_dist": ema_dist_pct,
        "atr_vol": atr_vol,
        # Backward-compatibility aliases
        "cvd_60": mom,
        "ema_4h_dist": ema_dist_pct,
    }


def _set_cached_model(payload: dict[str, Any] | None) -> None:
    """Actualiza atómicamente _CACHED_MODEL en RAM bajo _CACHED_MODEL_RLOCK."""
    global _CACHED_MODEL, _STALE_MODEL_KEY
    with _CACHED_MODEL_RLOCK:
        _CACHED_MODEL = payload
        _STALE_MODEL_KEY = None


def _is_model_stale(payload: Any, model_path: str, *, check_disk_mtime: bool = False) -> bool:
    """Verifica si el modelo ML excede ML_MODEL_MAX_AGE_DAYS usando trained_at o mtime legacy."""
    trained_dt: datetime | None = None
    if isinstance(payload, dict) and payload.get("trained_at"):
        try:
            parsed = datetime.fromisoformat(str(payload["trained_at"]))
            trained_dt = parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)
        except (ValueError, TypeError):
            trained_dt = None
    if trained_dt is None and check_disk_mtime and os.path.exists(model_path):
        try:
            trained_dt = datetime.fromtimestamp(os.path.getmtime(model_path), tz=UTC)
        except OSError:
            trained_dt = None
    if trained_dt is None:
        return False
    age_days = (datetime.now(UTC) - trained_dt).total_seconds() / 86400.0
    if age_days > ML_MODEL_MAX_AGE_DAYS:
        warn_throttled(
            _ml_stale_throttle,
            "ml_stale_model",
            f"⚠️ [ML_ENGINE] Modelo ML caducado ({age_days:.1f}d > {ML_MODEL_MAX_AGE_DAYS}d). "
            f"Degradando a multiplicador neutro (1.0x) hasta reentrenamiento.",
            ttl=3600.0,
            log=logger,
        )
        return True
    return False


def _get_or_load_model() -> dict[str, Any] | None:
    """Retorna el modelo en caché (thread-safe) si existe y es vigente, o lo carga desde disco."""
    global _CACHED_MODEL, _STALE_MODEL_KEY
    with _CACHED_MODEL_RLOCK:
        if _CACHED_MODEL is not None:
            if _is_model_stale(_CACHED_MODEL, _MODEL_PATH):
                _CACHED_MODEL = None
                return None
            return _CACHED_MODEL
        if not os.path.exists(_MODEL_PATH):
            _CACHED_MODEL = None
            _STALE_MODEL_KEY = None
            return None
        try:
            current_mtime = os.path.getmtime(_MODEL_PATH)
        except OSError:
            current_mtime = -1.0
        if _STALE_MODEL_KEY == (_MODEL_PATH, current_mtime):
            return None
        try:
            loaded = joblib.load(_MODEL_PATH)
            if _is_model_stale(loaded, _MODEL_PATH, check_disk_mtime=True):
                _CACHED_MODEL = None
                _STALE_MODEL_KEY = (_MODEL_PATH, current_mtime)
                return None
            _CACHED_MODEL = loaded
            _STALE_MODEL_KEY = None
        except Exception as e:
            logger.error(f"❌ [ML_ENGINE] Fallo crítico al cargar el modelo joblib desde {_MODEL_PATH}: {e}", exc_info=True)
            _CACHED_MODEL = None
        return _CACHED_MODEL


# ─────────────────────────────────────────────────────────────────────────────
# ENTRENAMIENTO PURO CPU-BOUND (En RAM o con guardado opcional en disco)
# ─────────────────────────────────────────────────────────────────────────────
def fit_survival_model(
    training_data: list[dict[str, Any]],
    save_to_disk: bool = False,
    model_path: str | None = None,
    min_auc_threshold: float | None = None,
) -> dict[str, Any]:
    """
    Función pura y serializable que:
    1. Construye el dataset tabular (X, y) desde los trades cerrados.
    2. Entrena un RandomForestClassifier regularizado.
    3. Si save_to_disk=True, persiste el modelo en disco y actualiza _CACHED_MODEL.
    4. Retorna dict con el modelo entrenado en RAM ("model") y estadísticas.
    """
    from sklearn.model_selection import StratifiedKFold, cross_val_score

    n_total = len(training_data)
    if n_total < _MIN_TRADES_FOR_TRAINING:
        return {
            "status": "skipped",
            "model": None,
            "reason": f"Datos insuficientes: {n_total}/{_MIN_TRADES_FOR_TRAINING} trades mínimos.",
        }

    X_rows, y_labels = [], []

    for record in training_data:
        feats = record.get("features", {})
        label = record.get("label")

        # 🛡️ Amnesia ML: Omitir registros de liquidación nuclear o cierres forzados
        reason = str(record.get("reason", "") or feats.get("reason", "") or "")
        status = str(record.get("status", "") or feats.get("status", "") or "")
        if "FORCED_PURGE" in reason or "KILL_SWITCH" in reason or "CIRCUIT_BREAKER" in reason:
            continue
        if status in ("FORCED_PURGE", "CIRCUIT_BREAKER", "KILL_SWITCH"):
            continue

        if label is None:
            continue

        trigger_source = feats.get("trigger_source", "Vam_elite")
        if trigger_source not in ACTIVE_STRATEGIES:
            continue
        try:
            src_code = get_strategy_id(trigger_source)
        except ValueError:
            continue
        momentum_val = safe_compute(feats.get("momentum_cvd", feats.get("cvd_60", 0.0)))
        ema_dist_val = safe_compute(feats.get("ema_slow_dist", feats.get("ema_4h_dist", 0.0)))
        
        _atr_fallback = float(STRATEGY_CONFIG.get(trigger_source, {}).get("ATR_FALLBACK_PCT", 0.015))
        atr_vol = safe_compute(feats.get("atr_vol", _atr_fallback), default=_atr_fallback, min_val=0.0001, max_val=1.0)

        row = [src_code, momentum_val, ema_dist_val, atr_vol]
        X_rows.append(row)
        y_labels.append(int(label))

    X: Any = np.array(X_rows, dtype=np.float64)
    y = np.array(y_labels, dtype=np.int32)

    n_clean = len(X)
    if n_clean < _MIN_TRADES_FOR_TRAINING:
        return {
            "status": "skipped",
            "model": None,
            "reason": f"Datos limpios insuficientes: {n_clean}/{_MIN_TRADES_FOR_TRAINING} tras filtro.",
        }

    # Modelo: RandomForestClassifier regularizado anti-overfitting
    model = RandomForestClassifier(
        n_estimators=100,
        max_depth=3,
        min_samples_leaf=5,
        min_samples_split=10,
        random_state=42,
        class_weight="balanced",
    )

    cv_scores = []
    if n_clean >= 60:
        try:
            class_counts = np.bincount(y)
            min_class_count = int(min(class_counts)) if len(class_counts) >= 2 else 0
            n_splits = min(3, min_class_count)
            if n_splits >= 2:
                cv_splitter = StratifiedKFold(n_splits=n_splits, shuffle=True, random_state=42)
                cv_scores = cross_val_score(model, X, y, cv=cv_splitter, scoring="roc_auc").tolist()
        except Exception as e:
            logger.error(f"❌ [ML_ENGINE] Error en validación cruzada: {e}", exc_info=True)
            cv_scores = []

    model.fit(X, y)

    # [P2] GUARDRAIL ROC-AUC: rechazar el modelo si el AUC es inferior al umbral mínimo o no es finito.
    # Un AUC < 0.52 (o CV fallida/degenerada con cv_mean=None/NaN) indica señal sin edge — descartar.
    eff_min_auc = ML_MIN_AUC_THRESHOLD if min_auc_threshold is None else min_auc_threshold
    cv_mean = round(float(np.mean(cv_scores)), 4) if cv_scores else None
    cv_valid = cv_mean is not None and math.isfinite(cv_mean)
    if not cv_valid or (cv_mean is not None and cv_mean < eff_min_auc):
        auc_display = f"{cv_mean:.4f}" if cv_valid else "N/A"
        with _CACHED_MODEL_RLOCK:
            has_prior = _CACHED_MODEL is not None or os.path.exists(model_path or _MODEL_PATH)
        prior_msg = (
            "Se mantiene intacto el modelo anterior en disco."
            if has_prior
            else "No existe modelo previo en disco; el oráculo permanece en modo neutral (1.0x)."
        )
        logger.warning(
            f"⚠️ [ML GUARDRAIL] Modelo RECHAZADO: ROC-AUC={auc_display} < umbral={eff_min_auc}. "
            f"{prior_msg} Muestras: {n_clean} | Positivos: {int(np.sum(y))} | Negativos: {int(n_clean - np.sum(y))}."
        )
        return {
            "status": "rejected_low_auc",
            "model": None,
            "n_samples": n_clean,
            "n_positive": int(np.sum(y)),
            "n_negative": int(n_clean - np.sum(y)),
            "cv_roc_auc": cv_mean if cv_valid else None,
            "reason": f"ROC-AUC={auc_display} inferior al umbral mínimo de {eff_min_auc}.",
        }

    # 🛡️ Persistencia atómica (.tmp -> os.replace) SOLO tras superar el Guardrail
    if save_to_disk:
        target_path = model_path or _MODEL_PATH
        os.makedirs(os.path.dirname(target_path), exist_ok=True)
        tmp_target = f"{target_path}.tmp"
        try:
            joblib.dump(
                {
                    "model": model,
                    "feature_names": _FEATURE_NAMES,
                    "trained_at": datetime.now(UTC).isoformat(),
                },
                tmp_target,
            )
            os.replace(tmp_target, target_path)
            logger.info(f"✅ [ML PERSISTENCE] Modelo aprobado (ROC-AUC={cv_mean:.4f}) y persistido atómicamente en {target_path}")
        except Exception as persist_err:
            logger.error(f"❌ [ML PERSISTENCE ERROR] Error en guardado atómico: {persist_err}")
            if os.path.exists(tmp_target):
                os.remove(tmp_target)

    return {
        "status": "trained",
        "model": model,
        "n_samples": n_clean,
        "n_positive": int(np.sum(y)),
        "n_negative": int(n_clean - np.sum(y)),
        "cv_roc_auc": cv_mean,
    }


def _fit_survival_model_in_spawn(
    training_data: list[dict[str, Any]],
    model_path: str,
    min_auc_threshold: float,
) -> dict[str, Any]:
    """Entrypoint serializable en subproceso spawn para fit_survival_model."""
    res = fit_survival_model(
        training_data,
        save_to_disk=True,
        model_path=model_path,
        min_auc_threshold=min_auc_threshold,
    )
    return {k: v for k, v in res.items() if k != "model"}


def _run_walk_forward_in_spawn(
    feather_path: str,
    symbols: list[str],
    base_tf: str,
    min_auc_threshold: float,
    model_path: str,
) -> dict[str, Any]:
    """Entrypoint serializable en subproceso spawn: lee /dev/shm/*.feather, simula y entrena."""
    df_base = feather.read_feather(feather_path)
    try:
        simulated_trades = _simulate_universe_trades(df_base, symbols, base_tf)
    finally:
        del df_base
        gc.collect()
    n_trades = len(simulated_trades) if simulated_trades else 0
    if n_trades < _MIN_TRADES_FOR_TRAINING:
        return {
            "status": "skipped",
            "n_trades": n_trades,
            "reason": f"Volumen insuficiente ({n_trades}/{_MIN_TRADES_FOR_TRAINING}).",
        }
    res = fit_survival_model(
        simulated_trades,
        save_to_disk=True,
        model_path=model_path,
        min_auc_threshold=min_auc_threshold,
    )
    return {k: v for k, v in res.items() if k != "model"}


async def _load_and_cache_trained_model(result: dict[str, Any]) -> None:
    """Carga el modelo entrenado en RAM de forma no bloqueante tras éxito en spawn."""
    if "model" in result and result["model"] is not None:
        _set_cached_model({
            "model": result["model"],
            "feature_names": _FEATURE_NAMES,
            "trained_at": datetime.now(UTC).isoformat(),
        })
        return
    try:
        _set_cached_model(await asyncio.to_thread(joblib.load, _MODEL_PATH))
    except Exception as e:
        logger.error(f"❌ [ML_ENGINE] Fallo crítico al cargar el modelo joblib asíncronamente: {e}", exc_info=True)
        _set_cached_model(None)


async def _write_ml_summary_file(text: str) -> None:
    """Persiste resumen de entrenamiento en /app/api/data/quant_summary.txt fuera del loop."""
    def _write() -> None:
        data_dir = Path(__file__).parent / "api" / "data"
        data_dir.mkdir(parents=True, exist_ok=True)
        with open(data_dir / "quant_summary.txt", "w") as f:
            f.write(text)

    await asyncio.to_thread(_write)


_ML_RETRAIN_REFRESH_DAYS: float = float(os.getenv("ML_RETRAIN_REFRESH_DAYS", "7.0"))


def _compute_training_fingerprint(training_data: list[dict[str, Any]]) -> str:
    """Calcula un hash determinista SHA-256 sobre el dataset de entrenamiento."""
    payload = json.dumps(training_data, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(f"{len(training_data)}:{payload}".encode()).hexdigest()


def _retrain_meta_path(model_path: str) -> str:
    """Ruta del metadato sidecar de reentrenamiento para un modelo .joblib."""
    return f"{model_path}.meta.json"


def _should_skip_unchanged_retrain(
    training_data: list[dict[str, Any]],
    model_path: str,
) -> tuple[bool, str]:
    """Devuelve (True, fp) si el dataset y umbral no cambiaron y el registro sigue vigente."""
    data_fp = _compute_training_fingerprint(training_data)
    meta_path = _retrain_meta_path(model_path)
    if not os.path.exists(meta_path):
        return False, data_fp
    try:
        raw_text = Path(meta_path).read_text(encoding="utf-8")
        meta = json.loads(raw_text)
        if not isinstance(meta, dict) or meta.get("data_fingerprint") != data_fp:
            return False, data_fp
        if meta.get("min_auc_threshold") != ML_MIN_AUC_THRESHOLD:
            return False, data_fp
        status = meta.get("status")
        if status == "trained" and not os.path.exists(model_path):
            return False, data_fp
        if status not in ("trained", "rejected_low_auc"):
            return False, data_fp
        recorded_raw = meta.get("recorded_at")
        if not recorded_raw:
            return False, data_fp
        recorded_dt = datetime.fromisoformat(str(recorded_raw))
        if recorded_dt.tzinfo is None:
            recorded_dt = recorded_dt.replace(tzinfo=UTC)
        age_days = (datetime.now(UTC) - recorded_dt).total_seconds() / 86400.0
        if age_days >= _ML_RETRAIN_REFRESH_DAYS or age_days < -0.01:
            return False, data_fp
        return True, data_fp
    except Exception:
        return False, data_fp


def _persist_retrain_meta(model_path: str, data_fp: str, result: dict[str, Any]) -> None:
    """Persiste sidecar atómico con la huella del dataset tras entrenar o rechazar por AUC."""
    meta_path = _retrain_meta_path(model_path)
    tmp_meta = f"{meta_path}.tmp"
    payload = {
        "data_fingerprint": data_fp,
        "status": result.get("status"),
        "n_samples": result.get("n_samples"),
        "cv_roc_auc": result.get("cv_roc_auc"),
        "min_auc_threshold": ML_MIN_AUC_THRESHOLD,
        "recorded_at": datetime.now(UTC).isoformat(),
    }
    try:
        parent_dir = os.path.dirname(meta_path)
        if parent_dir:
            os.makedirs(parent_dir, exist_ok=True)
        with open(tmp_meta, "w", encoding="utf-8") as f:
            json.dump(payload, f)
        if os.path.exists(tmp_meta):
            os.replace(tmp_meta, meta_path)
    except Exception:
        if os.path.exists(tmp_meta):
            try:
                os.remove(tmp_meta)
            except OSError:
                pass


async def retrain_survival_model() -> None:
    """Pipeline de reentrenamiento en proceso spawn efímero serializado bajo OFFLINE_MLOPS_LOCK."""
    logger.debug("🧠 [ML PIPELINE] Iniciando reentrenamiento del Oráculo de Supervivencia...")
    async with OFFLINE_MLOPS_LOCK:
        try:
            from alerts.portfolio_manager import portfolio_manager

            training_data = await asyncio.to_thread(portfolio_manager.get_ml_training_data_all)
            n_records = len(training_data) if training_data else 0
            if n_records < _MIN_TRADES_FOR_TRAINING:
                logger.debug(f"⚠️ [ML PIPELINE] Reentrenamiento omitido: {n_records}/{_MIN_TRADES_FOR_TRAINING} trades mínimos.")
                return

            skip_retrain, data_fp = await asyncio.to_thread(_should_skip_unchanged_retrain, training_data, _MODEL_PATH)
            if skip_retrain:
                logger.info(
                    f"⏭️ [ML PIPELINE] Dataset sin cambios ({n_records} trades, fp={data_fp[:12]}). "
                    "Omitiendo ProcessPoolExecutor."
                )
                return

            pool = ProcessPoolExecutor(max_workers=1, mp_context=mp.get_context("spawn"))
            completed_cleanly = False
            try:
                result = await _call_pool_with_budget(
                    pool, _fit_survival_model_in_spawn, training_data, _MODEL_PATH, ML_MIN_AUC_THRESHOLD,
                    timeout=_ML_POOL_BUDGET_SECONDS,
                )
                completed_cleanly = True
            finally:
                try:
                    await asyncio.to_thread(shutdown_process_pool_sync, pool, completed_cleanly, 0.5, "ML POOL")
                except Exception:
                    shutdown_process_pool_sync(pool, completed_cleanly, 0.5, "ML POOL")

            if result.get("status") == "trained":
                await _load_and_cache_trained_model(result)
                await asyncio.to_thread(_persist_retrain_meta, _MODEL_PATH, data_fp, result)
                logger.info(
                    f"✅ [ML PIPELINE] Modelo entrenado. Muestras: {result['n_samples']} | ROC-AUC: {result.get('cv_roc_auc', 'N/A')}"
                )
                await _write_ml_summary_file(
                    f"Oráculo de Supervivencia Re-entrenado Exitosamente. Muestras: {result['n_samples']} | ROC-AUC: {result.get('cv_roc_auc', 'N/A')}"
                )
            elif result.get("status") == "rejected_low_auc":
                await asyncio.to_thread(_persist_retrain_meta, _MODEL_PATH, data_fp, result)
                logger.warning(f"⚠️ [ML PIPELINE GUARDRAIL] Reentrenamiento rechazado: {result.get('cv_roc_auc', 'N/A')} < {ML_MIN_AUC_THRESHOLD}.")
            else:
                logger.debug(f"⚠️ [ML PIPELINE] Reentrenamiento omitido: {result.get('reason')}")
        except Exception as e:
            logger.error(f"❌ [ML PIPELINE CRÍTICO] Error en el pipeline de reentrenamiento: {e}", exc_info=True)


# ─────────────────────────────────────────────────────────────────────────────
# MÓDULO DE INFERENCIA EN TIEMPO REAL (0-Leakage)
# ─────────────────────────────────────────────────────────────────────────────
def predict_survival_probability(
    trigger_source: str,
    momentum_cvd: float | None = None,
    ema_slow_dist: float | None = None,
    atr_vol: float = 0.015,
    model_instance: Any | None = None,
    *,
    cvd_60: float | None = None,
    ema_4h_dist: float | None = None,
) -> float:
    """
    Predice la probabilidad de supervivencia (éxito) de una señal en tiempo real.
    Permite inyección opcional de instancia en RAM (model_instance) para simulaciones.
    Soporta argumentos posicionales y kwargs legacy (cvd_60, ema_4h_dist).

    Retorna un float en [0.0, 1.0]:
    - 0.5 si el modelo no existe aún (fallback neutral → multiplicador = 1.0x).
    - La probabilidad real de la clase 1 (trade ganador) si el modelo está entrenado.
    """
    model_obj = None

    if model_instance is not None:
        if isinstance(model_instance, dict) and "model" in model_instance:
            model_obj = model_instance["model"]
        else:
            model_obj = model_instance
    else:
        cached = _get_or_load_model()
        if cached is not None:
            model_obj = cached["model"] if isinstance(cached, dict) and "model" in cached else cached

    if model_obj is None:
        return 0.5

    try:
        eff_mom = momentum_cvd if momentum_cvd is not None else (cvd_60 if cvd_60 is not None else 0.0)
        eff_ema_dist = ema_slow_dist if ema_slow_dist is not None else (ema_4h_dist if ema_4h_dist is not None else 0.0)

        src_code = get_strategy_id(trigger_source)
        clean_mom = safe_compute(eff_mom)
        clean_ema_dist = safe_compute(eff_ema_dist)
        clean_atr_vol = safe_compute(atr_vol, default=float(STRATEGY_CONFIG.get(trigger_source, {}).get("ATR_FALLBACK_PCT", 0.015)), min_val=0.0001, max_val=1.0)

        # Construir vector de features en el orden exacto de entrenamiento
        X = np.array([[src_code, clean_mom, clean_ema_dist, clean_atr_vol]], dtype=np.float64)

        estimator: Any = model_obj
        probs = estimator.predict_proba(X)[0]
        return float(probs[1]) if len(probs) > 1 else 0.5

    except Exception as e:
        logger.warning(f"⚠️ [ML PRED] Fallo prediciendo supervivencia: {e}", exc_info=True)
        return 0.5


# ─────────────────────────────────────────────────────────────────────────────
# MÓDULO DE ENTRENAMIENTO DINÁMICO ASÍNCRONO (Walk-Forward Retraining / Fase 0)
# ─────────────────────────────────────────────────────────────────────────────
def _simulate_universe_trades(df_base, symbols, base_tf) -> list:
    """
    Función síncrona CPU-bound que ejecuta la simulación sobre el universo
    de activos usando el motor de backtesting unificado.
    """
    from scanner.backtest_unified import simulate_backtest

    all_trades = []
    for sym in symbols:
        try:
            res = simulate_backtest(
                df_base,
                symbol=sym,
                target_strategy="ALL",
                use_ml=False,
                use_lorentzian=False
            )
            if res:
                all_trades.extend(res)
        except Exception as e:
            logger.warning(f"⚠️ [WALK-FORWARD] Error simulando {sym}: {e}")
    return all_trades


async def _call_pool_with_budget(pool, fn, *args, timeout: float):
    """
    [P0-4 FIX 2026-09-10] Ejecuta `fn` en el pool con presupuesto DURO, SIN cerrar el pool.

    El cierre y la limpieza de hijos los hace `_shutdown_pool_hard()`: separar ambas
    responsabilidades permite encadenar varios pasos sobre el MISMO pool (el walk-forward
    encadena simulación → entrenamiento) sin cerrarlo entre medias.
    """
    loop = asyncio.get_running_loop()
    try:
        return await asyncio.wait_for(loop.run_in_executor(pool, fn, *args), timeout=timeout)
    except TimeoutError:
        logger.error(
            f"⏱️ [ML POOL] Worker excedió {timeout:.0f}s: se reciclará el pool "
            f"(el hijo puede seguir vivo consumiendo el único core)."
        )
        raise


async def run_walk_forward_retraining(days_history: int = 45) -> None:
    """Walk-Forward Optimization en spawn efímero vía /dev/shm/*.feather bajo OFFLINE_MLOPS_LOCK."""
    async with OFFLINE_MLOPS_LOCK:
        await _run_walk_forward_retraining_unlocked(days_history=days_history)


async def _run_walk_forward_retraining_unlocked(days_history: int = 45) -> None:
    """Cuerpo de Walk-Forward ejecutado bajo OFFLINE_MLOPS_LOCK (0 MiB retenidos en padre)."""
    logger.debug("⏳ [WALK-FORWARD] Iniciando pre-entrenamiento dinámico en background (Fase 0)...")
    feather_path: str | None = None
    try:
        from scanner.backtest_unified import load_sector_data

        base_tf = '1m' if days_history <= 7 else '15m'
        df_base = await load_sector_data('ALL', days_history=days_history)
        if df_base.empty:
            logger.warning("⚠️ [WALK-FORWARD] Fallo en la descarga de datos históricos. Se conserva el modelo actual.")
            return

        symbols = list(df_base['symbol'].unique())
        feather_path = f"/dev/shm/sofia_ml_wf_{os.getpid()}_{uuid.uuid4().hex[:8]}.feather"
        await asyncio.to_thread(feather.write_feather, df_base, feather_path)
        del df_base
        await asyncio.to_thread(gc.collect)
        logger.debug(f"⏳ [WALK-FORWARD] Datos listos para {len(symbols)} activos. Despachando spawn efímero...")

        pool = ProcessPoolExecutor(max_workers=1, mp_context=mp.get_context("spawn"))
        completed_cleanly = False
        try:
            result = await _call_pool_with_budget(
                pool,
                _run_walk_forward_in_spawn,
                feather_path,
                symbols,
                base_tf,
                ML_MIN_AUC_THRESHOLD,
                _MODEL_PATH,
                timeout=_ML_SIM_POOL_BUDGET_SECONDS,
            )
            completed_cleanly = True
        finally:
            try:
                await asyncio.to_thread(shutdown_process_pool_sync, pool, completed_cleanly, 0.5, "ML POOL")
            except Exception:
                shutdown_process_pool_sync(pool, completed_cleanly, 0.5, "ML POOL")

        if result.get("status") == "trained":
            await _load_and_cache_trained_model(result)
            logger.info(
                f"✅ [WALK-FORWARD] Hot-Reload completado exitosamente. "
                f"Muestras: {result['n_samples']} | "
                f"Positivos: {result['n_positive']} | "
                f"Negativos: {result['n_negative']} | "
                f"ROC-AUC (CV 3-fold): {result.get('cv_roc_auc', 'N/A')}"
            )
            await _write_ml_summary_file(
                f"Walk-Forward Retraining (Fase 0) Exitoso.\n"
                f"Muestras: {result['n_samples']} | Positivos: {result['n_positive']} | "
                f"Negativos: {result['n_negative']} | ROC-AUC: {result.get('cv_roc_auc', 'N/A')}\n"
            )
        elif result.get("status") == "rejected_low_auc":
            logger.warning(
                f"⚠️ [WALK-FORWARD GUARDRAIL] Modelo rechazado por AUC insuficiente: "
                f"{result.get('cv_roc_auc', 'N/A')} < {ML_MIN_AUC_THRESHOLD}. "
                f"El modelo anterior sigue activo."
            )
        else:
            logger.warning(f"⚠️ [WALK-FORWARD] Entrenamiento omitido: {result.get('reason')}")

    except Exception as e:
        logger.error(f"❌ [WALK-FORWARD CRÍTICO] Error en worker de Walk-Forward: {e}", exc_info=True)
    finally:
        if feather_path:
            try:
                await asyncio.to_thread(unlink_feather_sync, feather_path, "ML POOL")
            except Exception:
                unlink_feather_sync(feather_path, "ML POOL")
        try:
            from scanner.backtest_unified import clear_in_memory_cache
            clear_in_memory_cache()
        except Exception as cache_err:
            logger.debug("Error limpiando _IN_MEMORY_CACHE en Walk-Forward: %s", cache_err, exc_info=True)


def predict_trade_sizing(
    trigger_source: str,
    momentum_cvd: float | None = None,
    ema_slow_dist: float | None = None,
    atr_vol: float = 0.015,
    model_instance: Any | None = None,
    *,
    cvd_60: float | None = None,
    ema_4h_dist: float | None = None,
) -> tuple[bool, float]:
    """
    Evalúa la probabilidad de éxito y mapea asimétricamente el multiplicador de riesgo.
    Retorna (Verdict, sizing_multiplier).
    """
    model_obj = None
    if model_instance is not None:
        if isinstance(model_instance, dict) and "model" in model_instance:
            model_obj = model_instance["model"]
        else:
            model_obj = model_instance
    else:
        cached = _get_or_load_model()
        if cached is not None:
            model_obj = cached["model"] if isinstance(cached, dict) and "model" in cached else cached
            
    if model_obj is None:
        # Fallback neutral
        return True, 1.0
        
    prob = predict_survival_probability(
        trigger_source, momentum_cvd, ema_slow_dist, atr_vol, model_instance,
        cvd_60=cvd_60, ema_4h_dist=ema_4h_dist
    )
    
    # Curva continua acotada: prob <= 0.25 -> 0.75x | prob == 0.50 -> 1.00x | prob >= 0.85 -> 1.50x
    if prob >= 0.50:
        ratio = min(1.0, (prob - 0.50) / 0.35)
        mult = 1.0 + ratio * (ML_SIZING_MAX_MULT - 1.0)
    else:
        ratio = min(1.0, (0.50 - prob) / 0.25)
        mult = 1.0 - ratio * (1.0 - ML_SIZING_MIN_MULT)
    verdict = prob >= 0.50
    return verdict, round(mult, 4)

"""
scripts/auto_calibrate.py - Pipeline Offline MLOps: Calibración Paramétrica Asimétrica
Orquestador de optimización periódica de hiperparámetros con aislamiento de GIL (ProcessPoolExecutor).
"""

import argparse
import asyncio
import json
import logging
import math
import multiprocessing as mp
import os
import sys
import uuid
from collections.abc import Callable
from concurrent.futures import ProcessPoolExecutor
from concurrent.futures.process import BrokenProcessPool
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow.feather as feather

# Path setup to ensure backend modules are discoverable
backend_path = str(Path(__file__).resolve().parent.parent)
if backend_path not in sys.path:
    sys.path.insert(0, backend_path)

from scanner.backtest_unified import load_sector_data
from strategy_params import (
    ACTIVE_STRATEGIES,
    apply_calibrated_params,
    get_params_path,
    get_risk_control,
    passes_institutional_barriers,
)
from utils.mlops_lock import (
    OFFLINE_MLOPS_LOCK,
    get_offline_mlops_lock,
    shutdown_process_pool_sync,
    unlink_feather_sync,
)

_get_params_path = get_params_path  # Retrocompatibilidad para mocks en suites de pruebas

logger = logging.getLogger("auto_calibrate")
if not logger.handlers:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")

# ─── Lazy Loading Proxies para side-effects de BD ─────────────────────────────
class _LazySingletonProxy:
    __slots__ = ("_loader", "_target")

    def __init__(self, loader: Callable[[], Any]):
        object.__setattr__(self, "_loader", loader)
        object.__setattr__(self, "_target", None)

    def _resolve(self) -> Any:
        target = object.__getattribute__(self, "_target")
        if target is None:
            loader = object.__getattribute__(self, "_loader")
            target = loader()
            object.__setattr__(self, "_target", target)
        return target

    def __getattr__(self, name: str) -> Any:
        return getattr(self._resolve(), name)

    def __setattr__(self, name: str, value: Any) -> None:
        setattr(self._resolve(), name, value)

    def __delattr__(self, name: str) -> None:
        delattr(self._resolve(), name)

    def __dir__(self) -> list[str]:
        return dir(self._resolve())

    def __repr__(self) -> str:
        return repr(self._resolve())

def _load_state_manager():
    from state_manager import state_manager as _sm
    return _sm

def _load_portfolio_manager():
    from alerts.portfolio_manager import portfolio_manager as _pm
    return _pm

# Instancias registradas en globals() para LOAD_GLOBAL seguro.
# Evita conexión a BD en worker hijo (spawn) y soporta @patch en pruebas.
state_manager = _LazySingletonProxy(_load_state_manager)
portfolio_manager = _LazySingletonProxy(_load_portfolio_manager)
# ─────────────────────────────────────────────────────────────────────────────

# ─── Constantes de Silo Inmutables ───────────────────────────────────────────
SILO_CONFIG: dict[str, dict[str, Any]] = {
    "Vam_elite": {
        "sector":          "ELITE",
        "days_history":    45,           # Base 15m: Hyperliquid candleSnapshot capa a 5.000 velas/request (≈3,47 días de 1m). 45 días de 15m (4.320 velas) caben en 1 request; producción opera en 6h, no 1m.
        "download_tfs":    ["15m"],      # Base universal 15m para Hyperliquid DEX L1
        "resample_target": "6h",         # Grid Search evaluado sobre velas 6H
    },
    "Fenix_elite": {
        "sector":          "FENIX",
        "days_history":    90,          # 90d de 1h = 2,160 velas (<= 5,000 cap L1)
        "download_tfs":    ["1h"],      # Evita el techo de 52d en 15m y aporta muestra estadística válida
        "resample_target": "1h",
    },
}


def _safe_metric_float(val: Any, default: float = 0.0) -> float:
    """Extrae y sanitiza un número flotante, manejando None, strings, NaN e Inf."""
    if val is None:
        return default
    try:
        f_val = float(val)
        if math.isnan(f_val) or math.isinf(f_val):
            return default
        return f_val
    except (ValueError, TypeError):
        return default


def _safe_metric_int(val: Any, default: int = 0) -> int:
    """Extrae y sanitiza un número entero de forma segura."""
    if val is None:
        return default
    try:
        f_val = float(val)
        if math.isnan(f_val) or math.isinf(f_val):
            return default
        return int(f_val)
    except (ValueError, TypeError):
        return default


def _run_grid_search_in_process(
    strategy_name: str,
    df_or_feather_path: Any,
    cfg: dict[str, Any],
    dry_run: bool = False,
) -> list[dict[str, Any]]:
    """
    Función pura y serializable en spawn. Lee de /dev/shm si es ruta, o usa el DataFrame directo.
    """
    # 🛡️ FIX P2: Prioridad baja en kernel Linux para no canibalizar el Event Loop en VPS de 1 vCPU
    try:
        os.nice(15)
    except Exception:
        pass

    os.environ["TQDM_DISABLE"] = "1"  # Supresión de logs interactivos

    import sys
    from pathlib import Path

    backend_path = str(Path(__file__).resolve().parent.parent)
    if backend_path not in sys.path:
        sys.path.insert(0, backend_path)

    import pyarrow.feather as feather_mod

    from scanner.hyper_optimizer import run_optimization

    if isinstance(df_or_feather_path, pd.DataFrame):
        df_base = df_or_feather_path
    else:
        df_base = feather_mod.read_feather(df_or_feather_path)

    results = run_optimization(
        strategy_name=strategy_name,
        sector_name=cfg["sector"],
        days_history=cfg["days_history"],
        timeframe_fixed=cfg["resample_target"],
        dry_run=dry_run,
        df_base=df_base,
        override_min_pf=cfg.get("min_pf"),
        override_max_dd=cfg.get("max_dd_pct"),
        override_min_trades=cfg.get("min_trades"),
    )
    # Optimización O(1) IPC: Solo serializa el mejor candidato, preservando formato lista para tests
    return results[:1] if results else []


def _resolve_effective_barriers(
    strategy_name: str,
    override_min_pf: float | None = None,
    override_max_dd: float | None = None,
    override_min_trades: int | None = None,
) -> tuple[float, float, int, bool]:
    """Resuelve barreras efectivas e indica si hubo relajación respecto al SSOT base."""
    rc = get_risk_control(strategy_name)
    base_pf = float(rc.get("CALIBRATION_MIN_PF", 1.00))
    base_dd = float(rc.get("CALIBRATION_MAX_DD_PCT", 18.0))
    base_trades = int(rc.get("CALIBRATION_MIN_TRADES", 10))
    eff_pf = override_min_pf if override_min_pf is not None else base_pf
    eff_dd = override_max_dd if override_max_dd is not None else base_dd
    eff_trades = override_min_trades if override_min_trades is not None else base_trades
    is_relaxed = (eff_pf < base_pf) or (eff_dd > base_dd) or (eff_trades < base_trades)
    return eff_pf, eff_dd, eff_trades, is_relaxed


def _extract_calibration_metrics(best_result: dict[str, Any]) -> tuple[float, int, float, float, float, float]:
    """Extrae métricas seguras del mejor resultado de calibración."""
    raw_fit = best_result.get("fitness", best_result.get("score", 0.0))
    return (
        _safe_metric_float(raw_fit, 0.0),
        _safe_metric_int(best_result.get("trades", 0), 0),
        _safe_metric_float(best_result.get("pf", 0.0), 0.0),
        _safe_metric_float(best_result.get("wr", 0.0), 0.0),
        _safe_metric_float(best_result.get("max_dd", 99.0), 99.0),
        _safe_metric_float(best_result.get("pnl", 0.0), 0.0),
    )


def _build_calibration_barriers_field(
    eff_pf: float, eff_dd: float, eff_trades: int, trades: int, is_relaxed: bool
) -> dict[str, Any] | None:
    """Construye metadata calibration_barriers si hubo relajación o baja muestra."""
    if not (is_relaxed or trades < 6):
        return None
    if 4 <= trades < 6:
        return {"min_pf": round(max(eff_pf, 1.50), 4), "max_dd_pct": round(min(eff_dd, 5.0), 2), "min_trades": 4}
    return {"min_pf": round(eff_pf, 4), "max_dd_pct": round(eff_dd, 2), "min_trades": max(6, eff_trades)}


def _build_calibration_payload(
    strategy_name: str,
    best_result: dict[str, Any],
    best_params: dict[str, Any],
    override_min_pf: float | None = None,
    override_max_dd: float | None = None,
    override_min_trades: int | None = None,
) -> dict[str, Any]:
    """Construye el payload institucional de calibración con elastic DD."""
    fitness, trades, pf, wr, max_dd, pnl = _extract_calibration_metrics(best_result)
    eff_pf, eff_dd, eff_trades, is_relaxed = _resolve_effective_barriers(
        strategy_name, override_min_pf, override_max_dd, override_min_trades
    )
    calibrated_dd = max(10.0, min(round(max_dd * 1.5, 2), eff_dd))
    best_params["DD_CALIBRADO"] = calibrated_dd
    if isinstance(best_result.get("params"), dict):
        best_result["params"]["DD_CALIBRADO"] = calibrated_dd
    payload: dict[str, Any] = {
        "strategy": strategy_name, "fitness": round(fitness, 6), "trades": trades,
        "pf": round(pf, 4), "wr": round(wr, 4), "max_dd": round(max_dd, 4),
        "pnl": round(pnl, 4), "calibrated_at": datetime.now(UTC).isoformat(), "params": best_params,
    }
    barriers = _build_calibration_barriers_field(eff_pf, eff_dd, eff_trades, trades, is_relaxed)
    if barriers is not None:
        payload["calibration_barriers"] = barriers
    return payload


def _save_to_disk_atomic(path: Path, payload: dict[str, Any]) -> bool:
    """Escribe atómicamente a disco usando sufijo .tmp y os.replace."""
    tmp_path = path.with_suffix(".json.tmp")
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2)
        os.replace(tmp_path, path)
        logger.info(f"💾 [AUTO-CALIBRATE] Parámetros persistidos → {path.name}")
        return True
    except Exception as e:
        logger.error(f"❌ [AUTO-CALIBRATE] Fallo al persistir en disco {path.name}: {e}", exc_info=True)
        if tmp_path.exists():
            try:
                tmp_path.unlink(missing_ok=True)
            except Exception:
                pass
        return False


def _save_to_db_safe(strategy_name: str, payload: dict[str, Any]) -> None:
    """Persiste en PostgreSQL tolerando fallos de red/DB sin invalidar disco."""
    try:
        payload_json = json.dumps(payload, indent=2)
        portfolio_manager.save_strategy_calibration_json(strategy_name, payload_json)
    except Exception as db_err:
        logger.warning(
            f"⚠️ [AUTO-CALIBRATE] Fallo no fatal al guardar en PostgreSQL para '{strategy_name}': {db_err}"
        )


def _parse_calibration_metric(raw: Any, default: float, *, as_int: bool = False) -> float | None:
    """Convierte métrica numérica rechazando bool y no-finitos sin colapsar 0.0."""
    val_in = default if raw is None else raw
    if isinstance(val_in, bool):
        return None
    try:
        num = float(val_in)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(num):
        return None
    return float(int(num)) if as_int else num


def _is_calibration_valid(
    strategy_name: str,
    best_result: dict[str, Any],
    override_min_pf: float | None = None,
    override_max_dd: float | None = None,
    override_min_trades: int | None = None,
) -> bool:
    """Verifica si las métricas de calibración satisfacen los umbrales de riesgo institucionales."""
    best_pf = _parse_calibration_metric(best_result.get("pf"), 0.0)
    best_dd = _parse_calibration_metric(best_result.get("max_dd"), 99.0)
    best_trades_f = _parse_calibration_metric(best_result.get("trades"), 0.0, as_int=True)
    if best_pf is None or best_dd is None or best_trades_f is None:
        return False
    best_trades = int(best_trades_f)
    min_pf, max_dd, min_trades, _ = _resolve_effective_barriers(
        strategy_name, override_min_pf, override_max_dd, override_min_trades
    )
    if not passes_institutional_barriers(best_pf, best_dd, best_trades, min_pf, max_dd, min_trades):
        logger.warning(
            f"⛔ [AUTO-CALIBRATE GUARDRAIL] Calibración de '{strategy_name}' rechazada para "
            f"persistencia (PF={best_pf:.4f} < {min_pf}, DD={best_dd:.2f}% > {max_dd}%, "
            f"Trades={best_trades} < {min_trades}). Evitando envenenamiento del booter."
        )
        return False
    return True


def _persist_and_apply(
    strategy_name: str,
    best_result: dict[str, Any],
    override_min_pf: float | None = None,
    override_max_dd: float | None = None,
    override_min_trades: int | None = None,
) -> bool:
    """Persiste parámetros en disco, RAM (SSOT) y DB (tolerante a fallos)."""
    if not _is_calibration_valid(
        strategy_name,
        best_result,
        override_min_pf=override_min_pf,
        override_max_dd=override_max_dd,
        override_min_trades=override_min_trades,
    ):
        return False

    raw_params = best_result.get("params", {})
    best_params = raw_params.copy() if isinstance(raw_params, dict) else {}
    payload = _build_calibration_payload(
        strategy_name,
        best_result,
        best_params,
        override_min_pf=override_min_pf,
        override_max_dd=override_max_dd,
        override_min_trades=override_min_trades,
    )
    path = _get_params_path(strategy_name)

    if not _save_to_disk_atomic(path, payload):
        return False

    applied = apply_calibrated_params(strategy_name, best_params)
    if not applied:
        logger.warning(f"⚠️ [AUTO-CALIBRATE] apply_calibrated_params retornó False para '{strategy_name}'")

    _save_to_db_safe(strategy_name, payload)
    return True



async def run_calibration_for_strategy(
    strategy_name: str,
    dry_run: bool = False,
    override_min_pf: float | None = None,
    override_max_dd: float | None = None,
    override_min_trades: int | None = None,
) -> dict[str, Any] | None:
    """
    Ejecuta el Grid Search para un silo de estrategia en un ProcessPoolExecutor aislado.
    Libera GIL, captura OOM Killer / caídas de worker y limpia RAM de forma asíncrona.
    """
    if strategy_name not in SILO_CONFIG:
        logger.error(f"❌ [SILO] Estrategia desconocida: {strategy_name}")
        return None

    cfg = SILO_CONFIG[strategy_name].copy()
    if override_min_pf is not None:
        cfg["min_pf"] = override_min_pf
    if override_max_dd is not None:
        cfg["max_dd_pct"] = override_max_dd
    if override_min_trades is not None:
        cfg["min_trades"] = override_min_trades
        
    logger.info(f"📥 [SILO {strategy_name}] Descarga: {cfg['days_history']}d | TFs: {cfg['download_tfs']}")

    df_base: pd.DataFrame | None = None
    _sm_cal: Any = None
    try:
        from state_manager import state_manager as _imported_sm
        _sm_cal = _imported_sm
        _sm_cal.calibration_download_active = True
    except ImportError:
        _sm_cal = None
    try:
        # Paso 1: Descarga asimétrica
        df_base = await load_sector_data(
            cfg["sector"],
            days_history=cfg["days_history"],
            timeframes=cfg.get("download_tfs")
        )
    except Exception as fetch_err:
        logger.error(f"❌ [SILO {strategy_name}] Error descargando datos del sector: {fetch_err}", exc_info=True)
        return None
    finally:
        if _sm_cal is not None:
            _sm_cal.calibration_download_active = False

    if df_base is None or (isinstance(df_base, pd.DataFrame) and df_base.empty):
        logger.warning(f"⚠️ [SILO {strategy_name}] Sin datos. Abortando.")
        return {"status": "error", "fitness": 0.0, "reason": "no_data"}

    # [DEVSECOPS FIX] Salvaguarda Estadística Cuantitativa Asimétrica
    min_samples = 500 if strategy_name == "Fenix_elite" else 2500
    if len(df_base) < min_samples:
        logger.warning(f"⚠️ [SILO {strategy_name}] Insuficientes muestras ({len(df_base)} < {min_samples}).")
        return {"status": "error", "fitness": 0.0, "reason": "insufficient_samples"}

    # Paso 2: Grid Search en ProcessPoolExecutor (Bypass GIL IPC)
    feather_path = f"/dev/shm/sofia_{strategy_name}_{os.getpid()}_{uuid.uuid4().hex[:8]}.feather"
    pool: ProcessPoolExecutor | None = None
    loop = asyncio.get_running_loop()
    results: list[dict[str, Any]] | None = None
    completed_cleanly = False

    try:
        # Exportar df_base a tmpfs RAM — sin pickle IPC, y liberar RAM de inmediato
        await asyncio.to_thread(feather.write_feather, df_base, feather_path)
        del df_base
        df_base = None

        ctx = mp.get_context("spawn")
        pool = ProcessPoolExecutor(max_workers=1, mp_context=ctx)

        results = await asyncio.wait_for(
            loop.run_in_executor(
                pool,
                _run_grid_search_in_process,
                strategy_name,
                feather_path,
                cfg,
                dry_run,
            ),
            timeout=900.0
        )
        completed_cleanly = True
    except TimeoutError:
        logger.error(
            f"⏰ [AUTO-CALIBRATE] Timeout de 900s excedido en worker para '{strategy_name}'. "
            f"Terminando proceso hijo. El Event Loop continúa operativo."
        )
        return None
    except (BrokenProcessPool, MemoryError) as oom_err:
        logger.critical(
            f"🚨 [AUTO-CALIBRATE] Worker process para '{strategy_name}' falló por memoria o fue destruido (posible OOM Killer). "
            f"Grid Search abortado. Verificar RAM disponible en el VPS. Error: {oom_err}"
        )
        return None
    except Exception as worker_err:
        logger.error(
            f"❌ [AUTO-CALIBRATE] Excepción en worker process para '{strategy_name}': {worker_err}",
            exc_info=True
        )
        return None
    finally:
        # 1. Cierre ordenado / reap fuera del event loop (F-18) con fallback defensivo
        if pool is not None:
            try:
                await asyncio.to_thread(shutdown_process_pool_sync, pool, completed_cleanly, 0.2, "AUTO-CALIBRATE")
            except Exception:
                shutdown_process_pool_sync(pool, completed_cleanly, 0.2, "AUTO-CALIBRATE")

        # 2. Limpiar archivo Feather de /dev/shm (PID-tagged) fuera del event loop
        try:
            await asyncio.to_thread(unlink_feather_sync, feather_path, "AUTO-CALIBRATE")
        except Exception:
            unlink_feather_sync(feather_path, "AUTO-CALIBRATE")

        # 3. Limpieza explícita
        if df_base is not None:
            del df_base

    return results[0] if (results and len(results) > 0) else None


async def _handle_calibration_success(
    strategy_name: str,
    best: dict[str, Any],
    best_fitness: float,
    best_pf: float,
    best_dd: float,
    min_pf: float,
    max_dd_limit: float,
    curr_attempt: int = 0,
    override_min_trades: int | None = None,
) -> bool:
    """
    Gestiona la persistencia atómica, actualización de SSOT, descongelamiento
    y notificación cuando una estrategia supera las barreras institucionales.
    """
    # Sin mutación in-place: _persist_and_apply maneja DD_CALIBRADO internamente
    persisted = await asyncio.to_thread(
        _persist_and_apply,
        strategy_name,
        best,
        min_pf,
        max_dd_limit,
        override_min_trades,
    )
    if not persisted:
        logger.error(
            f"❌ [AUTO-CALIBRATE] Fallo crítico de persistencia para '{strategy_name}'. "
            f"La estrategia NO será descongelada."
        )
        return False

    # 1. Sincronizar Doberman Watchdog en RAM con el DD_CALIBRADO elástico persistido
    best_params_dict = best.get("params", {})
    calibrated_dd_final = float(best_params_dict.get("DD_CALIBRADO", best_dd))
    await state_manager.set_strategy_dd_calibrado(strategy_name, calibrated_dd_final)

    # 2. Descongelar en RAM (resetea calibration_attempt y reancla HWM a 0.0% DD)
    await state_manager.unfreeze_strategy(strategy_name)

    # 3. Persistencia en BD asegurando consistencia post-reboot
    # [P0-3 FIX 2026-09-10] Los dos booleanos se ignoraban: si la escritura en DB fallaba, la
    # estrategia quedaba ACTIVE en RAM y FROZEN en DB (brick silencioso al reiniciar). Ahora el
    # fallo se escala a CRITICAL con instrucción explícita de reconciliación.
    _db_unfrozen = await asyncio.to_thread(
        portfolio_manager.set_strategy_frozen_status,
        strategy_name,
        False,
        dd_calibrado=calibrated_dd_final  # <-- Consistencia elástica con RAM
    )
    _backoff_reset = await asyncio.to_thread(portfolio_manager.reset_calibration_backoff, strategy_name)
    if not _db_unfrozen or not _backoff_reset:
        logger.critical(
            f"🚨 [AUTO-CALIBRATE] DIVERGENCIA RAM↔DB para '{strategy_name}'. "
            f"Fallo de persistencia atómica. Ejecutando ROLLBACK en RAM para salvaguardar SSOT."
        )
        # FIX: Mantener curr_attempt para respetar el Backoff Exponencial
        await state_manager.freeze_strategy(
            strategy_name, 
            reason="CRITICAL_DB_PERSISTENCE_FAILURE", 
            attempt=curr_attempt + 1
        )
        return False

    wr_val = _safe_metric_float(best.get("wr", 0.0), 0.0)
    trades_val = _safe_metric_int(best.get("trades", 0), 0)

    logger.info(
        f"🏆 [AUTO-CALIBRATE] {strategy_name}: Superó barreras institucionales "
        f"(Score: {best_fitness:.4f} | PF: {best_pf:.2f} >= {min_pf} | DD: {best_dd:.2f}% <= {max_dd_limit}% | "
        f"WR: {wr_val:.2f}% | Trades: {trades_val}). Estrategia DESCONGELADA (ACTIVE)."
    )
    await asyncio.to_thread(
        portfolio_manager.save_inbox_message,
        f"☀️ [CALIBRACIÓN EXITOSA] {strategy_name} DESCONGELADA",
        f"Estrategia {strategy_name} completó calibración con éxito. "
        f"PF: {best_pf:.2f} | DD Calibrado: {best_dd:.2f}% | WR: {wr_val:.1f}%. Operativa normal restablecida."
    )
    return True


async def _handle_calibration_failure(
    strategy_name: str,
    best_fitness: float,
    best_pf: float,
    best_dd: float,
    min_pf: float,
    max_dd_limit: float,
    trades: int = 0,
    min_trades: int = 0,
    curr_attempt: int = 0,
) -> None:
    """
    Gestiona el protocolo de fallo, congelamiento preventivo y backoff exponencial (4h -> 8h -> 12h).
    Realiza operaciones atómicas en RAM y en DB para prevenir race conditions.
    """
    curr_state = await state_manager.get_strategy_risk_state(strategy_name)
    attempt_val = curr_attempt if curr_attempt > 0 else _safe_metric_int(curr_state.get("calibration_attempt", 0), 0)
    fail_reason = f"CALIBRATION_BARRIER_FAIL (PF={best_pf:.2f}, DD={best_dd:.2f}%, Trades={trades}/{min_trades})"

    # 1. Operación atómica en RAM
    if curr_state.get("status") != "FROZEN":
        next_attempt, next_cal_time = await state_manager.freeze_strategy(
            strategy_name,
            reason=fail_reason,
            attempt=attempt_val + 1
        )
    else:
        next_attempt, next_cal_time = await state_manager.schedule_next_calibration(
            strategy_name, attempt=attempt_val + 1, reason=fail_reason
        )

    # 2. Operación atómica en DB (UPSERT unificado)
    await asyncio.to_thread(
        portfolio_manager.set_strategy_frozen_status,
        strategy_name,
        True,
        fail_reason,
        next_attempt,
        next_cal_time
    )
    await asyncio.to_thread(
        portfolio_manager.update_calibration_metrics,
        strategy_name,
        best_pf,
        best_dd,
    )

    next_cal_str = next_cal_time.isoformat() if isinstance(next_cal_time, datetime) else str(next_cal_time)
    logger.warning(
        f"⚠️ [AUTO-CALIBRATE] {strategy_name}: Sin configuración válida "
        f"(Score: {best_fitness:.4f} | PF: {best_pf:.2f} [Min {min_pf}] | DD: {best_dd:.2f}% [Max {max_dd_limit}%] | Trades: {trades} [Min {min_trades}]). "
        f"Estrategia PERMANECE FROZEN. Próxima calibración programada para: {next_cal_str} (Intento {next_attempt})."
    )
    await asyncio.to_thread(
        portfolio_manager.save_inbox_message,
        f"🧊 [CALIBRACIÓN FALLIDA] {strategy_name} FROZEN",
        f"Estrategia {strategy_name} no superó las barreras institucionales (PF {best_pf:.2f} < {min_pf}, DD {best_dd:.2f}% > {max_dd_limit}% o Trades {trades} < {min_trades}). "
        f"Permanece congelada. Próxima calibración: {next_cal_str} (Intento {next_attempt})."
    )


def _should_preserve_active_on_low_sample(
    strategy_name: str,
    is_frozen: bool,
    is_stale_active: bool,
    force_all: bool,
    best_fitness: float,
    best_pf: float,
    best_dd: float,
    best_trades: int,
    min_pf: float,
    max_dd_limit: float,
    min_trades: int,
) -> bool:
    """Preserva una estrategia ACTIVE ante muestra insuficiente si PF, DD y fitness son válidos."""
    if is_frozen or not (is_stale_active or force_all):
        return False
    if best_fitness <= 0.0 or best_pf < min_pf or best_dd > max_dd_limit:
        return False
    if best_trades >= min_trades:
        return False
    return _get_params_path(strategy_name).exists()


def _extract_datetime_utc(val: Any) -> datetime | None:
    """Extrae datetime con timezone UTC de datetime o string ISO."""
    if isinstance(val, datetime):
        return val if val.tzinfo else val.replace(tzinfo=UTC)
    if isinstance(val, str):
        try:
            dt = datetime.fromisoformat(val)
            return dt if dt.tzinfo else dt.replace(tzinfo=UTC)
        except Exception:
            return None
    return None


def _get_days_since_calibration(strategy_name: str, curr_state: dict[str, Any] | None = None) -> float:
    """Calcula días transcurridos desde última calibración (DB o disco)."""
    now = datetime.now(UTC)
    dt = _extract_datetime_utc(curr_state.get("last_calibration_at")) if curr_state else None
    if dt:
        return max(0.0, (now - dt).total_seconds() / 86400.0)
    path = _get_params_path(strategy_name)
    if path.exists():
        try:
            with open(path, encoding="utf-8") as f:
                data = json.load(f)
            file_dt = _extract_datetime_utc(data.get("calibrated_at"))
            if not file_dt:
                file_dt = datetime.fromtimestamp(path.stat().st_mtime, tz=UTC)
            return max(0.0, (now - file_dt).total_seconds() / 86400.0)
        except Exception as read_err:
            logger.warning(f"⚠️ [AUTO-CALIBRATE] Error leyendo '{path}' en _get_days_since_calibration: {read_err}", exc_info=True)
    return float("inf")


def _get_auto_calibrate_lock() -> asyncio.Lock:
    """Retorna el candado compartido MLOps (OFFLINE_MLOPS_LOCK) por event loop."""
    return get_offline_mlops_lock()


async def run_auto_calibration(dry_run: bool = False, target_strategy: str | None = None, force_all: bool = False) -> None:
    """
    Secuencial Bi-Motor: Vam_elite (45d, 6H) → GC → Fenix_elite (45d, 1H).
    Fallo en un silo es aislado — el siguiente silo continúa.
    Aplica barreras institucionales (PF >= 1.1, DD <= 18.0%), Anti-Fakeout (panic < 4),
    y Backoff Exponencial (4h -> 8h -> 12h) en caso de fallo.
    """
    async with OFFLINE_MLOPS_LOCK:
        await _run_auto_calibration_unlocked(dry_run=dry_run, target_strategy=target_strategy, force_all=force_all)


async def _run_auto_calibration_unlocked(
    dry_run: bool = False,
    target_strategy: str | None = None,
    force_all: bool = False,
) -> None:
    """Ejecución serializada del pipeline offline MLOps bajo _get_auto_calibrate_lock()."""
    try:
        await _run_auto_calibration_body(dry_run=dry_run, target_strategy=target_strategy, force_all=force_all)
    finally:
        from scanner.backtest_unified import clear_in_memory_cache
        clear_in_memory_cache()


async def _run_auto_calibration_body(
    dry_run: bool = False,
    target_strategy: str | None = None,
    force_all: bool = False,
) -> None:
    """Cuerpo de calibración secuencial Bi-Motor ejecutado bajo candado serializado."""
    logger.info("🔬 [AUTO-CALIBRATE] ═══ Pipeline Offline MLOps iniciado ═══")
    
    # FIX: Enviar función sin evaluar (lambda) aislando la resolución lazy en hilo secundario
    await asyncio.to_thread(lambda: state_manager._resolve())
    await asyncio.to_thread(lambda: portfolio_manager._resolve())

    # 🛡️ Safe Regime Gate / Anti-Fakeout: No calibrar durante turbulencia macroeconómica
    panic_score = await state_manager.get_panic_score()
    if panic_score >= 4:
        logger.warning(
            f"⚠️ [AUTO-CALIBRATE] Pánico de mercado elevado (Panic Score: {panic_score} >= 4). "
            f"Pospone calibración de silos para evitar sobreajuste a falsos rompimientos."
        )
        return

    if target_strategy:
        silo_match = next((s for s in SILO_CONFIG if s.lower() == target_strategy.lower()), None)
        strategies = [silo_match] if silo_match else [target_strategy]
    else:
        strategies = [s for s in ACTIVE_STRATEGIES if s in SILO_CONFIG]

    for strategy_name in strategies:
        if strategy_name not in SILO_CONFIG:
            logger.warning(f"⚠️ [AUTO-CALIBRATE] Estrategia no configurada en silos: {strategy_name}")
            continue

        rc = get_risk_control(strategy_name)
        min_pf = _safe_metric_float(rc.get("CALIBRATION_MIN_PF", 1.00), 1.00)
        max_dd_limit = _safe_metric_float(rc.get("CALIBRATION_MAX_DD_PCT", 18.0), 18.0)
        min_trades = _safe_metric_int(rc.get("CALIBRATION_MIN_TRADES", 10), 10)

        # Leer curr_attempt aquí para la relajación
        curr_state = await state_manager.get_strategy_risk_state(strategy_name)
        curr_attempt = _safe_metric_int(curr_state.get("calibration_attempt", 0), 0)
        
        is_frozen = (curr_state.get("status") == "FROZEN")
        days_since_cal = await asyncio.to_thread(_get_days_since_calibration, strategy_name, curr_state)
        is_stale_active = (not is_frozen and days_since_cal >= 6.5)

        if not force_all and not is_frozen and not target_strategy and not is_stale_active:
            logger.info(
                f"⏭️ [AUTO-CALIBRATE] Omitiendo '{strategy_name}' porque está ACTIVE "
                f"(no congelada, calibrada hace {days_since_cal:.1f}d)."
            )
            continue

        if is_stale_active:
            logger.info(
                f"🔄 [AUTO-CALIBRATE] Silo '{strategy_name}' ACTIVE pero STALE "
                f"({days_since_cal:.1f}d >= 6.5d). Procediendo a auto-calibración periódica."
            )
        
        if is_frozen and not force_all:
            # [F8 FORENSIC FIX] Respetar estrictamente el backoff de enfriamiento FROZEN
            raw_next_cal = curr_state.get("next_calibration_at")
            next_cal_dt = _extract_datetime_utc(raw_next_cal) if raw_next_cal else None
            if next_cal_dt and datetime.now(UTC) < next_cal_dt:
                logger.info(
                    f"⏳ [AUTO-CALIBRATE] Silo '{strategy_name}' en backoff FROZEN "
                    f"hasta {next_cal_dt.isoformat()}. Omitiendo recalibración."
                )
                continue

            if curr_attempt >= 8:
                raw_frozen = curr_state.get("frozen_at") or curr_state.get("updated_at")
                frozen_dt = _extract_datetime_utc(raw_frozen) if raw_frozen else None
                now_utc = datetime.now(UTC)
                if frozen_dt and (now_utc - frozen_dt).total_seconds() >= 86400:
                    logger.warning(
                        f"🔄 [AUTO-CALIBRATE] Auto-reset de intentos de calibración para {strategy_name} "
                        f"(curr_attempt={curr_attempt} -> 1 tras ≥24h en FROZEN desde {frozen_dt.isoformat()})."
                    )
                    _, next_cal = await state_manager.schedule_next_calibration(strategy_name, attempt=1)
                    await asyncio.to_thread(
                        portfolio_manager.set_strategy_frozen_status,
                        strategy_name,
                        True,
                        f"AUTO_RESET_24H_FROZEN_{strategy_name}",
                        1,
                        next_cal,
                    )
                    curr_attempt = 1
                    curr_state["calibration_attempt"] = 1
                else:
                    logger.warning(
                        f"🛑 [AUTO-CALIBRATE] Suspendiendo calibración para {strategy_name} por alcanzar cap de "
                        f"{curr_attempt} fallos consecutivos. En espera de ventana macro o auto-reset (24h)."
                    )
                    await state_manager.schedule_next_calibration(strategy_name, attempt=curr_attempt)
                    continue

        if is_frozen:
            if curr_attempt >= 3:
                # Relajar PF (mínimo 1.02), Max DD (máximo +15%) y Min Trades (piso duro 4)
                pf_reduction = 0.02 * (curr_attempt - 2)
                dd_increase = 3.0 * (curr_attempt - 2)
                min_pf = max(1.02, min_pf - pf_reduction)
                max_dd_limit = min(max_dd_limit + 15.0, max_dd_limit + dd_increase)
                min_trades = min(min_trades, 4)
                
                # Relajar umbral ROC-AUC del Guardrail ML para evitar FROZEN infinito
                try:
                    import ml_engine
                    new_auc = max(0.50, 0.52 - (0.01 * (curr_attempt - 2)))
                    ml_engine.ML_MIN_AUC_THRESHOLD = new_auc
                    logger.warning(
                        f"📉 [RELAJACIÓN DINÁMICA] {strategy_name} (Intento {curr_attempt}). "
                        f"Nuevas barreras: PF>={min_pf:.2f}, DD<={max_dd_limit:.2f}%, Trades>={min_trades}, AUC>={new_auc:.2f}"
                    )
                except ImportError:
                    logger.warning(
                        f"📉 [RELAJACIÓN DINÁMICA] {strategy_name} (Intento {curr_attempt}). "
                        f"Nuevas barreras: PF>={min_pf:.2f}, DD<={max_dd_limit:.2f}%, Trades>={min_trades}"
                    )

        logger.info(
            f"⚙️  [AUTO-CALIBRATE] ── Silo: {strategy_name} "
            f"(Barreras: Min PF={min_pf:.2f}, Max DD={max_dd_limit:.2f}%, Min Trades={min_trades}) ──"
        )
        try:
            best = await run_calibration_for_strategy(
                strategy_name, 
                dry_run=dry_run, 
                override_min_pf=min_pf, 
                override_max_dd=max_dd_limit,
                override_min_trades=min_trades,
            )
            
            # Blindaje Anti-None / Salvaguarda defensiva ante fallo de datos o red
            if best is None:
                logger.warning(
                    f"⚠️ [AUTO-CALIBRATE] {strategy_name}: Calibración omitida o fallida por datos/red/worker. "
                    f"Preservando estado operativo actual y parámetros SSOT (sin congelamiento falso)."
                )
                continue

            # Ya leímos curr_state arriba para la relajación
            raw_fitness = best.get("fitness")
            if raw_fitness is None:
                raw_fitness = best.get("score")
            best_fitness = _safe_metric_float(raw_fitness, 0.0)
            best_pf = _safe_metric_float(best.get("pf"), 0.0)
            best_dd = _safe_metric_float(best.get("max_dd"), 99.0)
            best_trades = _safe_metric_int(best.get("trades"), 0)
            passes_flag = bool(best.get("passes_barriers", True))

            passed_barriers = (
                passes_flag
                and best_fitness > 0.0
                and passes_institutional_barriers(best_pf, best_dd, best_trades, min_pf, max_dd_limit, min_trades)
            )

            if passed_barriers:
                success = await _handle_calibration_success(
                    strategy_name=strategy_name,
                    best=best,  # type: ignore
                    best_fitness=best_fitness,
                    best_pf=best_pf,
                    best_dd=best_dd,
                    min_pf=min_pf,
                    max_dd_limit=max_dd_limit,
                    curr_attempt=curr_attempt,
                    override_min_trades=min_trades,
                )
                if not success:
                    # Si falló la persistencia atómica, canalizar a protocolo de fallo
                    await _handle_calibration_failure(
                        strategy_name=strategy_name,
                        best_fitness=best_fitness,
                        best_pf=best_pf,
                        best_dd=best_dd,
                        min_pf=min_pf,
                        max_dd_limit=max_dd_limit,
                        trades=best_trades,
                        min_trades=min_trades,
                        curr_attempt=curr_attempt,
                    )
            elif await asyncio.to_thread(
                _should_preserve_active_on_low_sample,
                strategy_name=strategy_name,
                is_frozen=is_frozen,
                is_stale_active=is_stale_active,
                force_all=force_all,
                best_fitness=best_fitness,
                best_pf=best_pf,
                best_dd=best_dd,
                best_trades=best_trades,
                min_pf=min_pf,
                max_dd_limit=max_dd_limit,
                min_trades=min_trades,
            ):
                logger.warning(
                    f"⏸️ [AUTO-CALIBRATE] Silo '{strategy_name}' ACTIVE con muestra insuficiente en refresco periódico "
                    f"(Trades={best_trades}/{min_trades}, PF={best_pf:.2f}, DD={best_dd:.2f}%). "
                    f"Preservando calibración vigente sin congelar."
                )
                continue
            else:
                await _handle_calibration_failure(
                    strategy_name=strategy_name,
                    best_fitness=best_fitness,
                    best_pf=best_pf,
                    best_dd=best_dd,
                    min_pf=min_pf,
                    max_dd_limit=max_dd_limit,
                    trades=best_trades,
                    min_trades=min_trades,
                    curr_attempt=curr_attempt,
                )
        except Exception as e:
            logger.error(f"❌ [AUTO-CALIBRATE] Fallo crítico en silo '{strategy_name}': {e}", exc_info=True)
    logger.info("🏁 [AUTO-CALIBRATE] ═══ Pipeline Offline MLOps completado ═══")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Pipeline Offline MLOps - Calibración Paramétrica Asimétrica")
    parser.add_argument("--dry-run", action="store_true", help="Ejecutar en modo Dry Run (rápido, menos permutaciones)")
    parser.add_argument("--strategy", type=str, default=None, help="Estrategia específica a calibrar (ej: Vam_elite, Fenix_elite)")
    parser.add_argument("--force-all", action="store_true", help="Forzar calibración en todas las estrategias, ignorando el estado ACTIVE")
    args = parser.parse_args()

    asyncio.run(run_auto_calibration(dry_run=args.dry_run, target_strategy=args.strategy, force_all=args.force_all))

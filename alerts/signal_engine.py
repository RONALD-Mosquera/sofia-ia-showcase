from concurrent.futures import ProcessPoolExecutor

"""
alerts/signal_engine.py — Orquestador jerárquico de señales

REFACTORIZACIÓN CIRUGÍA FINAL (CTO APROBADO):
- `process_single_symbol` es ahora una corutina de I/O pura.
  Descarga OHLCV, pre-fetcha config y delega TODO el análisis CPU
  a `_evaluate_symbol_cpu_bound` via ProcessPoolExecutor.
- `_evaluate_symbol_cpu_bound` es una función pura y picklable que
  corre en un Worker aislado, liberando el Event Loop al 100%.
"""
import asyncio
import datetime  # noqa: F401 -- conservado para compatibilidad de mocks legacy en tests
import functools
import inspect
import logging
import math
import os
import sys
import threading
import time
import warnings
from collections.abc import MutableMapping
from concurrent.futures.process import BrokenProcessPool
from pathlib import Path
from typing import Any

# Silenciamiento quirúrgico: atrapa Pandas4Warning y derivados emitidos por pandas_ta
# sin suprimir alertas reales de otras librerías del sistema.
warnings.filterwarnings("ignore", category=Warning, module="pandas_ta.*")

# Fix de enrutamiento para permitir ejecución suelta o por Pylance
sys.path.append(str(Path(__file__).resolve().parent.parent))

# CTO FIX: Centralizamos imports estructurales para evitar sobrecarga I/O asíncrona
from alerts.portfolio_manager import portfolio_manager
from exchange_client import get_exchange
from scanner.market_data_service import _timeframe_to_ms
from sectors import get_symbol_candle_limit, is_strategy_allowed
from state_manager import state_manager
from strategy_params import (
    ACTIVE_STRATEGIES,
    GLOBAL_MAX_TRADES,
    MAX_STRATEGY_TRADES,
    STRATEGY_CONFIG,
    export_calibrated_overrides_snapshot,
)

logger = logging.getLogger(__name__)

# 🚀 Desbloqueo CPU: max_workers=1 explícito para evitar OOM Killer en VPS de 1GB RAM
# [P0-5 FIX 2026-09-10] Contexto 'spawn' explícito (coherente con ml_engine y auto_calibrate):
# el contexto por defecto en Linux es 'fork', que hereda el estado del proceso padre y es la
# causa habitual de pools envenenados en presencia de hilos/event loops.

# [P0-5 FIX] Presupuesto de tiempo del worker: sin él, un hijo colgado retenía el único slot
# y TODOS los ciclos siguientes se encolaban, deteniendo las entradas en silencio.
_SCANNER_WORKER_TIMEOUT_SECONDS: float = 20.0
_SIGNAL_WORKER_MAX_RSS_MIB: float = float(os.getenv("SIGNAL_WORKER_MAX_RSS_MIB", "480.0"))
_TOTAL_PROCESS_MAX_RSS_MIB: float = float(os.getenv("TOTAL_PROCESS_MAX_RSS_MIB", "760.0"))
_SHARED_MEM_DIR = "/dev/shm"
_SHARED_MEM_ORPHAN_AGE_SECONDS: float = 600.0
_pool_recycle_lock = threading.Lock()
_scan_state_lock = threading.Lock()
_scan_in_flight_count: int = 0
_pending_rss_recycle_reason: str | None = None
_WORKER_APPLIED_SSOT_HASH: str | None = None
_ML_HIST_CACHE: dict[str, Any] = {"ts": 0.0, "key": None, "data": {}}
_ML_HIST_CACHE_TTL_SEC: float = 600.0


async def _fetch_ml_history_cached(symbols: list[str]) -> dict[str, Any]:
    """Obtiene historial ML por lote con caché TTL 600s invalidado por total_trades (bypass si mockeado)."""
    fn = portfolio_manager.get_ml_training_data_by_symbol
    is_mocked = hasattr(fn, "assert_called")
    cache_key = (tuple(sorted(symbols)), int(getattr(state_manager, "cached_total_trades", 0) or 0))
    now_mono = time.monotonic()
    if (
        not is_mocked
        and _ML_HIST_CACHE.get("key") == cache_key
        and (now_mono - float(_ML_HIST_CACHE.get("ts", 0.0) or 0.0)) < _ML_HIST_CACHE_TTL_SEC
    ):
        return dict(_ML_HIST_CACHE.get("data") or {})
    res = await asyncio.to_thread(fn, symbols)
    data = res if isinstance(res, dict) else {}
    if not is_mocked:
        _ML_HIST_CACHE["key"] = cache_key
        _ML_HIST_CACHE["ts"] = now_mono
        _ML_HIST_CACHE["data"] = data
    return data

import multiprocessing


def _create_process_pool() -> ProcessPoolExecutor:
    """Crea un ProcessPoolExecutor(max_workers=1) aislado con contexto spawn."""
    return ProcessPoolExecutor(max_workers=1, mp_context=multiprocessing.get_context("spawn"))


process_pool: ProcessPoolExecutor | None = (
    _create_process_pool() if multiprocessing.current_process().name == "MainProcess" else None
)


def _get_process_pool() -> ProcessPoolExecutor:
    """Retorna el ProcessPoolExecutor activo o lo inicializa bajo candado."""
    global process_pool
    if process_pool is None:
        with _pool_recycle_lock:
            if process_pool is None:
                process_pool = _create_process_pool()
    return process_pool


def _resolve_macro_atr(
    vam: dict[str, Any],
    fallback_atr_15m: float | None,
    entry: float,
    fb_pct: float,
) -> float:
    """Prioriza ATR macro (atr_value 6H / atr 1H) sobre ATR 15m con fallback seguro."""
    for key in ("atr_value", "atr"):
        raw = vam.get(key)
        if raw is not None and not isinstance(raw, bool):
            try:
                val = float(raw)
                if math.isfinite(val) and val > 0.0:
                    return val
            except (TypeError, ValueError):
                continue
    if fallback_atr_15m is not None and math.isfinite(fallback_atr_15m) and fallback_atr_15m > 0.0:
        return fallback_atr_15m
    return max(entry * fb_pct, 1e-8)


def _compute_max_slots_per_strategy(
    current_regime: str,
    risk_states: dict[str, Any],
) -> dict[str, int]:
    """Calcula cupos máximos por estrategia habilitando Extra Slots si el motor par está FROZEN."""
    from strategy_params import get_dynamic_strategy_config

    slots_map: dict[str, int] = {}
    for src in ACTIVE_STRATEGIES:
        cfg = get_dynamic_strategy_config(src, current_regime)
        base_risk = float(cfg.get("BASE_RISK", 0.01) or 0.01)
        max_heat = float(cfg.get("MAX_HEAT_PCT", 0.1))
        if max_heat <= 0.0:
            slots_map[src] = 0
            continue
        frozen_pool = 0.0
        for other in ACTIVE_STRATEGIES:
            if other != src and (risk_states.get(other) or {}).get("status") == "FROZEN":
                other_cfg = get_dynamic_strategy_config(other, current_regime)
                frozen_pool += float(other_cfg.get("MAX_HEAT_PCT", 0.10)) * 0.5
        extra_slots = round(frozen_pool / base_risk) if base_risk > 0 else 0
        raw_slots = round((max_heat + frozen_pool) / base_risk) if base_risk > 0 else 5
        slots_map[src] = min(raw_slots, GLOBAL_MAX_TRADES, MAX_STRATEGY_TRADES + extra_slots)
    return slots_map


def _remove_file_quietly(path: str, tag: str) -> None:
    """Elimina un archivo temporal Feather si existe sin propagar errores."""
    try:
        if os.path.exists(path):
            os.remove(path)
    except Exception as e:
        logger.error(f"⚠️ [RAM LEAK PREVENTED] Error eliminando feather '{path}' ({tag}): {e}")


def _recycle_process_pool(reason: str) -> bool:
    """Recicla el ProcessPoolExecutor de forma thread-safe y limpia huérfanos en /dev/shm."""
    global process_pool
    all_old_dead = True
    with _pool_recycle_lock:
        try:
            if process_pool is not None:
                procs: MutableMapping[Any, Any] | None = getattr(process_pool, '_processes', None)
                if procs:
                    for p in procs.values():
                        try:
                            p.terminate()
                            if hasattr(p, 'join'):
                                p.join(timeout=0.2)
                        except Exception:
                            pass
                        if hasattr(p, 'is_alive') and p.is_alive():
                            try:
                                p.kill()
                                if hasattr(p, 'join'):
                                    p.join(timeout=0.2)
                                if p.is_alive():
                                    all_old_dead = False
                                else:
                                    p.killed = True
                            except Exception:
                                all_old_dead = False
                process_pool.shutdown(wait=False, cancel_futures=True)
        except Exception as exc:
            all_old_dead = False
            logger.error(f"Error shutting down process pool: {exc}", exc_info=True)

        recreated = True
        try:
            process_pool = _create_process_pool()
            logger.warning(f"♻️ [SCANNER POOL] Pool RECICLADO ({reason}). Nuevo worker disponible.")
        except Exception as exc:
            process_pool = None
            recreated = False
            logger.critical(f"🚨 [SCANNER POOL] No se pudo recrear el pool tras '{reason}': {exc}")

    # 4. [B5] Purgar los Feather que el timeout dejó atrás si los hijos murieron.
    if all_old_dead:
        _sweep_shared_mem_orphans()
    return all_old_dead and recreated


def _read_child_pids_sync(parent_pid: int) -> set[int]:
    """Lee PIDs de hijos directos (worker + resource_tracker) desde /proc/{pid}/task/*/children."""
    pids: set[int] = set()
    task_root = Path(f"/proc/{parent_pid}/task")
    try:
        for tid_dir in task_root.iterdir():
            children_file = tid_dir / "children"
            try:
                text = children_file.read_text(encoding="utf-8")
            except OSError:
                continue
            for tok in text.split():
                if tok.isdigit():
                    pids.add(int(tok))
    except OSError:
        return pids
    return pids


def _read_proc_vm_rss_mib(pid: int) -> float | None:
    """Lee VmRSS desde /proc/{pid}/status en MiB (ejecutado vía asyncio.to_thread)."""
    try:
        status_text = Path(f"/proc/{pid}/status").read_text(encoding="utf-8")
    except OSError:
        return None
    for line in status_text.splitlines():
        if line.startswith("VmRSS:"):
            parts = line.split()
            if len(parts) >= 2 and parts[1].isdigit():
                return float(parts[1]) / 1024.0
    return None


def _check_and_recycle_worker_rss_sync(max_rss_mib: float | None = None) -> bool:
    """Evalúa VmRSS del worker y suma total padre + todos los hijos (/proc children, incl. resource_tracker)."""
    global _pending_rss_recycle_reason
    target_rss_mib = _SIGNAL_WORKER_MAX_RSS_MIB if max_rss_mib is None else max_rss_mib
    pool = process_pool
    if pool is None:
        return False
    parent_pid = os.getpid()
    parent_rss_mib = _read_proc_vm_rss_mib(parent_pid) if max_rss_mib is None else None
    child_pids = _read_child_pids_sync(parent_pid) if max_rss_mib is None else set()
    procs = getattr(pool, "_processes", None) or {}
    worker_pids = {
        pid for proc in list(procs.values())
        if isinstance((pid := getattr(proc, "pid", None)), int) and pid > 0
    }
    extra_children_rss = 0.0
    if max_rss_mib is None and (child_pids & worker_pids):
        for cpid in child_pids - worker_pids:
            crss = _read_proc_vm_rss_mib(cpid)
            if crss is not None:
                extra_children_rss += crss
    for proc in list(procs.values()):
        pid = getattr(proc, "pid", None)
        if not isinstance(pid, int) or pid <= 0:
            continue
        rss_mib = _read_proc_vm_rss_mib(pid)
        if rss_mib is None:
            continue
        combined_rss_mib = (parent_rss_mib + rss_mib + extra_children_rss) if parent_rss_mib is not None else None
        over_worker = rss_mib > target_rss_mib
        over_total = combined_rss_mib is not None and combined_rss_mib > _TOTAL_PROCESS_MAX_RSS_MIB
        if over_worker or over_total:
            reason = (
                f"rss_exceeded:{rss_mib:.1f}MiB>{target_rss_mib:.0f}MiB"
                if over_worker
                else f"total_rss_exceeded:{combined_rss_mib:.1f}MiB>{_TOTAL_PROCESS_MAX_RSS_MIB:.0f}MiB"
            )
            with _scan_state_lock:
                if _scan_in_flight_count > 0:
                    _pending_rss_recycle_reason = reason
                    logger.info(
                        f"⏳ [SIGNAL POOL] Reciclaje diferido ({reason}) mientras hay {_scan_in_flight_count} escaneo(s) activo(s)."
                    )
                    return False
                _pending_rss_recycle_reason = None
            return _recycle_process_pool(reason)
    return False


async def check_and_recycle_worker_rss_if_needed(max_rss_mib: float | None = None) -> bool:
    """Monitorea VmRSS del worker hijo vía asyncio.to_thread sin bloquear el event loop."""
    return await asyncio.to_thread(_check_and_recycle_worker_rss_sync, max_rss_mib)


def _prune_unclosed_bar_for_eval(df: Any, timeframe: str) -> tuple[Any, float]:
    """Captura live_price y poda únicamente la última vela si su cierre está en el futuro."""
    import pandas as pd

    if df is None or df.empty:
        return df, 0.0
    live_price = float(df["close"].iloc[-1])
    if len(df) <= 1:
        return df, live_price

    last_ts_ms: float | None = None
    if isinstance(df.index, pd.DatetimeIndex):
        ts = df.index[-1]
        ts_utc = ts.tz_localize("UTC") if ts.tzinfo is None else ts
        last_ts_ms = ts_utc.timestamp() * 1000.0
    else:
        for col in ("timestamp", "timestamp_ms"):
            if col in df.columns:
                raw_ts = float(df[col].iloc[-1])
                if raw_ts > 1e12:
                    last_ts_ms = raw_ts
                    break

    if last_ts_ms is not None and (last_ts_ms + _timeframe_to_ms(timeframe)) > (time.time() * 1000.0):
        return df.iloc[:-1], live_price
    return df, live_price


def _extract_finite_positive_atr(df: Any, ta_mod: Any) -> float | None:
    """Calcula ATR(14) sobre la serie cerrada validando finitud y positividad estricta."""
    atr_series = ta_mod.atr(df['high'], df['low'], df['close'], length=14)
    if atr_series is None or atr_series.empty:
        return None
    raw_val = float(atr_series.iloc[-1])
    return raw_val if (math.isfinite(raw_val) and raw_val > 0.0) else None


def _sweep_shared_mem_orphans() -> int:
    """
    Elimina ficheros Feather huérfanos en /dev/shm (tmpfs ⇒ consumen RAM del VPS).

    Un timeout deja el fichero a propósito (el hijo puede seguir leyéndolo); este barrido
    oportunista —una vez por ciclo— limpia los restos de ejecuciones anteriores o de un crash.
    """
    removed = 0
    now = time.time()
    try:
        for entry in os.listdir(_SHARED_MEM_DIR):
            if not (entry.startswith("sofia_sig_") or entry.startswith("sem.loky-")):
                continue
            path = os.path.join(_SHARED_MEM_DIR, entry)
            try:
                if (now - os.path.getmtime(path)) > _SHARED_MEM_ORPHAN_AGE_SECONDS:
                    os.remove(path)
                    removed += 1
            except OSError:
                continue
    except OSError:
        return 0
    if removed:
        logger.warning(f"🧹 [SCANNER POOL] Purgados {removed} Feather huérfanos de {_SHARED_MEM_DIR}.")
    return removed

# 🔇 CIRCUIT BREAKER LOG THROTTLE: evita spam de 4500+ líneas de "System Paused".
# Solo se emite el log al CAMBIAR de estado (NORMAL→PAUSED / PAUSED→NORMAL)
# o como recordatorio máximo 1 vez por hora. Protegido con asyncio.Lock contra condiciones de carrera.
_last_paused_state: bool = False
_last_paused_log_time: float = 0.0
_paused_state_lock = asyncio.Lock()

# ─────────────────────────────────────────────────────────────────────────────
# FUNCIÓN PURA CPU-BOUND — Ejecuta TODO el análisis en un Worker aislado.
# Importa sus dependencias localmente para garantizar picklabilidad completa.
# El Event Loop principal NUNCA es bloqueado por esta función.
# ─────────────────────────────────────────────────────────────────────────────
def _apply_worker_ssot_snapshot(calibrated_snapshot: tuple[str, dict[str, Any]] | None) -> None:
    """Aplica el snapshot SSOT in-place bajo _SSOT_LOCK solo si cambió su hash."""
    global _WORKER_APPLIED_SSOT_HASH
    if not calibrated_snapshot or not isinstance(calibrated_snapshot, tuple) or len(calibrated_snapshot) != 2:
        return
    snap_hash, snap_payload = calibrated_snapshot
    if not snap_hash or snap_hash == _WORKER_APPLIED_SSOT_HASH:
        return
    from strategy_params import _SSOT_LOCK, apply_calibrated_overrides_snapshot
    with _SSOT_LOCK:
        if snap_hash == _WORKER_APPLIED_SSOT_HASH:
            return
        if apply_calibrated_overrides_snapshot(snap_hash, snap_payload):
            _WORKER_APPLIED_SSOT_HASH = snap_hash


def _evaluate_symbol_cpu_bound(
    df_or_feather_path: Any,
    symbol: str,
    timeframe: str,
    ia_params: dict[str, Any],
    historical_data: list[Any] | Any,
    calibrated_snapshot: tuple[str, dict[str, Any]] | None = None,
) -> dict[str, Any] | None:
    """
    Función pura CPU-bound que encapsula toda la lógica de evaluación de señal:
    - Circuit Breaker L0 (ta.atr)
    - VAM12 Analysis
    - Super Fénix Analysis
    - Filtro Lorentziano KNN
    - Filtro ADX (Peaje de Calidad)
    - Clasificación direccional y cálculo de Stop Loss

    Corre en un proceso Worker aislado: sin GIL, sin bloqueo del Event Loop.
    """
    _apply_worker_ssot_snapshot(calibrated_snapshot)
    # 🛡️ PRIORIDAD KERNEL LINUX: Evitar secuestro de 1 vCPU en el worker hijo
    import os
    try:
        os.nice(10)
    except Exception:
        pass

    # Silenciar Pandas4Warning dentro del subproceso
    import warnings
    warnings.filterwarnings("ignore", category=Warning, module="pandas_ta.*")

    import pandas as pd
    import pandas_ta as ta

    from alerts.lorentzian_engine import lorentzian_engine
    from scanner.vam12 import analyze as vam_analyze

    if isinstance(df_or_feather_path, pd.DataFrame):
        df = df_or_feather_path
    else:
        import pyarrow.feather as feather
        df = feather.read_feather(df_or_feather_path)

    try:
        df_eval, current_price = _prune_unclosed_bar_for_eval(df, timeframe)

        # --- CIRCUIT BREAKER FASE 0: DETERMINISTA L0 (Cisne Negro) ---
        # Pre-calculamos atr_val aquí para reutilizarlo en el SL fallback.
        atr_val = None
        try:
            atr_val = _extract_finite_positive_atr(df_eval, ta)
            if atr_val is not None:
                current_open = float(df['open'].iloc[-1])
                current_close = float(df['close'].iloc[-1])
                movimiento = abs(current_open - current_close) / current_open * 100 if current_open > 0.0 else 0.0
                magnitud = abs(current_open - current_close) > (atr_val * 4.0)

                # CTO FIX: Sintaxis idiomática (and magnitud)
                if movimiento > 3.0 and magnitud:
                    return None
        except Exception as e:
            logger.error(f"🚨 [{symbol}] [{timeframe}] Error calculando ATR base en Circuit Breaker: {e}", exc_info=True)
            return None

        # --- PODA FORENSE VECTOR 2: CÁLCULOS VECTORIALES MTF Y CVD FUERON REMOVIDOS ---
        # --- VAM Analysis (CPU-bound, corre en el worker) ---
        from strategy_params import get_dynamic_strategy_config, get_ia_config
        
        vam = {"long_signal": False, "short_signal": False, "close_signal": False, "momentum": 0.0, "stop_loss": 0.0}
        active_trigger_source = "NEUTRAL"
        active_config = {}
        
        current_regime = ia_params.get("market_regime", "NORMAL")
        
        if is_strategy_allowed(symbol, "Vam_elite"):
            active_trigger_source = "Vam_elite"
            active_config = get_dynamic_strategy_config("Vam_elite", current_regime)
            # 🏗️ [SSOT] Anti-KeyError fallback institucional
            _vam_elite_fallback = STRATEGY_CONFIG.get("Vam_elite", {})
            adx_thresh = float(active_config.get("ADX_THRESHOLD") or _vam_elite_fallback.get("ADX_THRESHOLD", 22.0))
            vam_thresh = float(active_config.get("VAM_THRESHOLD") or _vam_elite_fallback.get("VAM_THRESHOLD", 0.20))
            sl_atr_mult = float(active_config.get("STOP_LOSS_ATR_MULT") or _vam_elite_fallback.get("STOP_LOSS_ATR_MULT", 2.0))
            close_thresh = float(active_config.get("CLOSE_SIGNAL_THRESHOLD") or _vam_elite_fallback.get("CLOSE_SIGNAL_THRESHOLD", 0.1))
            vam = vam_analyze(
                df_eval,
                vam_threshold=vam_thresh,
                symbol=symbol,
                strategy_name="Vam_elite",
                timeframe_resample=None,  # 🏗️ [SSOT] Delega resolución macro (6h) a vam12
                adx_threshold=adx_thresh,
                stop_loss_atr_mult=sl_atr_mult,
                close_signal_threshold=close_thresh,
                current_price=current_price,
            )

        has_vam_entry = bool(vam and (vam.get("long_signal") or vam.get("short_signal")))
        has_vam_close = bool(vam and vam.get("close_signal"))
        if not has_vam_entry and not has_vam_close and is_strategy_allowed(symbol, "Fenix_elite"):
            from scanner.super_fenix import analyze as fenix_analyze
            fenix_config = get_dynamic_strategy_config("Fenix_elite", current_regime)
            _fenix_fb = STRATEGY_CONFIG.get("Fenix_elite", {})
            fenix_res = fenix_analyze(
                df_eval,
                symbol=symbol,
                current_price=current_price,
                fenix_rsi_threshold=float(fenix_config.get("FENIX_RSI_THRESHOLD") or _fenix_fb.get("FENIX_RSI_THRESHOLD", 35.0)),
                strategy_name="Fenix_elite",
                support_proximity_pct=float(fenix_config.get("SUPPORT_PROXIMITY_PCT") or _fenix_fb.get("SUPPORT_PROXIMITY_PCT", 0.02)),
                adx_exhaustion_cap=float(fenix_config.get("ADX_EXHAUSTION_CAP") or _fenix_fb.get("ADX_EXHAUSTION_CAP", 38.0)),
                stop_loss_atr_mult=float(fenix_config.get("STOP_LOSS_ATR_MULT") or _fenix_fb.get("STOP_LOSS_ATR_MULT", 2.5)),
            )
            has_fenix_entry = bool(fenix_res and (fenix_res.get("long_signal") or fenix_res.get("short_signal")))
            has_fenix_close = bool(fenix_res and fenix_res.get("close_signal"))
            if has_fenix_entry or has_fenix_close or not vam:
                vam = fenix_res
                active_trigger_source = "Fenix_elite"
                active_config = fenix_config

        if not vam:
            return None

        # FASE 1: FILTRO MACRO
        v_long = vam.get("long_signal", False)
        v_short = vam.get("short_signal", False)
        v_close = vam.get("close_signal", False)

        current_ml_features: dict[str, Any] = {}

        # --- CANDADO 0: VALIDACION LORENTZIANA KNN (Filtro ML) y CANDADO 1: PEAJE ABSOLUTO ADX ---
        if v_long or v_short:
            passed_vam_filters = True
            

            # Lorentz para ambas estrategias bi-motor (Vam_elite & Fenix_elite). [F2] K/Veto inyectados desde SSOT.
            try:
                _ia_cfg = get_ia_config(active_trigger_source)
                lorentzian_engine.n_neighbors = int(_ia_cfg.get("KNN_NEIGHBORS", 5))
                lorentzian_engine.veto_threshold = int(_ia_cfg.get("KNN_VETO_THRESHOLD", 4))

                is_warmup = len(df_eval) < 200
                current_features = lorentzian_engine.get_current_features(df_eval)
                if isinstance(current_features, dict):
                    current_ml_features.update(current_features)
                if is_warmup and not current_features:
                    logger.debug(f"🌱 [LORENTZIAN COLD-START] {symbol} (<200 velas): omitiendo veto KNN.")
                    is_valid = True
                else:
                    try:
                        is_valid = lorentzian_engine.evaluate_signal(
                            current_features, historical_data, is_warmup=is_warmup
                        )
                    except TypeError:
                        is_valid = lorentzian_engine.evaluate_signal(current_features, historical_data)
                if not is_valid:
                    passed_vam_filters = False
            except Exception as e:
                logger.error(f"🚨 [{symbol}] [{timeframe}] Error en Lorentzian Engine KNN para {active_trigger_source}: {e}", exc_info=True)
                passed_vam_filters = False  # Entrada denegada de forma segura (no bloquea cierres)

            if not passed_vam_filters:
                logger.debug(
                    f"🔇 [VAM SILENT] {symbol} | Rechazado por Lorentzian KNN | "
                    f"v_long: {v_long} | v_short: {v_short}"
                )
                v_long = False
                v_short = False


        # FASE 2: Clasificación direccional y estrategia desacoplada
        orig_v_long = v_long
        orig_v_short = v_short
        
        direction = ""
        strat = ""
        trigger_source = "NEUTRAL"
        strat_label = "SUPER_FENIX" if active_trigger_source == "Fenix_elite" else "VAM-2.0"

        if orig_v_long:
            direction = "LONG"
            strat = strat_label
            trigger_source = active_trigger_source
        elif orig_v_short:
            direction = "SHORT"
            strat = strat_label
            trigger_source = active_trigger_source
        elif v_close:
            direction = "CLOSE"
            strat = strat_label
            trigger_source = active_trigger_source
        else:
            logger.debug(
                f"🔇 [{active_trigger_source} NEUTRAL] {symbol} | "
                f"v_long={orig_v_long} | v_short={orig_v_short} | "
                f"v_close={v_close} "
                f"| Ninguna señal direccional aprobada."
            )
            return None

        entry = current_price

        # =================================================================
        # 🛡️ PARCHE INSTITUCIONAL: STOP LOSS MACRO (6H) DESDE VAM / SUPER_FENIX
        # =================================================================
        _active_fallback = STRATEGY_CONFIG.get(active_trigger_source, STRATEGY_CONFIG["Vam_elite"])
        _fb_pct = float(active_config.get("ATR_FALLBACK_PCT") or _active_fallback.get("ATR_FALLBACK_PCT", 0.015))
        if atr_val is None and direction in ["LONG", "SHORT"]:
            try:
                atr_val = _extract_finite_positive_atr(df_eval, ta)
            except Exception as e:
                logger.error(f"🚨 [{symbol}] [{timeframe}] Error recalculando ATR para Stop Loss: {e}", exc_info=True)
                return None

        safe_atr = _resolve_macro_atr(vam, atr_val, entry, _fb_pct)

        if direction in ["LONG", "SHORT"]:
            sl_vam = vam.get("stop_loss", 0.0)
            if sl_vam and math.isfinite(float(sl_vam)) and float(sl_vam) > 0.0 and strat in ["VAM-2.0", "SUPER_FENIX"]:
                sl = float(sl_vam)
            else:
                multiplier = float(active_config.get("STOP_LOSS_ATR_MULT") or _active_fallback.get("STOP_LOSS_ATR_MULT", 2.0))
                sl = entry - (safe_atr * multiplier) if direction == "LONG" else entry + (safe_atr * multiplier)
        else:
            sl = 0.0
        # =================================================================

        ts = sl
        sl_pct = abs(entry - sl) / entry if entry > 0 and direction in ["LONG", "SHORT"] else 0.0

        # Extraemos features ML si es una entrada (reutiliza lorentzian ya inicializado en el worker)
        if direction in ["LONG", "SHORT"] and not current_ml_features:
            try:
                lorentz_feat = lorentzian_engine.get_current_features(df_eval)
                if isinstance(lorentz_feat, dict):
                    current_ml_features.update(lorentz_feat)
            except Exception as e:
                logger.error(f"🚨 [{symbol}] [{timeframe}] Error extrayendo Features ML: {e}", exc_info=True)
        # =================================================================
        # 🦸 ML FEATURES VECTOR (SSOT Canónico y Saneado)
        # =================================================================
        from ml_engine import extract_ml_features
        raw_signed_sig = vam.get("signed_signal") if vam else None
        if raw_signed_sig is not None and not isinstance(raw_signed_sig, bool):
            mom_val = raw_signed_sig
        else:
            mom_val = current_ml_features.get("momentum", vam.get("momentum", 0.0) if vam else 0.0)
        ema_slow_val = vam.get("ema_slow", entry) if vam else entry

        clean_ml_dict = extract_ml_features(
            strategy_name=trigger_source,
            price=entry,
            ema_slow=ema_slow_val,
            momentum=mom_val,
            atr=safe_atr,
        )
        current_ml_features.update(clean_ml_dict)
        current_ml_features["trigger_source"] = trigger_source

        # Distancia del Trailing ATR dictaminada por la Única Fuente de la Verdad (SSOT)
        # 🛱 Defensive Programming Anti-KeyError para TRAILING_ATR_MULT (Reutiliza active_config ya inicializado)
        _trailing_fallback = STRATEGY_CONFIG.get(trigger_source, STRATEGY_CONFIG["Vam_elite"])
        trailing_distance_atr = active_config.get("TRAILING_ATR_MULT", _trailing_fallback.get("TRAILING_ATR_MULT"))

        return {
            "symbol": symbol,
            "direction": direction,
            "entry_price": entry,
            "stop_loss": sl,
            "stop_loss_pct": sl_pct,
            "trailing_stop": ts,
            "cycle": "",
            "rsi_state": "neutral",
            "strategy": strat,
            "trigger_source": trigger_source,
            "signal_type": "CONFIRMATION",
            "timeframe": timeframe,
            "momentum": vam.get("momentum", 0.0) if vam else 0.0,
            "ema_slow": ema_slow_val,
            "atr_value": safe_atr,
            "ml_features": current_ml_features,
            "scale_out_enabled": True,
            "trailing_distance_atr": trailing_distance_atr
        }

    except Exception as e:
        # 🚨 PROHIBICIÓN DEL SILENCIO ASESINO: Ningún error puede ser tragado aquí.
        # El bloque anterior ocultaba NameError/TypeError causando Silencio Absoluto en VAM.
        logger.error(f"🚨 [ENGINE CRASH] {symbol} [{timeframe}] Error interno en evaluación CPU: {e}", exc_info=True)
        return None


# ─────────────────────────────────────────────────────────────────────────────
# CORUTINA DE ORQUESTACIÓN — Pura I/O. CERO procesamiento CPU en el hilo principal.
# ─────────────────────────────────────────────────────────────────────────────
async def process_single_symbol(
    symbol: str,
    timeframe: str,
    exchange: Any,
    sem: asyncio.Semaphore,
    prefetched_ia_params: dict[str, Any] | None = None,
    prefetched_history: list[Any] | None = None,
    calibrated_snapshot: tuple[str, dict[str, Any]] | None = None,
) -> dict[str, Any] | None:
    """
    Corutina de I/O pura:
    1. Lee OHLCV del activo desde RAM (`state_manager`).
    2. Usa parámetros IA e historial ML pre-cacheados (o fallback puntual por símbolo).
    3. Despacha TODO el análisis CPU al ProcessPoolExecutor (0 bloqueo del Event Loop).
    Bloque blindado try/except para no tumbar la ingesta concurrente maestro.
    """
    # 🛡️ COOPERATIVE YIELD: Cede el Event Loop entre evaluaciones de símbolos para evitar starvation
    await asyncio.sleep(0)

    # --- CIRCUIT BREAKER ANTI-CHOP (COOLDOWN) ---
    if await state_manager.is_in_cooldown(symbol):
        return None

    # --- O(1) GATEKEEPER INSTITUCIONAL BI-MOTOR ---
    if not is_strategy_allowed(symbol, "Vam_elite") and \
       not is_strategy_allowed(symbol, "Fenix_elite"):
        logger.debug(f"🚫 [GATEKEEPER] {symbol} bloqueado por O(1) Sector Map. No pertenece a ninguna estrategia activa.")
        return None

    async with sem:
        df = None
        df_to_send = None
        try:
            df = await state_manager.get_ohlcv_dataframe(symbol, timeframe)

            if df is None or df.empty:
                logger.debug(f"💭 [OHLCV VACIO] {symbol} [{timeframe}] DataFrame vacío o None en state_manager. Omitiendo.")
                return None

            # 📊 [OHLCV CHECK] Log de velas disponibles para diagnóstico de DataFrame Amnesia
            logger.debug(f"📊 [OHLCV CHECK] {symbol} [{timeframe}] tiene {len(df)} velas en memoria.")

            # Pre-fetch config en contexto asíncrono desde lote pre-cargado o RAM (state_manager).
            # 🛡️ [FIX ZERO-I/O] Evita N+1 queries SQL síncronas por símbolo.
            if prefetched_ia_params is not None:
                ia_params = prefetched_ia_params
            else:
                cached_db = await state_manager.get_cached_db_data()
                ia_params = cached_db.get("ia_settings", {})
                if not ia_params:
                    ia_params = await asyncio.to_thread(portfolio_manager.get_active_ia_params)
                    if not isinstance(ia_params, dict) or ia_params.get("_db_fallback"):
                        ia_params = {"market_regime": "STORM"}
            if prefetched_history is not None:
                historical_data = prefetched_history
            else:
                historical_data = await asyncio.to_thread(portfolio_manager.get_ml_training_data, symbol)

            # 🛡️ BLINDAJE PRE-IPC: Asignación Asimétrica Basal de Payload SSOT O(1)
            # Desvinculación explícita de memoria física (.copy()) para eliminar fugas de buffer CoW en Pickle
            asym_ipc_limit = get_symbol_candle_limit(symbol)
            df_to_send = df.tail(asym_ipc_limit).copy()

            # Exportar df_to_send a tmpfs RAM — sin pickle IPC (Bloqueo GIL)
            import uuid

            import pyarrow.feather as feather
            feather_path = f"/dev/shm/sofia_sig_{uuid.uuid4().hex[:8]}.feather"
            # Despacho atómico: TODO el análisis CPU-bound va al Worker aislado.
            # El hilo principal se limita a await (no bloquea).
            loop = asyncio.get_running_loop()
            keep_shm_for_live_child = False
            try:
                await asyncio.to_thread(feather.write_feather, df_to_send, feather_path)
                # 🛡️ [P0-5 FIX 2026-09-10] Presupuesto de tiempo DURO: sin él, un hijo colgado
                # retenía el único slot del pool y todos los ciclos siguientes se encolaban —
                # el bot seguía gestionando posiciones pero dejaba de generar entradas.
                resolved_snapshot = (
                    calibrated_snapshot if calibrated_snapshot is not None else export_calibrated_overrides_snapshot()
                )
                result = await asyncio.wait_for(
                    loop.run_in_executor(
                        _get_process_pool(),
                        functools.partial(
                            _evaluate_symbol_cpu_bound,
                            feather_path,
                            symbol,
                            timeframe,
                            ia_params,
                            historical_data,
                            resolved_snapshot,
                        ),
                    ),
                    timeout=_SCANNER_WORKER_TIMEOUT_SECONDS,
                )
                return result
            except TimeoutError:
                logger.error(
                    f"⏱️ [SCANNER POOL] Worker excedió {_SCANNER_WORKER_TIMEOUT_SECONDS:.0f}s para "
                    f"{symbol} [{timeframe}]: reciclando pool (el hijo puede seguir vivo)."
                )
                _child_killed = await asyncio.to_thread(_recycle_process_pool, f"timeout:{symbol}")
                keep_shm_for_live_child = not _child_killed
                return None
            except BrokenProcessPool as pool_err:
                logger.critical(
                    f"🚨 [SCANNER POOL] Pool envenenado ({pool_err}) procesando {symbol}: reciclando. "
                    f"Sin este reciclado el escaneo quedaba detenido de forma permanente."
                )
                await asyncio.to_thread(_recycle_process_pool, f"broken_pool:{symbol}")
                return None
            finally:
                # Limpiar archivo Feather de /dev/shm ante éxito, CancelledError o fallo; solo se
                # preserva si hubo TimeoutError y el hijo sigue potencialmente vivo leyendo el fichero.
                if not keep_shm_for_live_child:
                    try:
                        await asyncio.to_thread(_remove_file_quietly, feather_path, "cleanup")
                    except BaseException:
                        _remove_file_quietly(feather_path, "cleanup_sync")

        except Exception as e:
            logger.warning("Error local inesperado aislando %s [%s]: %s", symbol, timeframe, str(e))
            return None
        finally:
            if df is not None:
                del df
            if df_to_send is not None:
                del df_to_send


def _accepts_calibrated_snapshot(fn: Any) -> bool:
    """Inspecciona signature (y side_effect en mocks) antes de pasar calibrated_snapshot."""
    side_effect = getattr(fn, "side_effect", None)
    target = side_effect if callable(side_effect) else fn
    try:
        params = inspect.signature(target).parameters
    except (TypeError, ValueError):
        return False
    return "calibrated_snapshot" in params or any(
        p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()
    )


async def evaluate_all(symbols: list[str], timeframe: str) -> list[dict]:
    # 🛡️ [DEFCON 1 FIX] Declaración global unificada al tope del scope de la función.
    # Python exige que `global` preceda a cualquier uso de la variable como global
    # en cualquier rama del mismo bloque funcional. Declararlo dentro de un `if`
    # y luego fuera de él en la misma función provoca SyntaxError en el parser.
    global _last_paused_state, _last_paused_log_time

    if not symbols:
        return []

    # --- CIRCUIT BREAKER GLOBAL (MODIFICADO PARA PERMITIR CIERRES) ---
    locks = await asyncio.to_thread(portfolio_manager.get_system_locks)
    if locks["hard_kill_lock"]:
        logger.warning("🚨 [CIRCUIT BREAKER] HARD KILL LOCK activo. Abortando evaluación de Signal Engine por completo.")
        return []
        
    is_paused = locks["system_paused"]

    exchange = await get_exchange()
    sem = asyncio.Semaphore(1)

    # Pre-fetch por lote: 1 query SQL + 1 lectura de ia_settings para todos los símbolos
    cached_db = await state_manager.get_cached_db_data()
    prefetched_ia_params = cached_db.get("ia_settings", {})
    if not prefetched_ia_params:
        prefetched_ia_params = await asyncio.to_thread(portfolio_manager.get_active_ia_params)
        if not isinstance(prefetched_ia_params, dict) or prefetched_ia_params.get("_db_fallback"):
            prefetched_ia_params = {"market_regime": "STORM"}
    if is_paused:
        prefetched_hist_map: dict[str, Any] = {}
    else:
        raw_hist_map = await _fetch_ml_history_cached(symbols)
        prefetched_hist_map = raw_hist_map if isinstance(raw_hist_map, dict) else {}

    try:
        ssot_snapshot = export_calibrated_overrides_snapshot()
        pass_snap = _accepts_calibrated_snapshot(process_single_symbol)
        tasks = [
            process_single_symbol(
                sym,
                timeframe,
                exchange,
                sem,
                prefetched_ia_params=prefetched_ia_params,
                prefetched_history=prefetched_hist_map.get(sym) if prefetched_hist_map else None,
                **({"calibrated_snapshot": ssot_snapshot} if pass_snap else {}),
            )
            for sym in symbols
        ]
        # 🛡️ BLINDAJE INGESTOR: return_exceptions=True aisla un símbolo caído del ciclo entero.
        global _scan_in_flight_count, _pending_rss_recycle_reason
        with _scan_state_lock:
            _scan_in_flight_count += 1
        try:
            results = await asyncio.gather(*tasks, return_exceptions=True)
        finally:
            pending_reason: str | None = None
            with _scan_state_lock:
                _scan_in_flight_count = max(0, _scan_in_flight_count - 1)
                if _scan_in_flight_count == 0 and _pending_rss_recycle_reason is not None:
                    pending_reason = _pending_rss_recycle_reason
                    _pending_rss_recycle_reason = None
            if pending_reason is not None:
                await asyncio.to_thread(_recycle_process_pool, pending_reason)
        # Aislamiento: logueamos las excepciones sin propagarlas, y solo conservamos señales válidas.
        for res in results:
            if isinstance(res, Exception):
                logger.error(f"[INGESTOR AISLADO] Corrutina falló sin tumbar el ciclo: {res}")
        valid_signals = [res for res in results if isinstance(res, dict)]

        closes = [s for s in valid_signals if s.get("direction") == "CLOSE"]
        entries_brutas = [s for s in valid_signals if s.get("direction") in ["LONG", "SHORT"]]

        # 🛡️ EARLY RETURN PARA NUEVAS ENTRADAS SI EL SISTEMA ESTÁ PAUSADO
        if is_paused:
            import time as _time
            _now = _time.monotonic()
            async with _paused_state_lock:
                _estado_cambio = (not _last_paused_state)
                _intervalo_throttle = (_now - _last_paused_log_time) > 3600.0
                if _estado_cambio or _intervalo_throttle:
                    logger.warning("🚨 [CIRCUIT BREAKER] System Paused: Descartando señales de entrada, permitiendo solo cierres.")
                    _last_paused_log_time = _now
                _last_paused_state = True
            return closes

        # ---------------------------------------------------------
        # CTO FIX: Optimización I/O - Lectura de Base de Datos Única
        # ---------------------------------------------------------
        async with _paused_state_lock:
            # Reset del throttle: sistema activo → próxima pausa será detectada como cambio de estado.
            _last_paused_state = False
        open_pos = await asyncio.to_thread(portfolio_manager.get_open_positions) if entries_brutas else []
        open_symbols = {p['symbol'] for p in open_pos}


        entries_filtradas = []
        strat_counts = {src: 0 for src in ACTIVE_STRATEGIES}
        for p in open_pos:
            src = p.get("trigger_source")
            if src in strat_counts: strat_counts[src] += 1
            
        # 🛡️ [FIX ZERO-I/O] Régimen reutilizado desde prefetched_ia_params (evita relectura redundant).
        cached_ia = prefetched_ia_params or {}
        # 🛡️ [FIX E-1] Régimen leído dinámicamente desde SSOT (RAM / state_manager).
        # Anteriormente hardcodeado a "NORMAL", el SILO GUARD no ajustaba sus slots en DUSK/STORM.
        # Ahora, si la Gobernadora declara STORM (MAX_HEAT_PCT reducido), los slots máximos
        # calculados reflejan el límite correcto, rechazando nuevas entradas anticipadamente.
        current_regime = (cached_ia or {}).get("market_regime", "NORMAL")

        
        # Leemos el limite dinámico del SSOT (con soporte Dynamic Capital Routing si la par está FROZEN)
        risk_states = (cached_db or {}).get("strategy_risk_states") or await state_manager.get_all_strategy_risk_states()
        MAX_SLOTS_PER_STRATEGY = _compute_max_slots_per_strategy(current_regime, risk_states)

        for signal in entries_brutas:
            sym = signal['symbol']
            
            # Default fallback a la primera estrategia activa del SSOT si no viene
            default_strat = ACTIVE_STRATEGIES[0] if ACTIVE_STRATEGIES else "Vam_elite"
            src = signal.get("trigger_source", default_strat)
            
            max_slots = MAX_SLOTS_PER_STRATEGY.get(src, MAX_STRATEGY_TRADES)
            # 1. Chequeo Anti-Pyramiding y Symbol Mutex (Memoria RAM O(1)): descartar si ya hay posición abierta o en vuelo
            if state_manager.is_symbol_active_or_in_flight(sym):
                logger.debug(f"🔒 [SYMBOL_MUTEX_LOCK] Activo {sym} ya tiene posición activa u orden en vuelo. Abortando señal para {src}.")
                continue
            if sym in open_symbols:
                logger.debug(f"[PRE-FILTRO] Descartando {sym}: Ya existe una posición abierta.")
                continue

            # 2. Control de Silo Dinámico (SSOT)
            if strat_counts.get(src, 0) >= max_slots:
                logger.debug(f"🚫 [SILO GUARD] {sym} omitido: {src} saturado ({strat_counts.get(src, 0)}/{max_slots} SSOT slots).")
                continue

            entries_filtradas.append(signal)
            strat_counts[src] = strat_counts.get(src, 0) + 1
            open_symbols.add(sym)  # Blindaje contra duplicados intra-lote


        # 2. Momentum Sorting (SSOT Risk Engine & Culling delegates to Router)
        # Ordenamos por fuerza para priorizar la ejecución en el Router asíncrono,
        # dejando que portfolio_manager.can_open_position defienda los silos de capacidad (10%).
        if entries_filtradas:
            entries_filtradas.sort(key=lambda x: x.get("momentum", 0.0), reverse=True)
            slots_libres = max(0, GLOBAL_MAX_TRADES - len(open_symbols - {s['symbol'] for s in entries_filtradas}))
            entries_filtradas = entries_filtradas[:slots_libres]

        return closes + entries_filtradas

    except Exception as e:
        logger.error("Error global catastrófico en motor de evaluación (Gather Colapsó): %s", str(e))
        return []
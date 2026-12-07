"""
scanner/auto_calibrate_fenix.py — Orquestador de Calibración Cuantitativa para Fenix_elite (Hyperliquid L1).
100% alineado con SSOT, Parquet L2 / RAM L1 (load_sector_data) y barreras institucionales.
"""

import asyncio
import gc
import itertools
import logging
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pandas as pd

BACKEND = Path(__file__).resolve().parent.parent
if str(BACKEND) not in sys.path:
    sys.path.insert(0, str(BACKEND))

logger = logging.getLogger(__name__)


ELITE_GRID: dict[str, list[Any]] = {
    "ADX_THRESHOLD": [22.0, 25.0, 28.0, 32.0],
    "VAM_THRESHOLD": [0.05, 0.10, 0.15],
    "TRAILING_ATR_MULT": [0.5, 0.75, 1.0, 1.5],
    "STOP_LOSS_ATR_MULT": [1.5, 2.0, 3.0],
    "BREAK_EVEN_R_TARGET": [1.0, 1.5],
    "SCALE_OUT_R_TARGET": [1.5, 2.0, 2.5, 3.0],
}

FENIX_GRID: dict[str, list[Any]] = {
    "EMA_SLOW": [100, 144, 200],
    "FENIX_RSI_THRESHOLD": [28.0, 32.0, 35.0, 38.0],
    "SUPPORT_PROXIMITY_PCT": [0.01, 0.015, 0.02],
    "STOP_LOSS_ATR_MULT": [2.0, 2.5, 3.0],
    "TRAILING_ATR_MULT": [1.0, 1.5, 2.0],
    "BREAK_EVEN_R_TARGET": [0.8, 1.0, 1.2],
    "SCALE_OUT_R_TARGET": [1.5, 2.0, 2.5],
}

STRUCTURAL_KEYS: frozenset[str] = frozenset(
    {"EMA_SLOW", "FENIX_RSI_THRESHOLD", "SUPPORT_PROXIMITY_PCT"}
)
MANAGEMENT_KEYS: frozenset[str] = frozenset(
    {"STOP_LOSS_ATR_MULT", "TRAILING_ATR_MULT", "BREAK_EVEN_R_TARGET", "SCALE_OUT_R_TARGET"}
)

STRATEGY_CONFIG_MAP: dict[str, tuple[str, dict[str, list[Any]]]] = {
    "Vam_elite": ("ELITE", ELITE_GRID),
    "Fenix_elite": ("FENIX", FENIX_GRID),
}


def _is_calibration_valid(pf: float, max_dd: float, trades: int) -> bool:
    """Valida si una configuración de Fenix_elite supera las barreras institucionales (SSOT)."""
    from strategy_params import get_risk_control

    rc = get_risk_control("Fenix_elite")
    min_pf = float(rc.get("CALIBRATION_MIN_PF", 1.10))
    max_dd_limit = float(rc.get("CALIBRATION_MAX_DD_PCT", 15.0))
    min_trades = int(rc.get("CALIBRATION_MIN_TRADES", 10))
    return pf >= min_pf and max_dd <= max_dd_limit and trades >= min_trades


def evaluate_fitness_vam_elite(
    profit_factor: float, win_rate: float, max_dd: float, total_trades: int
) -> float:
    """Fitness Calmar para Vam_elite."""
    if max_dd > 20.0 or total_trades < 10 or profit_factor < 1.0:
        return 0.0
    calmar = (profit_factor - 1.0) / (max_dd / 100.0 + 1e-9)
    return calmar + (win_rate / 100.0) * 0.5 + min(total_trades / 60.0, 1.0) * 0.3


def evaluate_fitness_fenix(
    profit_factor: float, win_rate: float, max_dd: float, total_trades: int
) -> float:
    """Fitness Calmar adaptado para Fenix_elite (reversión a la media en tendencia)."""
    if not _is_calibration_valid(profit_factor, max_dd, total_trades):
        return 0.0
    calmar = (profit_factor - 1.0) / (max_dd / 100.0 + 1e-9)
    return calmar + (win_rate / 100.0) * 1.5 + min(total_trades / 60.0, 1.0) * 0.2


STRATEGY_FITNESS_MAP: dict[str, Callable[..., float]] = {
    "Vam_elite": evaluate_fitness_vam_elite,
    "Fenix_elite": evaluate_fitness_fenix,
}


def _evaluate_candidate_trades(
    all_trades: list[dict[str, Any]],
    strategy_name: str,
    params: dict[str, Any],
    fitness_fn: Callable[..., float],
    calc_dd_fn: Callable[..., float],
) -> dict[str, Any] | None:
    """Calcula KPIs vectorizados sobre el DataFrame de trades de una permutación."""
    df_trades = pd.DataFrame(all_trades)
    df_trades = df_trades[df_trades["trigger_source"] == strategy_name]
    total_trades = len(df_trades)
    if total_trades == 0:
        return None
    winners = df_trades[df_trades["pnl_usdc"] > 0]
    losers = df_trades[df_trades["pnl_usdc"] <= 0]
    win_rate = (len(winners) / total_trades) * 100.0
    gp, gl = float(winners["pnl_usdc"].sum()), float(abs(losers["pnl_usdc"].sum()))
    pf = gp / gl if gl > 0 else 20.0
    max_dd = float(calc_dd_fn(df_trades, initial_capital=750.0))
    fitness = fitness_fn(pf, win_rate, max_dd, total_trades)
    return {
        "params": params, "fitness": fitness, "trades": total_trades,
        "pf": pf, "wr": win_rate, "pnl": float(df_trades["pnl_usdc"].sum()), "max_dd": max_dd,
    }


def _load_data_safe(sector_name: str, days: int, tfs: list[str]) -> pd.DataFrame:
    """Carga datos de sector vía backtest_unified de forma síncrona segura."""
    from scanner.backtest_unified import load_sector_data

    try:
        df = asyncio.run(load_sector_data(sector_name, days_history=days, timeframes=tfs))
        return df if df is not None and not df.empty else pd.DataFrame()
    except Exception as err:  # noqa: BLE001
        logger.error("[OPTIMIZER] Error cargando datos de %s: %s", sector_name, err)
        return pd.DataFrame()


def _collect_symbol_trades(
    df_base: pd.DataFrame,
    sym: str,
    strat: str,
    override: dict[str, Any],
    timeframe_resample: str | None = None,
) -> list[dict[str, Any]]:
    """Ejecuta simulación de backtest para un símbolo con control de excepciones y datos mínimos."""
    from scanner.backtest_unified import simulate_backtest

    if "symbol" in df_base.columns and (df_base["symbol"] == sym).sum() < 20:
        return []
    try:
        trades = simulate_backtest(
            df_base,
            sym,
            target_strategy=strat,
            override_configs=override,
            timeframe_resample=timeframe_resample,
        )
        return trades or []
    except Exception as err:  # noqa: BLE001
        logger.warning("[OPTIMIZER] Fallo en simulación para %s: %s", sym, err)
        return []


def _simulate_permutation(
    df_base: pd.DataFrame,
    symbols: list[str],
    strat: str,
    params: dict[str, Any],
    timeframe_resample: str | None = None,
) -> list[dict[str, Any]]:
    """Simula una permutación sobre todos los símbolos y aplica momentum culling."""
    from strategy_params import GLOBAL_MAX_TRADES, apply_momentum_culling

    override = {strat: params}
    all_trades: list[dict[str, Any]] = []
    for sym in symbols:
        trades = _collect_symbol_trades(df_base, sym, strat, override, timeframe_resample)
        if trades:
            all_trades.extend(trades)
    return apply_momentum_culling(all_trades, GLOBAL_MAX_TRADES) if all_trades else []


def _evaluate_permutation(
    df_base: pd.DataFrame,
    symbols: list[str],
    strat: str,
    params: dict[str, Any],
    fitness_fn: Callable[..., float],
    timeframe_resample: str | None = None,
) -> dict[str, Any] | None:
    """Evalúa KPIs y fitness para una permutación de parámetros."""
    from scanner.backtest_unified import calculate_max_drawdown

    culled = _simulate_permutation(df_base, symbols, strat, params, timeframe_resample)
    if not culled:
        return None
    return _evaluate_candidate_trades(culled, strat, params, fitness_fn, calculate_max_drawdown)


def _build_permutations(grid: dict[str, list[Any]]) -> list[dict[str, Any]]:
    """Genera lista cartesiana de permutaciones de parámetros."""
    if not grid:
        return []
    keys, values = zip(*grid.items())
    return [dict(zip(keys, v)) for v in itertools.product(*values)]


def _run_phase_eval(
    df_base: pd.DataFrame,
    symbols: list[str],
    strat: str,
    perms: list[dict[str, Any]],
    fitness_fn: Callable[..., float],
    timeframe_resample: str | None = None,
) -> list[dict[str, Any]]:
    """Evalúa un lote de permutaciones liberando memoria periódicamente con gc.collect()."""
    results: list[dict[str, Any]] = []
    for idx, params in enumerate(perms):
        cand = _evaluate_permutation(df_base, symbols, strat, params, fitness_fn, timeframe_resample)
        if cand is not None:
            results.append(cand)
        if (idx + 1) % 20 == 0:
            gc.collect()
    gc.collect()
    results.sort(key=lambda x: x["fitness"], reverse=True)
    return results


def _get_default_mgmt_params(strat_name: str, grid: dict[str, list[Any]]) -> dict[str, Any]:
    """Obtiene parámetros baseline de gestión desde STRATEGY_CONFIG o mediana del grid."""
    from strategy_params import STRATEGY_CONFIG

    cfg = STRATEGY_CONFIG.get(strat_name, {})
    return {k: cfg.get(k, grid[k][len(grid[k]) // 2]) for k in MANAGEMENT_KEYS if k in grid}


def _run_two_phase_optimization(
    df_base: pd.DataFrame,
    symbols: list[str],
    strat: str,
    grid: dict[str, list[Any]],
    fitness_fn: Callable[..., float],
    timeframe_resample: str | None = None,
) -> list[dict[str, Any]]:
    """Optimización en dos fases (Estructural A -> Gestión B) para preservar CPU y RAM."""
    grid_struct = {k: grid[k] for k in STRUCTURAL_KEYS if k in grid}
    base_mgmt = _get_default_mgmt_params(strat, grid)
    perms_a = [{**p, **base_mgmt} for p in _build_permutations(grid_struct)]
    res_a = _run_phase_eval(df_base, symbols, strat, perms_a, fitness_fn, timeframe_resample)

    best_struct = (
        {k: res_a[0]["params"][k] for k in STRUCTURAL_KEYS if k in res_a[0]["params"]}
        if res_a
        else {k: grid_struct[k][len(grid_struct[k]) // 2] for k in STRUCTURAL_KEYS}
    )
    grid_mgmt = {k: grid[k] for k in MANAGEMENT_KEYS if k in grid}
    perms_b = [{**best_struct, **p} for p in _build_permutations(grid_mgmt)]
    res_b = _run_phase_eval(df_base, symbols, strat, perms_b, fitness_fn, timeframe_resample)

    combined = res_b if res_b else res_a
    combined.sort(key=lambda x: x["fitness"], reverse=True)
    return combined


def run_strategy_optimization(
    strategy_name: str,
    sector_name: str,
    grid: dict[str, list[Any]],
    fitness_fn: Callable[..., float],
    days_history: int = 30,
    required_tfs: list[str] | None = None,
    timeframe_resample: str | None = None,
) -> list[dict[str, Any]]:
    """Ejecuta Grid Search conectado a load_sector_data optimizado anti-OOM."""
    tfs = required_tfs if required_tfs else ["15m"]
    df_base = _load_data_safe(sector_name, days_history, tfs)
    if df_base.empty:
        return []
    symbols = [s for s in df_base["symbol"].unique() if s] if "symbol" in df_base.columns else []
    if not symbols:
        return []
    if STRUCTURAL_KEYS.issubset(grid.keys()) and MANAGEMENT_KEYS.issubset(grid.keys()):
        return _run_two_phase_optimization(df_base, symbols, strategy_name, grid, fitness_fn, timeframe_resample)
    perms = _build_permutations(grid)
    return _run_phase_eval(df_base, symbols, strategy_name, perms, fitness_fn, timeframe_resample)


def _print_ranking_table(results: list[dict[str, Any]]) -> None:
    """Imprime el ranking tabular en consola con KPIs institucionales."""
    print("\n" + "=" * 70)
    print("🏆 RANKING DE CALIBRACIÓN - FENIX_ELITE")
    print("=" * 70)
    for i, res in enumerate(results[:10], 1):
        print(
            f"#{i:02d} | Fit: {res['fitness']:.3f} | PF: {res['pf']:.2f} | "
            f"WR: {res['wr']:.1f}% | DD: {res['max_dd']:.1f}% | Tr: {res['trades']} | "
            f"PnL: {res['pnl']:.1f} USDC"
        )
        print(f"     Params: {res['params']}")
    print("=" * 70 + "\n")


def _build_fenix_payload(strategy_name: str, best_res: dict[str, Any]) -> dict[str, Any]:
    """Construye payload institucional SSOT con elastic DD y claves canónicas."""
    from datetime import datetime, timezone
    params = dict(best_res.get("params", {}))
    max_dd = float(best_res.get("max_dd", 15.0))
    params["DD_CALIBRADO"] = max(10.0, min(round(max_dd * 1.5, 2), 15.0))
    return {
        "strategy": strategy_name,
        "fitness": round(float(best_res.get("fitness", 0.0)), 6),
        "trades": int(best_res.get("trades", 0)),
        "pf": round(float(best_res.get("pf", 0.0)), 4),
        "wr": round(float(best_res.get("wr", 0.0)), 4),
        "max_dd": round(max_dd, 4),
        "pnl": round(float(best_res.get("pnl", 0.0)), 4),
        "calibrated_at": datetime.now(timezone.utc).isoformat(),  # noqa: UP017
        "params": params,
    }


def _save_to_disk_atomic(path: Path, payload: dict[str, Any]) -> bool:
    """Escritura atómica en disco usando sufijo .tmp y os.replace."""
    import json
    import os
    tmp_path = path.with_suffix(".json.tmp")
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2)
        os.replace(tmp_path, path)
        return True
    except Exception as err:  # noqa: BLE001
        logger.error("[OPTIMIZER] Fallo escribiendo disco %s: %s", path.name, err)
        return False


def _save_to_db_safe(strategy_name: str, payload: dict[str, Any]) -> None:
    """Persistencia en PostgreSQL tolerante a fallos de red sin romper disco."""
    import json
    try:
        from alerts.portfolio_manager import portfolio_manager
        portfolio_manager.save_strategy_calibration_json(strategy_name, json.dumps(payload, indent=2))
    except Exception as db_err:  # noqa: BLE001
        logger.warning("[OPTIMIZER] Fallo no fatal guardando en BD para %s: %s", strategy_name, db_err)


def _persist_fenix_calibration(strat: str, best_result: dict[str, Any]) -> bool:
    """Valida, persiste en disco, muta el SSOT en RAM y respalda en BD."""
    from strategy_params import apply_calibrated_params, get_params_path
    pf, dd, tr = best_result.get("pf", 0.0), best_result.get("max_dd", 99.0), best_result.get("trades", 0)
    if not _is_calibration_valid(pf, dd, tr):
        return False
    payload = _build_fenix_payload(strat, best_result)
    path = get_params_path(strat)
    if not _save_to_disk_atomic(path, payload):
        return False
    apply_calibrated_params(strat, payload["params"])
    _save_to_db_safe(strat, payload)
    return True


def main() -> dict[str, Any] | None:
    """Punto de entrada CLI para calibración directa de Fenix_elite."""
    sector, grid = STRATEGY_CONFIG_MAP["Fenix_elite"]
    fitness_fn = STRATEGY_FITNESS_MAP["Fenix_elite"]
    results = run_strategy_optimization(
        "Fenix_elite", sector, grid, fitness_fn, days_history=30, required_tfs=["15m"]
    )
    if not results:
        logger.warning("⚠️ No se encontraron configuraciones válidas para Fenix_elite.")
        return None
    _print_ranking_table(results)
    best_res = results[0]
    persisted = _persist_fenix_calibration("Fenix_elite", best_res)
    if persisted:
        logger.info("✅ Parámetros de Fenix_elite aplicados y persistidos con éxito.")
    else:
        logger.warning("⚠️ Calibración de Fenix_elite no superó barreras institucionales.")
    return best_res["params"]


if __name__ == "__main__":
    main()


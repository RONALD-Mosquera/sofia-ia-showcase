import argparse
import asyncio
import itertools
import json
import sys
from pathlib import Path
from typing import Any

import pandas as pd
from tqdm import tqdm

sys.path.append(str(Path(__file__).resolve().parent.parent))

import gc
import math

from scanner.backtest_unified import (
    calculate_max_drawdown,
    load_sector_data,
    prepare_backtest_merged_df,
    simulate_backtest,
)
from strategy_params import (
    GLOBAL_MAX_TRADES,
    apply_momentum_culling,
    build_final_params,
    get_base_tf,
    get_be_v2_config,
    get_optimization_grid,
    get_production_timeframe,
    get_risk_control,
    passes_institutional_barriers,
)


def _passes_strategy_barriers(
    strategy_name: str,
    pf: Any,
    dd: Any,
    trades: Any,
    override_min_pf: float | None = None,
    override_max_dd: float | None = None,
    override_min_trades: int | None = None,
) -> tuple[bool, float, float, int]:
    """Evalúa barreras institucionales resolviendo overrides sobre get_risk_control."""
    rc = get_risk_control(strategy_name)
    min_pf = override_min_pf if override_min_pf is not None else float(rc.get("CALIBRATION_MIN_PF", 1.1))
    max_dd_limit = override_max_dd if override_max_dd is not None else float(rc.get("CALIBRATION_MAX_DD_PCT", 18.0))
    min_trades = override_min_trades if override_min_trades is not None else int(rc.get("CALIBRATION_MIN_TRADES", 30))
    ok = passes_institutional_barriers(pf, dd, trades, min_pf, max_dd_limit, min_trades)
    return ok, min_pf, max_dd_limit, min_trades


def _safe_metric_float(val: Any, default: float = 0.0) -> float:
    try:
        v = float(val)
        if math.isnan(v) or math.isinf(v):
            return default
        return v
    except (TypeError, ValueError):
        return default


def evaluate_fitness(
    profit_factor: float,
    win_rate: float,
    max_dd: float,
    total_trades: int,
    strategy_name: str
) -> float:
    """
    Fitness Calmar-inspired continuo: premia el ratio profit/riesgo con gradiente positivo
    para ranking MLOps sin hard-gates restrictivos en el valor escalar.
    """
    pf = _safe_metric_float(profit_factor, 1.0)
    wr = _safe_metric_float(win_rate, 0.0)
    dd = _safe_metric_float(max_dd, 100.0)

    dd_floor = max(dd, 0.5)
    calmar = (pf - 1.0) / (dd_floor / 100.0)
    wr_bonus = (wr / 100.0) * 0.5
    trade_confidence = min(total_trades / 100.0, 1.0) * 0.3

    fitness = _safe_metric_float(calmar + wr_bonus + trade_confidence, 0.0001)
    return max(fitness, 0.0001)


def run_optimization(
    strategy_name: str,
    sector_name: str,
    days_history: int = 30,
    use_ml: bool = False,
    use_lorentzian: bool = False,
    timeframe_fixed: str | None = None,
    dry_run: bool = False,
    df_base: pd.DataFrame | None = None,
    override_min_pf: float | None = None,
    override_max_dd: float | None = None,
    override_min_trades: int | None = None,
) -> list[dict[str, Any]]:
    print(f"Starting Dynamic Grid Search Optimization for Strategy: {strategy_name} on Sector: {sector_name}")
    

    
    base_tf = get_base_tf(strategy_name)
        
    # H2.8: Prevenir doble I/O en auto_calibrate
    if df_base is None:
        df_base = asyncio.run(load_sector_data(sector_name, days_history=days_history, timeframes=[base_tf]))
    
    if df_base is None:
        print("No data available for the requested sector.")
        return []
        
    assert df_base is not None

    if df_base.empty:
        print("No data available for the requested sector.")
        return []

    # F4: Filtrar por timeframe del silo si la columna existe (prevenir mezclar frecuencias en resample)
    if 'timeframe' in df_base.columns:
        target_tf = base_tf if (df_base['timeframe'] == base_tf).any() else (timeframe_fixed or base_tf)
        df_base = df_base[df_base['timeframe'] == target_tf]
        assert df_base is not None

    symbols = df_base['symbol'].unique()
    print(f"Loaded {len(symbols)} symbols. Preparing Dynamic Grid Space from SSOT...")

    # Pre-partición de DataFrames por símbolo en RAM (elimina slice/sort repetitivos)
    df_by_symbol = {sym: df_base[df_base['symbol'] == sym].sort_index() for sym in symbols}

    # 2. Obtener Grid Space dinámico desde strategy_params (SSOT)
    grid = get_optimization_grid(
        strategy_name=strategy_name,
        use_ml=use_ml,
        use_lorentzian=use_lorentzian,
        timeframe_fixed=timeframe_fixed
    )

    # Separar variables del Grupo A (modifican DataFrames / Indicadores) y Grupo B (FSM / Gestión de Riesgo)
    group_a_keys = [
        'TIMEFRAME', 'EMA_FAST', 'EMA_SLOW', 'ATR_LENGTH', 'ADX_THRESHOLD',
        'VAM_THRESHOLD', 'CLOSE_SIGNAL_THRESHOLD', 'FENIX_RSI_THRESHOLD',
        'SUPPORT_PROXIMITY_PCT', 'ADX_EXHAUSTION_CAP',
    ]
    grid_a = {k: grid[k] for k in group_a_keys if k in grid}
    grid_b = {k: grid[k] for k in grid if k not in group_a_keys}
    if get_be_v2_config().get("ENABLE_DYNAMIC_BE_V2", True):
        for dead_key in ("SCALE_OUT_R_TARGET", "SCALE_OUT_PCT"):
            if dead_key in grid_b and len(grid_b[dead_key]) > 1:
                grid_b[dead_key] = [grid_b[dead_key][0]]

    keys_a, values_a = zip(*grid_a.items()) if grid_a else ([], [])
    permutations_a = [dict(zip(keys_a, v)) for v in itertools.product(*values_a)] if keys_a else [{}]

    keys_b, values_b = zip(*grid_b.items()) if grid_b else ([], [])
    permutations_b = [dict(zip(keys_b, v)) for v in itertools.product(*values_b)] if keys_b else [{}]

    if dry_run:
        permutations_a = permutations_a[:2]
        permutations_b = permutations_b[:2]
        print(f"🏃 DRY-RUN MODE ACTIVO: Limitado a {len(permutations_a)} Grupo A x {len(permutations_b)} Grupo B")

    total_evals = len(permutations_a) * len(permutations_b)
    print(f"Total combinaciones a evaluar: {total_evals} ({len(permutations_a)} estructurales x {len(permutations_b)} FSM)")

    in_memory_ml_model = None
    if use_ml:
        print("Fase 0: Precargando Modelo de ML en memoria RAM con parámetros base (Cero E/S en disco)...")
        from ml_engine import fit_survival_model
        
        all_preload_trades = []
        for sym in symbols:
            res = simulate_backtest(
                df_base,
                sym,
                target_strategy=strategy_name,
                use_ml=False,
                use_lorentzian=False
            )
            if res:
                all_preload_trades.extend(res)
                
        # H2.9: MLOps Overload. El entrenamiento debe ejecutarse 1 sola vez
        # después de recolectar TODOS los trades de TODOS los símbolos,
        # NO adentro del bucle for sym in symbols.
        if len(all_preload_trades) > 0:
            fit_result = fit_survival_model(all_preload_trades, save_to_disk=False)
            in_memory_ml_model = fit_result.get("model")
            print(f"Modelo ML pre-entrenado 100% en RAM: {fit_result.get('status')} (Muestras: {fit_result.get('n_samples')})")
        else:
            print("Advertencia: No se recolectaron trades en la Fase 0 para entrenar el ML.")

    results: list[dict[str, Any]] = []

    # 3. Iteración Exhaustiva con Memoización y Arquitectura O(1) de Memoria
    # 🛡️ SOFIA FIX: disable=True para no saturar los logs con barras de progreso.
    pbar = tqdm(total=total_evals, desc=f"Optimizing {strategy_name}", disable=True)
    
    for group_a in permutations_a:
        timeframe_cand = group_a.get('TIMEFRAME', timeframe_fixed or get_production_timeframe(strategy_name))
        
        # 🚀 MEMOIZACIÓN DE INDICADORES: Precalcular df_merged por símbolo para este group_a
        override_a = {strategy_name: group_a}
        precalculated_dfs = {}
        for sym in symbols:
            df_sym = df_by_symbol.get(sym)
            if df_sym is not None and not df_sym.empty:
                precalculated_dfs[sym] = prepare_backtest_merged_df(
                    df_sym,
                    sym,
                    target_strategy=strategy_name,
                    override_configs=override_a,
                    timeframe_resample=timeframe_cand
                )

        for group_b in permutations_b:
            all_trades: list[Any] | None = None
            df_trades = None
            winners = None
            losers = None
            res = None
            pre_df = None
            try:
                params = {**group_a, **group_b}
                params_copy = params.copy()
                params_copy.pop('TIMEFRAME', None)
    
                # Extraer variables IA si existen
                ia_override = {}
                if 'KNN_NEIGHBORS' in params_copy:
                    ia_override['KNN_NEIGHBORS'] = params_copy.pop('KNN_NEIGHBORS')
                if 'ML_RISK_OFFSET' in params_copy:
                    ia_override['ML_RISK_OFFSET'] = params_copy.pop('ML_RISK_OFFSET')
                if 'ML_MIN_TRADES_TRAIN' in params_copy:
                    ia_override['ML_MIN_TRADES_TRAIN'] = params_copy.pop('ML_MIN_TRADES_TRAIN')
    
                override = {strategy_name: params_copy}
                all_trades = []
    
                # Ejecutar simulación para todos los símbolos reutilizando precalculated_dfs
                for sym in symbols:
                    pre_df = precalculated_dfs.get(sym)
                    if pre_df is None or pre_df.empty:
                        continue
                    res = simulate_backtest(
                        df_base,
                        sym,
                        target_strategy=strategy_name,
                        override_configs=override,
                        use_ml=use_ml,
                        use_lorentzian=use_lorentzian,
                        ia_override_configs=ia_override,
                        timeframe_resample=timeframe_cand,
                        ml_model=in_memory_ml_model,
                        precalculated_merged_df=pre_df
                    )
                    if res:
                        all_trades.extend(res)
    
                pbar.update(1)
    
                if not all_trades:
                    continue
    
                all_trades = apply_momentum_culling(all_trades, GLOBAL_MAX_TRADES)
    
                if not all_trades:
                    continue
    
                df_trades = pd.DataFrame(all_trades)
                
                total_trades = len(df_trades)
                if total_trades == 0:
                    continue
                    
                winners = df_trades[df_trades['pnl_usdc'] > 0]
                losers = df_trades[df_trades['pnl_usdc'] <= 0]
                win_rate = (len(winners) / total_trades) * 100.0
                
                gross_profit = winners['pnl_usdc'].sum()
                gross_loss = abs(losers['pnl_usdc'].sum())
                profit_factor = min(gross_profit / gross_loss, 20.0) if gross_loss > 0 else (20.0 if gross_profit > 0 else 0.0)
                pnl = df_trades['pnl_usdc'].sum()
                
                max_dd = calculate_max_drawdown(df_trades, initial_capital=750.0)  # type: ignore

                # H2.8 Math fix: No longer returning 0.0 for barrier failure. 
                # We calculate pure fitness and flag if it passes barriers for proper ranking.
                pf = _safe_metric_float(profit_factor, 1.0)
                wr = _safe_metric_float(win_rate, 0.0)
                dd = _safe_metric_float(max_dd, 100.0)
                
                passes_barriers, _, _, _ = _passes_strategy_barriers(
                    strategy_name, pf, dd, total_trades,
                    override_min_pf, override_max_dd, override_min_trades,
                )

                # Pure mathematical score, even if it fails barriers, to allow gradient/ranking
                fitness = evaluate_fitness(
                    profit_factor=pf,
                    win_rate=wr,
                    max_dd=dd,
                    total_trades=total_trades,
                    strategy_name=strategy_name
                )

                final_params = build_final_params(strategy_name, params)

                results.append({
                    'params': final_params,
                    'fitness': fitness,
                    'trades': total_trades,
                    'pf': pf,
                    'wr': wr,
                    'pnl': _safe_metric_float(pnl),
                    'max_dd': dd,
                    'passes_barriers': passes_barriers
                })
            except Exception as e:
                print(f"Error evaluating combination: {e}")
            finally:
                if 'winners' in locals(): del winners
                if 'losers' in locals(): del losers
                if 'res' in locals(): del res
                if 'pre_df' in locals(): del pre_df
                
                df_trades = None
                all_trades = None
                gc.collect()

    pbar.close()

    # 4. Ranking y Presentación
    if not results:
        print("No valid configurations evaluated.")
        return []

    results.sort(key=lambda x: (x.get('passes_barriers', False), x['fitness'], x['pf']), reverse=True)
    
    print("\n" + "="*80)
    print(f" TOP 5 COMBINATIONS FOR {strategy_name} ".center(80, '='))
    print("="*80)
    
    for i, top_res in enumerate(results[:5]):
        print(f"\nRank #{i+1} | Score: {top_res['fitness']:.4f}")
        print(f"Params : {top_res['params']}")
        print(f"Metrics: Trades: {top_res['trades']} | PF: {top_res['pf']:.2f} | WR: {top_res['wr']:.2f}% | DD: {top_res['max_dd']:.2f}% | PnL: ${top_res['pnl']:.2f}")

    best = results[0]
    best_ok, min_pf, max_dd_limit, min_trades = _passes_strategy_barriers(
        strategy_name, best['pf'], best['max_dd'], best['trades'],
        override_min_pf, override_max_dd, override_min_trades,
    )
    if best['fitness'] <= 0.0 or not best_ok:
        print(f"\n⚠️ [GATEWAY SSOT] Ninguna configuración superó las barreras institucionales (PF >= {min_pf}, DD <= {max_dd_limit}%, Min Trades {min_trades}).")
        print("Rechazando persistencia para evitar envenenamiento paramétrico en producción.")
        # Ya no retornamos [] aquí; dejamos que auto_calibrate.py rechace el config 
        # y así pueda imprimir las métricas reales que fallaron en lugar de 0.0 / 99%.

    # Output JSON estructurado para consumo de scripts/auto_calibrate.py
    print("\nOPTIMIZATION_RESULT_JSON:" + json.dumps({
        "strategy": strategy_name,
        "score": best['fitness'],
        "trades": best['trades'],
        "pf": best['pf'],
        "wr": best['wr'],
        "max_dd": best['max_dd'],
        "pnl": best['pnl'],
        "params": best['params']
    }))

    return results

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Hyperparameter Grid Search Optimizer")
    parser.add_argument("--strategy", type=str, required=True, help="Strategy to optimize (e.g., Vam_elite, Fenix_elite)")
    parser.add_argument("--sector", type=str, default=None, help="Sector to evaluate (e.g., ELITE, FENIX). Auto-assigned if empty.")
    parser.add_argument("--days", type=int, default=None, help="Number of days of history to optimize over.")
    parser.add_argument("--use-ml", action="store_true", help="Activar ML Engine Predictivo (Survival Prob)")
    parser.add_argument("--use-lorentzian", action="store_true", help="Activar filtro Lorentziano (KNN)")
    parser.add_argument("--timeframe", type=str, default=None, choices=["1h", "4h", "6h", "8h"], help="Fijar un timeframe específico para la optimización")
    parser.add_argument("--dry-run", action="store_true", help="Ejecución rápida de prueba reduciendo permutaciones")
    
    args = parser.parse_args()
    
    # Auto-assign sector based on strategy if not provided
    sector_name = args.sector
    if not sector_name:
        if args.strategy == "Vam_elite":
            sector_name = "ELITE"
        elif args.strategy == "Fenix_elite":
            sector_name = "FENIX"
        else:
            sector_name = "ALL"
            
    # Default days based on sector / strategy
    days_to_run = args.days
    if days_to_run is None:
        if args.strategy == "Vam_elite":
            days_to_run = 45
        else:
            days_to_run = 30
        
    run_optimization(
        strategy_name=args.strategy,
        sector_name=sector_name,
        days_history=days_to_run,
        use_ml=args.use_ml,
        use_lorentzian=args.use_lorentzian,
        timeframe_fixed=args.timeframe,
        dry_run=args.dry_run
    )

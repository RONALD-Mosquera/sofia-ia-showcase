"""
scanner/benchmark_fenix_multitf.py — Benchmark Cuantitativo Multi-Timeframe para Fenix_elite.
Evalúa Fenix_elite sobre los 9 activos de FENIX (FET, RSR, SUPER, IO, HBAR, ZK, UNI, AAVE, LINK)
en 1h, 4h, 6h, 1D y Dual-Timeframe (1h + filtro 4h), demostrando la erradicación de falsos positivos en ZK.
"""

import asyncio
import logging
import sys
from pathlib import Path
from typing import Any

BACKEND = Path(__file__).resolve().parent.parent
if str(BACKEND) not in sys.path:
    sys.path.insert(0, str(BACKEND))

import numpy as np
import pandas as pd

from scanner.backtest_unified import (
    calculate_max_drawdown,
    load_sector_data,
    simulate_backtest,
)
from strategy_params import (
    FENIX_CLUSTERS,
    GLOBAL_MAX_TRADES,
    apply_momentum_culling,
)

logger = logging.getLogger(__name__)

FENIX_SYMBOLS: list[str] = list(FENIX_CLUSTERS.keys())

BENCHMARK_MODES: list[dict[str, Any]] = [
    {"label": "1h", "macro_tf": "1h", "use_macro": False},
    {"label": "4h", "macro_tf": "4h", "use_macro": False},
    {"label": "6h", "macro_tf": "6h", "use_macro": False},
    {"label": "1D", "macro_tf": "1D", "use_macro": False},
    {"label": "Dual-TF (1h+4h)", "macro_tf": "1h", "use_macro": True},
]


def _build_synthetic_fenix_universe(days_history: int) -> pd.DataFrame:
    """Construye un dataset sintético multi-activo con ZK en downtrend persistente."""
    n_candles = days_history * 96  # 96 velas de 15m por día
    idx = pd.date_range("2026-01-01", periods=n_candles, freq="15min", tz="UTC")
    frames: list[pd.DataFrame] = []

    for sym in FENIX_SYMBOLS:
        if sym == "ZK":
            base = np.linspace(2.5, 0.8, n_candles)  # Downtrend sostenido (Falling Knife)
            # Rebotes alcistas temporales en 1h para inducir trampas alcistas locales
            oscillations = np.sin(np.linspace(0, 40, n_candles)) * 0.05
            prices = np.maximum(base + oscillations, 0.1)
        elif sym in ("FET", "AAVE", "LINK"):
            base = np.linspace(10.0, 18.0, n_candles)  # Tendencia alcista sólida
            oscillations = np.sin(np.linspace(0, 25, n_candles)) * 0.5
            prices = base + oscillations
        else:
            base = np.linspace(5.0, 6.5, n_candles)  # Rango alcista moderado
            oscillations = np.sin(np.linspace(0, 30, n_candles)) * 0.2
            prices = base + oscillations

        df_sym = pd.DataFrame(
            {
                "symbol": sym,
                "open": prices * 0.999,
                "high": prices * 1.008,
                "low": prices * 0.992,
                "close": prices,
                "volume": np.full(n_candles, 1000.0),
            },
            index=idx,
        )
        frames.append(df_sym)
    return pd.concat(frames)


def _load_or_synthesize_fenix_data(days_history: int, use_mock_if_empty: bool) -> pd.DataFrame:
    """Carga datos reales del sector FENIX o recurre al dataset sintético de calibración."""
    df_loaded = pd.DataFrame()
    try:
        df_loaded = asyncio.run(load_sector_data("FENIX", days_history=days_history, timeframes=["15m"]))
    except Exception as err:  # noqa: BLE001
        logger.warning("[BENCHMARK] Carga de red fallida (%s). Usando fallback.", err)

    if (df_loaded is None or df_loaded.empty) and use_mock_if_empty:
        return _build_synthetic_fenix_universe(days_history)
    return df_loaded if df_loaded is not None else pd.DataFrame()


def _simulate_single_mode(
    df_base: pd.DataFrame,
    macro_tf: str,
    use_macro: bool,
) -> list[dict[str, Any]]:
    """Simula una configuración de timeframe para todo el universo FENIX."""
    all_trades: list[dict[str, Any]] = []
    override = {
        "Fenix_elite": {
            "TIMEFRAME": macro_tf,
            "MACRO_TIMEFRAME": macro_tf,
            "USE_MACRO_FILTER": use_macro,
        }
    }
    for sym in FENIX_SYMBOLS:
        try:
            trades = simulate_backtest(
                df_base, sym, target_strategy="Fenix_elite", override_configs=override, timeframe_resample=macro_tf
            )
            if trades:
                all_trades.extend(trades)
        except Exception as err:  # noqa: BLE001
            logger.warning("[BENCHMARK] Error simulando %s: %s", sym, err)
    return apply_momentum_culling(all_trades, GLOBAL_MAX_TRADES) if all_trades else []


def _compute_mode_metrics(label: str, trades: list[dict[str, Any]]) -> dict[str, Any]:
    """Calcula vectorialmente los KPIs consolidados y el desempeño específico en ZK."""
    if not trades:
        return {
            "Timeframe / Modo": label, "Trades": 0, "Win Rate (%)": 0.0, "Profit Factor": 0.0,
            "Max DD (%)": 0.0, "PnL Total (USDC)": 0.0, "ZK Trades": 0, "ZK PnL (USDC)": 0.0,
            "ZK Falso Positivo": "SIN TRADES",
        }
    df = pd.DataFrame(trades)
    df_fenix = df[df["trigger_source"] == "Fenix_elite"]
    total = len(df_fenix)
    win_cnt = (df_fenix["pnl_usdc"] > 0).sum()
    wr = (win_cnt / total * 100.0) if total > 0 else 0.0
    gp = float(df_fenix.loc[df_fenix["pnl_usdc"] > 0, "pnl_usdc"].sum())
    gl = float(abs(df_fenix.loc[df_fenix["pnl_usdc"] <= 0, "pnl_usdc"].sum()))
    pf = (gp / gl) if gl > 0 else (20.0 if gp > 0 else 0.0)
    dd = float(calculate_max_drawdown(df_fenix, initial_capital=750.0))
    pnl = float(df_fenix["pnl_usdc"].sum())

    df_zk = df_fenix[df_fenix["symbol"] == "ZK"]
    zk_tr, zk_pnl = len(df_zk), float(df_zk["pnl_usdc"].sum()) if len(df_zk) > 0 else 0.0
    zk_status = "ERRADICADO" if zk_tr == 0 or zk_pnl >= 0 else "PRESENTE"
    return {
        "Timeframe / Modo": label, "Trades": total, "Win Rate (%)": round(wr, 1),
        "Profit Factor": round(pf, 2), "Max DD (%)": round(dd, 1), "PnL Total (USDC)": round(pnl, 2),
        "ZK Trades": zk_tr, "ZK PnL (USDC)": round(zk_pnl, 2), "ZK Falso Positivo": zk_status,
    }


def _format_benchmark_table(rows: list[dict[str, Any]]) -> str:
    """Genera una tabla ASCII institucional legible para presentación y reportes."""
    lines = [
        "=" * 110,
        f"{'Timeframe / Modo':<18} | {'Trades':<6} | {'Win Rate':<12} | {'Profit Factor':<13} | {'Max DD':<10} | {'PnL (USDC)':<12} | {'ZK Trades':<9} | {'ZK PnL':<8} | {'ZK Estado'}",
        "=" * 110,
    ]
    for r in rows:
        lines.append(
            f"{r['Timeframe / Modo']:<18} | {r['Trades']:<6} | {r['Win Rate (%)']:>5.1f}%      | {r['Profit Factor']:>6.2f}        | {r['Max DD (%)']:>5.1f}%    | {r['PnL Total (USDC)']:>10.2f}   | {r['ZK Trades']:<9} | {r['ZK PnL (USDC)']:>6.1f}   | {r['ZK Falso Positivo']}"
        )
    lines.append("=" * 110)
    return "\n".join(lines)


def run_fenix_multitf_benchmark(
    days_history: int = 30,
    use_mock_if_empty: bool = True,
) -> pd.DataFrame:
    """Ejecuta el benchmark multi-timeframe completo para Fenix_elite."""
    df_universe = _load_or_synthesize_fenix_data(days_history, use_mock_if_empty)
    if df_universe.empty:
        logger.error("[BENCHMARK] No se pudieron obtener datos del universo FENIX.")
        return pd.DataFrame()

    results: list[dict[str, Any]] = []
    for mode in BENCHMARK_MODES:
        trades = _simulate_single_mode(df_universe, mode["macro_tf"], mode["use_macro"])
        metrics = _compute_mode_metrics(mode["label"], trades)
        results.append(metrics)

    df_res = pd.DataFrame(results)
    table_str = _format_benchmark_table(results)
    print("\n" + table_str + "\n")
    return df_res


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run_fenix_multitf_benchmark(days_history=30, use_mock_if_empty=True)

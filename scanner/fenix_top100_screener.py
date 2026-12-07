"""
scanner/fenix_top100_screener.py — Screener Cuantitativo Efímero en RAM (Top 100 Hyperliquid DEX).
Evalúa liquidez 24h, simula Super Fénix 1H de forma 100% vectorizada y asigna clústeres de correlación.
"""

import asyncio
import gc
import logging
import sys
import time
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

_BACKEND_DIR = Path(__file__).resolve().parent.parent
if str(_BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(_BACKEND_DIR))

from exchange_client import get_exchange
from scanner.backtest_unified import resolve_hyperliquid_symbol
from scanner.super_fenix import (
    _compute_fenix_indicators,
    _compute_fenix_signals,
    _normalize_df_index,
    _resample_causal,
    _resolve_fenix_params,
)
from sectors import MEMES_SET, clean_symbol, is_blacklisted

logger = logging.getLogger(__name__)

_EXCLUDED_MEMES: frozenset[str] = frozenset({
    "DOGE", "SHIB", "KSHIB", "PEPE", "KPEPE", "WIF", "BONK", "KBONK", "FLOKI", "KFLOKI",
    "POPCAT", "BRETT", "MEW", "BOME", "NEIRO", "KNEIRO", "MOODENG", "GOAT", "PNUT", "SPX",
    "PENGU", "APE", "FARTCOIN", "PUMP", "VINE", "NIL", "PEOPLE", "CASHCAT", "MEME"
})
_CORE_MAJORS: set[str] = {"ETH", "BNB", "XRP", "ADA"}
_DEFI_INFRA: set[str] = {"AAVE", "LINK", "UNI", "OP", "MKR", "CRV", "LDO", "PENDLE", "JUP", "ONDO", "ENA"}
_ROUND_TRIP_COST: float = 2.0 * (0.00035 + 0.00020)
_MAX_HOLDING_BARS: int = 16


def extract_24h_volume(ticker: dict[str, Any]) -> float:
    """Extrae el volumen nocional 24h en USD soportando formatos CCXT e info nativo de Hyperliquid."""
    info = ticker.get("info") if isinstance(ticker.get("info"), dict) else {}
    raw_vol = (
        ticker.get("dayNtlVlm")
        or ticker.get("quoteVolume")
        or (info.get("dayNtlVlm") if isinstance(info, dict) else 0.0)
        or 0.0
    )
    try:
        return float(raw_vol)
    except (TypeError, ValueError):
        return 0.0


def filter_top100_candidates(tickers: dict[str, dict[str, Any]], top_n: int = 100) -> list[str]:
    """Filtra activos excluyendo MEMES_SET, BTC y lista negra, ordenando por volumen 24h descendente."""
    vol_by_sym: dict[str, float] = {}
    for raw_sym, t_data in tickers.items():
        if not isinstance(t_data, dict):
            continue
        base = clean_symbol(raw_sym)
        if not base or base == "BTC" or base in MEMES_SET or base.upper() in _EXCLUDED_MEMES or is_blacklisted(base):
            continue
        vol = extract_24h_volume(t_data)
        if vol > vol_by_sym.get(base, -1.0):
            vol_by_sym[base] = vol
    ranked = sorted(vol_by_sym.items(), key=lambda item: item[1], reverse=True)
    return [sym for sym, _ in ranked[:top_n]]


def assign_fenix_clusters(symbols: list[str]) -> dict[str, str]:
    """Agrupa los activos seleccionados en 3 clústeres de correlación para el Cluster Heat Guard."""
    clusters: dict[str, str] = {}
    for sym in symbols:
        clean_s = clean_symbol(sym)
        if clean_s in _CORE_MAJORS:
            clusters[clean_s] = "CLUSTER_FENIX_CORE"
        elif clean_s in _DEFI_INFRA:
            clusters[clean_s] = "CLUSTER_FENIX_DEFI"
        else:
            clusters[clean_s] = "CLUSTER_FENIX_L1"
    return clusters


def _compute_metrics_from_returns(arg1: Any, arg2: Any) -> dict[str, Any]:
    """Calcula métricas de trade con regularización bayesiana y penalización de muestra pequeña."""
    sym, rets = (arg1, arg2) if isinstance(arg1, str) else (arg2, arg1)
    n = len(rets)
    if n == 0:
        return {"symbol": sym, "trades": 0, "total_trades": 0, "pf": 0.0, "profit_factor": 0.0,
                "win_rate": 0.0, "max_dd": 0.0, "score": 0.0, "calmar_score": 0.0, "passed": False}
    wins, losses = rets[rets > 0.0], rets[rets <= 0.0]
    wr, gp, gl = float(len(wins) / n * 100.0), float(wins.sum()), float(abs(losses.sum()))
    pf = (min(1.0 + (gp * 10.0), 3.0) if n < 3 else min(gp / 0.005, 10.0)) if gl < 1e-6 else min(gp / gl, 15.0)
    eq = 1.0 + rets.cumsum()
    dd_series = (eq - eq.cummax()) / eq.cummax().clip(lower=1e-9)
    mdd = float(abs(dd_series.min()) * 100.0)
    conf = min(n / 6.0, 1.0) * (1.0 - (1.0 / (n + 1.0)))
    score = (((pf - 1.0) / (max(mdd, 1.0) / 100.0)) + (wr / 100.0) * 1.5) * conf
    passed = n >= 4 and pf >= 1.20 and wr >= 50.0 and mdd <= 15.0
    return {
        "symbol": sym, "trades": n, "total_trades": n, "pf": round(pf, 4),
        "profit_factor": round(pf, 4), "win_rate": round(wr, 2), "max_dd": round(mdd, 2),
        "score": round(float(score), 4), "calmar_score": round(float(score), 4), "passed": passed,
    }


def _resolve_vectorized_trade_side(d: pd.DataFrame, is_long: bool, h: int = _MAX_HOLDING_BARS) -> pd.Series:
    """Calcula retornos netos vectorizados con SL/TP dinámico y timeout a H barras."""
    sig = d["long_signal" if is_long else "short_signal"].shift(1, fill_value=False).astype(bool)
    entry = d["close"]
    sl = np.minimum(d["base_sl_long"], entry * 0.999) if is_long else np.maximum(d["base_sl_short"], entry * 1.001)
    tp = (entry + 2.0 * (entry - sl)) if is_long else (entry - 2.0 * (sl - entry))
    events, exits = [], []
    for k in range(1, h + 1):
        sl_hit = (d["low"].shift(-k) <= sl) if is_long else (d["high"].shift(-k) >= sl)
        tp_hit = (d["high"].shift(-k) >= tp) if is_long else (d["low"].shift(-k) <= tp)
        exit_sig = d["close_signal"].shift(-k).fillna(False).astype(bool)
        events.append(sl_hit | tp_hit | exit_sig)
        exits.append(np.where(sl_hit, sl, np.where(tp_hit, tp, d["close"].shift(-k))))
    ev_mat = np.asarray(np.column_stack(events), dtype=bool)
    ex_mat = np.asarray(np.column_stack(exits), dtype=float)
    has_ev = np.any(ev_mat, axis=1)
    first_idx = np.argmax(ev_mat, axis=1)
    picked = np.take_along_axis(ex_mat, first_idx.reshape(-1, 1), axis=1).ravel()
    chosen_exit = np.where(has_ev, picked, d["close"].shift(-h))
    gross = ((chosen_exit - entry) if is_long else (entry - chosen_exit)) / entry.clip(lower=1e-9)
    net_rets = (gross - _ROUND_TRIP_COST).replace([np.inf, -np.inf], np.nan)
    return net_rets[sig]


def evaluate_symbol_in_ram(df_15m: pd.DataFrame, symbol: str) -> dict[str, Any]:
    """Ejecuta el backtest vectorizado 1H de Super Fénix en RAM sin tocar disco."""
    ind_cfg, rsi_t, prox, adx_c, sl_m, atr_fb = _resolve_fenix_params(
        "Fenix_elite", None, None, None, None, None, None
    )
    d = _resample_causal(_normalize_df_index(df_15m), "1h")
    if len(d) < 30:
        return _compute_metrics_from_returns(pd.Series(dtype=float), symbol)
    d = _compute_fenix_indicators(d, ind_cfg, atr_fb)
    d = _compute_fenix_signals(d, ind_cfg, rsi_t, prox, adx_c, sl_m, atr_fb)
    long_rets = _resolve_vectorized_trade_side(d, is_long=True)
    short_rets = _resolve_vectorized_trade_side(d, is_long=False)
    trade_rets = pd.concat([long_rets, short_rets]).dropna().sort_index()
    return _compute_metrics_from_returns(symbol, trade_rets)


async def _fetch_candidate_15m_ram(exchange: Any, markets: dict[str, Any], sym: str, days: int) -> pd.DataFrame:
    """Descarga velas 15m en memoria RAM para un símbolo candidato sin escribir Parquet."""
    ccxt_sym = resolve_hyperliquid_symbol(markets, sym) or f"{sym}/USDC:USDC"
    since_ms = int((time.time() - days * 86400) * 1000)
    ohlcv = await exchange.fetch_ohlcv(ccxt_sym, timeframe="15m", since=since_ms, limit=4500)
    if not ohlcv or len(ohlcv) < 30:
        return pd.DataFrame()
    df = pd.DataFrame(ohlcv[:-1], columns=["timestamp", "open", "high", "low", "close", "volume"])
    return _normalize_df_index(df)


async def _scan_candidates_in_ram(
    exchange: Any, markets: dict[str, Any], candidates: list[str], days: int, sleep_sec: float
) -> list[dict[str, Any]]:
    """Descarga y evalúa concurrentemente o por lotes cada candidato en RAM liberando memoria."""
    metrics: list[dict[str, Any]] = []
    for idx, sym in enumerate(candidates):
        if idx % 10 == 0 or idx == len(candidates) - 1:
            logger.info("Escaneando [%d/%d]: %s...", idx + 1, len(candidates), sym)
        df_ram = await _fetch_candidate_15m_ram(exchange, markets, sym, days)
        if not df_ram.empty:
            metrics.append(evaluate_symbol_in_ram(df_ram, sym))
        del df_ram
        gc.collect()
        if sleep_sec > 0 and idx % 3 == 2:
            await asyncio.sleep(sleep_sec)
    return metrics


async def run_fenix_top100_screener(
    days: int = 45,
    top_n: int = 100,
    sleep_sec: float = 0.25,
) -> dict[str, Any]:
    """Ejecuta el Screener Top 100 de Hyperliquid en RAM y retorna de 9 a 12 activos óptimos."""
    exchange = await get_exchange()
    try:
        tickers = await exchange.fetch_tickers()
        markets = await exchange.load_markets()
        candidates = filter_top100_candidates(tickers, top_n=top_n)
        logger.info("Filtrados %d activos candidatos del Top 100 para evaluar.", len(candidates))
        metrics = await _scan_candidates_in_ram(exchange, markets, candidates, days, sleep_sec)
    finally:
        await exchange.close()
        gc.collect()
    passed = [m for m in metrics if m.get("passed")]
    ranked = sorted(passed if len(passed) >= 9 else metrics, key=lambda x: x["score"], reverse=True)
    selected = [m["symbol"] for m in ranked[:12]]
    return {"selected_assets": selected, "clusters": assign_fenix_clusters(selected), "metrics": ranked[:12]}


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    print("\n" + "=" * 70)
    print("🚀 SOFIA IA — FENIX TOP 100 SCREENER (Hyperliquid L1 RAM-Only)".center(70))
    print("=" * 70 + "\n")
    report = asyncio.run(run_fenix_top100_screener())
    print("\n" + "=" * 70)
    print("🏆 RESULTADOS FENIX TOP 100 SCREENER".center(70))
    print("=" * 70)
    print(f"\n📊 Total Activos Seleccionados: {len(report['selected_assets'])}")
    print(f"🗂️  Activos: {', '.join(report['selected_assets'])}\n")
    header = f"{'Símbolo':<10} | {'Clúster':<22} | {'Trades':<8} | {'PF':<8} | {'WinRate%':<10} | {'MaxDD%':<8} | {'Score':<8}"
    print(header)
    print("-" * len(header))
    for m in report.get("metrics", []):
        sym = m["symbol"]
        cl = report["clusters"].get(sym, "N/A")
        print(f"{sym:<10} | {cl:<22} | {m['trades']:<8} | {m['pf']:<8.2f} | {m['win_rate']:<10.2f} | {m['max_dd']:<8.2f} | {m['score']:<8.2f}")
    print("=" * len(header) + "\n")


if __name__ == "__main__":
    main()

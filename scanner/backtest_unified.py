import argparse
import asyncio
import logging
import math
import os
import sys
import time
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pandas_ta as ta
from dotenv import load_dotenv

backend_path = str(Path(__file__).resolve().parent.parent)
if backend_path not in sys.path:
    sys.path.append(backend_path)

load_dotenv(dotenv_path=Path(backend_path) / ".env")

from collections import OrderedDict

from filelock import FileLock

from alerts.risk_filter_v2 import evaluate_entry_filters_v2, should_block_early_ewmac_reversal
from sectors import (
    ACTIVE_UNIVERSE,
    ELITE_SET,
    FENIX_SET,
    clean_symbol,
    is_strategy_allowed,
)
from strategy_params import (
    ACTIVE_STRATEGIES,
    FIT_K_VAL,
    GLOBAL_MAX_TRADES,
    STRATEGY_CONFIG,
    compute_max_notional_size,
    get_base_tf,
    get_be_v2_config,
    get_cooldown_v2_config,
    get_dynamic_strategy_config,
    get_ewmac_config,
    get_ewmac_guard_config,
    get_fenix_indicator_config,
    get_filter_v2_config,
    get_ia_config,
    get_production_timeframe,
)

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

HISTORY_DIR = Path(backend_path).parent / "data" / "history"
BACKTEST_SLIPPAGE_BPS: float = 10.0

# 🧠 Estado Global de Caché L1 (RAM) y Locks de Concurrencia
_IN_MEMORY_CACHE: OrderedDict = OrderedDict()
_FETCH_LOCKS: OrderedDict = OrderedDict()
MAX_CACHE_SIZE: int = 40
PENALTY_TTL: float = 300.0
LAST_LOAD_FAILED_ITEMS: list = []


def clear_in_memory_cache() -> None:
    """Libera la caché OHLCV L1 en RAM tras finalizar calibración o entrenamiento."""
    _IN_MEMORY_CACHE.clear()

from alerts.lorentzian_engine import LorentzianEngine, compute_f3_volatility_norm_15m
from ml_engine import predict_trade_sizing


def resolve_hyperliquid_symbol(markets: dict, base_sym: str) -> str | None:
    """Resuelve la denominación exacta del mercado perp en Hyperliquid."""
    candidates = [
        f"{base_sym}/USDC:USDC",
        f"k{base_sym}/USDC:USDC",
        f"K{base_sym}/USDC:USDC",
        f"{base_sym.upper()}/USDC:USDC",
        f"{base_sym.lower()}/USDC:USDC"
    ]
    for c in candidates:
        if c in markets:
            return c
    for m in markets.keys():
        if clean_symbol(m) == clean_symbol(base_sym):
            return m
    return None

async def fetch_and_cache_symbol_candles(exchange, symbol: str, timeframe: str, days: int = 30) -> pd.DataFrame | None:
    """
    Descarga velas históricas nativas directamente de Hyperliquid vía CCXT,
    purga la última vela no cerrada y la persiste localmente en data/history/{clean_symbol}_{timeframe}.parquet.
    Implementa caché multinivel:
      - L1 (RAM OrderedDict FIFO con deepcopy anti-mutabilidad)
      - L2 (Parquet 24h asíncrono con escritura atómica)
      - L3 (Exchange API con FileLock inter-procesos y timeout anti-deadlock)
    """
    clean_sym = clean_symbol(symbol)
    cache_key = (clean_sym, timeframe, days)
    
    # 🛡️ Zona Crítica 1 (Intra-Proceso): Lazy Lock atómico
    if cache_key not in _FETCH_LOCKS:
        if len(_FETCH_LOCKS) >= MAX_CACHE_SIZE:
            keys_to_remove = []
            for k, lk in _FETCH_LOCKS.items():
                if not lk.locked():
                    keys_to_remove.append(k)
                    if len(_FETCH_LOCKS) - len(keys_to_remove) < MAX_CACHE_SIZE:
                        break
            for k in keys_to_remove:
                _FETCH_LOCKS.pop(k, None)
        _FETCH_LOCKS[cache_key] = asyncio.Lock()
    lock = _FETCH_LOCKS[cache_key]
    _FETCH_LOCKS.move_to_end(cache_key)
    
    async with lock:
        # 1. Nivel 1: L1 RAM Cache (FIFO con deepcopy para garantizar inmutabilidad)
        if cache_key in _IN_MEMORY_CACHE:
            return _IN_MEMORY_CACHE[cache_key].copy(deep=True)
            
        os.makedirs(HISTORY_DIR, exist_ok=True)
        file_path = HISTORY_DIR / f"{clean_sym}_{timeframe}.parquet"
        legacy_csv_file = HISTORY_DIR / f"{clean_sym}_{timeframe}.csv.gz"
        
        # 🧹 Garbage Collection: Eliminar basura heredada (.csv.gz) si existe
        if legacy_csv_file.exists():
            try:
                legacy_csv_file.unlink()
                logger.info(f"Eliminado archivo de caché heredado: {legacy_csv_file.name}")
            except Exception as e:
                logger.warning(f"No se pudo eliminar {legacy_csv_file.name}: {e}")

        failed_path = HISTORY_DIR / f"{clean_sym}_{timeframe}.failed"

        # Función auxiliar para lectura y formateo de Parquet desde disco
        def _read_parquet_disk(ignore_ttl: bool = False, apply_imputation: bool = False) -> pd.DataFrame | None:
            if not os.path.exists(file_path):
                return None
            mtime = os.path.getmtime(file_path)
            
            if not ignore_ttl:
                is_failed = os.path.exists(failed_path)
                failed_mtime = os.path.getmtime(failed_path) if is_failed else 0
                in_quarantine = is_failed and (time.time() - failed_mtime < PENALTY_TTL)
                if in_quarantine:
                    return _read_parquet_disk(ignore_ttl=True, apply_imputation=True)
                
                if time.time() - mtime >= 86400:
                    return None

            try:
                df_disk = pd.read_parquet(file_path, engine='pyarrow')
                required_cols = {"timestamp", "symbol", "open", "high", "low", "close", "volume"}
                if df_disk is None or df_disk.empty or not required_cols.issubset(set(df_disk.columns)):
                    logger.warning(f"⚠️ [PARQUET CORRUPT/INCOMPLETE] Eliminando caché inválida {file_path.name}")
                    file_path.unlink(missing_ok=True)
                    return None
                df_disk['datetime'] = pd.to_datetime(df_disk['timestamp'], unit='ms', utc=True)
                df_disk.sort_values(by=['symbol', 'datetime'], inplace=True)
                df_disk.set_index('datetime', inplace=True)
                
                if not df_disk.empty:
                    time_span_days = (df_disk.index.max() - df_disk.index.min()).total_seconds() / 86400  # type: ignore
                    if ignore_ttl or time_span_days >= (days * 0.8) or (days <= 3 and time_span_days >= 1.0):
                        cutoff = pd.Timestamp(time.time() - days * 86400, unit='s', tz='UTC')
                        df_res = df_disk[df_disk.index >= cutoff].copy()  # type: ignore
                        if apply_imputation and not df_res.empty:
                            last_row = df_res.iloc[[-1]].copy()
                            last_row.index = [pd.Timestamp(time.time(), unit='s', tz='UTC')]
                            last_row['is_imputed'] = True
                            df_res['is_imputed'] = False
                            df_res = pd.concat([df_res, last_row])
                        return df_res
            except Exception as err:
                logger.warning(f"Error al leer Parquet para {symbol} ({file_path.name}): {err}")
                try:
                    file_path.unlink(missing_ok=True)
                except Exception:
                    pass
            return None

        # 2. Nivel 2: Comprobación rápida L2 (Disco Parquet 24h)
        df_l2 = await asyncio.to_thread(_read_parquet_disk)
        if df_l2 is not None and not df_l2.empty:
            if not df_l2.get('is_imputed', pd.Series(False)).any():
                _IN_MEMORY_CACHE[cache_key] = df_l2
                while len(_IN_MEMORY_CACHE) > MAX_CACHE_SIZE:
                    _IN_MEMORY_CACHE.popitem(last=False)
            return df_l2.copy(deep=True)

        # 3. Nivel 3: Exchange API con OS-Lock Inter-Procesos (FileLock) y Timeout Anti-Deadlock
        lock_path = file_path.with_suffix('.parquet.lock')
        
        def _acquire_file_lock() -> FileLock:
            fl = FileLock(str(lock_path), timeout=60, thread_local=False)
            fl.acquire()
            return fl

        file_lock = None
        try:
            file_lock = await asyncio.to_thread(_acquire_file_lock)
            
            # Re-verificar si otro proceso completó la descarga mientras esperábamos el lock
            df_recheck = await asyncio.to_thread(_read_parquet_disk)
            if df_recheck is not None and not df_recheck.empty:
                _IN_MEMORY_CACHE[cache_key] = df_recheck
                while len(_IN_MEMORY_CACHE) > MAX_CACHE_SIZE:
                    _IN_MEMORY_CACHE.popitem(last=False)
                return df_recheck.copy(deep=True)

            # Log consolidado trasladado a market_data_service.py
            since = int((time.time() - days * 86400) * 1000)
            now = int(time.time() * 1000)
            limit = 5000
            all_candles = []
            current_since = since
            
            fetch_failed = False
            while current_since < now:
                try:
                    ohlcv = await exchange.fetch_ohlcv(symbol, timeframe=timeframe, since=current_since, limit=limit)
                    if not ohlcv:
                        break
                    all_candles.extend(ohlcv)
                    last_ts = ohlcv[-1][0]
                    if last_ts <= current_since:
                        break
                    if timeframe == '1m':
                        step_ms = 60000
                    elif timeframe == '15m':
                        step_ms = 900000
                    else:
                        step_ms = 3600000
                    current_since = last_ts + step_ms
                    if len(ohlcv) < limit * 0.8:
                        break
                    await asyncio.sleep(0.15)
                except Exception as e:
                    logger.warning(f"Fetch error for {symbol} ({timeframe}): {e}")
                    fetch_failed = True
                    await asyncio.sleep(1.0)
                    break

            if not all_candles and not fetch_failed:
                return pd.DataFrame()
                
            if all_candles:
                df_full = pd.DataFrame(all_candles, columns=["timestamp", "open", "high", "low", "close", "volume"])
                df_full.drop_duplicates(subset=['timestamp'], inplace=True)
                df_full.sort_values('timestamp', inplace=True)
                df_full.reset_index(drop=True, inplace=True)
                df_full["symbol"] = clean_sym
                
                time_span_days = (df_full['timestamp'].max() - df_full['timestamp'].min()) / (1000 * 86400)
                if time_span_days < (days * 0.8) and not (days <= 3 and time_span_days >= 1.0):
                    # ──────────────────────────────────────────────────────────────────────
                    # 🛡️ [FLAT-PADDING / BFILL] Activo nuevo con historia insuficiente
                    # (e.g. un listing reciente con < 24 días de historia frente a los 30 solicitados).
                    # En lugar de marcar fetch_failed y perder los datos reales, rellenamos
                    # hacia ATRÁS clonando la primera vela disponible con volume=0.
                    #
                    # ¿Por qué volume=0 y precio open constante?
                    #   • ATR = max(high-low, abs(high-prev_close), abs(low-prev_close))
                    #     En filas de padding: high==low==open==close → ATR_pad = 0.
                    #     El ATR del activo queda intacto (media del período real) sin ruido.
                    #   • EWMAC opera sobre closes: una secuencia plana produce EMA_fast ≈
                    #     EMA_slow → señal ≈ 0, sin picos artificiales.
                    #   • CVD (volume) = 0 → momentum_cvd no se contamina.
                    #
                    # Nota de seguridad: el guardrail de 'purge last unclosed candle' se
                    # aplica **después** del padding para no purgar filas sintéticas.
                    # ──────────────────────────────────────────────────────────────────────
                    if len(df_full) >= 1:
                        # Se reactiva Flat-Padding para cumplir con cobertura estricta (Vector C)
                        # Calcular cuántas velas de padding se necesitan según el timeframe
                        tf_ms_map = {'1m': 60_000, '3m': 180_000, '5m': 300_000,
                                     '15m': 900_000, '30m': 1_800_000,
                                     '1h': 3_600_000, '4h': 14_400_000,
                                     '1d': 86_400_000}
                        tf_ms_pad = tf_ms_map.get(timeframe, 900_000)
                        
                        target_start_ms = int((time.time() - days * 86400) * 1000)
                        oldest_ts = int(df_full['timestamp'].min())
                        n_pad = max(0, (oldest_ts - target_start_ms) // tf_ms_pad)
                        
                        if n_pad > 0:
                            missing_ratio = n_pad / (n_pad + len(df_full))
                            if missing_ratio > 0.8:
                                logger.warning(
                                    f"🚫 [PIPELINE PROTECT] Histórico real insuficiente para {symbol} "
                                    f"({missing_ratio:.1%} missing). Descartando (max_pad=80%)."
                                )
                                return None

                            first_row = df_full.iloc[0]
                            # [C5] Guardia NaN: si open de la primera vela es NaN/None/<=0,
                            # aplicar Flat-Padding con NaN destruiría la garantía ATR_pad=0
                            # y generaría picos artificiales de volatilidad en el tensor ML.
                            # Fallback: intentar 'close' como precio ancla alternativo.
                            import math as _bfill_math
                            _raw_open = first_row['open']
                            _raw_close = first_row.get('close', _raw_open) if hasattr(first_row, 'get') else first_row['close']

                            def _is_valid_price(v) -> bool:
                                """Retorna True si v es un float finito y positivo."""
                                try:
                                    return float(v) > 0 and not _bfill_math.isnan(float(v))
                                except (TypeError, ValueError):
                                    return False

                            if _is_valid_price(_raw_open):
                                anchor_price = float(_raw_open)
                            elif _is_valid_price(_raw_close) and _raw_close is not None:
                                anchor_price = float(_raw_close)
                                logger.warning(
                                    f"⚠️ [FLAT-PADDING] {symbol}: open de primera vela inválido "
                                    f"({_raw_open}). Usando close={anchor_price:.6f} como ancla."
                                )
                            else:
                                # Sin precio ancla válido: abortar padding para no corromper tensor ML
                                logger.error(
                                    f"❌ [FLAT-PADDING ABORTADO] {symbol}: primera vela con "
                                    f"open={_raw_open} y close={_raw_close} inválidos (NaN/0/None). "
                                    f"Padding omitido — invariancia de dimensiones en riesgo. "
                                    f"Marcando fetch_failed para reintentar en próximo ciclo."
                                )
                                fetch_failed = True
                                # Saltamos el bloque de padding para no contaminar df_full
                                n_pad = 0

                            if n_pad > 0:  # Solo ejecutar si el anchor es válido
                                # Generar timestamps sintéticos hacia el pasado (orden ascendente)
                                pad_timestamps = [oldest_ts - (i + 1) * tf_ms_pad for i in range(n_pad)]
                                pad_timestamps.reverse()  # Cronológico ascendente

                                pad_data = {
                                    'timestamp': pad_timestamps,
                                    'open':   [anchor_price] * n_pad,
                                    'high':   [anchor_price] * n_pad,  # high==low==open → ATR_pad=0
                                    'low':    [anchor_price] * n_pad,
                                    'close':  [anchor_price] * n_pad,
                                    'volume': [0.0] * n_pad,           # volume=0 → CVD neutro
                                    'symbol': [clean_sym] * n_pad,
                                    '_is_padded': [True] * n_pad,
                                }
                                df_pad = pd.DataFrame(pad_data)
                                df_full['_is_padded'] = False
                                df_full = pd.concat([df_pad, df_full], ignore_index=True)
                                logger.info(
                                    f"✅ [FLAT-PADDING] {symbol}: {n_pad} velas sintéticas (bfill) prepend. "
                                    f"Precio ancla: {anchor_price:.6f}. Total velas: {len(df_full)}."
                                )
                        # Descarga parcialmente exitosa — no marcar como fetch_failed (si no se abortó antes)
                        if not fetch_failed:
                            fetch_failed = False
                    else:
                        fetch_failed = True
            else:
                df_full = pd.DataFrame()
            
            if fetch_failed:
                failed_path.touch()
                df_imputed = await asyncio.to_thread(lambda: _read_parquet_disk(ignore_ttl=True, apply_imputation=True))
                return df_imputed if df_imputed is not None else pd.DataFrame()
            
            # 🛡️ GUARDRAIL: Purge the last unclosed candle to eliminate Look-Ahead Bias
            if len(df_full) > 1:
                df_full = df_full.iloc[:-1]
                
            # 🛡️ Casting selectivo: OHLC se mantiene en float64 (precisión cripto / memecoins),
            # mientras volume pasa a float32 para reducir peso de RAM / optimizar deepcopy.
            for col in ['open', 'high', 'low', 'close']:
                if col in df_full.columns:
                    df_full[col] = df_full[col].astype('float64')
            if 'volume' in df_full.columns:
                df_full['volume'] = df_full['volume'].astype('float32')
            if 'timestamp' in df_full.columns:
                df_full['timestamp'] = df_full['timestamp'].astype('int64')
                
            # 🛡️ Escritura Atómica en Disco (.tmp -> os.replace)
            tmp_file = file_path.with_suffix('.parquet.tmp')
            
            def _write_parquet_atomic():
                try:
                    df_full.to_parquet(tmp_file, engine='pyarrow', index=False, compression='snappy')
                    os.replace(tmp_file, file_path)
                finally:
                    if os.path.exists(tmp_file):
                        try:
                            os.remove(tmp_file)
                        except OSError:
                            pass
                
            await asyncio.to_thread(_write_parquet_atomic)
            
            df_full['datetime'] = pd.to_datetime(df_full['timestamp'], unit='ms', utc=True)
            df_full.sort_values(by=['symbol', 'datetime'], inplace=True)
            df_full.set_index('datetime', inplace=True)
            
            # Guardar en L1
            _IN_MEMORY_CACHE[cache_key] = df_full
            while len(_IN_MEMORY_CACHE) > MAX_CACHE_SIZE:
                _IN_MEMORY_CACHE.popitem(last=False)
                
            return df_full.copy(deep=True)
        finally:
            if file_lock is not None:
                try:
                    await asyncio.to_thread(file_lock.release)
                except Exception:
                    pass

async def load_sector_data(
    target_sector: str,
    days_history: int = 30,
    timeframes: list[str] | None = None
) -> pd.DataFrame:
    """
    Carga o descarga de Hyperliquid DEX el conjunto de datos base (15m) para el sector indicado.
    El motor quant (vam12) construirá dinámicamente cualquier macro timeframe.
    """
    if target_sector.upper() == 'ALL':
        symbols_to_load = list(ACTIVE_UNIVERSE)
    elif target_sector.upper() == 'ELITE':
        symbols_to_load = list(ELITE_SET)
    elif target_sector.upper() == 'FENIX':
        symbols_to_load = list(FENIX_SET)
    else:
        symbols_to_load = []

    if not symbols_to_load:
        logger.error(f"No symbols found for sector: {target_sector}")
        return pd.DataFrame()

    strat_map = {'ELITE': 'Vam_elite', 'FENIX': 'Fenix_elite'}
    if timeframes:
        tfs_to_load = [t for t in timeframes if isinstance(t, str)]
    else:
        base_tf = get_base_tf(strat_map.get(target_sector.upper()))
        tfs_to_load = [base_tf]

    if not tfs_to_load:
        logger.error(f"No valid timeframes provided for sector {target_sector}: {timeframes}")
        return pd.DataFrame()

    logger.info(
        f"Loading Hyperliquid base data for {len(symbols_to_load)} symbols in sector {target_sector} "
        f"(days: {days_history}, timeframes: {tfs_to_load})..."
    )
    
    from exchange_client import get_exchange
    exchange = await get_exchange()
    
    expected = len(symbols_to_load) * len(tfs_to_load)
    failed_items = []
    
    try:
        all_base = []
        markets = await exchange.load_markets()

        async def fetch_base(base_sym: str, tf: str):
            ccxt_sym = resolve_hyperliquid_symbol(markets, base_sym)
            if not ccxt_sym:
                logger.warning(f"Symbol {base_sym} not found in Hyperliquid markets.")
                return (f"{base_sym}_{tf}", None)
            try:
                target_days = days_history
                df = await fetch_and_cache_symbol_candles(exchange, ccxt_sym, tf, days=target_days)
                if df is not None and not df.empty:
                    df_tagged = df.copy()
                    df_tagged["timeframe"] = tf
                    if "symbol" not in df_tagged.columns:
                        df_tagged["symbol"] = base_sym
                    return (f"{base_sym}_{tf}", df_tagged)
                return (f"{base_sym}_{tf}", None)
            except Exception as e:
                logger.warning(f"Could not load data for {ccxt_sym} ({tf}): {e}")
                return (f"{base_sym}_{tf}", None)

        # ── Paginación en chunks: evita Thundering Herd y protege el Circuit Breaker WAF ──
        # Lanzar todos los coroutines a la vez (incluso con Semaphore) llena el scheduler
        # del Event Loop y puede activar el Circuit Breaker por ráfaga de conexiones TCP.
        # Con chunks de 3 + pausa inter-lote, la tasa de peticiones nunca supera el Leaky Bucket.
        from exchange_client import analytics_circuit
        all_pairs = [(sym, tf) for sym in symbols_to_load for tf in tfs_to_load]
        CHUNK_SIZE = 3

        for i in range(0, len(all_pairs), CHUNK_SIZE):
            # Verificación O(1) del circuito antes de cada lote
            is_open, rem = analytics_circuit.check_state()
            if is_open:
                logger.warning(
                    f"🛡️ [LOAD SECTOR] Circuit Breaker analytics ABIERTO "
                    f"({rem:.1f}s restantes). Abortando descarga del lote [{i}..{i+CHUNK_SIZE}]."
                )
                # Marcar el resto como fallidos y salir
                for sym, tf in all_pairs[i:]:
                    failed_items.append(f"{sym}_{tf}")
                break

            chunk = all_pairs[i:i + CHUNK_SIZE]
            chunk_results = await asyncio.gather(
                *[fetch_base(sym, tf) for sym, tf in chunk],
                return_exceptions=True
            )
            for result in chunk_results:
                if isinstance(result, BaseException):
                    logger.debug(f"[LOAD SECTOR] Excepción en chunk: {result}")
                    continue
                item_key, df = result
                if df is not None:
                    all_base.append(df)
                    # [SSOT §12.11]: Flat-padding válido NO es un fallo de sector
                    if 'is_imputed' in df.columns and df['is_imputed'].any():
                        logger.debug(f"ℹ️ [FLAT-PADDING ACTIVO] {item_key} opera con imputación de varianza cero.")
                else:
                    failed_items.append(item_key)

            # Micro-pausa inter-lote para respetar el Leaky Bucket del WAF
            await asyncio.sleep(1.2)

    finally:
        await exchange.close()

    global LAST_LOAD_FAILED_ITEMS
    LAST_LOAD_FAILED_ITEMS = failed_items

    loaded = len(all_base)
    # P3: Guard de cobertura anti-descarte silencioso
    if loaded < expected:
        coverage = loaded / expected if expected > 0 else 0.0
        logger.error(
            f"❌ [SECTOR DATA] Cobertura insuficiente para '{target_sector}': "
            f"{loaded}/{expected} descargados ({coverage * 100:.1f}%). Símbolos/TFs fallidos: {failed_items}"
        )
        if coverage < 0.80:
            logger.critical(
                f"🚨 [SECTOR DATA] Cobertura por debajo del umbral mínimo del 80.0% ({coverage * 100:.1f}%). "
                f"Abortando carga para el sector {target_sector} para evitar calibración sobre universo degradado."
            )
            return pd.DataFrame()

    df_base_cat = pd.concat(all_base, ignore_index=False) if all_base else pd.DataFrame()
    if isinstance(df_base_cat, pd.Series):
        return df_base_cat.to_frame()
    return df_base_cat


async def _fetch_btc_tf_frame(exchange: Any, ccxt_sym: str, tf: str, days_history: int) -> pd.DataFrame | None:
    """Descarga y etiqueta un DataFrame de BTC para un timeframe puntual."""
    df = await fetch_and_cache_symbol_candles(exchange, ccxt_sym, tf, days=days_history)
    if df is None or df.empty:
        return None
    tagged = df.copy()
    tagged["timeframe"] = tf
    tagged["symbol"] = "BTC"
    return tagged


async def load_btc_ohlcv(
    days_history: int = 30,
    timeframes: list[str] | None = None,
) -> pd.DataFrame:
    """Descarga/lee velas OHLCV de BTC de forma aislada sin alterar load_sector_data."""
    from exchange_client import get_exchange

    tfs = [t for t in timeframes if isinstance(t, str)] if timeframes else ["15m"]
    if not tfs:
        return pd.DataFrame()
    exchange = await get_exchange()
    frames: list[pd.DataFrame] = []
    try:
        markets = await exchange.load_markets()
        ccxt_sym = resolve_hyperliquid_symbol(markets, "BTC")
        if not ccxt_sym:
            return pd.DataFrame()
        for tf in tfs:
            tagged = await _fetch_btc_tf_frame(exchange, ccxt_sym, tf, days_history)
            if tagged is not None:
                frames.append(tagged)
    finally:
        await exchange.close()
    return pd.concat(frames, ignore_index=False) if frames else pd.DataFrame()


from scanner.vam12 import _normalize_df_index, _resample_causal, get_vectorized_signals


def precalculate_legacy_top50(
    df_sym_1m: pd.DataFrame,
    adx_threshold: float = 22.0,
    vam_threshold: float = 0.2,
    macro_tf: str = '6h',
    ema_fast_len: int = 13,
    ema_slow_len: int = 64,
    atr_length: int = 14,
    close_signal_threshold: float = 0.02
) -> pd.DataFrame:
    df_sig = get_vectorized_signals(
        df_sym_1m,
        strategy_name="Vam_elite",
        timeframe_resample=macro_tf,
        ema_fast=ema_fast_len,
        ema_slow=ema_slow_len,
        atr_length=atr_length,
        adx_length=14,
        vam_threshold=vam_threshold,
        adx_threshold=adx_threshold,
        close_signal_threshold=close_signal_threshold,
        shift_signals=True
    )
    df_res = pd.DataFrame(index=df_sym_1m.index)
    if df_sig.empty:
        df_res['legacy_long_signal'] = False
        df_res['legacy_short_signal'] = False
        df_res['legacy_close_signal'] = False
        df_res['legacy_signal'] = 0.0
        df_res['atr_shifted'] = np.nan
        df_res['adx'] = 0.0
        df_res['ema_leg'] = np.nan
        return df_res
        
    df_res['legacy_long_signal'] = df_sig['long_signal'].values
    df_res['legacy_short_signal'] = df_sig['short_signal'].values
    df_res['legacy_close_signal'] = df_sig['close_signal'].values
    df_res['legacy_signal'] = df_sig['signal'].values
    df_res['atr_shifted'] = df_sig['atr_shifted'].values
    df_res['adx'] = df_sig['adx'].values
    df_res['ema_leg'] = df_sig['ema_slow'].values
    return df_res


def precalculate_fenix_indicators(
    df_sym: pd.DataFrame,
    macro_tf: str = "1h",
    ema_fast_len: int = 50,
    ema_slow_len: int = 144,
    fenix_rsi_threshold: float = 35.0,
    support_proximity_pct: float = 0.02,
    adx_exhaustion_cap: float = 38.0,
    stop_loss_atr_mult: float = 2.5,
    use_macro_filter: bool = False,
) -> pd.DataFrame:
    """Precalcula señales e indicadores vectorizados y causales para Fenix_elite."""
    from scanner.super_fenix import get_vectorized_signals as get_fenix_vec
    df_sig = get_fenix_vec(
        df_sym,
        strategy_name="Fenix_elite",
        timeframe_resample=macro_tf,
        ema_fast=ema_fast_len,
        ema_slow=ema_slow_len,
        fenix_rsi_threshold=fenix_rsi_threshold,
        support_proximity_pct=support_proximity_pct,
        adx_exhaustion_cap=adx_exhaustion_cap,
        stop_loss_atr_mult=stop_loss_atr_mult,
        shift_signals=True,
        use_macro_filter=use_macro_filter,
    )
    df_res = pd.DataFrame(index=df_sym.index)
    if df_sig.empty:
        df_res["fenix_long_signal"] = False
        df_res["fenix_short_signal"] = False
        df_res["fenix_close_signal"] = False
        df_res["fenix_signal"] = 0.0
        df_res["atr_shifted"] = np.nan
        df_res["adx"] = 0.0
        df_res["ema_fenix"] = np.nan
        return df_res
    df_res["fenix_long_signal"] = df_sig["long_signal"].values
    df_res["fenix_short_signal"] = df_sig["short_signal"].values
    df_res["fenix_close_signal"] = df_sig["close_signal"].values
    df_res["fenix_signal"] = df_sig["signal"].values
    df_res["atr_shifted"] = df_sig["atr_shifted"].values
    df_res["adx"] = df_sig["adx"].values
    df_res["ema_fenix"] = df_sig["ema_slow"].values
    return df_res


def _compute_15m_adx(df: pd.DataFrame) -> pd.Series:
    """Calcula ADX(14) sobre velas base 15m preservando NaN en warmup."""
    if df.empty or len(df) < 14:
        return pd.Series(np.nan, index=df.index, dtype=float)
    adx_df = ta.adx(
        df["high"].astype(float),
        df["low"].astype(float),
        df["close"].astype(float),
        length=14,  # type: ignore[arg-type]
    )
    if adx_df is not None and not adx_df.empty and "ADX_14" in adx_df.columns:
        return pd.to_numeric(adx_df["ADX_14"], errors="coerce").astype(float)
    return pd.Series(np.nan, index=df.index, dtype=float)


def _compute_lorentz_feature_series(df: pd.DataFrame) -> pd.DataFrame:
    """Precalcula features 15m Lorentzianas sin enmascarar NaN de warmup (<200 velas)."""
    closes_s = df["close"].astype(float)
    safe_close = closes_s.where(closes_s > 0.0, np.nan)
    mom10 = ta.mom(closes_s, length=10)
    ema200 = ta.ema(closes_s, length=200) if len(df) >= 200 else None
    safe_ema200 = ema200.where(ema200 > 0.0, np.nan) if (ema200 is not None and not ema200.empty) else None
    f4_s = ((safe_close - safe_ema200) / safe_ema200) * 100.0 if safe_ema200 is not None else np.nan
    rsi14 = ta.rsi(closes_s, length=14)
    low_s = df["low"].astype(float) if "low" in df.columns else closes_s
    roll_min = low_s.rolling(window=min(50, max(len(df), 1)), min_periods=1).min()
    return pd.DataFrame(
        {
            "adx15": _compute_15m_adx(df),
            "f2_momentum_score": pd.to_numeric(mom10, errors="coerce") if mom10 is not None else np.nan,
            "f3_volatility_norm": compute_f3_volatility_norm_15m(df),
            "ema200": pd.to_numeric(ema200, errors="coerce") if ema200 is not None else np.nan,
            "f4_macro_stretch": pd.to_numeric(f4_s, errors="coerce") if isinstance(f4_s, pd.Series) else np.nan,
            "rsi14": pd.to_numeric(rsi14, errors="coerce") if rsi14 is not None else np.nan,
            "f6_support_prox": ((safe_close - roll_min) / safe_close) * 100.0,
        },
        index=df.index,
    )


def _align_bool_series_causal(series_macro: pd.Series, target_index: pd.Index) -> pd.Series:
    """Alinea una serie booleana macro shift(1) hacia el índice base con ffill causal."""
    aligned = series_macro.reindex(target_index.union(series_macro.index)).ffill().reindex(target_index)
    return aligned.fillna(False).astype(bool)


def _compute_fit_triggers_df(
    df: pd.DataFrame,
    macro_tf: str = "6h",
    ema_fast_len: int = 13,
    ema_slow_len: int = 64,
    atr_len: int = 14,
) -> tuple[pd.Series, pd.Series]:
    """Vectoriza FIT 6H con desviación poblacional (ddof=0) y .shift(1) causal."""
    empty = pd.Series(False, index=df.index, dtype=bool)
    if df.empty or (not isinstance(df.index, pd.DatetimeIndex) and "timestamp" not in df.columns):
        return empty, empty.copy()
    df_proc = _normalize_df_index(df)
    d_6h = _resample_causal(df_proc, macro_tf)
    if len(d_6h) < ema_slow_len + 24:
        return empty, empty.copy()
    ema_f = ta.ema(d_6h["close"], length=ema_fast_len)  # type: ignore[arg-type]
    ema_s = ta.ema(d_6h["close"], length=ema_slow_len)  # type: ignore[arg-type]
    atr_m = ta.atr(d_6h["high"], d_6h["low"], d_6h["close"], length=atr_len)  # type: ignore[arg-type]
    if ema_f is None or ema_s is None or atr_m is None:
        return empty, empty.copy()
    vam_s = (ema_f - ema_s) / atr_m.where(atr_m > 0.0, np.nan)
    umbral = float(FIT_K_VAL) * vam_s.rolling(window=24, min_periods=24).std(ddof=0)
    delta = vam_s - vam_s.shift(1)
    fit_l = _align_bool_series_causal(((umbral > 1e-8) & (delta <= -umbral)).shift(1), df_proc.index)
    fit_s = _align_bool_series_causal(((umbral > 1e-8) & (delta >= umbral)).shift(1), df_proc.index)
    return pd.Series(fit_l.to_numpy(), index=df.index, dtype=bool), pd.Series(
        fit_s.to_numpy(), index=df.index, dtype=bool
    )


def prepare_backtest_merged_df(
    df_base: pd.DataFrame,
    symbol: str,
    target_strategy: str = "ALL",
    timeframe_resample: str | None = None,
    override_configs: dict | None = None
) -> pd.DataFrame | None:
    """
    Prepara un DataFrame unificado para el motor del simulador de backtest.
    Carga configuraciones dinámicas desde strategy_params y calcula los VAM / Fenix indicators
    sin depender de un macro DataFrame (vam12 y super_fenix hacen resample causalmente).
    """
    if df_base.empty:
        return None

    if 'symbol' in df_base.columns and (df_base['symbol'] == symbol).all():
        df_sym = df_base
    else:
        df_sym = df_base[df_base['symbol'] == symbol].sort_index()
    if df_sym.empty:
        return None

    # Load Dynamic SSOT Parameters
    cfg_vam_elite = get_dynamic_strategy_config("Vam_elite", "NORMAL")
    cfg_fenix = get_dynamic_strategy_config("Fenix_elite", "NORMAL")

    if override_configs:
        if "Vam_elite" in override_configs: cfg_vam_elite.update(override_configs["Vam_elite"])
        if "Fenix_elite" in override_configs: cfg_fenix.update(override_configs["Fenix_elite"])

    # Resolve macro timeframe and EWMAC/FENIX config
    ewmac_elite = get_ewmac_config("Vam_elite")
    fenix_ind = get_fenix_indicator_config("Fenix_elite")

    target_macro_tf_elite = timeframe_resample
    if not target_macro_tf_elite:
        if override_configs and "Vam_elite" in override_configs and "TIMEFRAME" in override_configs["Vam_elite"]:
            target_macro_tf_elite = override_configs["Vam_elite"]["TIMEFRAME"]
        elif "MACRO_TIMEFRAME" in cfg_vam_elite:
            target_macro_tf_elite = cfg_vam_elite["MACRO_TIMEFRAME"]
        else:
            target_macro_tf_elite = get_production_timeframe("Vam_elite")

    target_macro_tf_fenix = timeframe_resample
    if not target_macro_tf_fenix:
        if override_configs and "Fenix_elite" in override_configs and "TIMEFRAME" in override_configs["Fenix_elite"]:
            target_macro_tf_fenix = override_configs["Fenix_elite"]["TIMEFRAME"]
        elif override_configs and "Fenix_elite" in override_configs and "MACRO_TIMEFRAME" in override_configs["Fenix_elite"]:
            target_macro_tf_fenix = override_configs["Fenix_elite"]["MACRO_TIMEFRAME"]
        elif "MACRO_TIMEFRAME" in cfg_fenix:
            target_macro_tf_fenix = cfg_fenix["MACRO_TIMEFRAME"]
        else:
            target_macro_tf_fenix = get_production_timeframe("Fenix_elite")

    ema_fast_elite = int(cfg_vam_elite.get("EMA_FAST", ewmac_elite.get("EMA_FAST", 13)))
    ema_slow_elite = int(cfg_vam_elite.get("EMA_SLOW", ewmac_elite.get("EMA_SLOW", 64)))
    atr_len_elite = int(cfg_vam_elite.get("ATR_LENGTH", ewmac_elite.get("ATR_LENGTH", 14)))

    ema_fast_fenix = int(cfg_fenix.get("EMA_FAST", fenix_ind.get("EMA_FAST", 50)))
    ema_slow_fenix = int(cfg_fenix.get("EMA_SLOW", fenix_ind.get("EMA_SLOW", 144)))
    use_macro_fenix = bool(cfg_fenix.get("USE_MACRO_FILTER", False))

    # Precalculate indicators using dynamic thresholds
    logger.debug(f"timeframe_resample='{timeframe_resample}'")
    logger.debug(f"target_macro_tf_elite='{target_macro_tf_elite}'")

    df_legacy = pd.DataFrame()
    if target_strategy in ("ALL", "Vam_elite"):
        df_legacy = precalculate_legacy_top50(
            df_sym,  # type: ignore
            adx_threshold=float(cfg_vam_elite.get('ADX_THRESHOLD', 18.0)),
            vam_threshold=float(cfg_vam_elite.get('VAM_THRESHOLD', 0.10)),
            macro_tf=target_macro_tf_elite,
            ema_fast_len=ema_fast_elite,
            ema_slow_len=ema_slow_elite,
            atr_length=atr_len_elite,
            close_signal_threshold=float(cfg_vam_elite.get('CLOSE_SIGNAL_THRESHOLD', 0.02))
        )

    df_fenix = pd.DataFrame()
    if target_strategy in ("ALL", "Fenix_elite"):
        df_fenix = precalculate_fenix_indicators(
            df_sym,  # type: ignore
            macro_tf=target_macro_tf_fenix,
            ema_fast_len=ema_fast_fenix,
            ema_slow_len=ema_slow_fenix,
            fenix_rsi_threshold=float(cfg_fenix.get('FENIX_RSI_THRESHOLD', 35.0)),
            support_proximity_pct=float(cfg_fenix.get('SUPPORT_PROXIMITY_PCT', 0.02)),
            adx_exhaustion_cap=float(cfg_fenix.get('ADX_EXHAUSTION_CAP', 38.0)),
            stop_loss_atr_mult=float(cfg_fenix.get('STOP_LOSS_ATR_MULT', 2.5)),
            use_macro_filter=use_macro_fenix,
        )
    
    if df_legacy.empty and df_fenix.empty:
        return None

    df_merged = df_sym.copy()
    if not df_legacy.empty:
        df_legacy = df_legacy.rename(columns={'atr_shifted': 'atr_leg', 'adx': 'adx_leg'})
        df_merged = df_merged.join(df_legacy)
    if not df_fenix.empty:
        df_fenix = df_fenix.rename(columns={'atr_shifted': 'atr_fenix', 'adx': 'adx_fenix'})
        df_merged = df_merged.join(df_fenix)
        
    if 'atr_leg' not in df_merged and 'atr_fenix' not in df_merged:
        return None

    feat_df = _compute_lorentz_feature_series(df_merged)
    fit_l, fit_s = _compute_fit_triggers_df(
        df_sym,  # type: ignore[arg-type]
        macro_tf=target_macro_tf_elite,
        ema_fast_len=ema_fast_elite,
        ema_slow_len=ema_slow_elite,
        atr_len=atr_len_elite,
    )
    df_merged = df_merged.join(feat_df)
    df_merged["fit_long_trig"] = fit_l.to_numpy()
    df_merged["fit_short_trig"] = fit_s.to_numpy()
    return df_merged  # type: ignore


def _classify_exit_cooldown_v2(exit_reason: str, net_pnl: float) -> str:
    """Clasifica POST_TP solo en TAKE_PROFIT / STOP_LOSS (BE/Trailing) con PnL neto > 0."""
    reason_u = (exit_reason or "").upper()
    if reason_u in ("TAKE_PROFIT", "STOP_LOSS") and net_pnl > 0.0:
        return "POST_TP"
    return "POST_SL"


def _resolve_p1_stop_cooldown_delta(exit_reason: str) -> pd.Timedelta | None:
    """Retorna duración de cooldown [P1] por símbolo (15m Hard SL / 60m Soft SL o FIT)."""
    reason_u = (exit_reason or "").upper()
    if reason_u == "HARD_STOP_LOSS":
        return pd.Timedelta(minutes=15)
    if reason_u in ("SOFT_STOP_LOSS", "INVALID_THESIS_EXIT"):
        return pd.Timedelta(minutes=60)
    return None


def _record_cooldown_v2(
    cooldown_reg: dict[tuple[str, str], dict[str, Any]],
    symbol_u: str,
    dir_str: str,
    exit_ts: Any,
    net_pnl: float,
    cd_cfg: dict[str, Any],
    exit_reason: str = "",
) -> None:
    """Registra cooldown direccional V2 post-cierre (POST_TP vs POST_SL) en simulación."""
    if not isinstance(exit_ts, pd.Timestamp):
        return
    cd_type = (
        _classify_exit_cooldown_v2(exit_reason, net_pnl)
        if exit_reason
        else ("POST_TP" if net_pnl > 0.0 else "POST_SL")
    )
    tp_h = float(cd_cfg.get("COOLDOWN_POST_TP_HOURS", 6.0))
    sl_h = float(cd_cfg.get("COOLDOWN_POST_SL_HOURS", 2.0))
    hours = tp_h if cd_type == "POST_TP" else sl_h
    cooldown_reg[(symbol_u, dir_str)] = {
        "type": cd_type,
        "closed_at": exit_ts,
        "expires_at": exit_ts + pd.Timedelta(hours=hours),
    }


def _allows_cooldown_v2(
    cooldown_reg: dict[tuple[str, str], dict[str, Any]],
    symbol_u: str,
    dir_str: str,
    cur_ts: Any,
    ema_dist: float,
    rsi_val: float,
    cd_cfg: dict[str, Any],
) -> bool:
    """Evalúa compuerta direccional V2: POST_SL inquebrantable y bypass POST_TP tras >=90m."""
    if not isinstance(cur_ts, pd.Timestamp):
        return True
    entry = cooldown_reg.get((symbol_u, dir_str))
    if not entry:
        return True
    if cur_ts >= entry["expires_at"]:
        cooldown_reg.pop((symbol_u, dir_str), None)
        return True
    if entry.get("type") == "POST_SL":
        return False
    elapsed_s = (cur_ts - entry["closed_at"]).total_seconds()
    min_elapsed_s = float(cd_cfg.get("COOLDOWN_PULLBACK_MIN_ELAPSED_MINUTES", 90.0)) * 60.0
    if elapsed_s < min_elapsed_s:
        return False
    if not (math.isfinite(ema_dist) and math.isfinite(rsi_val)):
        return False
    max_ema = float(cd_cfg.get("COOLDOWN_PULLBACK_MAX_EMA_DIST", 3.5))
    rsi_min = float(cd_cfg.get("COOLDOWN_PULLBACK_RSI_MIN", 40.0))
    rsi_max = float(cd_cfg.get("COOLDOWN_PULLBACK_RSI_MAX", 60.0))
    return abs(ema_dist) <= max_ema and rsi_min <= rsi_val <= rsi_max


def _compute_net_pnl(
    qty: float,
    entry_px: float,
    exit_px: float,
    pnl_pct: float,
    *,
    apply_entry_slippage: bool = True,
    apply_exit_slippage: bool = True,
    slippage_bps: float = BACKTEST_SLIPPAGE_BPS,
) -> float:
    """Calcula el PnL neto descontando comisiones taker L1 (0.035%/lado) y slippage (bps/lado)."""
    gross_pnl = (qty * entry_px) * pnl_pct
    entry_fee = qty * entry_px * 0.00035
    exit_fee = qty * exit_px * 0.00035
    slip_rate = max(0.0, slippage_bps) / 10000.0
    entry_slip = (qty * entry_px * slip_rate) if apply_entry_slippage else 0.0
    exit_slip = (qty * exit_px * slip_rate) if apply_exit_slippage else 0.0
    return gross_pnl - (entry_fee + exit_fee + entry_slip + exit_slip)


def _update_sl_monotonic(pos: dict[str, Any], candidate_sl: float, direction: str) -> None:
    """Actualiza sl_price estrictamente de forma monótona en favor de la posición."""
    if (direction == "LONG" and candidate_sl > pos["sl_price"]) or (
        direction == "SHORT" and candidate_sl < pos["sl_price"]
    ):
        pos["sl_price"] = candidate_sl
        pos["trailing_active"] = True


def _try_be_v2_scale_out(
    pos: dict[str, Any],
    entry: float,
    direction: str,
    mult: float,
    risk_pct: float,
    fav_pct: float,
    be_cfg: dict[str, Any],
) -> None:
    """Ejecuta scale-out BE V2 L2 en memoria acumulando PnL neto en realized_partial_pnl."""
    trig_l2 = min(
        float(be_cfg.get("BE_L2_TRIGGER_PCT", 4.8)),
        float(be_cfg.get("BE_L2_TRIGGER_R", 0.80)) * risk_pct,
    )
    if pos.get("scale_out_done", False) or fav_pct < trig_l2:
        return
    so_price = entry * (1.0 + (trig_l2 / 100.0) * mult)
    ratio = float(be_cfg.get("BE_L2_PARTIAL_RATIO", 0.40))
    partial_net = _compute_net_pnl(pos["size"] * ratio, entry, so_price, trig_l2 / 100.0)
    pos["realized_partial_pnl"] = float(pos.get("realized_partial_pnl", 0.0)) + partial_net
    pos["size"] *= 1.0 - ratio
    pos["scale_out_done"] = True
    off_l2 = min(float(be_cfg.get("BE_L2_SL_OFFSET_PCT", 2.5)), 0.40 * risk_pct)
    _update_sl_monotonic(pos, entry * (1.0 + (off_l2 / 100.0) * mult), direction)
    pos["break_even_done"] = True


def _try_be_v2_l1(
    pos: dict[str, Any],
    entry: float,
    direction: str,
    mult: float,
    risk_pct: float,
    fav_pct: float,
    be_cfg: dict[str, Any],
    is_bull_long: bool,
) -> None:
    """Aplica Break-Even V2 L1 (asimétrico BULL LONG vs BEAR/SHORT) de forma monótona."""
    pct_key = "BE_BULL_LONG_TRIGGER_PCT" if is_bull_long else "BE_TRIGGER_PCT"
    r_key = "BE_BULL_LONG_TRIGGER_R" if is_bull_long else "BE_TRIGGER_R"
    off_key = "BE_BULL_LONG_SL_OFFSET_PCT" if is_bull_long else "BE_SL_OFFSET_PCT"
    trig_l1 = min(
        float(be_cfg.get(pct_key, 4.0 if is_bull_long else 3.2)),
        float(be_cfg.get(r_key, 0.75 if is_bull_long else 0.55)) * risk_pct,
    )
    if not pos.get("break_even_done", False) and fav_pct >= trig_l1:
        off_l1 = float(be_cfg.get(off_key, 0.25))
        _update_sl_monotonic(pos, entry * (1.0 + (off_l1 / 100.0) * mult), direction)
        pos["break_even_done"] = True


def _apply_be_v2_exit_step(
    pos: dict[str, Any],
    hi: float,
    lo: float,
    be_cfg: dict[str, Any],
    *,
    market_regime: str = "BEAR_OR_CHOP",
) -> None:
    """Aplica Break-Even Dinámico M2/V2 acumulando parciales en realized_partial_pnl."""
    entry = float(pos["entry_price"])
    if entry <= 0.0:
        return
    direction = str(pos["direction"]).upper()
    mult = 1.0 if direction == "LONG" else -1.0
    risk_pct = (max(abs(entry - float(pos["initial_sl"])), 1e-8) / entry) * 100.0
    fav_pct = (((hi if mult > 0.0 else lo) - entry) / entry) * 100.0 * mult
    is_bull_long = (
        direction == "LONG"
        and bool(be_cfg.get("ENABLE_DYNAMIC_REGIME_M2", False))
        and (market_regime or "").strip().upper() == "BULL"
    )
    if not is_bull_long:
        _try_be_v2_scale_out(pos, entry, direction, mult, risk_pct, fav_pct, be_cfg)
    _try_be_v2_l1(pos, entry, direction, mult, risk_pct, fav_pct, be_cfg, is_bull_long)


def _apply_legacy_be_and_scaleout(
    pos: dict[str, Any],
    hi: float,
    lo: float,
    strat_config: dict[str, Any],
) -> None:
    """Aplica BE y scale-out legacy acumulando el parcial sin duplicar trades."""
    direction = str(pos["direction"]).upper()
    mult = 1.0 if direction == "LONG" else -1.0
    entry = float(pos["entry_price"])
    r_dist = max(abs(entry - float(pos["initial_sl"])), 1e-8)
    if not pos.get("break_even_done", False):
        be_trig = entry + mult * (float(strat_config.get("BREAK_EVEN_R_TARGET", 1.0)) * r_dist)
        if (hi >= be_trig) if mult > 0.0 else (lo <= be_trig):
            _update_sl_monotonic(pos, entry * (1.00035 if mult > 0.0 else 0.99965), direction)
            pos["break_even_done"] = True
    if not pos.get("scale_out_done", False):
        so_r = float(strat_config.get("SCALE_OUT_R_TARGET", 2.0))
        so_price = entry + mult * (so_r * r_dist)
        if (hi >= so_price) if mult > 0.0 else (lo <= so_price):
            so_pct = float(strat_config.get("SCALE_OUT_PCT", 0.5))
            pnl_pct = ((so_price - entry) / entry) * mult
            pos["realized_partial_pnl"] = float(pos.get("realized_partial_pnl", 0.0)) + _compute_net_pnl(
                pos["size"] * so_pct, entry, so_price, pnl_pct
            )
            pos["size"] *= 1.0 - so_pct
            pos["scale_out_done"] = True


def _compute_chandelier_candidate(
    pos: dict[str, Any],
    direction: str,
    trigger: str,
    strat_config: dict[str, Any],
    atr_f: float,
) -> tuple[float, float] | None:
    """Retorna (trail_sl, ratchet_step) si alcanza BREAK_EVEN_R_TARGET; None si no."""
    be_target = float(strat_config.get("BREAK_EVEN_R_TARGET", 1.0))
    r_dist = max(abs(float(pos["entry_price"]) - float(pos["initial_sl"])), 1e-8)
    hwm = float(pos["high_water_mark"])
    entry = float(pos["entry_price"])
    fav_move = (hwm - entry) if direction == "LONG" else (entry - hwm)
    if fav_move < be_target * r_dist:
        return None
    sl_mult = float(strat_config.get("TRAILING_ATR_MULT", 1.5 if trigger == "Fenix_elite" else 2.0))
    ratchet_step = atr_f * float(os.getenv("RATCHET_STEP_ATR_MULT", "0.20"))
    trail_sl = (hwm - sl_mult * atr_f) if direction == "LONG" else (hwm + sl_mult * atr_f)
    return trail_sl, ratchet_step


def _update_chandelier_sl(
    pos: dict[str, Any],
    direction: str,
    trigger: str,
    strat_config: dict[str, Any],
    current_atr: Any,
) -> None:
    """Actualiza Chandelier Trailing tras BREAK_EVEN_R_TARGET con histéresis 0.20*ATR."""
    if current_atr is None or pd.isna(current_atr) or float(current_atr) <= 0.0:
        return
    cand = _compute_chandelier_candidate(pos, direction, trigger, strat_config, float(current_atr))
    if cand is None:
        return
    trail_sl, ratchet_step = cand
    cur_sl = float(pos["sl_price"])
    if (direction == "LONG" and trail_sl >= cur_sl + ratchet_step) or (
        direction == "SHORT" and trail_sl <= cur_sl - ratchet_step
    ):
        _update_sl_monotonic(pos, trail_sl, direction)


def _evaluate_intra_bar_exits(
    pos: dict[str, Any],
    hi: float,
    lo: float,
    cl: float,
) -> tuple[float, float, str] | None:
    """Evalúa salidas en orden estricto: Hard SL -> Protected SL -> TP 4.5*ATR -> Soft SL."""
    direction = str(pos["direction"]).upper()
    entry = float(pos["entry_price"])
    mult = 1.0 if direction == "LONG" else -1.0
    if (direction == "LONG" and lo <= pos["hard_sl"]) or (direction == "SHORT" and hi >= pos["hard_sl"]):
        return float(pos["hard_sl"]), ((float(pos["hard_sl"]) - entry) / entry) * mult, "HARD_STOP_LOSS"
    if pos.get("break_even_done", False) or pos.get("trailing_active", False):
        if (direction == "LONG" and lo <= pos["sl_price"]) or (direction == "SHORT" and hi >= pos["sl_price"]):
            return float(pos["sl_price"]), ((float(pos["sl_price"]) - entry) / entry) * mult, "STOP_LOSS"
    tp_px = float(pos.get("tp_price") or 0.0)
    if tp_px > 0.0 and ((direction == "LONG" and hi >= tp_px) or (direction == "SHORT" and lo <= tp_px)):
        return tp_px, ((tp_px - entry) / entry) * mult, "TAKE_PROFIT"
    if not (pos.get("break_even_done", False) or pos.get("trailing_active", False)):
        if (direction == "LONG" and cl <= pos["soft_sl"]) or (direction == "SHORT" and cl >= pos["soft_sl"]):
            return cl, ((cl - entry) / entry) * mult, "SOFT_STOP_LOSS"
    return None


def _align_regime_series_causal(regime_series: pd.Series | None, target_index: pd.Index) -> list[str]:
    """Alinea regime_series causalmente con ffill (nunca bfill); default BEAR_OR_CHOP."""
    if regime_series is None or regime_series.empty:
        return ["BEAR_OR_CHOP"] * len(target_index)
    s_reg = regime_series.copy()
    if isinstance(target_index, pd.DatetimeIndex) and isinstance(s_reg.index, pd.DatetimeIndex):
        t_idx = target_index.tz_localize("UTC") if target_index.tz is None else target_index.tz_convert("UTC")
        s_idx = s_reg.index.tz_localize("UTC") if s_reg.index.tz is None else s_reg.index.tz_convert("UTC")
        s_reg = pd.Series(s_reg.to_numpy(), index=s_idx).sort_index()
        s_reg = s_reg[~s_reg.index.duplicated(keep="last")]
        aligned = s_reg.reindex(t_idx.union(list(s_idx))).ffill().reindex(t_idx).fillna("BEAR_OR_CHOP")
    else:
        aligned = s_reg.reindex(target_index).ffill().fillna("BEAR_OR_CHOP")
    return ["BULL" if str(v).strip().upper() == "BULL" else "BEAR_OR_CHOP" for v in aligned.to_list()]


def _should_block_momentum_close_v2(
    pos: dict[str, Any], close_px: float, cur_ts: Any, ew_cfg: dict[str, Any]
) -> bool:
    """Delega a should_block_early_ewmac_reversal SSOT para simular guardia temporal < 4h."""
    if pos.get("trigger_source") != "Vam_elite" or not ew_cfg.get("ENABLE_EWMAC_AGE_GUARD", True):
        return False
    if not isinstance(cur_ts, pd.Timestamp) or not isinstance(pos.get("entry_time"), pd.Timestamp):
        return False
    pos_info = {
        "opened_at": pos["entry_time"].to_pydatetime(),
        "entry_price": pos["entry_price"],
        "direction": pos["direction"],
        "is_breakeven": 1 if pos.get("break_even_done", False) else 0,
        "trigger_source": pos["trigger_source"],
    }
    return should_block_early_ewmac_reversal(
        pos_info,
        close_px,
        now_utc=cur_ts.to_pydatetime(),
        min_hold_hours=float(ew_cfg.get("EWMAC_MIN_HOLD_HOURS", 4.0)),
        bypass_loss_pct=float(ew_cfg.get("EWMAC_BYPASS_LOSS_PCT", -1.2)),
    )


def _safe_float_or_nan(val: Any) -> float:
    """Convierte a float si es finito; en caso contrario retorna math.nan."""
    if val is None or isinstance(val, bool):
        return math.nan
    try:
        num = float(val)
        return num if math.isfinite(num) else math.nan
    except (TypeError, ValueError):
        return math.nan


def _resolve_lorentz_lists(df_merged: pd.DataFrame) -> dict[str, list[Any]]:
    """Extrae o calcula perezosamente adx15, mom10, f3, f4, rsi14 y f6 sin enmascarar NaNs."""
    base_cols = ("adx15", "f2_momentum_score", "f4_macro_stretch", "rsi14", "f6_support_prox")
    req_cols = (*base_cols, "f3_volatility_norm")
    if all(c in df_merged.columns for c in req_cols):
        src = df_merged
    elif all(c in df_merged.columns for c in base_cols):
        src = df_merged.copy()
        src["f3_volatility_norm"] = (
            compute_f3_volatility_norm_15m(src) if {"high", "low", "close"}.issubset(src.columns) else np.nan
        )
    else:
        src = _compute_lorentz_feature_series(df_merged)
    return {col: src[col].to_list() for col in req_cols}


def _resolve_fit_lists(
    df_merged: pd.DataFrame,
    target_strategy: str,
    cfg_vam_elite: dict[str, Any],
    timeframe_resample: str | None,
) -> tuple[list[bool], list[bool]]:
    """Extrae o calcula perezosamente las series booleanas causales FIT 6H."""
    if "fit_long_trig" in df_merged.columns and "fit_short_trig" in df_merged.columns:
        return df_merged["fit_long_trig"].astype(bool).to_list(), df_merged["fit_short_trig"].astype(bool).to_list()
    if target_strategy not in ("ALL", "Vam_elite"):
        zeros = [False] * len(df_merged)
        return zeros, zeros
    ew = get_ewmac_config("Vam_elite")
    macro_tf = timeframe_resample or str(cfg_vam_elite.get("MACRO_TIMEFRAME") or get_production_timeframe("Vam_elite"))
    fit_l, fit_s = _compute_fit_triggers_df(
        df_merged,
        macro_tf=macro_tf,
        ema_fast_len=int(cfg_vam_elite.get("EMA_FAST", ew.get("EMA_FAST", 13))),
        ema_slow_len=int(cfg_vam_elite.get("EMA_SLOW", ew.get("EMA_SLOW", 64))),
        atr_len=int(cfg_vam_elite.get("ATR_LENGTH", ew.get("ATR_LENGTH", 14))),
    )
    return fit_l.to_list(), fit_s.to_list()


def _should_close_momentum_bar(
    trigger: str,
    sig_val: Any,
    has_dir_sig: bool,
    fenix_close: bool,
    strat_config: dict[str, Any],
) -> bool:
    """Evalúa cierre por pérdida de momentum (EWMAC_REVERSAL) protegido contra NaN."""
    if trigger == "Fenix_elite":
        return fenix_close and not has_dir_sig
    if has_dir_sig or sig_val is None or pd.isna(sig_val):
        return False
    try:
        f_sig = float(sig_val)
    except (TypeError, ValueError):
        return False
    if not math.isfinite(f_sig):
        return False
    close_thresh = float(strat_config.get("CLOSE_SIGNAL_THRESHOLD", 0.02))
    return abs(f_sig) < close_thresh


def _merge_override(base_cfg: dict[str, Any], override: dict[str, Any] | None) -> dict[str, Any]:
    """Combina diccionario SSOT con override opcional sin mutar el original."""
    if not override:
        return base_cfg
    return {**base_cfg, **override}


def _resolve_merged_input_df(
    df_base: pd.DataFrame,
    symbol: str,
    target_strategy: str,
    timeframe_resample: str | None,
    override_configs: dict | None,
    precalculated_merged_df: pd.DataFrame | None,
) -> tuple[pd.DataFrame | None, list[dict[str, Any]] | None]:
    """Resuelve DataFrame combinado listo para simular o retorna salida temprana."""
    if precalculated_merged_df is not None and not precalculated_merged_df.empty:
        return precalculated_merged_df, None
    if df_base.empty:
        return None, []
    df_merged = prepare_backtest_merged_df(
        df_base=df_base,
        symbol=symbol,
        target_strategy=target_strategy,
        timeframe_resample=timeframe_resample,
        override_configs=override_configs,
    )
    return (df_merged, None) if (df_merged is not None and not df_merged.empty) else (None, None)


def _build_effective_sim_cfgs(override_configs: dict | None) -> tuple[dict[str, Any], dict[str, Any]]:
    """Resuelve configuraciones SSOT de Vam_elite y Fenix_elite aplicando overrides."""
    cfg_vam = get_dynamic_strategy_config("Vam_elite", "NORMAL")
    cfg_fenix = get_dynamic_strategy_config("Fenix_elite", "NORMAL")
    if override_configs:
        if "Vam_elite" in override_configs:
            cfg_vam.update(override_configs["Vam_elite"])
        if "Fenix_elite" in override_configs:
            cfg_fenix.update(override_configs["Fenix_elite"])
    return cfg_vam, cfg_fenix


def _compute_ema_dist_list(closes_s: pd.Series, df_merged: pd.DataFrame, col: str) -> list[float]:
    """Calcula distancia porcentual vectorizada contra EMA slow acotada a [-100, 500]."""
    ema_s = df_merged[col].fillna(0.0).astype(float) if col in df_merged else closes_s
    safe_ema_s = ema_s.where(ema_s > 0.0, 1.0)
    dist = (((closes_s - ema_s) * 100.0 / safe_ema_s).where(ema_s > 0.0, 0.0)).fillna(0.0)
    return dist.clip(-100.0, 500.0).to_list()


def _compute_atr_and_vol_lists(
    closes_s: pd.Series,
    safe_closes_s: pd.Series,
    df_merged: pd.DataFrame,
    col: str,
    fallback_pct: float,
) -> tuple[list[float], list[float]]:
    """Extrae ATR saneado y volatilidad normalizada (atr/close) vectorizada."""
    raw_s = df_merged[col].astype(float) if col in df_merged else pd.Series(0.0, index=df_merged.index)
    atr_s = raw_s.where(~(raw_s.isna() | (raw_s <= 0.0)), closes_s * fallback_pct)
    vol_s = (atr_s / safe_closes_s).where(closes_s > 0.0, fallback_pct).fillna(fallback_pct).clip(0.0001, 1.0)
    return atr_s.to_list(), vol_s.to_list()


def _col_or_default(df_merged: pd.DataFrame, col: str, default: Any) -> list[Any]:
    """Extrae columna del DataFrame o retorna lista uniforme por defecto."""
    return df_merged[col].to_list() if col in df_merged else [default] * len(df_merged)


def _extract_sim_base_signals(df_merged: pd.DataFrame) -> dict[str, Any]:
    """Extrae OHLCV y señales discretas en listas planas de acceso O(1)."""
    n_rows = len(df_merged)
    fenix_sig = df_merged["fenix_signal"].fillna(0.0).to_list() if "fenix_signal" in df_merged else [0.0] * n_rows
    return {
        "timestamps": df_merged.index,
        "highs": df_merged["high"].to_list(),
        "lows": df_merged["low"].to_list(),
        "closes": df_merged["close"].to_list(),
        "legacy_l": _col_or_default(df_merged, "legacy_long_signal", False),
        "legacy_s": _col_or_default(df_merged, "legacy_short_signal", False),
        "fenix_l": _col_or_default(df_merged, "fenix_long_signal", False),
        "fenix_s": _col_or_default(df_merged, "fenix_short_signal", False),
        "fenix_c": _col_or_default(df_merged, "fenix_close_signal", False),
        "atr_leg": _col_or_default(df_merged, "atr_leg", 0.0),
        "atr_fenix": _col_or_default(df_merged, "atr_fenix", 0.0),
        "adx_leg": _col_or_default(df_merged, "adx_leg", 0.0),
        "adx_fenix": _col_or_default(df_merged, "adx_fenix", 0.0),
        "legacy_sig": _col_or_default(df_merged, "legacy_signal", math.nan),
        "fenix_sig": fenix_sig,
    }


def _extract_sim_derived_arrays(
    df_merged: pd.DataFrame,
    target_strategy: str,
    cfg_vam: dict[str, Any],
    timeframe_resample: str | None,
    regime_series: pd.Series | None,
) -> dict[str, Any]:
    """Extrae distancias EMA, volatilidades, Lorentzian 15m, FIT 6H y régimen causal."""
    closes_s = df_merged["close"].astype(float)
    safe_closes_s = closes_s.where(closes_s > 0.0, 1.0)
    elite_fb = float(STRATEGY_CONFIG.get("Vam_elite", {}).get("ATR_FALLBACK_PCT", 0.015))
    fenix_fb = float(STRATEGY_CONFIG.get("Fenix_elite", {}).get("ATR_FALLBACK_PCT", 0.015))
    raw_atr_leg, atr_vol_leg = _compute_atr_and_vol_lists(closes_s, safe_closes_s, df_merged, "atr_leg", elite_fb)
    raw_atr_fenix, atr_vol_fenix = _compute_atr_and_vol_lists(closes_s, safe_closes_s, df_merged, "atr_fenix", fenix_fb)
    lor = _resolve_lorentz_lists(df_merged)
    fit_l, fit_s = _resolve_fit_lists(df_merged, target_strategy, cfg_vam, timeframe_resample)
    return {
        "raw_atr_leg": raw_atr_leg, "raw_atr_fenix": raw_atr_fenix,
        "ema_dist_leg": _compute_ema_dist_list(closes_s, df_merged, "ema_leg"),
        "ema_dist_fenix": _compute_ema_dist_list(closes_s, df_merged, "ema_fenix"),
        "atr_vol_leg": atr_vol_leg, "atr_vol_fenix": atr_vol_fenix,
        "adx15": lor["adx15"], "f2_mom": lor["f2_momentum_score"],
        "f3_vol": lor["f3_volatility_norm"],
        "f4_stretch": lor["f4_macro_stretch"], "f5_rsi": lor["rsi14"],
        "f6_sup": lor["f6_support_prox"], "fit_l": fit_l, "fit_s": fit_s,
        "regimes": _align_regime_series_causal(regime_series, df_merged.index),
    }


def _compute_warmup_skip(df_merged: pd.DataFrame) -> int:
    """Calcula el índice inicial tras 16h de calentamiento causal."""
    if len(df_merged) <= 1 or not isinstance(df_merged.index, pd.DatetimeIndex):
        return 0
    delta = df_merged.index[1] - df_merged.index[0]
    return int(pd.Timedelta(hours=16) / delta) if delta and delta > pd.Timedelta(0) else 0


def _init_sim_v2_settings(
    n_rows: int,
    filter_v2_override: dict[str, Any] | None,
    cooldown_v2_override: dict[str, Any] | None,
    be_v2_override: dict[str, Any] | None,
    ewmac_guard_override: dict[str, Any] | None,
) -> dict[str, Any]:
    """Resuelve configuraciones y flags V2 efectivos para la sesión simulada."""
    f_cfg = _merge_override(get_filter_v2_config(), filter_v2_override)
    cd_cfg = _merge_override(get_cooldown_v2_config(), cooldown_v2_override)
    be_cfg = _merge_override(get_be_v2_config(), be_v2_override)
    ew_cfg = _merge_override(get_ewmac_guard_config(), ewmac_guard_override)
    return {
        "filter_v2_cfg": f_cfg,
        "cd_v2_cfg": cd_cfg,
        "be_v2_cfg": be_cfg,
        "ew_v2_cfg": ew_cfg,
        "use_filter_v2": bool(f_cfg.get("ENABLE_VAM_FILTERS_V2", True)) and n_rows >= 30,
        "use_cd_v2": bool(cd_cfg.get("ENABLE_DIRECTIONAL_COOLDOWN_V2", True)),
        "use_be_v2": bool(be_cfg.get("ENABLE_DYNAMIC_BE_V2", True)),
    }


def _init_sim_state(
    target_strategy: str,
    ia_override_configs: dict | None,
    initial_capital: float,
    v2_settings: dict[str, Any],
) -> dict[str, Any]:
    """Inicializa contenedores de estado FSM, historial KNN y equity libre."""
    from ml_engine import get_strategy_id

    strat_key = target_strategy if target_strategy in ("Vam_elite", "Fenix_elite") else "Vam_elite"
    ia_cfg = get_ia_config(strat_key).copy()
    if isinstance(ia_override_configs, dict):
        ia_cfg.update(ia_override_configs)
    return {
        **v2_settings,
        "active_position": None,
        "trades": [],
        "last_exit_time": {},
        "stop_cooldown_until": None,
        "dir_cooldowns": {},
        "lorentzian_history": [],
        "lorentzian_engine": LorentzianEngine(
            n_neighbors=int(ia_cfg.get("KNN_NEIGHBORS", 8)),
            veto_threshold=int(ia_cfg.get("KNN_VETO_THRESHOLD", 4)),
        ),
        "ml_risk_offset": ia_cfg.get("ML_RISK_OFFSET", 0.50),
        "src_ids": {"Vam_elite": get_strategy_id("Vam_elite"), "Fenix_elite": get_strategy_id("Fenix_elite")},
        "free_equity": initial_capital,
    }


def _record_closed_trade_metrics(
    state: dict[str, Any],
    symbol: str,
    pos: dict[str, Any],
    total_net_pnl: float,
    reason: str,
    cur_ts: Any,
) -> None:
    """Registra 1 único trade neto consolidado y 1 muestra en lorentzian_history."""
    trade_label = 1 if total_net_pnl > 0.0 else 0
    state["lorentzian_history"].append({"features": pos.get("lorentzian_features", {}), "label": trade_label})
    state["trades"].append(
        {
            "symbol": symbol,
            "position_id": pos["position_id"],
            "is_partial": False,
            "scaled_out": bool(pos.get("scale_out_done", False)),
            "realized_partial_pnl": float(pos.get("realized_partial_pnl", 0.0)),
            "pnl_usdc": total_net_pnl,
            "trigger_source": pos["trigger_source"],
            "exit_reason": reason,
            "entry_time": pos["entry_time"],
            "exit_time": cur_ts,
            "adx": pos["adx"],
            "features": pos.get("ml_features", {}),
            "label": trade_label,
        }
    )


def _close_sim_position(
    state: dict[str, Any],
    symbol: str,
    symbol_upper: str,
    pos: dict[str, Any],
    exit_px: float,
    pnl_pct: float,
    reason: str,
    cur_ts: Any,
) -> None:
    """Consolida trade neto y actualiza cooldowns [P1]/V2 al cerrar posición."""
    rem_pnl = _compute_net_pnl(
        pos["size"],
        pos["entry_price"],
        exit_px,
        pnl_pct,
        apply_exit_slippage=(reason != "TAKE_PROFIT"),
    )
    total_net_pnl = float(pos.get("realized_partial_pnl", 0.0)) + rem_pnl
    _record_closed_trade_metrics(state, symbol, pos, total_net_pnl, reason, cur_ts)
    state["last_exit_time"][pos["trigger_source"]] = cur_ts
    p1_delta = _resolve_p1_stop_cooldown_delta(reason)
    if p1_delta is not None and isinstance(cur_ts, pd.Timestamp):
        cur_until, cand_until = state["stop_cooldown_until"], cur_ts + p1_delta
        if cur_until is None or cand_until > cur_until:
            state["stop_cooldown_until"] = cand_until
    if state["use_cd_v2"]:
        _record_cooldown_v2(
            state["dir_cooldowns"],
            symbol_upper,
            str(pos["direction"]).upper(),
            cur_ts,
            total_net_pnl,
            state["cd_v2_cfg"],
            reason,
        )
    state["active_position"] = None


def _is_6h_bar_boundary(timestamps: pd.Index, i: int) -> bool:
    """Retorna True si la barra i cruza frontera temporal 6H."""
    if i <= 0:
        return False
    t_cur, t_prev = timestamps[i], timestamps[i - 1]
    return (
        isinstance(t_cur, pd.Timestamp)
        and isinstance(t_prev, pd.Timestamp)
        and t_cur.floor("6h") != t_prev.floor("6h")
    )


def _has_bar_directional_signal(data: dict[str, Any], i: int, trigger: str) -> bool:
    """Retorna True si hay señal direccional activa en la barra i para el motor dado."""
    if trigger == "Fenix_elite":
        return bool(data["fenix_l"][i] or data["fenix_s"][i])
    return bool(data["legacy_l"][i] or data["legacy_s"][i])


def _try_open_bar_exits(
    state: dict[str, Any],
    data: dict[str, Any],
    i: int,
    symbol: str,
    symbol_upper: str,
    pos: dict[str, Any],
    strat_config: dict[str, Any],
) -> bool:
    """Evalúa cierres intra-barra, FIT 6H y EWMAC_REVERSAL; retorna True si cerró."""
    ts, cl = data["timestamps"][i], data["closes"][i]
    intra = _evaluate_intra_bar_exits(pos, data["highs"][i], data["lows"][i], cl)
    if intra is not None:
        _close_sim_position(state, symbol, symbol_upper, pos, intra[0], intra[1], intra[2], ts)
        return True
    direction, trigger = pos["direction"], pos["trigger_source"]
    pnl_r = ((cl - pos["entry_price"]) / pos["entry_price"]) * (1.0 if direction == "LONG" else -1.0)
    if trigger == "Vam_elite" and _is_6h_bar_boundary(data["timestamps"], i):
        if data["fit_l"][i] if direction == "LONG" else data["fit_s"][i]:
            _close_sim_position(state, symbol, symbol_upper, pos, cl, pnl_r, "INVALID_THESIS_EXIT", ts)
            return True
    has_dir = _has_bar_directional_signal(data, i, trigger)
    sig_val = data["fenix_sig"][i] if trigger == "Fenix_elite" else data["legacy_sig"][i]
    if _should_close_momentum_bar(trigger, sig_val, has_dir, bool(data["fenix_c"][i]), strat_config):
        if not _should_block_momentum_close_v2(pos, cl, ts, state["ew_v2_cfg"]):
            exit_reason = "FENIX_SIGNAL_EXIT" if trigger == "Fenix_elite" else "EWMAC_REVERSAL"
            _close_sim_position(state, symbol, symbol_upper, pos, cl, pnl_r, exit_reason, ts)
            return True
    return False


def _step_open_position_bar(
    state: dict[str, Any],
    data: dict[str, Any],
    i: int,
    symbol: str,
    symbol_upper: str,
    cfg_vam: dict[str, Any],
    cfg_fenix: dict[str, Any],
) -> None:
    """Gestiona una posición abierta en la barra i: salidas o actualización BE/Chandelier."""
    pos = state["active_position"]
    direction, trigger = pos["direction"], pos["trigger_source"]
    strat_config = cfg_vam if trigger == "Vam_elite" else (cfg_fenix if trigger == "Fenix_elite" else {})
    pos["high_water_mark"] = (
        max(pos["high_water_mark"], data["highs"][i])
        if direction == "LONG"
        else min(pos["high_water_mark"], data["lows"][i])
    )
    if _try_open_bar_exits(state, data, i, symbol, symbol_upper, pos, strat_config):
        return
    if trigger in ("Vam_elite", "Fenix_elite"):
        if state["use_be_v2"]:
            _apply_be_v2_exit_step(
                pos, data["highs"][i], data["lows"][i], state["be_v2_cfg"], market_regime=data["regimes"][i]
            )
        else:
            _apply_legacy_be_and_scaleout(pos, data["highs"][i], data["lows"][i], strat_config)
        cur_atr = data["atr_fenix"][i] if trigger == "Fenix_elite" else data["atr_leg"][i]
        _update_chandelier_sl(pos, direction, trigger, strat_config, cur_atr)


def _pick_bar_entry_signal(
    data: dict[str, Any],
    i: int,
    base: str,
    target_strategy: str,
    cfg_vam: dict[str, Any],
    cfg_fenix: dict[str, Any],
) -> tuple[str, str, float, float] | None:
    """Selecciona la señal prioritaria de entrada en la barra i (Vam_elite -> Fenix_elite)."""
    if target_strategy in ("ALL", "Vam_elite") and is_strategy_allowed(base, "Vam_elite"):
        risk_v, sl_v = cfg_vam.get("BASE_RISK", 0.01) * 100, cfg_vam.get("STOP_LOSS_ATR_MULT", 3.00)
        if data["legacy_l"][i]:
            return "LONG", "Vam_elite", risk_v, sl_v
        if data["legacy_s"][i]:
            return "SHORT", "Vam_elite", risk_v, sl_v
    if target_strategy in ("ALL", "Fenix_elite") and is_strategy_allowed(base, "Fenix_elite"):
        risk_f, sl_f = cfg_fenix.get("BASE_RISK", 0.01) * 100, cfg_fenix.get("STOP_LOSS_ATR_MULT", 2.50)
        if data["fenix_l"][i]:
            return "LONG", "Fenix_elite", risk_f, sl_f
        if data["fenix_s"][i]:
            return "SHORT", "Fenix_elite", risk_f, sl_f
    return None


def _extract_raw_entry_metrics(
    data: dict[str, Any],
    i: int,
    trigger_src: str,
    cfg_vam: dict[str, Any],
    cfg_fenix: dict[str, Any],
) -> tuple[float, float, float, float, float, float]:
    """Extrae (raw_atr, mom_cvd, ema_dist, atr_v, cur_adx, hard_sl_mult) según motor."""
    if trigger_src == "Fenix_elite":
        return (
            data["raw_atr_fenix"][i],
            data["fenix_sig"][i],
            data["ema_dist_fenix"][i],
            data["atr_vol_fenix"][i],
            data["adx_fenix"][i],
            float(cfg_fenix.get("HARD_STOP_ATR_MULT", 4.0)),
        )
    raw_mom = _safe_float_or_nan(data["legacy_sig"][i])
    return (
        data["raw_atr_leg"][i],
        raw_mom if math.isfinite(raw_mom) else 0.0,
        data["ema_dist_leg"][i],
        data["atr_vol_leg"][i],
        data["adx_leg"][i],
        float(cfg_vam.get("HARD_STOP_ATR_MULT", 4.0)),
    )


def _build_entry_feature_ctx(
    data: dict[str, Any],
    i: int,
    trigger_src: str,
    cfg_vam: dict[str, Any],
    cfg_fenix: dict[str, Any],
    src_ids: dict[str, float],
) -> dict[str, Any]:
    """Construye ATR, distancias y diccionarios de features ML/Lorentzian para la entrada."""
    raw_atr, mom_cvd, ema_dist, atr_v, cur_adx, hard_sl_mult = _extract_raw_entry_metrics(
        data, i, trigger_src, cfg_vam, cfg_fenix
    )
    ml_feats = {
        "src_code": src_ids[trigger_src], "momentum_cvd": mom_cvd,
        "ema_slow_dist": ema_dist, "ema_4h_dist": ema_dist, "atr_vol": atr_v,
    }
    lor_feats = {
        "f1_trend_strength": _safe_float_or_nan(data["adx15"][i]),
        "f2_momentum_score": _safe_float_or_nan(data["f2_mom"][i]),
        "f3_volatility_norm": _safe_float_or_nan(data["f3_vol"][i]) if "f3_vol" in data else math.nan,
        "f4_macro_stretch": _safe_float_or_nan(data["f4_stretch"][i]),
        "f5_rsi_value": _safe_float_or_nan(data["f5_rsi"][i]),
        "f6_support_prox": _safe_float_or_nan(data["f6_sup"][i]),
    }
    return {
        "raw_atr": raw_atr, "mom_cvd": mom_cvd, "ema_dist": ema_dist, "atr_v": atr_v,
        "cur_adx": cur_adx, "hard_sl_mult": hard_sl_mult,
        "ml_feats": ml_feats, "lorentz_feats": lor_feats,
    }


def _passes_sim_entry_cooldowns(
    state: dict[str, Any],
    data: dict[str, Any],
    i: int,
    symbol_upper: str,
    dir_str: str,
    trigger_src: str,
    ema_dist: float,
) -> bool:
    """Evalúa FIT previo, cooldowns [P1] y cooldown direccional V2/legacy antes de entrar."""
    ts = data["timestamps"][i]
    cd_until = state["stop_cooldown_until"]
    if cd_until is not None and isinstance(ts, pd.Timestamp) and ts < cd_until:
        return False
    fit_blocked = (dir_str == "LONG" and data["fit_l"][i]) or (dir_str == "SHORT" and data["fit_s"][i])
    if trigger_src == "Vam_elite" and fit_blocked:
        return False
    if state["use_cd_v2"]:
        rsi_val = _safe_float_or_nan(data["f5_rsi"][i])
        return _allows_cooldown_v2(
            state["dir_cooldowns"], symbol_upper, dir_str, ts, ema_dist, rsi_val, state["cd_v2_cfg"]
        )
    if trigger_src in state["last_exit_time"] and isinstance(ts, pd.Timestamp):
        delta = pd.Timedelta(hours=6) if trigger_src == "Vam_elite" else pd.Timedelta(minutes=60)
        return (ts - state["last_exit_time"][trigger_src]) >= delta
    return True


def _passes_sim_model_filters(
    state: dict[str, Any],
    symbol: str,
    dir_str: str,
    trigger_src: str,
    regime: str,
    feat_ctx: dict[str, Any],
    use_lorentzian: bool,
) -> bool:
    """Evalúa Filter V2 y Lorentzian KNN sin contaminar memoria ante rechazo."""
    if state["use_filter_v2"]:
        ok_v2, _ = evaluate_entry_filters_v2(
            symbol,
            dir_str,
            trigger_src,
            {**feat_ctx["lorentz_feats"], **feat_ctx["ml_feats"]},
            state["filter_v2_cfg"],
            market_regime=regime,
        )
        if not ok_v2 and not state["filter_v2_cfg"].get("FILTER_V2_SHADOW_MODE", False):
            return False
    if use_lorentzian and not state["lorentzian_engine"].evaluate_signal(
        feat_ctx["lorentz_feats"], state["lorentzian_history"]
    ):
        return False
    return True


def _compute_position_barriers_and_size(
    close_px: float,
    dir_str: str,
    trigger_src: str,
    base_risk_pct: float,
    sl_mult: float,
    feat_ctx: dict[str, Any],
    free_equity: float,
    use_ml: bool,
    ml_model: object | None,
    ml_risk_offset: float,
) -> tuple[float, float, float, float]:
    """Calcula soft_sl, hard_sl, tp_price (4.5*ATR) y final_size acotado por apalancamiento."""
    raw_atr = feat_ctx["raw_atr"]
    risk_mod_pct = base_risk_pct / 100.0
    _ = ml_risk_offset
    if use_ml and ml_model is not None:
        _verdict, sizing_mult = predict_trade_sizing(
            trigger_src, feat_ctx["mom_cvd"], feat_ctx["ema_dist"], feat_ctx["atr_v"], model_instance=ml_model
        )
        risk_mod_pct *= sizing_mult
    sl_dist = sl_mult * raw_atr
    hard_dist = feat_ctx["hard_sl_mult"] * raw_atr
    soft_sl = max(close_px * 0.05, close_px - sl_dist) if dir_str == "LONG" else close_px + sl_dist
    hard_sl = max(close_px * 0.05, close_px - hard_dist) if dir_str == "LONG" else close_px + hard_dist
    tp_px = (close_px + 4.5 * raw_atr) if dir_str == "LONG" else max(1e-8, close_px - 4.5 * raw_atr)
    max_size = compute_max_notional_size(free_equity, close_px)
    final_size = min((free_equity * risk_mod_pct) / max(abs(close_px - soft_sl), 1e-8), max_size)
    return soft_sl, hard_sl, tp_px, final_size


def _build_opened_position(
    symbol: str,
    i: int,
    ts: Any,
    close_px: float,
    dir_str: str,
    trigger_src: str,
    base_risk_pct: float,
    sl_mult: float,
    feat_ctx: dict[str, Any],
    free_equity: float,
    use_ml: bool,
    ml_model: object | None,
    ml_risk_offset: float,
) -> dict[str, Any] | None:
    """Construye el dict de posición activa si raw_atr y precio son válidos."""
    raw_atr = feat_ctx["raw_atr"]
    if pd.isna(raw_atr) or raw_atr <= 1e-8 or close_px <= 0.0:
        return None
    soft_sl, hard_sl, tp_px, final_size = _compute_position_barriers_and_size(
        close_px, dir_str, trigger_src, base_risk_pct, sl_mult,
        feat_ctx, free_equity, use_ml, ml_model, ml_risk_offset,
    )
    return {
        "symbol": symbol, "position_id": f"{symbol}_{i}_{trigger_src}", "direction": dir_str,
        "entry_price": close_px, "size": final_size, "realized_partial_pnl": 0.0,
        "sl_price": soft_sl, "soft_sl": soft_sl, "hard_sl": hard_sl,
        "tp_price": tp_px, "initial_sl": soft_sl, "trailing_active": False,
        "break_even_done": False, "trigger_source": trigger_src, "phase": 1,
        "scale_out_done": False, "vwap_locked": False, "high_water_mark": close_px,
        "entry_time": ts, "adx": feat_ctx["cur_adx"],
        "ml_features": feat_ctx["ml_feats"], "lorentzian_features": feat_ctx["lorentz_feats"],
    }


def _try_open_position_bar(
    state: dict[str, Any],
    data: dict[str, Any],
    i: int,
    symbol: str,
    symbol_upper: str,
    base: str,
    target_strategy: str,
    cfg_vam: dict[str, Any],
    cfg_fenix: dict[str, Any],
    use_ml: bool,
    use_lorentzian: bool,
    ml_model: object | None,
) -> None:
    """Evalúa señal, compuertas y apertura de posición en barra i sin posición abierta."""
    signal = _pick_bar_entry_signal(data, i, base, target_strategy, cfg_vam, cfg_fenix)
    if not signal:
        return
    dir_str, trigger_src, base_risk_pct, sl_mult = signal
    if target_strategy != "ALL" and trigger_src != target_strategy:
        return
    feat_ctx = _build_entry_feature_ctx(data, i, trigger_src, cfg_vam, cfg_fenix, state["src_ids"])
    if not _passes_sim_entry_cooldowns(state, data, i, symbol_upper, dir_str, trigger_src, feat_ctx["ema_dist"]):
        return
    if not _passes_sim_model_filters(state, symbol, dir_str, trigger_src, data["regimes"][i], feat_ctx, use_lorentzian):
        return
    state["active_position"] = _build_opened_position(
        symbol, i, data["timestamps"][i], data["closes"][i], dir_str, trigger_src,
        base_risk_pct, sl_mult, feat_ctx, state["free_equity"], use_ml, ml_model, state["ml_risk_offset"],
    )


def _prepare_sim_runtime(
    df_merged: pd.DataFrame,
    target_strategy: str,
    override_configs: dict | None,
    ia_override_configs: dict | None,
    timeframe_resample: str | None,
    initial_capital: float,
    v2_overrides: tuple[dict[str, Any] | None, ...],
    regime_series: pd.Series | None,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any], dict[str, Any]]:
    """Prepara configuraciones, arrays de datos y estado inicial de simulación FSM."""
    cfg_vam, cfg_fenix = _build_effective_sim_cfgs(override_configs)
    base_sigs = _extract_sim_base_signals(df_merged)
    derived = _extract_sim_derived_arrays(df_merged, target_strategy, cfg_vam, timeframe_resample, regime_series)
    data = {**base_sigs, **derived}
    f_ov, cd_ov, be_ov, ew_ov = v2_overrides
    v2_cfg = _init_sim_v2_settings(len(df_merged), f_ov, cd_ov, be_ov, ew_ov)
    state = _init_sim_state(target_strategy, ia_override_configs, initial_capital, v2_cfg)
    return cfg_vam, cfg_fenix, data, state


def simulate_backtest(
    df_base: pd.DataFrame,
    symbol: str,
    target_strategy: str = "ALL",
    override_configs: dict | None = None,
    use_ml: bool = False,
    use_lorentzian: bool = False,
    ia_override_configs: dict | None = None,
    timeframe_resample: str | None = None,
    ml_model: object | None = None,
    precalculated_merged_df: pd.DataFrame | None = None,
    initial_capital: float = 750.0,
    filter_v2_override: dict[str, Any] | None = None,
    cooldown_v2_override: dict[str, Any] | None = None,
    be_v2_override: dict[str, Any] | None = None,
    ewmac_guard_override: dict[str, Any] | None = None,
    regime_series: pd.Series | None = None,
) -> list[dict[str, Any]] | None:
    """Motor centralizado FSM de Backtesting barra a barra con paridad live."""
    df_merged, early = _resolve_merged_input_df(
        df_base, symbol, target_strategy, timeframe_resample, override_configs, precalculated_merged_df
    )
    if df_merged is None:
        return early
    symbol_upper, base = symbol.upper(), clean_symbol(symbol.upper())
    v2_ovs = (filter_v2_override, cooldown_v2_override, be_v2_override, ewmac_guard_override)
    cfg_vam, cfg_fenix, data, state = _prepare_sim_runtime(
        df_merged, target_strategy, override_configs, ia_override_configs,
        timeframe_resample, initial_capital, v2_ovs, regime_series,
    )
    for i in range(_compute_warmup_skip(df_merged), len(df_merged)):
        if state["active_position"] is not None:
            _step_open_position_bar(state, data, i, symbol, symbol_upper, cfg_vam, cfg_fenix)
        else:
            _try_open_position_bar(
                state, data, i, symbol, symbol_upper, base, target_strategy,
                cfg_vam, cfg_fenix, use_ml, use_lorentzian, ml_model,
            )
    return state["trades"]

def calculate_max_drawdown(trades_df: pd.DataFrame, initial_capital: float = 750.0) -> float:
    if trades_df.empty:
        return 0.0
    equity_curve = initial_capital + trades_df['pnl_usdc'].cumsum()
    peak = equity_curve.cummax()
    drawdown = (equity_curve - peak) / peak
    return abs(drawdown.min()) * 100.0

def main():
    parser = argparse.ArgumentParser(description="Laboratorio Cuantitativo Unificado Doberman (CLI + Interactivo)")
    parser.add_argument("--sector", type=str, default=None, help="Sector a evaluar (ELITE, FENIX, ALL)")
    parser.add_argument("--strategy", type=str, default=None, help="Estrategia específica (Vam_elite, Fenix_elite, ALL)")
    parser.add_argument("--use-ml", action="store_true", default=None, help="Activar ML Engine Predictivo (Survival Prob)")
    parser.add_argument("--use-lorentzian", action="store_true", default=None, help="Activar filtro Lorentziano (KNN)")
    parser.add_argument("--days", type=int, default=30, help="Días de historia a cargar")
    
    cli_args = parser.parse_args()
    
    # Si no se especificaron argumentos directos, lanzar menú interactivo
    is_interactive = cli_args.sector is None and cli_args.strategy is None and cli_args.use_ml is None and cli_args.use_lorentzian is None

    if is_interactive:
        print("="*60)
        print(" 🧪 SOFIA AI - LABORATORIO DE BACKTESTING UNIFICADO ")
        print("="*60)
        print()
        print("[?] ¿Qué sector deseas evaluar?")
        print("    1: ELITE (Activos Principales/Layer 1)")
        print("    2: FENIX (Super Fénix / DeFi)")
        print("    3: ALL   (Todo el Universo)")
        sector_in = input("Selecciona (1-3) [Default: 1]: ").strip()
        sector_map = {"1": "ELITE", "2": "FENIX", "3": "ALL"}
        sector = sector_map.get(sector_in, "ELITE")

        print("\n[?] ¿Qué estrategia deseas evaluar?")
        print("    1: Vam_elite")
        print("    2: Fenix_elite")
        print("    3: ALL (Bi-Motor Completo)")
        default_strat = "1" if sector == "ELITE" else "2" if sector == "FENIX" else "3"
        strat_in = input(f"Selecciona (1-3) [Default: {default_strat}]: ").strip()
        if not strat_in:
            strat_in = default_strat
        strat_map = {"1": "Vam_elite", "2": "Fenix_elite", "3": "ALL"}
        strategy = strat_map.get(strat_in, "ALL")

        print("\n[?] ¿Cuántos días de histórico deseas evaluar? (Default: 30):")
        days_in = input("Ingresa cantidad de días [Default: 30]: ").strip()
        days_history = int(days_in) if days_in.isdigit() else 30

        print("\n[?] ¿Deseas habilitar el Machine Learning (Modificador de Riesgo)?")
        ml_in = input("Selecciona (s/N) [Default: N]: ").strip().lower()
        use_ml = ml_in == 's'

        print("\n[?] ¿Deseas habilitar el Filtro Lorentziano (KNN)?")
        lor_in = input("Selecciona (s/N) [Default: N]: ").strip().lower()
        use_lorentzian = lor_in == 's'
        print()
    else:
        sector = cli_args.sector or "ALL"
        strategy = cli_args.strategy or "ALL"
        use_ml = bool(cli_args.use_ml)
        use_lorentzian = bool(cli_args.use_lorentzian)
        days_history = cli_args.days
    
    logger.info("Initializing Quant Lab Sandbox...")
    logger.info(f"Sector: {sector} | Strategy: {strategy} | ML: {use_ml} | KNN: {use_lorentzian} | Days: {days_history}")
    
    df_base = asyncio.run(load_sector_data(sector, days_history=days_history))
    if df_base.empty:
        logger.error("No data available for the requested sector.")
        return
        
    symbols = df_base['symbol'].unique()
    all_trades = []
    
    logger.info(f"Loaded data for {len(symbols)} symbols. Starting simulation...")
    for sym in symbols:
        res = simulate_backtest(df_base, sym, target_strategy=strategy, use_ml=use_ml, use_lorentzian=use_lorentzian)
        if res:
            all_trades.extend(res)
            
    # Momentum Culling / Correlation Cap (SSOT Global Cap)
    logger.info(f"Applying Momentum Culling (Max {GLOBAL_MAX_TRADES} simultáneos globales)...")
    from strategy_params import apply_momentum_culling
    all_trades = apply_momentum_culling(all_trades, GLOBAL_MAX_TRADES)
            
    df_trades = pd.DataFrame(all_trades)
    if df_trades.empty:
        logger.debug("No trades executed.")
        return
        
    # Calculate advanced KPIs
    total_trades = len(df_trades)
    winners = df_trades[df_trades['pnl_usdc'] > 0]
    losers = df_trades[df_trades['pnl_usdc'] <= 0]
    win_rate = len(winners) / total_trades * 100.0 if total_trades > 0 else 0.0
    
    gross_profit = winners['pnl_usdc'].sum()
    gross_loss = abs(losers['pnl_usdc'].sum())
    pf = gross_profit / gross_loss if gross_loss != 0 else float('inf')
    net_pnl = df_trades['pnl_usdc'].sum()
    max_dd = calculate_max_drawdown(df_trades)
    max_dd_usdc = 750.0 * (max_dd / 100.0) # Approx based on initial capital

    # Breakdown of Exits
    exit_counts = df_trades['exit_reason'].value_counts()
    
    # Asset Analysis
    asset_performance = df_trades.groupby('symbol').agg(  # type: ignore
        trades=('pnl_usdc', 'count'),
        net_pnl=('pnl_usdc', 'sum')
    ).sort_values(by='net_pnl', ascending=False)
    
    print("=" * 80)
    print("      REPORTE FORENSE LABORATORIO CUANTITATIVO UNIFICADO (DOBERMAN)")
    print("=" * 80)
    print(f"Sector Evaluado             : {sector}")
    print(f"Estrategia Evaluada         : {strategy}")
    print("Capital Inicial Simulador   : 750.0 USDC")
    print(f"Total Operaciones Global    : {total_trades}")
    print(f"Win Rate Consolidado        : {win_rate:.2f}%")
    print(f"Profit Factor Consolidado   : {pf:.2f}")
    print(f"PnL General                 : ${net_pnl:.2f}")
    print(f"Max Drawdown Estimado       : {max_dd:.2f}% (${max_dd_usdc:.2f} USDC)")
    print("-" * 80)
    print("DESGLOSE DE SALIDAS (RISK ENGINE)")
    print("-" * 80)
    for reason, count in exit_counts.items():
        print(f"{reason:<25}: {count} trades")
    print("-" * 80)
    print("RENDIMIENTO POR ACTIVO (TOP 10)")
    print("-" * 80)
    top10_perf = asset_performance.head(10)
    for sym, trades_cnt, net_pnl_val in zip(top10_perf.index, top10_perf["trades"], top10_perf["net_pnl"], strict=False):
        print(f"{sym:<10} | Trades: {trades_cnt:<3} | PnL: ${net_pnl_val:>8.2f}")
    print("-" * 80)
    print("RENDIMIENTO ESPECÍFICO POR ESTRATEGIA")
    print("-" * 80)
    
    strategies_to_report = ACTIVE_STRATEGIES
    if strategy != "ALL":
        strategies_to_report = [strategy]
        
    for strat in set(strategies_to_report):
        t_strat = df_trades[df_trades['trigger_source'] == strat]
        tc = len(t_strat)
        if tc == 0:
            print(f"[{strat}] Trades: 0    | WR:  0.00% | PF:  0.00 | PnL: $    0.00")
            continue
        w = t_strat[t_strat['pnl_usdc'] > 0]
        l = t_strat[t_strat['pnl_usdc'] <= 0]
        wr = len(w) / tc * 100
        gp = w['pnl_usdc'].sum()
        gl = abs(l['pnl_usdc'].sum())
        p_f = gp / gl if gl != 0 else float('inf')
        pnl = t_strat['pnl_usdc'].sum()
        print(f"[{strat}] Trades: {tc:<3} | WR: {wr:>5.2f}% | PF: {p_f:>5.2f} | PnL: ${pnl:>8.2f}")
    print("=" * 80)

if __name__ == "__main__":
    main()

"""
scanner/market_data_service.py - Servicio de gestión e inicialización de datos de mercado L1.
Realiza el "Bootstrapping" inicial de velas históricas de forma segura con rate limits estrangulados
y previene el DDoS/429 al iniciar el bot.
"""

import asyncio
import gc
import logging
import random
import time

import numpy as np
import pandas as pd

from exchange_client import CircuitOpenError, get_exchange
from sectors import get_symbol_candle_limit
from state_manager import state_manager
from strategy_params import get_global_bootstrap_limit
from utils.throttle import Throttle, warn_throttled

logger = logging.getLogger(__name__)

# ── [F0.2 AUDITORÍA FORENSE 2026-09-10] Telemetría de degradación VISIBLE pero acotada ──
# Antes estos dos mensajes eran DEBUG y quedaban invisibles con LOG_LEVEL=INFO, así que una
# degradación de gateway (429/timeout/CircuitOpen) no dejaba rastro alguno en producción.
# Se elevan a WARNING con throttle agregado para no inundar la consola por símbolo.
_DEGRADE_WARN_THROTTLE_SECONDS: float = 120.0
# [REMEDIACIÓN 2026-09-10 · E5/H5] El mensaje de 429 era el MÁS ruidoso del archivo (por símbolo
# × intento: 38×3 = 114 líneas medidas) y el ÚNICO sin throttle. Ventana más larga: 300 s.
_RATE_LIMIT_WARN_THROTTLE_SECONDS: float = 300.0

# [REMEDIACIÓN · H7/C4r] Throttle único compartido (utils/throttle.py) en lugar de una sexta
# implementación local. `_last_degrade_warn` se conserva como ALIAS del almacén compartido para
# no romper la telemetría ni los tests existentes.
_degrade_throttle = Throttle(default_ttl=_DEGRADE_WARN_THROTTLE_SECONDS)
_last_degrade_warn: dict[str, float] = _degrade_throttle.seen


def _warn_throttled(key: str, message: str, throttle: float = _DEGRADE_WARN_THROTTLE_SECONDS) -> None:
    """Emite un WARNING como máximo una vez por `throttle` segundos y clave."""
    warn_throttled(_degrade_throttle, key, message, ttl=throttle, log=logger)


_TF_UNIT_MS: dict[str, int] = {
    "m": 60_000,
    "h": 3_600_000,
    "d": 86_400_000,
    "w": 604_800_000,
}


def _timeframe_to_ms(timeframe: str) -> int:
    """Convierte un string de temporalidad (ej. '15m', '6h', '1d') a milisegundos."""
    tf_s = (timeframe or "15m").strip().lower()
    if len(tf_s) >= 2 and tf_s[-1] in _TF_UNIT_MS and tf_s[:-1].isdigit():
        return int(tf_s[:-1]) * _TF_UNIT_MS[tf_s[-1]]
    return 900_000


async def bootstrap_symbol_ohlcv(exchange, symbol: str, timeframe: str, limit: int | None = None) -> bool:
    """
    Descarga el historial de velas para un símbolo y timeframe específico y lo guarda en state_manager.
    Aplica límite asimétrico basal O(1) para evitar transferencias REST redundantes en Memes.
    Si limit es None, resuelve dinámicamente el techo SSOT global para evitar asfixia en Elite.
    """
    asym_cap = get_symbol_candle_limit(symbol)
    effective_limit = limit if limit is not None else get_global_bootstrap_limit()
    fetch_limit = min(effective_limit, asym_cap)

    for attempt in range(2):
        try:
            logger.debug(f"⏳ [BOOTSTRAP] Descargando {fetch_limit} velas de {symbol} ({timeframe}) - Intento {attempt+1}/2")
            
            ohlcv = await exchange.fetch_ohlcv(symbol, timeframe=timeframe, limit=fetch_limit)
            
            if not ohlcv:
                logger.debug(f"⚠️ [BOOTSTRAP] Velas vacías devueltas para {symbol} ({timeframe})")
                return False

        except CircuitOpenError as coe:
            _warn_throttled(
                f"circuit_open:{symbol}:{timeframe}",
                f"🛡️ [BOOTSTRAP CIRCUIT OPEN] {symbol} ({timeframe}): {coe}. Abortando rápido sin reintentos.",
            )
            return False
        except Exception as e:
            error_str = str(e).lower()
            is_rate_limit = "429" in error_str or "rate limit" in error_str or "too many requests" in error_str
            is_gateway = "502" in error_str or "504" in error_str or "bad gateway" in error_str
            if is_rate_limit:
                delay = 30.0 * random.uniform(0.5, 1.5)
                _warn_throttled(
                    f"rl429:{symbol}:{timeframe}",
                    f"🛑 [429 RATE LIMIT] {symbol} ({timeframe}) detectado. Backoff {delay:.1f}s...",
                    throttle=_RATE_LIMIT_WARN_THROTTLE_SECONDS,
                )
            elif is_gateway:
                delay = 2.0 * random.uniform(0.5, 1.5)
                logger.error(f"[GATEWAY] 502/504 en {symbol}. Reintentando... (No volcamos HTML). Detalle: {type(e).__name__}")
            else:
                delay = 1.0 * random.uniform(0.5, 1.5)
                _warn_throttled(
                    f"bootstrap_err:{symbol}:{timeframe}",
                    f"❌ [BOOTSTRAP ERROR] Fallo al inicializar {symbol} ({timeframe}): {str(e)[:200]}",
                )

            if attempt >= 1:
                logger.error(f"❌ [BOOTSTRAP] Fallo total descargando {symbol} tras 1 reintento.")
                return False
            await asyncio.sleep(delay)
            continue
            
        # Si llegamos aquí, la descarga fue exitosa, podemos procesar las velas y salir del bucle.
        # Deduplicar
        seen_ts = set()
        clean_ohlcv = []
        for row in ohlcv:
            if row[0] not in seen_ts:
                clean_ohlcv.append(row)
                seen_ts.add(row[0])

        # Construir DataFrame compatible con pandas-ta y podar solo la vela viva en curso
        tf_ms = _timeframe_to_ms(timeframe)
        now_ms = int(time.time() * 1000)

        def _process_df(
            data: list[list[float]],
            _tf_ms: int = tf_ms,
            _now_ms: int = now_ms,
        ) -> pd.DataFrame:
            closed_rows = [row for row in data if (row[0] + _tf_ms) <= _now_ms]
            if not closed_rows:
                return pd.DataFrame(columns=["open", "high", "low", "close", "volume"])
            _df = pd.DataFrame(closed_rows, columns=["timestamp", "open", "high", "low", "close", "volume"])
            _df.index = pd.to_datetime(_df["timestamp"], unit="ms", utc=True)
            _df.index.name = "datetime"
            _df = _df[["open", "high", "low", "close", "volume"]].astype(np.float64)
            _df = _df.dropna()
            return _df.tail(fetch_limit)

        df = await asyncio.to_thread(_process_df, clean_ohlcv)
        if df.empty:
            return False

        # Guardar en memoria
        await state_manager.set_ohlcv_dataframe(symbol, timeframe, df)
        logger.debug(f"✅ [BOOTSTRAP] Historial cargado en RAM para {symbol} ({timeframe}). Velas: {len(df)}")
        
        del df
        del clean_ohlcv
        return True

            
    return False

async def run_market_data_bootstrap(symbols: list[str], timeframes: list[str], limit: int | None = None, target_count: int = 50) -> list[str]:
    """
    Orquesta el bootstrapping de todos los símbolos y timeframes de forma **paralela controlada**.

    Arquitectura Semaphore(3) + asyncio.gather():
    • Semaphore(3): garantiza que nunca haya más de 3 peticiones REST simultáneas hacia
      Hyperliquid, manteniendo el WAF de Cloudflare intacto (umbral HTTP 429 ≈ 10 req/s).
    • asyncio.gather(): despacha todas las tareas concurrentemente en el mismo Event Loop,
      multiplicando la velocidad de arranque ~3x respecto al loop for secuencial anterior.
    • Micro-pacing (0.10s) dentro del Semaphore para respetar el 'Leaky Bucket' del API.

    [REMEDIACIÓN 2026-09-10 · C8d] El docstring decía "Semaphore(5)" y "~5x" mientras el
    código usa `Semaphore(3)` desde el commit d972027: documentación que describía una
    concurrencia que el código no tenía.

    Retorna la lista de símbolos cargados exitosamente en todas sus temporalidades.
    """
    effective_limit = limit if limit is not None else get_global_bootstrap_limit()
    actual_target = min(len(symbols), target_count)
    logger.info(
        f"🚀 [BOOTSTRAP PARALELO] Iniciando carga en Chunks(3) + sleep(0.5s). "
        f"Objetivo: {actual_target} activos válidos de {len(symbols)} candidatos (limit={effective_limit})..."
    )
    exchange = await get_exchange()

    t_start = time.perf_counter()

    # Asegurar que mercados están cargados antes de despachar
    try:
        await exchange.load_markets()
    except Exception as e:
        logger.error(f"Fallo al cargar mercados en Bootstrapping: {e}")
        return []

    boot_sem = asyncio.Semaphore(3)

    async def _fetch_symbol(symbol: str) -> tuple[str, bool]:
        """Descarga todas las temporalidades de un símbolo (con remuestreo causal)."""
        if symbol not in exchange.markets:
            logger.debug(f"[BOOTSTRAP] Símbolo {symbol} no existe en mercados. Omitiendo.")
            return symbol, False

        async with boot_sem:
            try:
                base_tf = "15m" if "15m" in timeframes else timeframes[0]
                res = await bootstrap_symbol_ohlcv(exchange, symbol, base_tf, effective_limit)
                if not res:
                    return symbol, False

                # Derivación causal en memoria para TFs mayores
                base_df = await state_manager.get_ohlcv_dataframe(symbol, base_tf)
                _resample_map = {"15m": "15min", "30m": "30min", "1h": "1h", "4h": "4h", "6h": "6h", "1d": "1D"}
                if base_df is not None:
                    for tf in timeframes:
                        if tf == base_tf:
                            continue

                        rule = _resample_map.get(tf, tf)

                        def _resample(df, r):
                            return df.resample(r, label="left", closed="left").agg({
                                'open': 'first', 'high': 'max',
                                'low': 'min', 'close': 'last', 'volume': 'sum'
                            }).dropna()

                        try:
                            df_resampled = await asyncio.to_thread(_resample, base_df, rule)
                            await state_manager.set_ohlcv_dataframe(symbol, tf, df_resampled)
                            logger.debug(f"✅ [BOOTSTRAP] Derivación causal en RAM exitosa para {symbol} ({tf}) desde {base_tf}.")
                        except Exception as res_e:
                            logger.warning(f"⚠️ [BOOTSTRAP] Fallo al remuestrear {symbol} a {tf}: {res_e}")

                # Jitter aleatorio para despistar al WAF (0.5s a 1.2s)
                await asyncio.sleep(random.uniform(0.5, 1.2))
                return symbol, True
            except Exception as e:
                logger.debug(f"❌ [BOOTSTRAP ERROR] Error crítico en {symbol}: {e}")
                return symbol, False

    # Limitar el universo al target_count antes de despachar para evitar trabajo innecesario
    candidates = symbols[:actual_target * 2]  # 2x margen para descartes esperados

    milestones = {
        max(1, int(actual_target * 0.25)): "25%",
        max(1, int(actual_target * 0.50)): "50%",
        max(1, int(actual_target * 0.75)): "75%",
        actual_target: "100%",
    }

    success_symbols: list[str] = []
    discarded_count = 0

    # [P1 FIX] Alivio de Rate Limits (Backoff Adaptativo Paginal)
    # Suavizado de ingesta para no alertar al WAF (Hyperliquid penaliza picos concurrentes)
    chunk_size = 3
    for i in range(0, len(candidates), chunk_size):
        chunk_syms = candidates[i:i + chunk_size]
        chunk = [_fetch_symbol(sym) for sym in chunk_syms]
        logger.info(f"Downloading 15m history from Hyperliquid for {len(chunk)} symbols in chunk...")
        results = await asyncio.gather(*chunk, return_exceptions=True)
        # Sleep estricto entre lotes pequeños para mitigar errores HTTP 429
        await asyncio.sleep(0.3)
        
        for result in results:
            if isinstance(result, BaseException):
                discarded_count += 1
                logger.warning(f"⚠️ [BOOTSTRAP EXCEPTION] Tarea fallida: {type(result).__name__}: {result}")
                continue
                
            if isinstance(result, tuple) and len(result) == 2:
                symbol, ok = result
                if ok:
                    success_symbols.append(symbol)
                    completed_count = len(success_symbols)
                    if completed_count in milestones:
                        logger.info(
                            f"📊 [BOOTSTRAP] Progreso: {milestones[completed_count]} "
                            f"({completed_count}/{actual_target} activos completados)"
                        )
                else:
                    discarded_count += 1

        if len(success_symbols) >= actual_target:
            break
            
        # Pacing inter-lote
        await asyncio.sleep(1.0)

    # GC post-bootstrap para recuperar RAM de los DataFrames temporales
    await asyncio.to_thread(gc.collect)

    elapsed = time.perf_counter() - t_start
    logger.info(
        f"🏁 [BOOTSTRAP COMPLETADO] "
        f"{len(success_symbols)}/{actual_target} activos validados al 100% en {elapsed:.2f}s "
        f"(paralelo Semaphore(3)). Descartados: {discarded_count}."
    )
    return success_symbols

async def update_symbol_ohlcv(exchange, symbol: str, timeframe: str, limit: int = 5) -> bool:
    """
    Descarga las últimas velas para mantener actualizada la caché.
    Implementa el BLINDAJE EXIGIDO: Eliminar ESTRICTAMENTE la vela en desarrollo.
    """
    try:
        ohlcv = await exchange.fetch_ohlcv(symbol, timeframe=timeframe, limit=limit)
        
        if not ohlcv:
            return False
            
        # BLINDAJE 1: Eliminar vela en desarrollo (The Unclosed Candle Trap)
        now_ms = int(time.time() * 1000)
        tf_ms = _timeframe_to_ms(timeframe)
        
        # Solo conservamos las velas cuyo tiempo de cierre (timestamp + tf_ms) ya pasó
        clean_ohlcv = [row for row in ohlcv if now_ms >= row[0] + tf_ms]
        
        if not clean_ohlcv:
            return False
            
        # Construir DataFrame compatible con pandas-ta delegando a hilo sin bloquear Event Loop
        def _process_update_df(data):
            _df = pd.DataFrame(data, columns=["timestamp", "open", "high", "low", "close", "volume"])
            _df.index = pd.to_datetime(_df["timestamp"], unit="ms", utc=True)
            _df.index.name = "datetime"
            _df = _df[["open", "high", "low", "close", "volume"]].astype(np.float64)
            return _df.dropna()
        
        df = await asyncio.to_thread(_process_update_df, clean_ohlcv)
        
        # Guardar en memoria (state_manager realiza la fusión inmaculada con keep='first' y poda asimétrica)
        await state_manager.set_ohlcv_dataframe(symbol, timeframe, df)
        
        # Descartar referencias para permitir recolección inmediata de basura
        del df
        del clean_ohlcv
        return True
        
    except Exception as e:
        err_str = str(e).lower()
        is_timeout = isinstance(e, (asyncio.TimeoutError, TimeoutError)) or type(e).__name__ == "CircuitOpenError"
        if is_timeout or "429" in err_str or "rate limit" in err_str:
            _warn_throttled(
                f"degrade:{symbol}:{timeframe}",
                f"⚠️ [DEGRADACIÓN ELEGANTE] {type(e).__name__} en {symbol} ({timeframe}): "
                f"sirviendo desde RAM (DataFrame previo intacto).",
            )
            # Retorna False a sync_ohlcv_worker para computar fallo de sincronización oficial de red,
            # pero el DataFrame previo en state_manager se mantiene intacto para Signal Engine.
            return False
        else:
            logger.error(f"❌ [UPDATE ERROR] Fallo inesperado en update_symbol_ohlcv para {symbol}: {str(e)[:200]}", exc_info=True)
            return False


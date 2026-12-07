import asyncio
import concurrent.futures
import decimal
import functools
import inspect
import logging
import math
import os
import random
import re
import threading
import time
from collections.abc import Callable, Coroutine
from typing import Any, TypeVar, cast

import eth_account
from hyperliquid.exchange import Exchange
from hyperliquid.info import Info
from hyperliquid.utils import constants
from hyperliquid.utils.error import ClientError, ServerError
from requests.exceptions import RequestException

from config import HYPERLIQUID_PRIVATE_KEY, HYPERLIQUID_WALLET_ADDRESS, PAPER_TRADE
from core.types import ReduceOnlyPositionMismatchError
from utils.rate_limiter import (
    RateLimitTimeoutError,
    analytics_rate_limiter,
    transactional_rate_limiter,
)
from utils.throttle import Throttle, warn_throttled

logger = logging.getLogger(__name__)

# [REMEDIACIÓN 2026-09-10 · H6/B4] El WARNING de backoff se emitía POR INTENTO Y POR LLAMADA:
# medido, 37 fetches concurrentes fallidos ⇒ 74 WARNING + 37 ERROR = 111 líneas WARNING+, cada una
# un mensaje de Telegram P2. Con el throttler compartido, la telemetría sigue siendo visible pero
# acotada por función y dominio (una línea por minuto en vez de una por intento).
# El presupuesto GLOBAL por hora se aplica además en TelegramLogHandler (utils/alert_budget.py).
_GATEWAY_SHIELD_WARN_THROTTLE_SECONDS: float = 60.0
_gateway_shield_throttle = Throttle(default_ttl=_GATEWAY_SHIELD_WARN_THROTTLE_SECONDS)

_exchange_instance = None
_exchange_lock: asyncio.Lock | None = None  # Inicializado como asyncio.Lock en el primer await

# ─── EXECUTOR DE RED DEDICADO (Aislamiento de Hilos) ────────────────────────
# Los métodos SDK síncronos (meta_and_asset_ctxs, all_mids, open_orders, ...) corren
# en un pool propio y acotado. Un hilo colgado en la red no contamina el pool por defecto
# (cómputo ML/DB) ni se encola sin límite cuando el WAF cuelga las conexiones.
NETWORK_EXECUTOR = concurrent.futures.ThreadPoolExecutor(max_workers=8, thread_name_prefix="hl-net")
ORDER_EXECUTOR = concurrent.futures.ThreadPoolExecutor(max_workers=4, thread_name_prefix="hl-order")


_HTML_TITLE_RE = re.compile(r"<title[^>]*>(.*?)</title>", re.IGNORECASE | re.DOTALL)


def _sanitize_err_msg(exc: BaseException, fallback: str = "network/timeout") -> str:
    """Evita strings vacíos y colapsa respuestas HTML 5xx/WAF en una línea limpia."""
    msg = str(exc).strip()
    if msg:
        lower = msg.lower()
        if "<html" in lower or "<!doctype html" in lower:
            status_code = getattr(exc, "status_code", None)
            if status_code is None and getattr(exc, "args", None) and isinstance(exc.args[0], int):
                status_code = exc.args[0]
            title_m = _HTML_TITLE_RE.search(msg)
            title = re.sub(r"\s+", " ", title_m.group(1)).strip() if title_m else "HTML gateway error"
            if status_code is not None and not title.startswith(str(status_code)):
                return f"HTTP {status_code} {title} (HTML response suppressed)"
            prefix = "HTTP " if status_code is not None else ""
            return f"{prefix}{title} (HTML response suppressed)"
        return msg
    cause = getattr(exc, "__cause__", None)
    if cause is not None:
        cause_msg = _sanitize_err_msg(cause, fallback="")
        if cause_msg and cause_msg != f"{type(cause).__name__} ()":
            return f"{type(exc).__name__}: {cause_msg}"
    return f"{type(exc).__name__} ({fallback})"


# ─── HELPER DE TIPADO L1 ────────────────────────────────────────────────────
def _sanitize_info(payload: Any) -> dict[str, Any]:
    """Garantiza que el campo 'info' de un ticker sea SIEMPRE un dict válido.

    El fallback all_mids entrega el precio como `str` (ej. "43210.5"). Los consumidores
    (p.ej. `_get_prev_day_px`) hacen `info.get('prevDayPx')`, que revienta con
    `'str' object has no attribute 'get'` si `info` es str/None/numérico.
    Regla de contrato: `info` SIEMPRE dict; si solo hay precio, normalizar a {"midPx": float}.
    """
    if isinstance(payload, dict):
        return payload
    if isinstance(payload, (int, float, str)):
        try:
            return {"midPx": float(payload)}
        except (TypeError, ValueError):
            return {}
    return {}


# ─── CIRCUIT HALF-OPEN DEL GATEWAY (thread-safe: event loop + NETWORK_EXECUTOR) ──
class CircuitOpenError(ConnectionError):
    pass

class GatewayCircuit:
    """Circuit breaker de 3 estados (CLOSED / OPEN / HALF_OPEN) para el L1.
    """
    CLOSED, OPEN, HALF_OPEN = "CLOSED", "OPEN", "HALF_OPEN"

    def __init__(self, open_after: int = 3, cooldown: float = 30.0, window_size: float = 10.0):
        self.open_after = open_after
        self.cooldown = cooldown
        self._effective_cooldown: float = cooldown
        self._failures = 0
        self._state = self.CLOSED
        self._opened_at = 0.0
        self._half_open_in_flight = 0  # 🛡️ Semáforo HALF_OPEN explícito O(1)
        self._half_open_epoch = 0
        self._lock = threading.Lock()
        
        # Histéresis y firmas
        self._failure_timestamps: list[float] = []
        self._window_size = window_size

    @property
    def is_open(self) -> bool:
        """Retorna True solo si el circuito esta en OPEN y el cooldown sigue activo.
        
        Garantia anti-Deadlock O(1): Si el periodo de cooldown ya expiro, retorna False
        para permitir que la llamada entrante actue como sonda hacia before_call()
        y transicione a HALF_OPEN de forma natural y segura.
        """
        with self._lock:
            if self._state == self.OPEN:
                if time.monotonic() - self._opened_at >= self._effective_cooldown:
                    return False
                return True
            return False

    def before_call_with_epoch(self) -> tuple[bool, int | None]:
        """Autoriza ejecución y retorna (allowed, probe_epoch) para liberación anti-ABA."""
        with self._lock:
            now = time.monotonic()
            if self._state == self.CLOSED:
                return True, None
            if self._state == self.OPEN:
                if now - self._opened_at >= self._effective_cooldown:
                    self._state = self.HALF_OPEN
                    self._half_open_in_flight = 1
                    self._half_open_epoch += 1
                    return True, self._half_open_epoch
                return False, None
            if self._state == self.HALF_OPEN and self._half_open_in_flight < 3:
                self._half_open_in_flight += 1
                return True, self._half_open_epoch
            return False, None

    def before_call(self) -> bool:
        allowed, _ = self.before_call_with_epoch()
        return allowed

    def release_half_open_probe(self, probe_epoch: int | None) -> None:
        """Libera una sonda HALF_OPEN solo si pertenece a la época vigente (anti-ABA)."""
        if probe_epoch is None:
            return
        with self._lock:
            if (
                self._state == self.HALF_OPEN
                and probe_epoch == self._half_open_epoch
                and self._half_open_in_flight > 0
            ):
                self._half_open_in_flight -= 1

    def record_success(self) -> None:
        with self._lock:
            self._half_open_in_flight = 0
            self._half_open_epoch += 1
            if self._state in (self.HALF_OPEN, self.CLOSED):
                self._state = self.CLOSED
                self._failures = 0
                self._failure_timestamps.clear()
                self._effective_cooldown = self.cooldown

    def record_failure(self, is_waf_ban: bool = False) -> bool:
        with self._lock:
            now = time.monotonic()
            self._half_open_in_flight = 0
            self._half_open_epoch += 1
            self._failures += 1
            self._failure_timestamps.append(now)
            self._failure_timestamps = [t for t in self._failure_timestamps if now - t <= self._window_size]
            should_open = (
                self._state == self.HALF_OPEN
                or is_waf_ban
                or len(self._failure_timestamps) >= self.open_after
            )
            if should_open:
                self._state = self.OPEN
                self._opened_at = now
                self._effective_cooldown = self.cooldown * random.uniform(0.75, 1.25)
                return True
            return False

    def check_state(self) -> tuple[bool, float]:
        """Consulta atómica y thread-safe de (is_open, remaining_cooldown) en O(1)."""
        with self._lock:
            if self._state == self.OPEN:
                elapsed = time.monotonic() - self._opened_at
                rem = max(0.0, self._effective_cooldown - elapsed)
                if rem > 0.0:
                    return True, rem
            return False, 0.0

    def remaining_cooldown(self) -> float:
        """Retorna los segundos restantes del periodo de cooldown si el circuito está OPEN o en sondeo HALF_OPEN."""
        with self._lock:
            if self._state == self.CLOSED:
                return 0.0
            elapsed = time.monotonic() - self._opened_at
            return max(0.0, self._effective_cooldown - elapsed)


def _acquire_circuit_probe(circuit: Any) -> tuple[bool, int | None]:
    """Adquiere permiso y época HALF_OPEN sin romper mocks sin before_call_with_epoch."""
    if isinstance(circuit, GatewayCircuit):
        return circuit.before_call_with_epoch()
    return bool(circuit.before_call()), None


def _release_circuit_probe(circuit: Any, probe_epoch: int | None) -> None:
    """Libera una sonda HALF_OPEN si pertenece a la instancia y época vigente."""
    if probe_epoch is not None and isinstance(circuit, GatewayCircuit):
        circuit.release_half_open_probe(probe_epoch)


def _classify_candle_page_error(exc: Exception) -> tuple[bool, bool, Any]:
    """Clasifica error de descarga de velas en (is_gateway, is_429, status_code)."""
    err_str = str(exc).lower()
    resp = getattr(exc, "response", None)
    status_code = getattr(exc, "status_code", None) or getattr(resp, "status_code", None)
    is_429 = status_code == 429 or "429" in err_str
    if status_code is None and is_429:
        status_code = "429"
    gw_types = (TimeoutError, asyncio.TimeoutError, ConnectionError, ServerError, RequestException, OSError)
    is_gateway = not isinstance(exc, RateLimitTimeoutError) and (
        status_code in (429, 502, 503, 504, 520)
        or isinstance(exc, gw_types)
        or any(tok in err_str for tok in ("429", "502", "503", "504", "520", "timeout"))
    )
    return is_gateway, is_429, status_code


async def _sleep_candle_backoff(
    attempt: int, coin: str, interval: str, is_429: bool, status_code: Any, exc: Exception
) -> None:
    """Ejecuta sleep con jitter ±25% garantizado para reintentos de _fetch_candles_page."""
    base = 10.0 if is_429 else 1.5
    cap = min(28.0, base * (2 ** max(0, attempt - 1)))
    jitter = random.uniform(cap * 0.75, cap * 1.25)
    logger.warning(
        f"⚠️ [L1 REST GATEWAY] Fallo en {coin} [{interval}] (HTTP {status_code or type(exc).__name__}). "
        f"Backoff: {jitter:.2f}s ({attempt}/4)"
    )
    await asyncio.sleep(jitter)


# Kill-switch: ajustable vía env vars sin redeployar
_gateway_cooldown = float(os.getenv("GATEWAY_COOLDOWN", "30.0"))
_gateway_open_after = int(os.getenv("GATEWAY_OPEN_AFTER", "3"))

# ── Analytics circuit: más tolerante (lecturas en batch de 37 activos) ──────
# open_after=6: tolera hasta 6 fallos antes de abrir (antes: 3 → se abría en la 1ª ráfaga de descarga)
# cooldown=60s: da margen para que el WAF libere el ban antes de enviar sonda HALF_OPEN
_analytics_open_after = int(os.getenv("ANALYTICS_OPEN_AFTER", "6"))
_analytics_cooldown = float(os.getenv("ANALYTICS_COOLDOWN", "60.0"))

_trans_entry_circuit = GatewayCircuit(open_after=_gateway_open_after, cooldown=_gateway_cooldown)
_trans_exit_circuit = GatewayCircuit(open_after=15, cooldown=10.0, window_size=30.0)

_circuits = {
    "analytics": GatewayCircuit(open_after=_analytics_open_after, cooldown=_analytics_cooldown, window_size=60.0),
    "transactional": _trans_entry_circuit,
    "transactional_entry": _trans_entry_circuit,
    "transactional_exit": _trans_exit_circuit,
}
analytics_circuit = _circuits["analytics"]
gateway_circuit = _trans_entry_circuit

_ohlcv_gateway_semaphore: asyncio.Semaphore | None = None


def _get_ohlcv_semaphore() -> asyncio.Semaphore:
    """Retorna el semáforo singleton lazy para regular descargas concurrentes de OHLCV."""
    global _ohlcv_gateway_semaphore
    if _ohlcv_gateway_semaphore is None:
        _ohlcv_gateway_semaphore = asyncio.Semaphore(2)
    return _ohlcv_gateway_semaphore


class HyperliquidExchangeClientWrapper:
    """
    Wrapper Nativo alrededor del SDK oficial hyperliquid-python-sdk.
    Opera exclusivamente sobre el L1 de Hyperliquid sin dependencias CCXT.
    """
    analytics_circuit = analytics_circuit

    def __init__(self, wallet: str, raw_pkey: str, sandbox: bool = False):
        self.wallet = wallet
        self.sandbox = sandbox
        self.last_inbox_alert_time = 0
        self.analytics_circuit = analytics_circuit
        
        # Clean private key
        clean_pk = raw_pkey[2:] if raw_pkey and raw_pkey.startswith('0x') else raw_pkey
        self.account = eth_account.Account.from_key(clean_pk)
        
        # Enrutamiento dinámico según entorno
        from config import PAPER_TRADE
        self.base_url = constants.TESTNET_API_URL if PAPER_TRADE else constants.MAINNET_API_URL
            
        logger.info(f"🔌 Initializing native Hyperliquid SDK. Wallet: {self.wallet} | Sandbox: {self.sandbox}")
        
        # Instantiate SDK Clients with skip_ws=True to prevent background loops in Info/Exchange
        # as ws_client.py manages WS directly.
        # 🛡️ FIX FORENSE: timeout=8.0s estricto en socket requests para liberar hilos en
        # NETWORK_EXECUTOR antes de que los wait_for(10.0s) asíncronos cancelen la corutina.
        self.info = Info(self.base_url, skip_ws=True, timeout=8.0)
        self.exchange = Exchange(self.account, self.base_url, account_address=self.wallet, timeout=8.0)
        
        self.markets: dict[str, Any] = {}
        self.sz_decimals: dict[str, int] = {}
        
    async def _throttle(self, domain: str = "analytics"):
        """
        🛡️ [SSOT RATE LIMITER] Adquisición obligatoria centralizada en el Rate Limiter global.
        Garantiza tasa sostenida y espaciado mínimo contra CloudFront WAF.
        Degradación graciosa: reintenta la adquisición con backoff corto antes de abortar,
        evitando la tormenta de 'acquire timed out' bajo ráfagas.
        """
        limiter = transactional_rate_limiter if domain == "transactional" else analytics_rate_limiter
        for _ in range(3):
            try:
                await limiter.acquire(1.0, timeout=20.0)
                return
            except RateLimitTimeoutError:
                await asyncio.sleep(1.0 + random.uniform(0.0, 1.0))
        raise RateLimitTimeoutError("Rate limit acquire timed out (reintentos graciosos agotados)")


    def get_sz_decimals(self, symbol: str) -> int:
        from sectors import clean_symbol
        clean = clean_symbol(symbol)
        if not self.sz_decimals:
            # 🛡️ [FIX A1] Nunca ejecutar meta() síncrono sobre el event loop.
            # sz_decimals se hidrata exclusivamente en load_markets() (async/NETWORK_EXECUTOR).
            # Si aún está vacío en este punto, es un fallo de bootstrap — devolver fallback seguro.
            logger.warning("[A1] sz_decimals vacío en get_sz_decimals. Bootstrap incompleto. Usando fallback=4.")
        return self.sz_decimals.get(clean, 4)

    @staticmethod
    def _parse_non_negative_finite(value: Any, symbol: str, kind: str) -> float:
        """Valida que el monto/precio sea numérico, finito y no negativo (nunca bool)."""
        if isinstance(value, bool):
            raise ValueError(f"Invalid boolean {kind} for {symbol}: {value!r}")
        flt = float(value)
        if not math.isfinite(flt) or flt < 0.0:
            raise ValueError(f"Invalid non-finite or negative {kind} for {symbol}: {value!r}")
        return flt

    @staticmethod
    def _validate_positive_finite(value: Any, symbol: str, kind: str) -> float:
        """Valida que un precio sea numérico, finito y estrictamente positivo."""
        if value is None or isinstance(value, bool):
            raise ValueError(f"Invalid missing or boolean {kind} for {symbol}: {value!r}")
        flt = float(value)
        if not math.isfinite(flt) or flt <= 0.0:
            raise ValueError(f"Invalid non-finite or non-positive {kind} for {symbol}: {value!r}")
        return flt

    def price_to_precision(self, symbol: str, price: float, rounding: str = decimal.ROUND_DOWN) -> float | None:
        """Formatea un precio a 5 cifras significativas y max_decimals con redondeo configurable."""
        if price is None:
            return None
        flt = self._parse_non_negative_finite(price, symbol, "price")
        if flt == 0.0:
            return 0.0
        try:
            max_decimals = max(0, 6 - self.get_sz_decimals(symbol))
            ctx = decimal.Context(prec=5, rounding=rounding)
            d = ctx.create_decimal(str(flt))
            step = decimal.Decimal("1") if max_decimals == 0 else decimal.Decimal("0." + "0" * max_decimals)
            d = d.quantize(step, rounding=rounding).normalize()
            return float(f"{d:f}")
        except Exception as e:
            logger.warning(f"Error price_to_precision for {symbol} ({price!r}): {e}")
            raise ValueError(f"Failed to quantize price for {symbol}: {price!r}") from e

    def amount_to_precision(self, symbol: str, amount: float) -> float | None:
        if amount is None:
            return None
        amt_f = self._parse_non_negative_finite(amount, symbol, "amount")
        if amt_f == 0.0:
            return 0.0
        decimals = max(0, self.get_sz_decimals(symbol))
        step = decimal.Decimal("1") if decimals == 0 else decimal.Decimal("0." + "0" * decimals)
        return float(decimal.Decimal(str(amt_f)).quantize(step, rounding=decimal.ROUND_DOWN))

    async def load_markets(self):
        await self._throttle()
        loop = asyncio.get_running_loop()
        meta = await loop.run_in_executor(NETWORK_EXECUTOR, self.info.meta)
        universe = meta.get("universe", [])
        self.markets = {}
        self.sz_decimals = {}
        for asset in universe:
            name = asset["name"]
            ccxt_name = f"{name}/USDC:USDC"
            sz_dec: int = asset["szDecimals"]
            self.sz_decimals[name] = sz_dec
            self.sz_decimals[ccxt_name] = sz_dec
            market_data = {
                "id": name,
                "symbol": name,
                "base": name,
                "quote": "USDC",
                "precision": {
                    "amount": asset["szDecimals"],
                    "price": 5
                },
                "maxLeverage": asset.get("maxLeverage")
            }
            self.markets[name] = market_data
            self.markets[ccxt_name] = market_data
        return self.markets

    @staticmethod
    def _normalize_ohlcv_batch(batch_raw: list) -> list[list[float]]:
        """Normaliza lote crudo de velas a formato [t, o, h, l, c, v] ordenado ASC."""
        batch = [
            [c["t"], float(c["o"]), float(c["h"]), float(c["l"]), float(c["c"]), float(c["v"])]
            if isinstance(c, dict)
            else [c[0], float(c[1]), float(c[2]), float(c[3]), float(c[4]), float(c[5])]
            for c in batch_raw
        ]
        batch.sort(key=lambda x: x[0])
        return batch

    @staticmethod
    def _advance_ohlcv_cursor(
        batch: list[list[float]], since: int | None, start_ms: int, end_ms: int, max_per_req: int
    ) -> tuple[bool, int, int]:
        """Actualiza cursores de paginación de velas y retorna (continue_loop, start_ms, end_ms)."""
        if since is not None:
            newest_ts = int(batch[-1][0])
            if newest_ts >= end_ms:
                return False, start_ms, end_ms
            start_ms = newest_ts + 1
        else:
            oldest_ts = int(batch[0][0])
            if oldest_ts >= end_ms:
                return False, start_ms, end_ms
            end_ms = oldest_ts - 1
        should_continue = len(batch) >= max_per_req and not (start_ms > 0 and end_ms < start_ms)
        return should_continue, start_ms, end_ms

    async def _fetch_candles_page(self, coin: str, interval: str, start_ms: int, end_ms: int) -> list:
        """Ejecuta una página de candles_snapshot con circuit breaker, _throttle, AIMD y reintentos."""
        allowed, probe_epoch = _acquire_circuit_probe(self.analytics_circuit)
        if not allowed:
            rem = max(self.analytics_circuit.remaining_cooldown(), 0.1)
            raise CircuitOpenError(f"analytics circuit open ({rem:.1f}s remaining)")
        loop = asyncio.get_running_loop()
        probe_settled = False
        try:
            for attempt in range(1, 5):
                await self._throttle()
                try:
                    res = await asyncio.wait_for(
                        loop.run_in_executor(NETWORK_EXECUTOR, self.info.candles_snapshot, coin, interval, start_ms, end_ms),
                        timeout=10.0,
                    )
                    self.analytics_circuit.record_success()
                    probe_settled = True
                    await analytics_rate_limiter.report_success()
                    return res
                except Exception as e:
                    is_gw, is_429, status_code = _classify_candle_page_error(e)
                    if is_429:
                        await analytics_rate_limiter.report_429()
                    if attempt == 4:
                        if is_gw:
                            self.analytics_circuit.record_failure()
                            probe_settled = True
                        logger.warning(
                            f"⚠️ [L1 REST GATEWAY] Fallo final en {coin} [{interval}] (HTTP {status_code or type(e).__name__}) tras {attempt}/4 intentos."
                        )
                        raise e
                    await _sleep_candle_backoff(attempt, coin, interval, is_429, status_code, e)
        finally:
            if not probe_settled:
                _release_circuit_probe(self.analytics_circuit, probe_epoch)
        return []

    async def fetch_ohlcv(
        self, symbol: str, timeframe: str = "1h", since: int | None = None, limit: int | None = None, params: dict | None = None
    ) -> list[list[float]]:
        """Descarga velas históricas paginadas respetando semáforo y Leaky Bucket en cada intento."""
        async with _get_ohlcv_semaphore():
            await asyncio.sleep(random.uniform(0.1, 1.5))
            target_limit = limit or 500
            from sectors import clean_symbol
            coin = clean_symbol(symbol)
            seen: dict[float, list[float]] = {}
            end_ms = int(time.time() * 1000)
            start_ms = since if since is not None else 0
            while len(seen) < target_limit:
                batch_raw = await self._fetch_candles_page(coin, timeframe, start_ms, end_ms)
                if not batch_raw:
                    break
                batch = self._normalize_ohlcv_batch(batch_raw)
                for candle in batch:
                    seen[candle[0]] = candle
                cont, start_ms, end_ms = self._advance_ohlcv_cursor(batch, since, start_ms, end_ms, 1000)
                if not cont:
                    break
            return sorted(seen.values(), key=lambda x: x[0])[-target_limit:]

    async def fetch_tickers(self, symbols=None):
        await self._throttle()
        loop = asyncio.get_running_loop()
        try:
            res = await asyncio.wait_for(
                loop.run_in_executor(NETWORK_EXECUTOR, self.info.meta_and_asset_ctxs),
                timeout=10.0
            )
            if res is None or len(res) < 2:
                raise ValueError("Respuesta inválida")
            universe = res[0].get("universe", [])
            contexts = res[1]
            tickers = {}
            for asset, ctx in zip(universe, contexts):
                coin = asset["name"]
                price = float(ctx.get("midPx") or 0.0)
                tickers[coin] = {
                    'symbol': coin,
                    'last': price,
                    'close': price,
                    'dayNtlVlm': float(ctx.get("dayNtlVlm") or 0.0),
                    'info': ctx
                }
            return tickers
        except (TimeoutError, Exception) as e:
            logger.warning(f"⚠️ Fallo al obtener meta_and_asset_ctxs, usando fallback all_mids: {_sanitize_err_msg(e)}")
            circuit = getattr(self, "analytics_circuit", analytics_circuit)
            allowed, probe_epoch = _acquire_circuit_probe(circuit)
            if not allowed:
                rem = max(circuit.remaining_cooldown(), 0.1) if hasattr(circuit, "remaining_cooldown") else 0.1
                logger.warning(f"🛡️ [ANALYTICS CIRCUIT] Circuito abierto; omitiendo fallback all_mids ({rem:.1f}s cooldown).")
                return {}
            try:
                await self._throttle(domain="analytics")
                mids = await asyncio.wait_for(
                    loop.run_in_executor(NETWORK_EXECUTOR, self.info.all_mids),
                    timeout=10.0
                )
                if mids is None:
                    return {}
                circuit.record_success()
            except Exception as e_fallback:
                _, is_waf, _, _ = _classify_gateway_error(e_fallback)
                circuit.record_failure(is_waf_ban=is_waf)
                is_expected_net = is_waf or isinstance(
                    e_fallback, (TimeoutError, ServerError, ClientError, RequestException)
                )
                logger.error(
                    f"❌ Fallo total al obtener tickers en fallback all_mids: {_sanitize_err_msg(e_fallback)}",
                    exc_info=not is_expected_net,
                )
                return {}
            finally:
                _release_circuit_probe(circuit, probe_epoch)
            tickers = {}
            for coin, px in mids.items():
                price = float(px)
                tickers[coin] = {
                    'symbol': coin,
                    'last': price,
                    'close': price,
                    'dayNtlVlm': 0.0,
                    'info': {"midPx": price}   # dict, nunca str (prevDayPx no disponible)
                }
            return tickers

    async def fetch_l2_snapshot(self, symbol: str) -> dict:
        """
        Consulta el L2 Orderbook Snapshot para un símbolo pasando por el
        Token Bucket Rate Limiter (_throttle) y el ejecutor asíncrono.
        """
        await self._throttle()
        from sectors import clean_symbol
        coin = clean_symbol(symbol)
        loop = asyncio.get_running_loop()
        try:
            res = await asyncio.wait_for(
                loop.run_in_executor(NETWORK_EXECUTOR, self.info.l2_snapshot, coin),
                timeout=10.0
            )
            return res if res is not None else {}
        except (TimeoutError, Exception) as e:
            err_msg = _sanitize_err_msg(e)
            logger.warning(f"⚠️ [GATEWAY SHIELD] Error en fetch_l2_snapshot para {symbol}: {err_msg}")
            raise ConnectionError(f"Hyperliquid L1 no disponible en fetch_l2_snapshot para {symbol}: {err_msg}") from e

    async def fetch_ticker(self, symbol: str):
        await self._throttle()
        from sectors import clean_symbol
        coin = clean_symbol(symbol)
        loop = asyncio.get_running_loop()
        mids = await asyncio.wait_for(
            loop.run_in_executor(NETWORK_EXECUTOR, self.info.all_mids),
            timeout=10.0
        )
        px = mids.get(coin) if mids is not None else None
        if not px:
            # H2.5: Guard clause en dos pasos para prevenir IndexError cuando el
            # orderbook devuelve levels vacíos. La expresión booleana compuesta
            # lanza IndexError si levels==[] antes de poder evaluarse como falsa.
            l2 = await self.fetch_l2_snapshot(coin)
            levels = l2.get("levels") or []
            if not levels or len(levels) < 1 or not levels[0]:
                logger.warning(f"[FETCH TICKER] Orderbook vacío para {coin}. Retornando None.")
                return None
            px = levels[0][0]["px"]
        price = float(px)
        return {
            'symbol': coin,
            'last': price,
            'close': price,
            'info': _sanitize_info(px),  # 🔧 FIX B1: info dict, nunca str
        }

    async def fetch_open_orders(
        self, symbol: str | None = None, emergency_bypass: bool = False
    ) -> list[dict[str, Any]]:
        _ = emergency_bypass
        await self._throttle(domain="transactional")
        loop = asyncio.get_running_loop()
        try:
            orders = await asyncio.wait_for(
                loop.run_in_executor(NETWORK_EXECUTOR, self.info.open_orders, self.wallet),  # type: ignore
                timeout=10.0
            )
            if not isinstance(orders, list):
                raise ConnectionError(f"Hyperliquid L1 open_orders inválido ({type(orders).__name__})")
            if symbol:
                from sectors import clean_symbol
                coin = clean_symbol(symbol)
                return [ord_item for ord_item in orders if ord_item.get("coin") == coin]
            return orders
        except (TimeoutError, Exception) as e:
            # 🛡️ [FIX A-2] Propagar ConnectionError en lugar de retornar [] silenciosamente.
            # Retornar [] falsamente permitía al Sweeper ver "sin órdenes" y restaurar SL/TP
            # redundantes para TODAS las posiciones bajo fallo de red. Ahora el Sweeper
            # aborta el ciclo limpiamente igual que con fetch_positions.
            raise ConnectionError(f"Hyperliquid L1 no disponible en fetch_open_orders: {e}") from e

    async def fetch_positions(self):
        await self._throttle(domain="transactional")
        loop = asyncio.get_running_loop()
        try:
            user_state = await asyncio.wait_for(
                loop.run_in_executor(NETWORK_EXECUTOR, self.info.user_state, self.wallet),  # type: ignore
                timeout=10.0
            )
            if not isinstance(user_state, dict):
                raise ConnectionError(f"Hyperliquid L1 user_state inválido ({type(user_state).__name__})")
            asset_positions = user_state.get("assetPositions", [])
            active_positions = []
            for pos_item in asset_positions:
                pos = pos_item.get("position", {})
                szi = float(pos.get("szi", 0.0))
                if abs(szi) > 0.0:
                    active_positions.append(pos)
            return active_positions
        except (TimeoutError, Exception) as e:
            err_msg = _sanitize_err_msg(e)
            logger.error(f"🚨 [GATEWAY EXCEPTION] Fallo de red/timeout consultando posiciones L1: {err_msg}", exc_info=True)
            raise ConnectionError(f"Hyperliquid L1 no disponible en fetch_positions: {err_msg}") from e

    async def fetch_user_state(self):
        await self._throttle(domain="transactional")
        loop = asyncio.get_running_loop()
        try:
            res = await asyncio.wait_for(
                loop.run_in_executor(NETWORK_EXECUTOR, self.info.user_state, self.wallet),  # type: ignore
                timeout=10.0
            )
            return res if res is not None else {}
        except Exception as e:
            err_msg = _sanitize_err_msg(e)
            logger.warning(f"⚠️ [GATEWAY SHIELD] Timeout/error en fetch_user_state: {err_msg}")
            raise ConnectionError(f"Hyperliquid L1 no disponible en fetch_user_state: {err_msg}") from e

    async def fetch_extra_agents(self) -> list[dict[str, Any]]:
        """Consulta los extraAgents (API wallets) asociados a la wallet principal en Hyperliquid L1."""
        await self._throttle(domain="analytics")
        loop = asyncio.get_running_loop()
        try:
            res = await asyncio.wait_for(
                loop.run_in_executor(NETWORK_EXECUTOR, self.info.extra_agents, self.wallet),  # type: ignore
                timeout=10.0,
            )
            return res if isinstance(res, list) else []
        except Exception as e:
            err_msg = _sanitize_err_msg(e)
            logger.warning(f"⚠️ [GATEWAY SHIELD] Timeout/error en fetch_extra_agents: {err_msg}")
            raise ConnectionError(f"Hyperliquid L1 no disponible en fetch_extra_agents: {err_msg}") from e

    async def set_leverage(self, leverage: int, symbol: str):
        await self._throttle(domain="transactional")
        from sectors import clean_symbol
        coin = clean_symbol(symbol)
        max_lev = self.markets.get(coin, {}).get("maxLeverage")
        if max_lev is not None:
            leverage = min(leverage, int(max_lev))
            logger.info(f"Capping leverage for {coin} to {leverage} (max allowed: {max_lev})")
        loop = asyncio.get_running_loop()
        # En el SDK nativo, es update_leverage(leverage, name, is_cross)
        # Usamos is_cross=True por defecto ya que operamos con cross margin
        res = await loop.run_in_executor(NETWORK_EXECUTOR, self.exchange.update_leverage, leverage, coin, True)
        logger.info(f"Set leverage response: {res}")
        return res

    async def set_margin_mode(
        self, margin_mode: str, symbol: str, params: dict[str, Any] | None = None
    ) -> Any:
        params = dict(params) if isinstance(params, dict) else {}
        await self._throttle(domain="transactional")
        from sectors import clean_symbol
        coin = clean_symbol(symbol)
        is_cross = margin_mode.lower() == 'cross'
        # El SDK de Hyperliquid no tiene un endpoint separado para margin mode;
        # se establece enviando un update_leverage con el flag is_cross correspondiente.
        # Usamos leverage 10 como default si no se especifica.
        leverage = params.get("leverage", 10)
        max_lev = self.markets.get(coin, {}).get("maxLeverage")
        if max_lev is not None:
            leverage = min(int(leverage), int(max_lev))
            logger.info(f"Capping margin mode leverage for {coin} to {leverage} (max allowed: {max_lev})")
        loop = asyncio.get_running_loop()
        res = await loop.run_in_executor(NETWORK_EXECUTOR, self.exchange.update_leverage, int(leverage), coin, is_cross)
        logger.info(f"Set margin mode response: {res}")
        return res

    @staticmethod
    def _extract_fill_ts_ms(fill: dict[str, Any], since_ms: int | None = None) -> float | None:
        raw_ts = fill.get("time") if fill.get("time") is not None else fill.get("timestamp")
        if raw_ts is None or isinstance(raw_ts, bool):
            return None
        try:
            ts_val = float(raw_ts)
        except (TypeError, ValueError):
            return None
        if not math.isfinite(ts_val) or ts_val < 0.0:
            return None
        if since_ms is not None and since_ms >= 1e11 and ts_val < 1e11:
            return ts_val * 1000.0
        return ts_val

    @staticmethod
    def _normalize_fill_side(fill: dict[str, Any]) -> str:
        raw_side = str(fill.get("side", "")).strip().lower()
        if raw_side in ("b", "bid", "buy"):
            return "buy"
        if raw_side in ("a", "ask", "sell"):
            return "sell"
        dir_hint = str(fill.get("dir", "")).strip().lower()
        if "close long" in dir_hint or "open short" in dir_hint or "sell" in dir_hint or dir_hint == "short":
            return "sell"
        if "close short" in dir_hint or "open long" in dir_hint or "buy" in dir_hint or dir_hint == "long":
            return "buy"
        return ""

    @classmethod
    def _normalize_fill_trade(cls, fill: dict[str, Any], fallback_symbol: str | None) -> dict[str, Any]:
        raw_oid = fill.get("oid")
        return {
            'order': str(raw_oid) if raw_oid is not None else "",
            'symbol': fill.get("coin") or fallback_symbol,
            'side': cls._normalize_fill_side(fill),
            'amount': float(fill.get("sz", 0.0)),
            'price': float(fill.get("px", 0.0)),
            'realizedPnl': float(fill.get("closedPnl", 0.0)),
            'fee': {
                'cost': float(fill.get("fee", 0.0)),
                'currency': fill.get("feeToken", "USDC"),
            },
            'info': fill,
        }

    async def _fetch_raw_fills(self, since_ms: int | None) -> list[dict[str, Any]]:
        loop = asyncio.get_running_loop()
        if since_ms is not None:
            by_time_fn = getattr(self.info, "user_fills_by_time", None)
            if callable(by_time_fn):
                try:
                    raw_fills = await asyncio.wait_for(
                        loop.run_in_executor(NETWORK_EXECUTOR, by_time_fn, self.wallet, since_ms),  # type: ignore
                        timeout=10.0,
                    )
                    if isinstance(raw_fills, list):
                        return raw_fills
                except Exception as err:
                    logger.debug(f"⚠️ [FETCH FILLS] user_fills_by_time fallback a user_fills: {err}")
        fills = await asyncio.wait_for(
            loop.run_in_executor(NETWORK_EXECUTOR, self.info.user_fills, self.wallet),  # type: ignore
            timeout=10.0,
        )
        return fills if isinstance(fills, list) else []

    async def fetch_my_trades(
        self,
        symbol: str | None = None,
        since: int | None = None,
        limit: int | None = None,
        params: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        await self._throttle()
        from sectors import clean_symbol

        coin = clean_symbol(symbol) if symbol else None
        since_ms = since if since is not None and not isinstance(since, bool) else None
        fills = await self._fetch_raw_fills(since_ms)
        trades: list[dict[str, Any]] = []
        for fill in fills:
            if not isinstance(fill, dict) or (coin is not None and fill.get("coin") != coin):
                continue
            if since_ms is not None:
                ts_ms = self._extract_fill_ts_ms(fill, since_ms)
                if ts_ms is None or ts_ms < since_ms:
                    continue
            trades.append(self._normalize_fill_trade(fill, symbol))
        trades.sort(key=lambda x: self._extract_fill_ts_ms(x['info'] if isinstance(x.get('info'), dict) else {}) or 0.0)
        return trades[-limit:] if limit else trades

    async def cancel_order(self, id: str, symbol: str):
        await self._throttle(domain="transactional")
        from sectors import clean_symbol
        coin = clean_symbol(symbol)
        loop = asyncio.get_running_loop()
        try:
            res = await loop.run_in_executor(ORDER_EXECUTOR, self.exchange.cancel, coin, int(id))
            if res.get("status") == "ok":
                return {"id": id, "symbol": symbol, "status": "canceled", "info": res}
            
            err_msg = str(res.get("response", ""))
            if "already canceled" in err_msg.lower() or "already filled" in err_msg.lower():
                logger.info(f"ℹ️ Order {id} for {symbol} already canceled or filled: {err_msg}")
                return {"id": id, "symbol": symbol, "status": "canceled", "info": res}
                
            raise Exception(f"Cancel failed on Hyperliquid: {res}")
        except Exception as e:
            err_str = str(e).lower()
            if "already canceled" in err_str or "already filled" in err_str:
                logger.info(f"ℹ️ Order {id} for {symbol} already canceled or filled exception: {e}")
                return {"id": id, "symbol": symbol, "status": "canceled", "info": str(e)}
            raise

    async def batch_cancel(self, cancels: list) -> dict:
        """
        Cancela múltiples órdenes en una única llamada REST atómica.
        Utiliza el endpoint nativo bulk_cancel del SDK de Hyperliquid.

        Args:
            cancels: Lista de dicts con formato [{"coin": str, "oid": int}, ...]

        Returns:
            dict con el resultado de la operación de cancelación por lotes.
        """
        if not cancels:
            logger.warning("⚠️ [BATCH CANCEL] Se llamó batch_cancel con lista vacía. No-op.")
            return {"status": "ok", "info": "no_cancels"}

        await self._throttle(domain="transactional")
        loop = asyncio.get_running_loop()
        from sectors import clean_symbol
        normalized = [{"coin": clean_symbol(c["coin"]), "oid": int(c["oid"])} for c in cancels]

        logger.info(f"🗑️ [BATCH CANCEL] Despachando cancelación en bloque de {len(normalized)} órdenes al L1...")
        res = await loop.run_in_executor(ORDER_EXECUTOR, self.exchange.bulk_cancel, normalized)  # type: ignore

        if res.get("status") == "ok":
            logger.info(f"✅ [BATCH CANCEL] {len(normalized)} órdenes canceladas en una sola petición REST.")
            return {"status": "ok", "count": len(normalized), "info": res}

        logger.error(f"❌ [BATCH CANCEL] Fallo en cancelación por lotes: {res}")
        raise Exception(f"Batch cancel failed on Hyperliquid: {res}")


    async def cancel_all_orders(self, symbol: str | None = None) -> dict:
        """
        Cancela todas las órdenes activas, opcionalmente filtradas por símbolo.

        [F5.4] Doble verificación: lee RAM primero (si fresca) para evitar el REST
        `fetch_open_orders`; si la RAM no es confiable (stale/arranque), cae a REST.
        En ambos casos CONFIRMA la cancelación vía `batch_cancel` REST: nunca confía en
        una RAM potencialmente desactualizada para decidir "no hay nada que cancelar".
        """
        orders = None
        try:
            from state_manager import state_manager
            ram_orders = await state_manager.get_open_orders_from_ram(symbol)
            if ram_orders is not None:
                orders = ram_orders
        except Exception as e:
            logger.warning(f"⚠️ [CANCEL ALL] Fallo leyendo RAM para cancel_all_orders: {e}")

        if orders is None:
            # RAM no confiable (stale/arranque) → REST como safety-net de confirmación.
            orders = await self.fetch_open_orders(symbol, emergency_bypass=True)

        if not orders:
            return {"status": "ok", "info": "no_orders"}

        # [F1] Los dicts crudos de `open_orders` de Hyperliquid usan claves "coin"/"oid",
        # NO "symbol"/"id". El mapeo anterior lanzaba KeyError en la 1ª orden, convirtiendo
        # la cancelación de emergencia en un no-op silencioso (swallowed en main.py:861).
        # Con órdenes normalizadas (get_open_orders_from_ram) `coin`/`oid` ya son canónicos.
        cancels = []
        for o in orders:
            coin = o.get("coin") or o.get("symbol")
            oid = o.get("oid") or o.get("id")
            if coin and oid is not None:
                cancels.append({"coin": coin, "oid": int(oid)})

        result = await self.batch_cancel(cancels)

        # [F5.3] Invalidación optimista: eliminar de RAM los oid cancelados sin esperar push.
        if cancels:
            try:
                from state_manager import state_manager
                await state_manager.invalidate_orders_local([c["oid"] for c in cancels])
            except Exception as e:
                logger.warning(f"⚠️ [CANCEL ALL] Fallo invalidando RAM tras cancel: {e}")

        return result



    def _quantize_price(self, symbol: str, value: float, rounding: str) -> float | None:
        """Cuantiza precio pasando rounding solo si price_to_precision o su side_effect lo acepta."""
        side_effect = getattr(self.price_to_precision, "side_effect", None)
        inspect_target = side_effect if callable(side_effect) else self.price_to_precision
        try:
            sig_params = inspect.signature(inspect_target).parameters
            accepts_rounding = "rounding" in sig_params or any(
                p.kind == inspect.Parameter.VAR_KEYWORD for p in sig_params.values()
            )
        except (TypeError, ValueError):
            accepts_rounding = False
        if accepts_rounding:
            return self.price_to_precision(symbol, value, rounding=rounding)
        return self.price_to_precision(symbol, value)

    async def _execute_trigger_order(
        self, symbol: str, coin: str, is_buy: bool, amount: float,
        price: float | None, params: dict[str, Any], order_type_str: str, reduce_only: bool,
    ) -> dict[str, Any]:
        """Cuantiza trigger/limit SL-TP y aplica banda 1.05/0.95 solo si is_sl y is_market."""
        is_sl = order_type_str not in ("take_profit", "take-profit", "tp")
        is_market = bool(params.get("isMarket", is_sl))
        raw_trig = params.get("triggerPrice") if params.get("triggerPrice") is not None else params.get("stopPrice")
        trig_val = self._validate_positive_finite(price if raw_trig is None else raw_trig, symbol, "triggerPrice")
        trig_rounding = decimal.ROUND_UP if (is_sl and is_buy) else decimal.ROUND_DOWN
        trigger_px = self._validate_positive_finite(
            self._quantize_price(symbol, trig_val, trig_rounding), symbol, "triggerPx"
        )
        for key in ("triggerPrice", "stopPrice"):
            if key in params:
                params[key] = trigger_px
        px_to_send = self._resolve_trigger_limit_px(symbol, price, trigger_px, is_sl, is_market, is_buy)
        order_type = {"trigger": {"triggerPx": trigger_px, "isMarket": is_market, "tpsl": "sl" if is_sl else "tp"}}
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(  # type: ignore
            ORDER_EXECUTOR, self.exchange.order, coin, is_buy, amount, px_to_send, order_type, reduce_only
        )

    def _resolve_trigger_limit_px(
        self, symbol: str, price: float | None, trigger_px: float, is_sl: bool, is_market: bool, is_buy: bool
    ) -> float:
        """Calcula px_to_send finito > 0.0 con banda direccional 1.05/0.95 para stop market."""
        if is_sl and is_market:
            raw_px = trigger_px * (1.05 if is_buy else 0.95)
            rounding = decimal.ROUND_UP if is_buy else decimal.ROUND_DOWN
            q_px = self._quantize_price(symbol, raw_px, rounding)
            return self._validate_positive_finite(q_px, symbol, "slMarketPx")
        candidate = price if price is not None else trigger_px
        return self._validate_positive_finite(candidate, symbol, "triggerLimitPx")

    async def create_order(
        self,
        symbol: str,
        type: str,
        side: str,
        amount: float,
        price: float | None = None,
        params: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        await self._throttle(domain="transactional")
        params = dict(params) if isinstance(params, dict) else {}
        from sectors import clean_symbol
        coin = clean_symbol(symbol)
        is_buy = side.lower() == 'buy'
        reduce_only = params.get('reduceOnly', False) or params.get('reduce_only', False)
        order_type_str = type.lower()
        
        loop = asyncio.get_running_loop()
        
        # 🛡️ Guard Clause contra "Fuego Amigo" (Stop Loss inyectado como Market)
        if order_type_str == 'market' and ('stopPrice' in params or 'triggerPrice' in params):
            logger.warning("🚨 [GUARD CLAUSE] Orden type='market' interceptada con stopPrice/triggerPrice. Forzando a type='stop'.")
            order_type_str = 'stop'
        
        # Formatear la cantidad a la precisión del activo
        amount_precision = self.amount_to_precision(symbol, amount)
        if amount_precision is not None:
            amount = amount_precision
        if isinstance(amount, (int, float, decimal.Decimal)) and not isinstance(amount, bool) and float(amount) <= 0.0:
            raise ValueError(f"Invalid order amount <= 0.0 after precision for {symbol}: {amount}")
        
        # Formatear el precio a la precisión del activo
        if price is not None:
            price = self.price_to_precision(symbol, price)
        
        if order_type_str == 'market':
            if reduce_only:
                res = await loop.run_in_executor(ORDER_EXECUTOR, self.exchange.market_close, coin, amount, price)  # type: ignore
            else:
                res = await loop.run_in_executor(NETWORK_EXECUTOR, self.exchange.market_open, coin, is_buy, amount, price)  # type: ignore
        elif order_type_str == 'limit':
            tif = 'Gtc'
            if params.get('postOnly', False) or params.get('post_only', False):
                tif = 'Alo'
            elif params.get('ioc', False):
                tif = 'Ioc'
                
            order_type: dict[str, Any] = {"limit": {"tif": tif}}
            res = await loop.run_in_executor(  # type: ignore
                ORDER_EXECUTOR,
                self.exchange.order,
                coin,
                is_buy,
                amount,
                price,
                order_type,
                reduce_only
            )
        elif order_type_str in ('stop', 'stop-loss', 'stop_loss', 'stop loss', 'take_profit', 'take-profit', 'tp'):
            res = await self._execute_trigger_order(
                symbol, coin, is_buy, amount, price, params, order_type_str, reduce_only
            )
        else:
            raise ValueError(f"Unsupported order type: {type}")

        if not isinstance(res, dict):
            raise RuntimeError(f"Hyperliquid retornó respuesta inválida en create_order({symbol}): {res!r}")

        if res.get("status") == "ok":
            statuses = res.get("response", {}).get("data", {}).get("statuses", [])
            if statuses:
                status_obj = statuses[0]
                if "error" in status_obj:
                    if "Reduce only order would increase position" in status_obj['error']:
                        logger.warning(f"⚠️ [FAIL-FAST] L1 rechazó orden reduce-only (posición inexistente o mismatch). Symbol: {symbol}")
                        raise ReduceOnlyPositionMismatchError(status_obj["error"])
                    raise Exception(f"Order failed on Hyperliquid (Engine Error): {status_obj['error']}")
                
                order_id = None
                real_price = price
                filled_qty: float | None = None
                if "resting" in status_obj:
                    order_id = status_obj["resting"]["oid"]
                elif "filled" in status_obj:
                    filled_obj = status_obj["filled"]
                    order_id = filled_obj["oid"]
                    if "avgPx" in filled_obj:
                        real_price = float(filled_obj["avgPx"])
                    raw_total_sz = filled_obj.get("totalSz") if isinstance(filled_obj, dict) else None
                    if raw_total_sz is not None:
                        try:
                            parsed_sz = float(raw_total_sz)
                            if math.isfinite(parsed_sz) and parsed_sz > 0.0:
                                filled_qty = parsed_sz
                        except (TypeError, ValueError):
                            pass

                order_ret: dict[str, Any] = {
                    "id": str(order_id) if order_id else None,
                    "symbol": symbol,
                    "type": type,
                    "side": side,
                    "amount": amount,
                    "price": real_price,
                    "status": "open" if "resting" in status_obj else "closed",
                    "info": res,
                }
                if filled_qty is not None:
                    order_ret["filled"] = filled_qty
                return order_ret
                
        raise Exception(f"Order failed on Hyperliquid: {res}")

    async def close(self):
        """Cierra o libera recursos del cliente asíncrono."""
        pass


F = TypeVar('F', bound=Callable[..., Coroutine[Any, Any, Any]])

# ─── BACKOFF EXPONENCIAL CON JITTER (Anti Thundering-Herd) ──────────────────
_BACKOFF_BASE = 1.0
_BACKOFF_MULTIPLIER = 2.0
_BACKOFF_MAX = 30.0
_BACKOFF_MODE = "full"  # "full" | "equal" | "decorrelated"
_BACKOFF_FLOOR = 0.5  # 🛡️ FIX B2: nunca dormir <0.5s — el jitter sin piso (0.02s) re-martillea el WAF
_DEFAULT_429_COOLDOWN = 10.0


def _extract_retry_after(e: Exception) -> float | None:
    """Extrae Retry-After (segundos) de la respuesta 429, si está presente."""
    try:
        resp = getattr(e, 'response', None)
        headers = getattr(resp, 'headers', None)
        if headers is None:
            return None
        raw = headers.get("Retry-After") or headers.get("retry-after")
        return float(raw) if raw is not None else None
    except Exception:
        return None


def _compute_backoff(attempt: int, retry_after: float | None = None) -> float:
    """True Exponential Backoff con Full Jitter y piso mínimo.

    - Prioriza Retry-After del servidor cuando está disponible.
    - Full Jitter con piso BACKOFF_FLOOR: elimina los sleeps de 0.02s que alimentan el 429.
    """
    if retry_after and retry_after > 0:
        return min(_BACKOFF_MAX, max(_BACKOFF_FLOOR, retry_after + random.uniform(0.0, 0.5)))
    base = min(_BACKOFF_MAX, _BACKOFF_BASE * (_BACKOFF_MULTIPLIER ** (attempt - 1)))
    return random.uniform(_BACKOFF_FLOOR, max(_BACKOFF_FLOOR, base))


def _extract_call_params(func: Any, args: tuple[Any, ...], kwargs: dict[str, Any]) -> dict[str, Any]:
    """Extrae el dict params recibido por keyword o por índice posicional."""
    kw_params = kwargs.get("params")
    if isinstance(kw_params, dict):
        return kw_params
    try:
        sig = inspect.signature(func)
        bound = sig.bind_partial(*args, **kwargs)
        val = bound.arguments.get("params")
        if isinstance(val, dict):
            return val
        names = list(sig.parameters.keys())
        if "params" in names:
            idx = names.index("params")
            if idx < len(args) and isinstance(args[idx], dict):
                return args[idx]
    except (ValueError, TypeError):
        pass
    return {}


def _resolve_backoff_circuit(
    actual_domain: str,
    func: Any,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    emergency_bypass: bool,
) -> tuple[bool, str, Any]:
    """Determina is_risk_reduction, target_domain y GatewayCircuit efectivo."""
    func_name = getattr(func, "__name__", "API")
    params = _extract_call_params(func, args, kwargs)
    is_reduce_only = bool(params.get("reduceOnly") or params.get("reduce_only"))
    is_risk_reduction = (
        func_name in ("cancel_order", "batch_cancel", "cancel_all", "cancel_all_orders", "close_position")
        or is_reduce_only
        or emergency_bypass
    )
    target_domain = actual_domain
    if actual_domain in ("transactional", "transactional_entry", "transactional_exit"):
        target_domain = "transactional_exit" if is_risk_reduction else "transactional_entry"
    circuit = _circuits.get(target_domain, _circuits.get(actual_domain, gateway_circuit))
    return is_risk_reduction, target_domain, circuit


_GATEWAY_CAUGHT_ERRORS = (
    ClientError, ServerError, RequestException, ConnectionError, TimeoutError, RateLimitTimeoutError,
)
_GATEWAY_TOKENS = (
    "429", "502", "503", "504", "520", "timeout",
    "connection reset", "econnreset", "remote disconnected", "network", "offline",
)


def _is_cloudfront_waf_ban(resp: Any, retry_after: float | None) -> bool:
    """Detecta bloqueo CloudFront WAF sin Retry-After y registra PoP afectado."""
    if resp is None or not isinstance(headers := getattr(resp, "headers", {}), dict):
        return False
    x_cache = headers.get("X-Cache", headers.get("x-cache", ""))
    if "error from cloudfront" in str(x_cache).lower() and retry_after is None:
        pop = headers.get("X-Amz-Cf-Pop", headers.get("x-amz-cf-pop", ""))
        logger.warning(f"🛡️ [WAF BAN] Bloqueo detectado desde PoP: {pop}")
        return True
    return False


def _classify_gateway_error(exc: Exception) -> tuple[bool, bool, Any, float | None]:
    """Clasifica error de L1: (is_gateway, is_waf_ban, status_code, retry_after)."""
    cause = getattr(exc, "__cause__", None)
    cause_exc = cause if isinstance(cause, Exception) else None
    status_code = getattr(exc, "status_code", None)
    if status_code is None and cause_exc is not None:
        status_code = getattr(cause_exc, "status_code", None)
    resp = getattr(exc, "response", None)
    if resp is None and cause_exc is not None:
        resp = getattr(cause_exc, "response", None)
    if resp is not None and status_code is None:
        status_code = getattr(resp, "status_code", None)
    err_str = f"{exc} {cause}" if cause is not None else str(exc)
    is_gw = not isinstance(exc, RateLimitTimeoutError) and (
        status_code in (429, 502, 503, 504, 520)
        or any(s in err_str.lower() for s in _GATEWAY_TOKENS)
        or isinstance(exc, (ConnectionError, asyncio.TimeoutError, TimeoutError, OSError))
        or (cause_exc is not None and isinstance(cause_exc, (ConnectionError, asyncio.TimeoutError, TimeoutError, OSError)))
    )
    retry_after = _extract_retry_after(exc)
    if retry_after is None and cause_exc is not None:
        retry_after = _extract_retry_after(cause_exc)
    return is_gw, _is_cloudfront_waf_ban(resp, retry_after), status_code, retry_after


def _acquire_backoff_attempt_probe(
    circuit: Any,
    is_risk_reduction: bool,
    target_domain: str,
    func_name: str,
) -> tuple[int | None, bool]:
    """Evalúa compuerta de circuito por intento; retorna (probe_epoch, bypassed_open)."""
    allowed, probe_epoch = _acquire_circuit_probe(circuit)
    if allowed:
        return probe_epoch, False
    if is_risk_reduction:
        logger.warning(
            f"🛡️ [EMERGENCY BYPASS] Forzando ejecución de des-riesgo en {func_name} "
            f"pese a circuito {target_domain} abierto para salvaguardar capital."
        )
        return None, True
    logger.warning(
        f"🛡️ [GATEWAY CIRCUIT OPEN] {func_name} abortado: circuito L1 {target_domain} abierto (cooldown "
        f"{circuit.cooldown}s). No se reintenta contra el WAF."
    )
    raise CircuitOpenError(f"Hyperliquid L1 circuit open en {func_name}")


async def _wait_backoff_retry(
    attempt: int, retries: int, actual_domain: str, func_name: str, status_code: Any, retry_after: float | None, exc: Exception
) -> None:
    """Registra error transitorio y duerme con backoff exponencial con jitter."""
    if attempt == retries:
        logger.error(
            f"❌ [GATEWAY SHIELD FINAL] {func_name} falló tras {retries} reintentos "
            f"de Gateway (último código: {status_code})."
        )
        raise exc
    if retry_after is None and (status_code == 429 or "429" in str(exc).lower()):
        retry_after = _DEFAULT_429_COOLDOWN
    delay = _compute_backoff(attempt, retry_after)
    warn_throttled(
        _gateway_shield_throttle,
        f"gwshield:{actual_domain}:{func_name}",
        f"🛑 [GATEWAY SHIELD] {func_name} recibió Rate Limit / 5xx "
        f"(intento {attempt}/{retries}, código {status_code}). Backoff con jitter {delay:.2f}s.",
        ttl=_GATEWAY_SHIELD_WARN_THROTTLE_SECONDS,
        log=logger,
    )
    await asyncio.sleep(delay)


async def _record_probe_outcome(circuit: Any, actual_domain: str, func_name: str, result: Any) -> None:
    """Asienta éxito o resultado vacío tras una llamada de gateway."""
    if func_name in ("fetch_tickers", "fetch_user_state", "fetch_ticker") and not result:
        circuit.record_failure()
        return
    circuit.record_success()
    limiter = analytics_rate_limiter if actual_domain == "analytics" else transactional_rate_limiter
    await limiter.report_success()


async def _handle_gateway_exception(
    exc: Exception, state: dict[str, Any], attempt: int, settled_ref: list[bool]
) -> None:
    """Clasifica error transitorio, actualiza circuito/rate-limiter y aplica backoff."""
    is_gw, is_waf, status_code, retry_after = _classify_gateway_error(exc)
    if not is_gw:
        logger.error(f"❌ [FAST-FAIL] {state['func_name']} falló por error determinista de aplicación: {str(exc)[:200]}.")
        raise exc
    if status_code == 429 or "429" in str(exc).lower():
        limiter = analytics_rate_limiter if state["actual_domain"] == "analytics" else transactional_rate_limiter
        await limiter.report_429()
    opened = state["circuit"].record_failure(is_waf_ban=is_waf)
    settled_ref[0] = True
    if opened:
        logger.error(f"❌ [GATEWAY SHIELD] Circuito L1 {state['target_domain']} ABIERTO por ráfaga o ban WAF.")
        if not state["is_risk_reduction"]:
            raise CircuitOpenError(f"Hyperliquid L1 circuit open en {state['func_name']}") from exc
    await _wait_backoff_retry(
        attempt, state["retries"], state["actual_domain"], state["func_name"], status_code, retry_after, exc
    )


async def _run_backoff_attempt(
    func: Callable[..., Coroutine[Any, Any, Any]],
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    state: dict[str, Any],
    attempt: int,
) -> tuple[bool, Any]:
    """Ejecuta un intento bajo GatewayCircuit liberando sondas huérfanas en finally."""
    circuit = state["circuit"]
    probe_epoch, bypassed_open = _acquire_backoff_attempt_probe(
        circuit, state["is_risk_reduction"], state["target_domain"], state["func_name"]
    )
    settled_ref = [False]
    try:
        result = await func(*args, **kwargs)
        await _record_probe_outcome(circuit, state["actual_domain"], state["func_name"], result)
        settled_ref[0] = True
        return True, result
    except _GATEWAY_CAUGHT_ERRORS as exc:
        await _handle_gateway_exception(exc, state, attempt, settled_ref)
        return False, None
    finally:
        if not settled_ref[0] and not bypassed_open:
            _release_circuit_probe(circuit, probe_epoch)


async def _run_backoff_retries(
    func: Callable[..., Coroutine[Any, Any, Any]],
    actual_domain: str,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
) -> Any:
    """Orquesta el loop de reintentos con circuit breaker y emergencia anti-lockout."""
    retries = 3 if actual_domain == "analytics" else 5
    func_name = getattr(func, "__name__", "API")
    emergency_bypass = bool(kwargs.pop("emergency_bypass", False))
    is_risk_reduction, target_domain, circuit = _resolve_backoff_circuit(
        actual_domain, func, args, kwargs, emergency_bypass
    )
    state: dict[str, Any] = {
        "retries": retries,
        "actual_domain": actual_domain,
        "func_name": func_name,
        "is_risk_reduction": is_risk_reduction,
        "target_domain": target_domain,
        "circuit": circuit,
    }
    for attempt in range(1, retries + 1):
        done, result = await _run_backoff_attempt(func, args, kwargs, state, attempt)
        if done:
            return result
    return None


def with_exponential_backoff(
    domain_or_func: str | Callable[..., Coroutine[Any, Any, Any]] | None = None,
    *,
    domain: str = "analytics",
) -> Any:
    """Decorador asíncrono de reintentos y circuit breaker para llamadas al SDK de Hyperliquid."""
    actual_domain = domain_or_func if isinstance(domain_or_func, str) else domain
    target_func = domain_or_func if callable(domain_or_func) else None

    def decorator(func: F) -> F:
        @functools.wraps(func)
        async def wrapper(*args: Any, **kwargs: Any) -> Any:
            return await _run_backoff_retries(func, actual_domain, args, kwargs)

        return cast(F, wrapper)

    return decorator(target_func) if target_func is not None else decorator


async def get_exchange() -> HyperliquidExchangeClientWrapper:
    """
    Retorna la instancia global del wrapper del cliente nativo de Hyperliquid.
    Convierte la función en async para:
      1. Usar asyncio.Lock (seguro en event loop) en lugar de threading.Lock
      2. Poder hacer await asyncio.sleep() en el retry exponencial por 429
         que ocurre durante la instanciación del SDK (Info.spot_meta)
    """
    global _exchange_instance, _exchange_lock

    # Inicialización perezosa del lock (garantizado dentro del event loop)
    if _exchange_lock is None:
        _exchange_lock = asyncio.Lock()

    if _exchange_instance is not None:
        return _exchange_instance

    async with _exchange_lock:
        # Double-checked locking: otro coroutine pudo haber inicializado ya
        if _exchange_instance is not None:
            return _exchange_instance

        wallet = os.getenv('HYPERLIQUID_WALLET_ADDRESS') or os.getenv('HL_WALLET_ADDRESS') or HYPERLIQUID_WALLET_ADDRESS
        raw_pkey = os.getenv('HYPERLIQUID_PRIVATE_KEY') or os.getenv('HL_PRIVATE_KEY') or HYPERLIQUID_PRIVATE_KEY

        max_retries = 8
        base_delay = 5.0

        for attempt in range(1, max_retries + 1):
            try:
                logger.info(f"🔌 [SDK INIT] Intento {attempt}/{max_retries} de inicializar HyperliquidExchangeClientWrapper...")
                # Esta línea llama Info.spot_meta() de forma síncrona —
                # la movemos a un executor para no bloquear el event loop
                loop = asyncio.get_running_loop()
                wrapper = await loop.run_in_executor(
                    NETWORK_EXECUTOR,
                    lambda: HyperliquidExchangeClientWrapper(wallet, raw_pkey, PAPER_TRADE)
                )

                # Inyección del Escudo Anti-429 sobre métodos de red
                wrapper.create_order = with_exponential_backoff(domain="transactional")(wrapper.create_order)  # type: ignore
                wrapper.cancel_order = with_exponential_backoff(domain="transactional")(wrapper.cancel_order)  # type: ignore
                wrapper.fetch_tickers = with_exponential_backoff(domain="analytics")(wrapper.fetch_tickers)  # type: ignore
                wrapper.fetch_ticker = with_exponential_backoff(domain="analytics")(wrapper.fetch_ticker)  # type: ignore
                wrapper.fetch_l2_snapshot = with_exponential_backoff(domain="analytics")(wrapper.fetch_l2_snapshot)  # type: ignore
                wrapper.fetch_my_trades = with_exponential_backoff(domain="analytics")(wrapper.fetch_my_trades)  # type: ignore
                wrapper.fetch_positions = with_exponential_backoff(domain="transactional")(wrapper.fetch_positions)  # type: ignore
                wrapper.fetch_open_orders = with_exponential_backoff(domain="transactional")(wrapper.fetch_open_orders)  # type: ignore
                wrapper.fetch_user_state = with_exponential_backoff(domain="transactional")(wrapper.fetch_user_state)  # type: ignore
                wrapper.fetch_extra_agents = with_exponential_backoff(domain="analytics")(wrapper.fetch_extra_agents)  # type: ignore
                wrapper.load_markets = with_exponential_backoff(domain="analytics")(wrapper.load_markets)  # type: ignore
                wrapper.batch_cancel = with_exponential_backoff(domain="transactional")(wrapper.batch_cancel)  # type: ignore
                wrapper.set_leverage = with_exponential_backoff(domain="transactional")(wrapper.set_leverage)  # type: ignore
                wrapper.set_margin_mode = with_exponential_backoff(domain="transactional")(wrapper.set_margin_mode)  # type: ignore

                _exchange_instance = wrapper
                logger.info("✅ [SDK INIT] HyperliquidExchangeClientWrapper inicializado correctamente.")
                return _exchange_instance

            except Exception as e:
                is_rate_limit = "429" in str(e) or "ClientError" in type(e).__name__
                if attempt == max_retries:
                    logger.error(f"❌ [SDK INIT] Fallaron todos los {max_retries} intentos de inicializar el SDK: {e}", exc_info=True)
                    raise
                delay = base_delay * attempt if is_rate_limit else 2.0
                logger.warning(
                    f"🛑 [SDK INIT] Error en intento {attempt}/{max_retries} "
                    f"({'429 Rate Limit' if is_rate_limit else 'Error genérico'}). "
                    f"Enfriando por {delay:.1f}s... Error: {e}"
                )
                await asyncio.sleep(delay)
        
        raise RuntimeError("No se pudo instanciar HyperliquidExchangeClientWrapper")


async def close_exchange():
    """
    Libera la instancia global del wrapper.
    """
    global _exchange_instance
    if _exchange_instance is not None:
        _exchange_instance = None
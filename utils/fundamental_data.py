import asyncio
import logging
import re
import time
import xml.etree.ElementTree as ET
from typing import Any

import httpx

logger = logging.getLogger(__name__)

# ─── [VEC 6] CLIENTE HTTP SINGLETON PERSISTENTE ────────────────────────────────
# Evita recrear conexiones TLS/DNS en cada tick del Sentinel 2.0.
_HTTP_CLIENT: httpx.AsyncClient | None = None

# ─── [VEC 3] CACHÉ RSS EN MEMORIA CON TTL DE 15 MINUTOS ───────────────────────
# Elimina peticiones innecesarias si Sentinel 2.0 se reinicia o hay concurrencia.
_RSS_CACHE: dict = {"data": "", "timestamp": 0.0}
_RSS_CACHE_TTL = 900  # 15 minutos en segundos
_RSS_URL_COOLDOWN_UNTIL: dict[str, float] = {}
_RSS_URL_FAIL_STREAK: dict[str, int] = {}
_RSS_URL_BASE_BACKOFF_SEC: float = 1800.0   # 30m -> 1h -> 2h -> 4h -> 24h
_RSS_URL_MAX_BACKOFF_SEC: float = 86400.0   # 24h techo ante ban persistente (HTTP 429/403)
_RSS_MAX_XML_BYTES: int = 2_000_000

_RSS_HEADERS = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
    'Accept': 'application/rss+xml, application/xml;q=0.9, text/xml;q=0.8, */*;q=0.7',
    'Accept-Language': 'en-US,en;q=0.9',
}

# ─── [FASE 2] CACHÉ CONTEXTO L1 (funding/OI + prevDayPx compartido) — TTL 60s / 1h ──
_HL_CONTEXT_CACHE: dict = {"data": {}, "timestamp": 0.0}
_HL_CONTEXT_TTL = 60.0  # segundos
_SHARED_PREV_DAY_CACHE: dict[str, Any] = {"data": {}, "timestamp": 0.0}
_SHARED_PREV_DAY_TTL = 3600.0


def get_shared_prev_day_px(coin: str, max_age: float = _SHARED_PREV_DAY_TTL) -> float | None:
    """Retorna prevDayPx cacheado desde metaAndAssetCtxs compartido si sigue vigente."""
    ts = float(_SHARED_PREV_DAY_CACHE.get("timestamp", 0.0) or 0.0)
    if ts <= 0.0 or (time.time() - ts) >= max_age:
        return None
    val = (_SHARED_PREV_DAY_CACHE.get("data") or {}).get(coin)
    return float(val) if val is not None and float(val) > 0.0 else None


def update_shared_hl_caches_from_tickers(tickers: dict[str, Any], now_ts: float | None = None) -> None:
    """Hidrata la caché compartida de funding/OI desde fetch_tickers() (metaAndAssetCtxs)."""
    from sectors import ACTIVE_UNIVERSE, clean_symbol
    from strategy_params import MACRO_ANCHORS

    now = time.time() if now_ts is None else now_ts
    allowed = ACTIVE_UNIVERSE | MACRO_ANCHORS
    ctx_map: dict[str, dict[str, float]] = {}
    for sym, tdata in tickers.items():
        canon = clean_symbol(sym)
        if canon not in allowed or not isinstance(tdata, dict):
            continue
        info = tdata.get("info")
        if not isinstance(info, dict):
            continue
        if canon in MACRO_ANCHORS and ("funding" in info or "openInterest" in info):
            fr = float(info.get("funding", 0.0) or 0.0)
            oi = float(info.get("openInterest", 0.0) or 0.0)
            mp = float(info.get("markPx", 0.0) or 0.0)
            ctx_map[canon] = {"funding_rate": fr, "open_interest_notional": oi * mp}
    if ctx_map:
        _HL_CONTEXT_CACHE["data"] = ctx_map
        _HL_CONTEXT_CACHE["timestamp"] = now

# ─── CACHÉ FEAR & GREED INDEX — TTL 15 MINUTOS ────────────────────────────────
_FG_CACHE: dict[str, Any] = {"value": 50, "ts": 0.0}
_FG_CACHE_TTL = 900.0  # segundos

async def _get_http_client() -> httpx.AsyncClient:
    """Retorna el cliente HTTP singleton, reinitiando si fue cerrado."""
    global _HTTP_CLIENT
    if _HTTP_CLIENT is None or _HTTP_CLIENT.is_closed:
        _HTTP_CLIENT = httpx.AsyncClient(timeout=10.0, follow_redirects=True)
    return _HTTP_CLIENT


async def fetch_fear_and_greed() -> int:
    """Extrae el Fear & Greed Index usando alternative.me API con caché TTL 15m."""
    now = time.monotonic()
    if _FG_CACHE["ts"] > 0.0 and (now - _FG_CACHE["ts"]) < _FG_CACHE_TTL:
        return int(_FG_CACHE["value"])
    try:
        client = await _get_http_client()
        resp = await client.get('https://api.alternative.me/fng/?limit=1')
        resp.raise_for_status()
        data = resp.json()
        val = int(data['data'][0]['value'])
        _FG_CACHE["value"] = val
        _FG_CACHE["ts"] = time.monotonic()
        return val
    except Exception as e:
        logger.warning(f"Error extrayendo Fear & Greed: {e}")
        return int(_FG_CACHE["value"])

async def fetch_hl_context() -> dict:
    """Extrae el Open Interest y Funding Rate de BTC y ETH de Hyperliquid (L1 Info API).

    [FASE 2] Caché TTL 60s + paso por el Rate Limiter global (SSOT) para no martillar REST.
    """
    now = time.time()
    if _HL_CONTEXT_CACHE["data"] and (now - _HL_CONTEXT_CACHE["timestamp"]) < _HL_CONTEXT_TTL:
        return _HL_CONTEXT_CACHE["data"]
    try:
        from exchange_client import analytics_circuit, analytics_rate_limiter, get_exchange
        if analytics_circuit.is_open:
            logger.warning("🛡️ [HL CONTEXT] Circuito analytics L1 abierto. Retornando caché sin golpear la red.")
            return _HL_CONTEXT_CACHE["data"] or {}

        from config import PAPER_TRADE
        exchange = await get_exchange()
        await exchange._throttle()

        url = "https://api.hyperliquid-testnet.xyz/info" if PAPER_TRADE else "https://api.hyperliquid.xyz/info"
        headers = {"Content-Type": "application/json"}
        payload = {"type": "metaAndAssetCtxs"}

        client = await _get_http_client()
        resp = await client.post(url, headers=headers, json=payload)
        resp.raise_for_status()
        data = resp.json()
        analytics_circuit.record_success()

        if not isinstance(data, list) or len(data) < 2:
            raise ValueError("Respuesta inválida de Hyperliquid L1")

        universe = data[0].get("universe", [])
        asset_ctxs = data[1]

        from sectors import ACTIVE_UNIVERSE
        from strategy_params import MACRO_ANCHORS

        allowed_prev = ACTIVE_UNIVERSE | MACRO_ANCHORS
        result = {}
        shared_prev: dict[str, float] = {}
        for i, asset_meta in enumerate(universe):
            coin = asset_meta.get("name")
            if i >= len(asset_ctxs) or not coin:
                continue
            ctx = asset_ctxs[i]
            if coin in allowed_prev:
                raw_pd = float(ctx.get("prevDayPx", 0.0) or 0.0)
                if raw_pd > 0.0:
                    shared_prev[coin] = raw_pd
            if coin in ["BTC", "ETH"]:
                funding_rate = float(ctx.get("funding", 0.0))
                open_interest = float(ctx.get("openInterest", 0.0))
                mark_price = float(ctx.get("markPx", 0.0))

                result[coin] = {
                    "funding_rate": funding_rate,
                    "open_interest_notional": open_interest * mark_price
                }
        now_ctx = time.time()
        _HL_CONTEXT_CACHE["data"] = result
        _HL_CONTEXT_CACHE["timestamp"] = now_ctx
        if shared_prev:
            _SHARED_PREV_DAY_CACHE["data"] = shared_prev
            _SHARED_PREV_DAY_CACHE["timestamp"] = now_ctx
        return result
    except httpx.HTTPStatusError as e:
        try:
            from exchange_client import analytics_circuit, analytics_rate_limiter
            analytics_circuit.record_failure()
            if e.response is not None and e.response.status_code == 429:
                await analytics_rate_limiter.report_429()
        except Exception as cb_err:
            logger.debug(f"⚠️ [HL CONTEXT] Error notificando rate_limiter/circuit: {cb_err}", exc_info=True)
        logger.warning(f"Error HTTP extrayendo datos L1 Hyperliquid: {e}", exc_info=True)
        return {}
    except Exception as e:
        try:
            from exchange_client import analytics_circuit
            analytics_circuit.record_failure()
        except Exception as cb_err:
            logger.debug(f"⚠️ [HL CONTEXT] Error registrando fallo en circuit: {cb_err}", exc_info=True)
        logger.warning(f"Error extrayendo datos L1 Hyperliquid: {e}", exc_info=True)
        return {}

def _record_rss_url_backoff(url: str, retry_after: str | None = None) -> tuple[float, int]:
    """Registra fallo HTTP/WAF para una URL RSS y devuelve (backoff_s, streak)."""
    streak = _RSS_URL_FAIL_STREAK.get(url, 0) + 1
    _RSS_URL_FAIL_STREAK[url] = streak
    backoff_s = min(_RSS_URL_MAX_BACKOFF_SEC, _RSS_URL_BASE_BACKOFF_SEC * (2 ** (streak - 1)))
    if retry_after:
        try:
            ra_val = float(retry_after.strip())
            if ra_val > 0.0:
                backoff_s = min(_RSS_URL_MAX_BACKOFF_SEC, max(backoff_s, ra_val))
        except ValueError:
            pass
    _RSS_URL_COOLDOWN_UNTIL[url] = time.monotonic() + backoff_s
    return backoff_s, streak


async def _fetch_rss_url(client: httpx.AsyncClient, url: str) -> list:
    """
    [VEC 1 + VEC 2 + VEC 5] Extrae y sanitiza titulares de una URL RSS.
    - Aplica cooldown exponencial por URL ante HTTP 429/403/5xx o WAF HTML.
    - Detecta respuestas WAF/Cloudflare (HTML disfrazado de 200 OK).
    - Sanitiza entidades HTML, CDATA y limita longitud de titulos.
    - Aisla la excepcion para no contaminar la ingesta de otras fuentes.
    """
    now_mono = time.monotonic()
    cooldown_until = _RSS_URL_COOLDOWN_UNTIL.get(url, 0.0)
    if cooldown_until > now_mono:
        logger.debug(f"[RSS COOLDOWN] Omitiendo {url} ({cooldown_until - now_mono:.0f}s restantes).")
        return []
    try:
        resp = await client.get(url, headers=_RSS_HEADERS)
        resp.raise_for_status()

        # [VEC 5] Proteccion contra Cloudflare CAPTCHAs / WAF / XXE / Billion Laughs
        # Un feed RSS valido jamas comienza con "<html" ni declara <!DOCTYPE / <!ENTITY
        raw_text = resp.text or ""
        if len(raw_text.encode("utf-8", errors="ignore")) > _RSS_MAX_XML_BYTES:
            logger.warning(f"[RSS SIZE] Payload excede {_RSS_MAX_XML_BYTES} bytes en {url}. Descartado.")
            return []
        content_start = raw_text.lstrip()[:60].lower()
        if "<html" in content_start:
            backoff_s, streak = _record_rss_url_backoff(url)
            logger.warning(
                f"[RSS WAF] Respuesta HTML detectada (Posible CAPTCHA/Cloudflare) de {url}. "
                f"Feed en cooldown {backoff_s:.0f}s (racha={streak})."
            )
            return []
        head_lower = raw_text[:4096].lower()
        if "<!doctype" in head_lower or "<!entity" in head_lower:
            logger.warning(f"[RSS SECURITY] Declaración DOCTYPE/ENTITY rechazada en {url}.")
            return []

        root = ET.fromstring(raw_text)

        headlines = []
        for item in root.findall('.//item/title')[:5]:
            if item is None or not item.text:
                continue
            # [VEC 2] Sanitizacion: Eliminar tags HTML/CDATA residuales, normalizar espacios, limitar a 150 chars
            clean = re.sub(r'<[^>]+>', '', item.text)
            clean = re.sub(r'\s+', ' ', clean).strip()[:150]
            if clean:
                headlines.append(clean)

        _RSS_URL_FAIL_STREAK.pop(url, None)
        _RSS_URL_COOLDOWN_UNTIL.pop(url, None)
        return headlines

    except httpx.HTTPStatusError as e:
        status = e.response.status_code
        if status in (403, 429) or status >= 500:
            backoff_s, streak = _record_rss_url_backoff(url, e.response.headers.get("Retry-After"))
            logger.warning(f"[RSS HTTP] Error {status} obteniendo {url}. Cooldown {backoff_s:.0f}s (racha={streak}).")
        else:
            logger.warning(f"[RSS HTTP] Error {status} obteniendo {url}")
    except httpx.RequestError as e:
        logger.warning(f"[RSS NET] Error de red/conexion con {url}: {e}")
    except ET.ParseError as e:
        logger.warning(f"[RSS XML] Fallo parseando XML de {url}: {e}")
    except Exception as e:
        logger.warning(f"[RSS ERR] Error inesperado en {url}: {e}")

    return []


async def fetch_macro_headlines() -> str:
    """
    Extrae titulares recientes de Yahoo Finance y CoinDesk RSS feeds.

    Mejoras aplicadas (Auditoria Forense 2026-08-18):
    - [VEC 1] Concurrencia paralela con asyncio.gather (antes secuencial).
    - [VEC 2] Sanitizacion de CDATA/HTML y limite de longitud (150 chars).
    - [VEC 3] Cache en memoria con TTL de 15 min para evitar ban por IP.
    - [VEC 5] Deteccion de respuestas WAF/Cloudflare disfrazadas como 200 OK.
    - [VEC 6] Reutilizacion de cliente HTTP singleton (sin overhead TLS).
    """
    global _RSS_CACHE

    # [VEC 3] Servir desde cache si el TTL no ha expirado
    if time.monotonic() - _RSS_CACHE["timestamp"] < _RSS_CACHE_TTL and _RSS_CACHE["data"]:
        logger.debug("[RSS CACHE] Sirviendo titulares macro desde cache local (TTL activo).")
        return _RSS_CACHE["data"]

    urls = [
        "https://www.coindesk.com/arc/outboundfeeds/rss/?outputType=xml",
        "https://cointelegraph.com/rss",
    ]

    client = await _get_http_client()

    # [VEC 1] Peticiones en paralelo — antes era un for secuencial con hasta 20s de bloqueo
    results = await asyncio.gather(*(_fetch_rss_url(client, url) for url in urls))
    headlines = [h for group in results for h in group]

    if not headlines:
        return "No hay noticias macro disponibles."

    final_str = "\n- " + "\n- ".join(headlines)

    # [VEC 3] Actualizar cache con el resultado exitoso
    _RSS_CACHE["data"] = final_str
    _RSS_CACHE["timestamp"] = time.monotonic()

    return final_str

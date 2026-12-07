import asyncio
import hmac
import math
import os
import re
import threading
import time
import weakref
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import urlparse

import eth_account
from cachetools import TTLCache
from eth_account.messages import encode_defunct
from fastapi import FastAPI, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from alerts.portfolio_manager import portfolio_manager
from api.routers.api_expiry import router as api_expiry_router
from api.routers.defi import router as defi_router
from api.routers.lab import router as lab_router
from api.routers.telemetry import router as telemetry_router
from strategy_params import get_global_emergency_heat

app = FastAPI(
    title="VAM Quant API",
    description="Read-only API bridge connecting VAM Quant PostgreSQL database with Next.js Frontend."
)

# Registrar el router de telemetría, laboratorio, ciclo de vida de API y tesorería DeFi HLP
app.include_router(telemetry_router)
app.include_router(lab_router)
app.include_router(api_expiry_router)
app.include_router(defi_router)

# 🛡️ C4 FIX — CORS estricto.
_default_origins = "https://sofia-ia-bunker.vercel.app,http://localhost:3000"
ALLOWED_ORIGINS = [
    o.strip() for o in os.getenv("ALLOWED_ORIGINS", _default_origins).split(",")
    if o.strip()
]

app.add_middleware(
    CORSMiddleware,
    allow_origins=ALLOWED_ORIGINS,
    allow_credentials=True,
    allow_methods=["GET", "PATCH", "POST", "PUT", "OPTIONS"],
    allow_headers=["Authorization", "Content-Type", "X-Sofia-API-Key", "x-siwe-signature", "x-siwe-message"],
)

@app.middleware("http")
async def verify_api_key_middleware(request: Request, call_next: Any) -> Any:
    if request.method == "OPTIONS":
        return await call_next(request)
    if not request.url.path.startswith("/api"):
        return await call_next(request)

    expected_key = (os.getenv("SOFIA_API_KEY") or "").strip()
    if not expected_key:
        return JSONResponse(status_code=503, content={"detail": "API authentication misconfigured"})

    provided_key = request.headers.get("x-sofia-api-key") or request.headers.get("X-Sofia-API-Key")
    if not provided_key:
        auth_header = request.headers.get("Authorization")
        if auth_header and auth_header.lower().startswith("bearer "):
            provided_key = auth_header.split(" ", 1)[1]

    if not hmac.compare_digest(provided_key or "", expected_key):
        return JSONResponse(status_code=401, content={"detail": "Invalid API Key"})

    return await call_next(request)


ARBITRUM_ONE_CHAIN_ID = 42161
_SIWE_MAX_AGE_SECONDS = 900.0
_siwe_nonce_lock = threading.Lock()
_used_siwe_nonces: TTLCache[str, float] = TTLCache(maxsize=2048, ttl=900)
_auth_cache_lock = threading.Lock()
_auth_cache: TTLCache[str, Any] = TTLCache(maxsize=1000, ttl=900)


def _allowed_siwe_domains() -> set[str]:
    """Deriva dominios SIWE permitidos desde ALLOWED_ORIGINS y SIWE_ALLOWED_DOMAINS."""
    domains: set[str] = {"localhost", "localhost:3000", "127.0.0.1", "sofia-ia-bunker.vercel.app"}
    for origin in ALLOWED_ORIGINS:
        parsed = urlparse(origin)
        if parsed.netloc:
            domains.add(parsed.netloc.lower())
        if parsed.hostname:
            domains.add(parsed.hostname.lower())
    for extra in os.getenv("SIWE_ALLOWED_DOMAINS", "").split(","):
        if extra.strip():
            domains.add(extra.strip().lower())
    return domains


def _extract_siwe_field(msg_str: str, label: str) -> str | None:
    match = re.search(rf"^{re.escape(label)}:\s*(.+)$", msg_str, re.MULTILINE)
    return match.group(1).strip() if match else None


def _parse_iso_utc(raw_ts: str) -> datetime | None:
    try:
        dt = datetime.fromisoformat(raw_ts.replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=UTC)
    except ValueError:
        return None


def _validate_siwe_domain_and_window(msg_str: str) -> tuple[bool, str]:
    """Valida dominio EIP-4361 y ventana temporal (Expiration Time / Issued At)."""
    header_match = re.match(r"^([^\s]+)\s+wants you to sign in with your Ethereum account:", msg_str)
    if header_match:
        domain = header_match.group(1).strip().lower()
        if domain not in _allowed_siwe_domains():
            return False, f"Dominio SIWE no permitido: {domain}"
    elif os.getenv("SIWE_STRICT_EIP4361", "0") == "1":
        return False, "Formato EIP-4361 requerido (cabecera de dominio ausente)."

    now_utc = datetime.now(UTC)
    exp_raw = _extract_siwe_field(msg_str, "Expiration Time")
    if exp_raw is not None:
        exp_dt = _parse_iso_utc(exp_raw)
        if exp_dt is None or now_utc >= exp_dt:
            return False, "Firma SIWE expirada o con Expiration Time inválido."
        return True, ""

    issued_raw = _extract_siwe_field(msg_str, "Issued At")
    if issued_raw is not None:
        issued_dt = _parse_iso_utc(issued_raw)
        if issued_dt is None or issued_dt > (now_utc + timedelta(seconds=60)) or (now_utc - issued_dt).total_seconds() > _SIWE_MAX_AGE_SECONDS:
            return False, "Firma SIWE expirada (Issued At fuera de ventana)."
        return True, ""

    if os.getenv("SIWE_STRICT_EXPIRATION", "0") == "1":
        return False, "Firma SIWE sin Expiration Time."
    return True, ""


def _consume_siwe_nonce(nonce: str) -> tuple[bool, str]:
    """Registra nonce en TTLCache(maxsize=2048, ttl=900) de forma thread-safe tras firma válida."""
    with _siwe_nonce_lock:
        if nonce in _used_siwe_nonces:
            return False, "Nonce SIWE ya utilizado (replay rechazado)."
        _used_siwe_nonces[nonce] = time.time()
    return True, "Firma válida"


def verify_siwe_signature(wallet_address: str, message: str, signature: str) -> tuple[bool, str]:
    """Verifica firma EIP-191/EIP-4361 (Chain 42161, dominio, expiración y anti-replay de nonce)."""
    try:
        if not wallet_address or not message or not signature:
            return False, "Faltan parámetros de autenticación (wallet, mensaje o firma)."
        if str(ARBITRUM_ONE_CHAIN_ID) not in message:
            return False, f"Chain ID inválido. Se requiere Arbitrum One ({ARBITRUM_ONE_CHAIN_ID})."

        ok_win, win_reason = _validate_siwe_domain_and_window(message)
        if not ok_win:
            return False, win_reason

        nonce = _extract_siwe_field(message, "Nonce")
        if not nonce:
            return False, "Falta Nonce en mensaje SIWE."

        recovered_addr = eth_account.Account.recover_message(encode_defunct(text=message), signature=signature)
        if recovered_addr.lower() != wallet_address.lower():
            return False, f"La firma no corresponde a la wallet indicada. Esperada: {wallet_address}, Recuperada: {recovered_addr}"

        return _consume_siwe_nonce(nonce)
    except Exception as e:
        return False, f"Error validando firma criptográfica: {str(e)}"


class SIWEVerifyPayload(BaseModel):
    wallet_address: str
    message: str
    signature: str


def _lookup_user_auth_record(address: str, include_privileged_role: bool) -> dict[str, Any]:
    """Consulta tabla User y construye respuesta segregada según nivel de verificación."""
    with portfolio_manager.get_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(
                'SELECT status, role FROM "User" WHERE LOWER(wallet_address) = %s',
                (address,),
            )
            row = cursor.fetchone()
    if not row:
        return {"status": "NOT_FOUND", "allowed": False, "chainId": ARBITRUM_ONE_CHAIN_ID}
    status, role = row
    effective_role = role if include_privileged_role else "CLIENT"
    return {
        "status": status,
        "role": effective_role,
        "allowed": status == "ACTIVE",
        "chainId": ARBITRUM_ONE_CHAIN_ID,
    }


@app.post("/api/auth/verify-siwe")
@app.post("/api/auth/verify-signature")
def verify_siwe(payload: SIWEVerifyPayload) -> Any:
    """Endpoint Zero-Trust: valida SIWE EIP-4361 + anti-replay y consulta rol en BD."""
    address = payload.wallet_address.lower().strip()
    is_valid, reason = verify_siwe_signature(payload.wallet_address, payload.message, payload.signature)
    if not is_valid:
        return JSONResponse(status_code=401, content={"allowed": False, "detail": reason, "status": "INVALID_SIGNATURE"})

    cache_key = f"siwe_verified:{address}"
    with _auth_cache_lock:
        if cache_key in _auth_cache:
            return _auth_cache[cache_key]

    try:
        result = _lookup_user_auth_record(address, include_privileged_role=True)
        with _auth_cache_lock:
            _auth_cache[cache_key] = result
        return result
    except Exception as e:
        print(f"Error verifying SIWE in API: {e}", flush=True)
        return JSONResponse(status_code=500, content={"detail": str(e)})


@app.get("/api/auth/verify-wallet/{wallet_address}")
def verify_wallet(wallet_address: str, request: Request) -> Any:
    """Consulta estado de wallet en BD con caché segregada (sin rol privilegiado sin firma SIWE)."""
    address = wallet_address.lower().strip()
    siwe_sig = request.headers.get("x-siwe-signature")
    siwe_msg = request.headers.get("x-siwe-message")
    has_verified_siwe = False
    if siwe_sig and siwe_msg:
        is_valid, reason = verify_siwe_signature(address, siwe_msg, siwe_sig)
        if not is_valid:
            return JSONResponse(status_code=401, content={"allowed": False, "detail": reason, "status": "INVALID_SIGNATURE"})
        has_verified_siwe = True

    cache_key = f"siwe_verified:{address}" if has_verified_siwe else f"wallet_lookup:{address}"
    with _auth_cache_lock:
        if cache_key in _auth_cache:
            return _auth_cache[cache_key]

    try:
        result = _lookup_user_auth_record(address, include_privileged_role=has_verified_siwe)
        with _auth_cache_lock:
            _auth_cache[cache_key] = result
        return result
    except Exception as e:
        print(f"Error verifying wallet in API: {e}", flush=True)
        return JSONResponse(status_code=500, content={"detail": str(e)})

_price_cache: dict[str, float] = {}
_price_cache_time = 0.0
_live_prices_locks: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = weakref.WeakKeyDictionary()
_balance_locks: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = weakref.WeakKeyDictionary()


def _get_loop_lock(store: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock]) -> asyncio.Lock:
    loop = asyncio.get_running_loop()
    lock = store.get(loop)
    if lock is None:
        lock = asyncio.Lock()
        store[loop] = lock
    return lock


# 🛡️ CACÉ EN RAM - TTL 5s (Protege la API de Hyperliquid contra martilleo del dashboard)
_stats_cache: dict = {}
_stats_cache_time: float = 0.0
_balance_cache: dict = {"balance": 0.0, "equity": 0.0}
_balance_cache_time: float = 0.0
_CACHE_TTL = 5.0  # segundos


async def get_live_prices() -> dict[str, float]:
    global _price_cache, _price_cache_time
    now = time.time()

    if now - _price_cache_time < 10:
        return _price_cache

    async with _get_loop_lock(_live_prices_locks):
        now = time.time()
        if now - _price_cache_time < 10:
            return _price_cache
        try:
            from state_manager import state_manager

            tickers = await state_manager.get_tickers()
            last_sync = state_manager.last_sync_time
            stale = (last_sync is None) or ((now - last_sync.timestamp()) > 60.0)

            if not tickers or stale:
                from exchange_client import get_exchange
                exchange = await get_exchange()
                tickers = await exchange.fetch_tickers()

            _price_cache = {
                symbol: float(data['last'])
                for symbol, data in tickers.items()
                if data.get('last') is not None
            }
            _price_cache_time = time.time()
        except Exception as e:
            print(f"Error fetching Hyperliquid filtered L1 prices for API: {e}", flush=True)

    return _price_cache

@app.get("/api/stats")
async def get_global_stats(request: Request):
    """
    Devuelve las estadísticas globales del portfolio consultando Hyperliquid en TIEMPO REAL.
    Caché en RAM con TTL de 5s para no martillar la API de Hyperliquid.
    """
    global _stats_cache, _stats_cache_time
    from exchange_client import get_exchange
    
    now = time.time()
    if _stats_cache and (now - _stats_cache_time < _CACHE_TTL):
        return _stats_cache
    
    from state_manager import state_manager
    db_cache_data = await state_manager.get_cached_db_data()
    open_positions = db_cache_data.get("open_positions_db", [])
    
    raw_heat = db_cache_data.get("current_heat", 0.0)
    try:
        heat_val = float(raw_heat) if raw_heat is not None else 0.0
    except (TypeError, ValueError):
        heat_val = 0.0
    calor_cartera = (heat_val if math.isfinite(heat_val) else 0.0) * 100.0
    
    live_prices = await get_live_prices()
    total_unrealized_pnl = 0.0
    total_exposure = 0.0
    
    for pos in open_positions:
        total_exposure += pos.get("margin_used", 0.0)
        
        sym = pos.get("symbol")
        entry = pos.get("entry_price", 0.0)
        qty = pos.get("position_size", 0.0)
        direction = pos.get("direction", "LONG")
        
        if sym in live_prices and entry > 0 and qty > 0:
            current_price = live_prices[sym]
            if direction == "LONG":
                total_unrealized_pnl += (current_price - entry) * qty
            else:
                total_unrealized_pnl += (entry - current_price) * qty

    global _balance_cache, _balance_cache_time
    exchange = await get_exchange()
    balance_real = 0.0
    total_equity_real = 0.0
    error_msg = None
    
    if _balance_cache and (now - _balance_cache_time < _CACHE_TTL):
        balance_real = _balance_cache["balance"]
        total_equity_real = _balance_cache["equity"]
    else:
        async with _get_loop_lock(_balance_locks):
            now = time.time()
            if _balance_cache and (now - _balance_cache_time < _CACHE_TTL):
                balance_real = _balance_cache["balance"]
                total_equity_real = _balance_cache["equity"]
            else:
                try:
                    state_data = await state_manager.get_global_account_state()
                    balance_real = state_data.get('balance', 0.0)
                    total_equity_real = state_data.get('equity', 0.0)

                    if total_equity_real == 0.0:
                        user_state = await exchange.fetch_user_state()
                        margin_summary = user_state.get("marginSummary", {}) or {}
                        total_equity_real = float(margin_summary.get("accountValue", 0.0) or 0.0)
                        raw_withdrawable = user_state.get("withdrawable")
                        if raw_withdrawable is None:
                            raw_withdrawable = margin_summary.get("withdrawable", 0.0)
                        balance_real = float(raw_withdrawable or 0.0)

                    _balance_cache = {"balance": balance_real, "equity": total_equity_real}
                    _balance_cache_time = time.time()

                except Exception as e:
                    print(f"Error fetching balance in API: {e}", flush=True)
                    error_msg = f"{type(e).__name__}: {str(e)}"
                    balance_real = _balance_cache.get("balance", 0.0)
                    total_equity_real = _balance_cache.get("equity", total_unrealized_pnl)

    _regime_app = db_cache_data.get("ia_settings", {}).get("market_regime", "NORMAL").upper()

    result = {
        "pnl_total": db_cache_data.get("pnl_total", 0.0),
        "win_rate": db_cache_data.get("win_rate", 0.0),
        "total_trades": db_cache_data.get("total_trades", 0),
        "net_deposits": float(db_cache_data.get("net_deposits", 0.0) or 0.0),
        "current_heat": calor_cartera,
        "total_unrealized_pnl": total_unrealized_pnl,
        "total_exposure": total_exposure,
        "max_heat": get_global_emergency_heat(_regime_app) * 100.0,
        "balance": balance_real,
        "equity": total_equity_real,
        "api_error": error_msg,
        "strategies_state": db_cache_data.get("strategy_risk_states", {})
    }
    
    _stats_cache = result
    _stats_cache_time = now
    return result

@app.get("/api/forensic/closed")
async def get_closed_positions(days: int = 7):
    """
    Retorna posiciones cerradas desde el caché en RAM (zero-latency).
    El ciclo principal de state_manager hidrata cached_closed_positions en cada tick.
    Se filtra en RAM por 'days' para mantener compatibilidad con el parámetro de la UI.
    """
    safe_days = max(1, min(days, 90))
    from state_manager import state_manager
    db_data = await state_manager.get_cached_db_data()
    closed = db_data.get("closed_positions", [])

    if safe_days < 90:
        from datetime import datetime, timedelta
        cutoff = datetime.now(UTC) - timedelta(days=safe_days)
        filtered = []
        for t in closed:
            ts_raw = t.get("closed_at") or t.get("timestamp")
            if ts_raw:
                try:
                    if isinstance(ts_raw, str):
                        ts = datetime.fromisoformat(ts_raw.replace("Z", "+00:00"))
                    else:
                        ts = ts_raw
                    if ts.tzinfo is None:
                        ts = ts.replace(tzinfo=UTC)
                    if ts >= cutoff:
                        filtered.append(t)
                except Exception:
                    filtered.append(t)  # En caso de error de parseo, incluir igual
            else:
                filtered.append(t)
        closed = filtered

    return {
        "days_queried": safe_days,
        "trades": closed,
        "message": f"{len(closed)} posiciones cerradas en los últimos {safe_days} días (RAM cache)."
    }

@app.get("/api/forensic/open")
async def get_open_positions():
    try:
        from state_manager import state_manager
        db_data = await state_manager.get_cached_db_data()
        positions = [dict(p) for p in (db_data.get("open_positions_db") or [])]
        live_prices = await get_live_prices()
        
        from datetime import datetime
        for p in positions:
            for k, v in p.items():
                if isinstance(v, datetime):
                    p[k] = v.isoformat()
            
            sym = p.get("symbol")
            entry = p.get("entry_price", 0.0)
            qty = p.get("position_size", 0.0)
            direction = p.get("direction", "LONG")
            
            current_pnl = 0.0
            if sym in live_prices and entry > 0 and qty > 0:
                current_price = live_prices[sym]
                if direction == "LONG":
                    current_pnl = (current_price - entry) * qty
                else:
                    current_pnl = (entry - current_price) * qty
            
            p["current_pnl"] = current_pnl
            p["sl_price"] = p.get("sl_price", 0.0)
            p["is_breakeven"] = p.get("is_breakeven", 0)
            p["atr"] = p.get("atr", 0.0)

        return {"total_open": len(positions), "positions": positions}
    except Exception as e:
        return {"total_open": 0, "positions": [], "error": str(e)}

@app.get("/api/inbox")
async def get_inbox():
    """
    Retorna mensajes del inbox desde el caché en RAM (zero-latency).
    El ciclo principal hidrata cached_inbox_messages en cada tick de update_db_cache.
    """
    from state_manager import state_manager
    db_data = await state_manager.get_cached_db_data()
    messages = db_data.get("macro_risk_inbox", [])
    return messages[:20]

@app.patch("/api/inbox/{message_id}/hide")
async def hide_inbox_message(message_id: int):
    try:
        from state_manager import state_manager
        await run_in_threadpool(portfolio_manager.hide_inbox_message, message_id)
        await state_manager.hide_inbox_message_in_cache(message_id)
        return {"ok": True, "message": f"Message {message_id} hidden successfully."}
    except Exception as e:
        return JSONResponse(status_code=500, content={"detail": str(e)})

class PushSubscription(BaseModel):
    endpoint: str
    keys: dict

@app.post("/api/notifications/subscribe")
def subscribe_to_push(sub: PushSubscription):
    try:
        p256dh = sub.keys.get("p256dh", "")
        auth = sub.keys.get("auth", "")
        portfolio_manager.save_push_subscription(sub.endpoint, p256dh, auth)
        return {"ok": True, "message": "Subscription stored."}
    except Exception as e:
        return JSONResponse(status_code=500, content={"detail": str(e)})

@app.get("/api/notifications/public-key")
def get_vapid_public_key():
    public_key = os.getenv("VAPID_PUBLIC_KEY", "")
    return {"publicKey": public_key}

@app.get("/api/system/status")
def get_system_status():
    try:
        locks = portfolio_manager.get_system_locks()
        return locks
    except Exception as e:
        return JSONResponse(status_code=500, content={"detail": str(e)})

@app.get("/api/stats/kpis")
async def get_kpis():
    """
    Retorna KPIs globales desde el caché en RAM (zero-latency).
    Evita las dos queries SQL síncronas por request que antes hacía este endpoint.
    """
    from state_manager import state_manager
    db_data = await state_manager.get_cached_db_data()
    return {
        "win_rate_24h": db_data.get("win_rate", 0),
        "win_rate_total": db_data.get("win_rate", 0),
        "profit_factor": db_data.get("profit_factor", 0),
        "total_trades": db_data.get("total_trades", 0),
        "pnl_24h": db_data.get("pnl_total", 0)
    }

@app.get("/api/equity-curve")
async def get_equity_curve():
    """
    Retorna la curva de equity desde el caché en RAM (zero-latency).
    Los datos son hidratados por el ciclo principal con las últimas 200 entradas.
    """
    from state_manager import state_manager
    db_data = await state_manager.get_cached_db_data()
    equity_curve = db_data.get("equity_curve", [])
    return {"status": "success", "data": equity_curve}

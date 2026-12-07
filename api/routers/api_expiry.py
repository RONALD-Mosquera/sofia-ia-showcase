import asyncio
from datetime import timedelta

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from alerts.portfolio_manager import portfolio_manager
from DeFi_Manager import _call_fail_closed
from exchange_client import get_exchange
from state_manager import state_manager
from utils.api_expiry_monitor import (
    HL_API_DEFAULT_TTL_DAYS,
    compute_api_expiry_snapshot,
    ensure_utc,
    sync_api_expiry_from_l1,
)

router = APIRouter()


class ApiExpiryUpdatePayload(BaseModel):
    created_at: str | None = None
    expires_at: str | None = None
    ttl_days: int = Field(default=HL_API_DEFAULT_TTL_DAYS, ge=1, le=365)


@router.get("/api/v1/system/api-expiry")
async def get_api_expiry():
    """Devuelve el estado actual de vencimiento de la API Key de Hyperliquid (fail-closed si DB falla)."""
    db_cache = await state_manager.get_cached_db_data()
    record = db_cache.get("api_expiry")
    if not record or record.get("expires_at") is None:
        try:
            record = await asyncio.to_thread(_call_fail_closed, portfolio_manager.get_hl_api_expiry_state)
        except Exception as err:
            raise HTTPException(
                status_code=503,
                detail=f"PostgreSQL no disponible al consultar vencimiento de API: {err}",
            ) from err
        await state_manager.set_api_expiry_meta(record)
    return {
        "status": "ok",
        "api_expiry": compute_api_expiry_snapshot(record),
    }


@router.put("/api/v1/system/api-expiry")
async def update_api_expiry(payload: ApiExpiryUpdatePayload):
    """Guarda o ajusta manualmente la fecha de creación/expiración en PostgreSQL."""
    if not payload.created_at and not payload.expires_at:
        raise HTTPException(
            status_code=400,
            detail="Debe proporcionar 'created_at' o 'expires_at'.",
        )

    try:
        created_dt = ensure_utc(payload.created_at) if payload.created_at else None
        expires_dt = ensure_utc(payload.expires_at) if payload.expires_at else None
    except ValueError as err:
        raise HTTPException(status_code=400, detail=f"Formato de fecha inválido: {err}") from err

    if created_dt is not None and expires_dt is None:
        expires_dt = created_dt + timedelta(days=payload.ttl_days)
    elif expires_dt is not None and created_dt is None:
        created_dt = expires_dt - timedelta(days=payload.ttl_days)

    if created_dt is None or expires_dt is None or expires_dt <= created_dt:
        raise HTTPException(
            status_code=400,
            detail="La fecha de expiración debe ser posterior a la fecha de creación.",
        )

    updated = await asyncio.to_thread(
        portfolio_manager.save_hl_api_expiry_state,
        created_at=created_dt,
        expires_at=expires_dt,
        source="MANUAL",
        preserve_existing_agent=True,
    )
    await state_manager.set_api_expiry_meta(updated)
    return {
        "status": "ok",
        "api_expiry": compute_api_expiry_snapshot(updated),
    }


@router.post("/api/v1/system/api-expiry/sync")
async def sync_api_expiry():
    """Fuerza sincronización del vencimiento real (`extraAgents.validUntil`) desde Hyperliquid L1."""
    try:
        exchange = await get_exchange()
        result = await sync_api_expiry_from_l1(
            exchange,
            portfolio_manager,
            state_manager,
            force_override_manual=True,
        )
        return {
            "status": "ok",
            "synced": bool(result["synced"]),
            "matched": bool(result["matched"]),
            "message": result["message"],
            "api_expiry": compute_api_expiry_snapshot(result["record"]),
        }
    except Exception as err:
        raise HTTPException(
            status_code=502,
            detail=f"No se pudo sincronizar con Hyperliquid L1: {err}",
        ) from err

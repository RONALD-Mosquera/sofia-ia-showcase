import asyncio
from datetime import UTC, datetime
from typing import Any

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, Field

from alerts.portfolio_manager import portfolio_manager
from config import (
    DEFI_DRY_RUN,
    DEFI_SKIM_MAX_PCT,
    DEFI_SKIM_MIN_PCT,
    ENABLE_DEFI_SWEEPER,
    HLP_MIN_DEPOSIT_USDC,
    HLP_PROTOCOL_MIN_DEPOSIT_USDC,
    HLP_VAULT_ADDRESS,
)
from DeFi_Manager import _call_fail_closed, clamp_skim_pct, compute_next_cut_utc, compute_period_key
from state_manager import state_manager

router = APIRouter()


class UpdateSkimPctPayload(BaseModel):
    defi_skim_pct: float = Field(
        ...,
        ge=DEFI_SKIM_MIN_PCT,
        le=DEFI_SKIM_MAX_PCT,
        description="Porcentaje de profit neto quincenal a enviar a HLP Vault (0.05 a 0.20, default 0.08).",
    )


@router.get("/api/defi/skimming-status")
async def get_defi_skimming_status(limit: int = Query(default=12, ge=1, le=50)) -> dict[str, Any]:
    """
    Telemetría Zero-Trust (solo lectura) de la tesorería HLP Vault.
    No expone endpoints de retiro manual ni semáforos de extracción.
    """
    now_utc = datetime.now(UTC)
    try:
        skim_state, recent_ledger = await asyncio.gather(
            asyncio.to_thread(_call_fail_closed, portfolio_manager.get_defi_skim_state),
            asyncio.to_thread(_call_fail_closed, portfolio_manager.get_recent_defi_skim_ledger, limit),
        )

        last_skim_at = skim_state.get("last_skim_at")
        biweekly_realized_pnl_preview = await asyncio.to_thread(
            _call_fail_closed, portfolio_manager.get_realized_pnl_since, last_skim_at
        )
    except Exception as err:
        raise HTTPException(
            status_code=503,
            detail=f"PostgreSQL no disponible al consultar tesorería DeFi HLP: {err}",
        ) from err

    defi_skim_pct = clamp_skim_pct(skim_state.get("defi_skim_pct"))
    serialized_ledger: list[dict[str, Any]] = []
    for row in recent_ledger:
        item = dict(row)
        for ts_field in ("created_at", "updated_at"):
            val = item.get(ts_field)
            if isinstance(val, datetime):
                item[ts_field] = (val if val.tzinfo else val.replace(tzinfo=UTC)).isoformat()
        serialized_ledger.append(item)

    return {
        "status": "ok",
        "enabled": ENABLE_DEFI_SWEEPER,
        "dry_run": DEFI_DRY_RUN,
        "hlp_vault_address": HLP_VAULT_ADDRESS,
        "protocol_min_deposit_usdc": HLP_PROTOCOL_MIN_DEPOSIT_USDC,
        "min_deposit_usdc": HLP_MIN_DEPOSIT_USDC,
        "defi_skim_pct": defi_skim_pct,
        "defi_skim_min_pct": DEFI_SKIM_MIN_PCT,
        "defi_skim_max_pct": DEFI_SKIM_MAX_PCT,
        "defi_skimming_total": float(skim_state.get("defi_skimming_total") or 0.0),
        "skim_hwm": float(skim_state.get("skim_hwm") or 0.0),
        "pending_skim_usdc": float(skim_state.get("pending_skim_usdc") or 0.0),
        "biweekly_realized_pnl_preview": round(biweekly_realized_pnl_preview, 4),
        "current_period_key": compute_period_key(now_utc),
        "last_skim_at": (
            (last_skim_at if last_skim_at.tzinfo else last_skim_at.replace(tzinfo=UTC)).isoformat()
            if isinstance(last_skim_at, datetime)
            else None
        ),
        "next_cut_utc": compute_next_cut_utc(now_utc).isoformat(),
        "ledger": serialized_ledger,
    }


@router.patch("/api/defi/skim-pct")
async def patch_defi_skim_pct(payload: UpdateSkimPctPayload) -> dict[str, Any]:
    """Actualiza el porcentaje de profit skimming quincenal (rango permitido 5% - 20%)."""
    ok = await asyncio.to_thread(portfolio_manager.update_defi_skim_pct, payload.defi_skim_pct)
    if not ok:
        raise HTTPException(status_code=500, detail="No se pudo persistir defi_skim_pct en PostgreSQL.")

    # Refrescar copia atómica en RAM de ia_settings
    await state_manager.set_defi_skim_pct(payload.defi_skim_pct)

    return {
        "status": "ok",
        "defi_skim_pct": payload.defi_skim_pct,
    }

"""
api_expiry_monitor.py — Monitor híbrido de vencimiento de la API Wallet de Hyperliquid L1.

Combina auto-detección vía Hyperliquid (`extraAgents.validUntil`), persistencia durable
en PostgreSQL (`bot_settings`) y despacho de alertas progresivas a Telegram sin duplicados.
"""

from __future__ import annotations

import asyncio
import logging
import math
import re
from datetime import UTC, datetime, timedelta
from typing import Any

from notifier.alerts.alert_item import AlertItem
from notifier.telegram_notifier import dispatch_async

logger = logging.getLogger(__name__)

HL_API_DEFAULT_TTL_DAYS = 180
WARNING_THRESHOLD_DAYS = 15.0
CRITICAL_THRESHOLD_DAYS = 3.0
URGENT_WINDOW_SECONDS = 86400.0
URGENT_REPEAT_SECONDS = 6.0 * 3600.0
DAILY_REPEAT_SECONDS = 24.0 * 3600.0

_DATE_ONLY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

_TIER_ORDER: dict[str, int] = {
    "15D": 1,
    "7D": 2,
    "4D": 3,
    "DAILY_<=3D": 4,
    "URGENT_24H": 5,
    "EXPIRED": 6,
}


def ensure_utc(dt_or_str: Any) -> datetime | None:
    """Convierte un datetime o cadena ISO/YYYY-MM-DD a datetime aware en UTC."""
    if dt_or_str is None:
        return None
    if isinstance(dt_or_str, datetime):
        return dt_or_str.astimezone(UTC) if dt_or_str.tzinfo else dt_or_str.replace(tzinfo=UTC)
    if isinstance(dt_or_str, str):
        raw = dt_or_str.strip()
        if not raw:
            return None
        if _DATE_ONLY_RE.match(raw):
            return datetime.fromisoformat(f"{raw}T00:00:00+00:00")
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        return parsed.astimezone(UTC) if parsed.tzinfo else parsed.replace(tzinfo=UTC)
    return None


def parse_valid_until_to_utc(valid_until: int | float) -> datetime:
    """Convierte el campo `validUntil` de Hyperliquid (ms o s) a datetime aware UTC."""
    raw = float(valid_until)
    if not math.isfinite(raw) or raw <= 0:
        raise ValueError(f"validUntil inválido: {valid_until!r}")
    seconds = raw / 1000.0 if raw > 10**12 else raw
    return datetime.fromtimestamp(seconds, tz=UTC)


def compute_api_expiry_snapshot(
    record: dict[str, Any] | None,
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    """Construye el snapshot JSON-safe de vencimiento de API a partir del registro DB/RAM."""
    now = ensure_utc(now_utc) or datetime.now(UTC)
    rec = record if isinstance(record, dict) else {}

    created_at = ensure_utc(rec.get("created_at"))
    expires_at = ensure_utc(rec.get("expires_at"))
    last_l1_sync_at = ensure_utc(rec.get("last_l1_sync_at"))
    source = str(rec.get("source") or "UNCONFIGURED")
    agent_address = rec.get("agent_address")
    agent_name = rec.get("agent_name")

    if expires_at is None:
        return {
            "configured": False,
            "created_at": created_at.isoformat() if created_at else None,
            "expires_at": None,
            "days_to_expiration": None,
            "seconds_remaining": None,
            "status": "UNCONFIGURED",
            "source": source if source in ("L1_AUTO", "MANUAL", "UNCONFIGURED") else "UNCONFIGURED",
            "agent_address": agent_address,
            "agent_name": agent_name,
            "last_l1_sync_at": last_l1_sync_at.isoformat() if last_l1_sync_at else None,
        }

    seconds_remaining = math.floor((expires_at - now).total_seconds())
    if seconds_remaining <= 0:
        days_to_expiration = 0
        status = "EXPIRED"
    else:
        days_to_expiration = seconds_remaining // 86400
        if seconds_remaining <= int(CRITICAL_THRESHOLD_DAYS * 86400):
            status = "CRITICAL"
        elif seconds_remaining <= int(WARNING_THRESHOLD_DAYS * 86400):
            status = "WARNING"
        else:
            status = "OK"

    return {
        "configured": True,
        "created_at": created_at.isoformat() if created_at else None,
        "expires_at": expires_at.isoformat(),
        "days_to_expiration": days_to_expiration,
        "seconds_remaining": seconds_remaining,
        "status": status,
        "source": source if source in ("L1_AUTO", "MANUAL", "UNCONFIGURED") else "MANUAL",
        "agent_address": agent_address,
        "agent_name": agent_name,
        "last_l1_sync_at": last_l1_sync_at.isoformat() if last_l1_sync_at else None,
    }


def _format_remaining_human(seconds_remaining: int) -> str:
    if seconds_remaining <= 0:
        overdue = abs(seconds_remaining)
        hours = overdue // 3600
        mins = (overdue % 3600) // 60
        return f"EXPIRADA hace {hours}h {mins}m" if hours > 0 else "EXPIRADA"
    days = seconds_remaining // 86400
    hours = (seconds_remaining % 86400) // 3600
    mins = (seconds_remaining % 3600) // 60
    if days > 0:
        return f"{days}d {hours}h {mins}m"
    return f"{hours}h {mins}m"


def _format_agent_short(agent_address: str | None) -> str:
    if not agent_address or len(agent_address) < 10:
        return agent_address or "N/A"
    return f"{agent_address[:6]}...{agent_address[-4:]}"


def evaluate_alert_decision(
    record: dict[str, Any] | None,
    now_utc: datetime | None = None,
) -> tuple[str | None, int, str, str]:
    """Evalúa si debe emitirse un aviso a Telegram según hitos progresivos y cooldown."""
    now = ensure_utc(now_utc) or datetime.now(UTC)
    rec = record if isinstance(record, dict) else {}
    expires_at = ensure_utc(rec.get("expires_at"))
    if expires_at is None:
        return None, 0, "", ""

    remaining_seconds = (expires_at - now).total_seconds()
    remaining_days = remaining_seconds / 86400.0
    if remaining_days > WARNING_THRESHOLD_DAYS:
        return None, 0, "", ""

    last_tier = rec.get("last_alert_tier")
    last_alert_at = ensure_utc(rec.get("last_alert_at"))
    elapsed_since_last = (now - last_alert_at).total_seconds() if last_alert_at else float("inf")

    tier: str | None = None
    priority = 2
    title = ""

    if remaining_seconds <= 0:
        if last_tier != "EXPIRED" or last_alert_at is None or elapsed_since_last >= URGENT_REPEAT_SECONDS:
            tier = "EXPIRED"
            priority = 1
            title = "🚨 HYPERLIQUID API EXPIRADA"
    elif remaining_seconds <= URGENT_WINDOW_SECONDS:
        if last_tier != "URGENT_24H" or last_alert_at is None or elapsed_since_last >= URGENT_REPEAT_SECONDS:
            tier = "URGENT_24H"
            priority = 1
            title = "🔴 HYPERLIQUID API VENCE EN < 24 HORAS"
    elif remaining_seconds <= CRITICAL_THRESHOLD_DAYS * 86400.0:
        if last_tier != "DAILY_<=3D" or last_alert_at is None or elapsed_since_last >= DAILY_REPEAT_SECONDS:
            tier = "DAILY_<=3D"
            priority = 1
            title = "⚠️ HYPERLIQUID API POR VENCER (≤ 3 DÍAS)"
    elif remaining_seconds <= 4.0 * 86400.0:
        if _TIER_ORDER.get(str(last_tier), 0) < _TIER_ORDER["4D"]:
            tier = "4D"
            priority = 2
            title = "🟠 AVISO API HYPERLIQUID: QUEDAN ≤ 4 DÍAS"
    elif remaining_seconds <= 7.0 * 86400.0:
        if _TIER_ORDER.get(str(last_tier), 0) < _TIER_ORDER["7D"]:
            tier = "7D"
            priority = 2
            title = "🟡 AVISO API HYPERLIQUID: QUEDAN ≤ 7 DÍAS"
    else:
        if _TIER_ORDER.get(str(last_tier), 0) < _TIER_ORDER["15D"]:
            tier = "15D"
            priority = 2
            title = "ℹ️ RECORDATORIO API HYPERLIQUID: QUEDAN ≤ 15 DÍAS"

    if tier is None:
        return None, 0, "", ""

    human_rem = _format_remaining_human(math.floor(remaining_seconds))
    source = str(rec.get("source") or "MANUAL")
    agent_str = _format_agent_short(rec.get("agent_address"))
    content = (
        f"Estado: {human_rem}\n"
        f"Expira (UTC): {expires_at.strftime('%Y-%m-%d %H:%M:%S UTC')}\n"
        f"Origen: {source} | Agent: {agent_str}\n"
        f"Acción requerida: Renueva la Agent Wallet en Hyperliquid y actualiza HYPERLIQUID_PRIVATE_KEY en el .env del VPS."
    )
    return tier, priority, title, content


def _get_signer_address(exchange: Any) -> str | None:
    account = getattr(exchange, "account", None)
    addr = getattr(account, "address", None)
    return str(addr).strip().lower() if addr else None


async def sync_api_expiry_from_l1(
    exchange: Any,
    portfolio_mgr: Any,
    state_mgr: Any,
    *,
    force_override_manual: bool = False,
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    """Sincroniza la fecha de vencimiento real desde Hyperliquid L1 (`extraAgents`) hacia PostgreSQL y RAM."""
    now = ensure_utc(now_utc) or datetime.now(UTC)
    agents = await exchange.fetch_extra_agents()
    signer_addr = _get_signer_address(exchange)

    matched_agent: dict[str, Any] | None = None
    if signer_addr and isinstance(agents, list):
        for ag in agents:
            if isinstance(ag, dict) and str(ag.get("address") or "").strip().lower() == signer_addr:
                matched_agent = ag
                break

    existing = await asyncio.to_thread(portfolio_mgr.get_hl_api_expiry_state)

    if matched_agent is None or matched_agent.get("validUntil") is None:
        await state_mgr.set_api_expiry_meta(existing)
        return {
            "synced": True,
            "matched": False,
            "record": existing,
            "message": "No se encontró un extraAgent coincidente en Hyperliquid L1 para la clave actual; se mantiene el registro local.",
        }

    l1_expires_at = parse_valid_until_to_utc(matched_agent["validUntil"])
    l1_created_at = l1_expires_at - timedelta(days=HL_API_DEFAULT_TTL_DAYS)
    agent_address = str(matched_agent.get("address") or signer_addr or "").strip()
    agent_name = str(matched_agent.get("name") or "").strip() or None

    existing_source = str(existing.get("source") or "UNCONFIGURED")
    existing_expires = ensure_utc(existing.get("expires_at"))
    existing_agent = str(existing.get("agent_address") or "").strip().lower()
    agent_changed = bool(existing_agent and agent_address.lower() != existing_agent)

    should_update_dates = (
        force_override_manual
        or existing_source != "MANUAL"
        or existing_expires is None
        or agent_changed
        or (not existing_agent and l1_expires_at > (existing_expires + timedelta(hours=1)))
    )

    if should_update_dates:
        updated = await asyncio.to_thread(
            portfolio_mgr.save_hl_api_expiry_state,
            created_at=l1_created_at,
            expires_at=l1_expires_at,
            source="L1_AUTO",
            agent_address=agent_address,
            agent_name=agent_name,
            last_l1_sync_at=now,
        )
        msg = "Vencimiento sincronizado automáticamente desde Hyperliquid L1."
    else:
        updated = await asyncio.to_thread(
            portfolio_mgr.save_hl_api_expiry_state,
            created_at=ensure_utc(existing.get("created_at")),
            expires_at=existing_expires,
            source="MANUAL",
            agent_address=agent_address,
            agent_name=agent_name,
            last_l1_sync_at=now,
        )
        msg = "Metadatos L1 actualizados manteniendo la fecha manual configurada."

    await state_mgr.set_api_expiry_meta(updated)
    return {
        "synced": True,
        "matched": True,
        "record": updated,
        "message": msg,
    }


async def check_and_alert_api_expiry(
    exchange: Any | None,
    portfolio_mgr: Any,
    state_mgr: Any,
    *,
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    """Sincroniza L1 (si está disponible) y envía alertas a Telegram cuando corresponde."""
    now = ensure_utc(now_utc) or datetime.now(UTC)

    if exchange is not None:
        try:
            await sync_api_expiry_from_l1(exchange, portfolio_mgr, state_mgr, force_override_manual=False, now_utc=now)
        except Exception as sync_err:
            logger.warning(f"⚠️ [API EXPIRY] No se pudo sincronizar con Hyperliquid L1: {sync_err}")

    record = await asyncio.to_thread(portfolio_mgr.get_hl_api_expiry_state)
    await state_mgr.set_api_expiry_meta(record)

    tier, priority, title, content = evaluate_alert_decision(record, now_utc=now)
    if tier is not None:
        async def _confirm_alert_persisted() -> None:
            await asyncio.to_thread(portfolio_mgr.record_hl_api_alert_sent, tier, now)
            refreshed = await asyncio.to_thread(portfolio_mgr.get_hl_api_expiry_state)
            await state_mgr.set_api_expiry_meta(refreshed)

        item = AlertItem(
            priority=priority,
            title=title,
            content=content,
            category="SECURITY",
            on_sent=_confirm_alert_persisted,
        )
        await dispatch_async(item)
        logger.warning(f"📣 [API EXPIRY] Alerta Telegram encolada (tier={tier}, priority={priority}).")

    return {
        "alert_sent": tier is not None,
        "tier": tier,
        "snapshot": compute_api_expiry_snapshot(record, now_utc=now),
    }

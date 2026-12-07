"""
utils/l1_freshness.py — Política ÚNICA de frescura del estado L1 para el despacho de órdenes.

[P0-2 · AUDITORÍA FORENSE 2026-09-10]
El gate original (main.py:1112-1118) abortaba TODA creación de orden cuando el estado L1
superaba 10 s de antigüedad, y lo evaluaba **antes** del ramal `is_reduce_only`. Es decir:
con el feed privado desincronizado, el sistema dejaba de poder colocar **también** los
SL/TP protectores — justo cuando más importan. Diseño *fail-dangerous*.

Doctrina fail-safe implementada aquí (una sola fuente de verdad, testeable en aislamiento):

  • ABRIR exposición  → exige feed fresco (<= MAX_L1_AGE_ENTRY_SECONDS).
  • REDUCIR/CERRAR    → NUNCA se bloquea por frescura mientras esté por debajo del techo
                        duro: se ejecuta contra el último estado conocido (des-riesgo primero).
  • Por encima del techo duro, incluso el des-riesgo requiere refresco REST previo: en lugar
    de descartar la orden en silencio, se marca `requires_rest_refresh=True` para que el
    llamador refresque el estado y reintente (la orden no se pierde, se pospone).
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

# ── Umbrales SSOT ────────────────────────────────────────────────────────────
# [REMEDIACIÓN 2026-09-10 · C3h/H4] Parametrizados por entorno: antes existían como
# argumentos keyword-only de `evaluate_order_freshness` que NINGÚN llamador de producción
# pasaba nunca (código muerto de configurabilidad). Ahora la constante es la única fuente
# de verdad y ajustable sin tocar código.
# Apertura de exposición: el estado L1 debe ser reciente.
MAX_L1_AGE_ENTRY_SECONDS: float = float(os.getenv("L1_MAX_AGE_ENTRY_SECONDS", "10.0"))
# Des-riesgo (reduceOnly): techo duro. Por debajo de esto SIEMPRE se permite.
MAX_L1_AGE_EXIT_SECONDS: float = float(os.getenv("L1_MAX_AGE_EXIT_SECONDS", "900.0"))
# Centinela cuando aún no ha habido ninguna sincronización L1.
UNKNOWN_L1_AGE_SECONDS: float = 999.0

# Motivos (estables para tests y para el log estructurado)
REASON_OK = "OK"
REASON_STALE_ENTRY = "L1_WS_DESYNC_ABORT"
REASON_STALE_EXIT = "L1_WS_DESYNC_EXIT_DEFERRED"


@dataclass(frozen=True)
class OrderFreshnessDecision:
    """Resultado inmutable de la evaluación de frescura para una orden concreta."""

    allowed: bool
    is_reduce_only: bool
    sync_delay: float
    reason: str
    level: str  # "ok" | "warn" | "critical"
    requires_rest_refresh: bool = False


def resolve_l1_sync_delay(last_sync: Any, now: datetime | None = None) -> float:
    """
    Edad (segundos) del último estado L1 conocido. `None` (arranque, sin feed) ⇒ centinela.

    Acepta datetime con o sin tzinfo para no romper mocks de tests; un datetime naive se
    interpreta como UTC (que es como lo genera `state_manager.update_l1_state`).
    """
    if not isinstance(last_sync, datetime):
        return UNKNOWN_L1_AGE_SECONDS
    if last_sync.tzinfo is None:
        last_sync = last_sync.replace(tzinfo=UTC)
    reference = now or datetime.now(UTC)
    if reference.tzinfo is None:
        reference = reference.replace(tzinfo=UTC)
    return max(0.0, (reference - last_sync).total_seconds())


def evaluate_order_freshness(sync_delay: float, is_reduce_only: bool) -> OrderFreshnessDecision:
    """
    Decide si una orden puede despacharse dado el retraso de sincronización L1.

    Garantía verificada por tests: `is_reduce_only=True` ⇒ `allowed=True` mientras
    `sync_delay <= MAX_L1_AGE_EXIT_SECONDS`. Ninguna orden de des-riesgo se descarta jamás por
    frescura por debajo del techo duro; por encima, `requires_rest_refresh=True` y el router
    REENCOLA la orden tras refrescar el estado (ver `_redispatch_deferred_exit` en main.py).

    [REMEDIACIÓN · C3h/H4] Se eliminaron los parámetros keyword-only `max_age_entry`/
    `max_age_exit`: ningún llamador de producción los pasaba (configurabilidad muerta). Los
    umbrales se toman de las constantes SSOT, ajustables por entorno.
    """
    max_age_entry = MAX_L1_AGE_ENTRY_SECONDS
    max_age_exit = MAX_L1_AGE_EXIT_SECONDS
    if is_reduce_only:
        if sync_delay <= max_age_exit:
            level = "ok" if sync_delay <= max_age_entry else "warn"
            return OrderFreshnessDecision(
                allowed=True,
                is_reduce_only=True,
                sync_delay=sync_delay,
                reason=REASON_OK,
                level=level,
            )
        # Techo duro superado: no se descarta, se POSPONE hasta refrescar estado.
        return OrderFreshnessDecision(
            allowed=False,
            is_reduce_only=True,
            sync_delay=sync_delay,
            reason=REASON_STALE_EXIT,
            level="critical",
            requires_rest_refresh=True,
        )

    if sync_delay > max_age_entry:
        return OrderFreshnessDecision(
            allowed=False,
            is_reduce_only=False,
            sync_delay=sync_delay,
            reason=REASON_STALE_ENTRY,
            level="critical",
        )

    return OrderFreshnessDecision(
        allowed=True,
        is_reduce_only=False,
        sync_delay=sync_delay,
        reason=REASON_OK,
        level="ok",
    )

import asyncio
import time
from dataclasses import dataclass, field
from typing import Any


@dataclass(order=True)
class OrderIntent:
    # Claves de Enrutamiento (Sorting)
    priority: int
    action: str = field(compare=False)
    timestamp: float = field(default_factory=time.perf_counter) 
    
    # Payload de la Orden (SDK Nativo Hyperliquid)
    order_kwargs: dict[str, Any] = field(compare=False, default_factory=dict)
    
    # Metadata de Reconciliación DB
    db_metadata: dict[str, Any] | None = field(compare=False, default=None)

    # [REMEDIACIÓN 2026-09-10 · A1] Reintentos ya consumidos de una orden de DES-RIESGO
    # diferida por frescura del estado L1 (`requires_rest_refresh`). Sin este contador el
    # router DESCARTABA la orden en silencio pese al mensaje "[DESYNC EXIT DEFERRED] ... la
    # orden NO se descarta": un `reduceOnly` (SL/TP) con estado L1 > 900 s se perdía, y la
    # posición quedaba sin stop-loss hasta que el sweeper la reponía.
    # Claves de ordenación de la PriorityQueue: `priority` Y `timestamp` (este último NO tiene
    # compare=False, así que desempata en FIFO). Lo que NO participa es `attempts`/`defer_reason`
    # (`compare=False`): reintentar una orden no la reordena respecto a sus iguales.
    # [CORREGIDO · H9 re-auditoría] el comentario anterior afirmaba que `priority` era la ÚNICA
    # clave de comparación, lo cual era falso.
    attempts: int = field(default=0, compare=False)
    # Trazabilidad de por qué se difirió (telemetría del halt/reintento).
    defer_reason: str = field(default="", compare=False)

# Cola global asíncrona
order_queue: asyncio.PriorityQueue[OrderIntent] = asyncio.PriorityQueue()

# ─────────────────────────────────────────────────────────────────────────────
# 🛡️ [REGISTRO GLOBAL DE IDEMPOTENCIA — ANTI-DUPLICATE SL]
# Diccionario compartido entre doberman.py (productor) y main.py (consumidor).
# Permite que el PRODUCTOR vete un intent ANTES de encolar si ya hay un precio
# idéntico en vuelo, eliminando la race condition en su origen.
#
# Flujo de vida:
#   PRODUCTOR (doberman.py): escribe sl_price_in_flight[symbol] = target_sl
#   CONSUMIDOR (main.py):    verifica antes de llamar a L1
#   finally (main.py):       limpia con sl_price_in_flight.pop(symbol, None)
#
# Formato: { "BTC": 94000.0, "ETH": 3200.5 }
# ─────────────────────────────────────────────────────────────────────────────
sl_price_in_flight: dict = {}


class ReduceOnlyPositionMismatchError(RuntimeError):
    """L1 rechazó una orden reduce-only porque la posición objetivo no existe o invertiría lado."""


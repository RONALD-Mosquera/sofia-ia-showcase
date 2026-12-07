"""
utils/throttle.py — Implementación ÚNICA de throttling de logs del sistema.

[REMEDIACIÓN 2026-09-10 · hallazgos H7 / C4r / B4]

Antes del commit coexistían CINCO implementaciones divergentes del mismo concepto, con
semánticas y ventanas incoherentes entre sí:

  • scanner/market_data_service._warn_throttled      → por clave, TTL 120 s
  • scanner/vam12.ThrottledLogger                    → por clave, TTL 900 s (antes: caché eterna)
  • L1StateManager._warn_dd_skipped                  → por "estrategia:motivo", TTL 300 s
  • doberman._last_dd_balance_warn_ts                → global (una sola clave), TTL 300 s
  • main._last_ws_desync_alert / ws_client._last_desync_alert_at → TTL 300 s, sin reset

Este módulo es la única fuente de verdad. Todas las ventanas anteriores se expresan como
`Throttle` con su TTL, de modo que el comportamiento observable no cambia pero la
semántica (clave, ventana, reset) queda en un solo sitio auditable.

Diseño:
  • `time.monotonic()` se resuelve en CADA llamada (no se guarda una referencia ligada):
    así los tests que parchean `time.monotonic` siguen controlando el reloj.
  • Lock de threading: los workers REST corren en hilos (`asyncio.to_thread`).
  • `reset(key)` existe explícitamente para el caso de HISTÉRESIS: un throttle de alerta
    no debe silenciar un episodio nuevo de un problema ya recuperado (hallazgo C5t).
"""
from __future__ import annotations

import logging
import threading
import time
from collections import OrderedDict

logger = logging.getLogger(__name__)

DEFAULT_TTL_SECONDS: float = 300.0
DEFAULT_MAXSIZE: int = 2048


class Throttle:
    """Ventana temporal por clave con cota O(1) LRU. `allow()` devuelve True como máximo una vez por TTL y clave."""

    __slots__ = ("_default_ttl", "_maxsize", "_seen", "_lock")

    def __init__(self, default_ttl: float = DEFAULT_TTL_SECONDS, maxsize: int = DEFAULT_MAXSIZE) -> None:
        self._default_ttl = default_ttl
        self._maxsize = maxsize
        self._seen: OrderedDict[str, float] = OrderedDict()
        self._lock = threading.Lock()

    @property
    def seen(self) -> OrderedDict[str, float]:
        """Vista del almacén interno acotado (clave -> timestamp monotónico del último evento)."""
        return self._seen

    def allow(self, key: str, ttl: float | None = None) -> bool:
        """True si la clave lleva más de `ttl` segundos sin emitir (y la marca)."""
        window = self._default_ttl if ttl is None else ttl
        now = time.monotonic()
        with self._lock:
            last = self._seen.get(key)
            if last is not None and (now - last) < window:
                return False
            self._seen[key] = now
            self._seen.move_to_end(key)
            if self._maxsize > 0:
                while len(self._seen) > self._maxsize:
                    self._seen.popitem(last=False)
            return True

    def exceeds(self, key: str, ttl: float | None = None) -> bool:
        """True si la ventana ya venció, SIN consumirla (para chequeos de estado)."""
        window = self._default_ttl if ttl is None else ttl
        with self._lock:
            last = self._seen.get(key)
            return last is None or (time.monotonic() - last) >= window

    def reset(self, key: str | None = None) -> None:
        """
        Limpia la ventana de `key` (o todas).

        Necesario para la HISTÉRESIS: cuando la condición que motivó la alerta desaparece,
        el throttle debe olvidar el episodio para que uno nuevo vuelva a alertar de inmediato.
        """
        with self._lock:
            if key is None:
                self._seen.clear()
            else:
                self._seen.pop(key, None)


def warn_throttled(
    throttle: Throttle,
    key: str,
    message: str,
    ttl: float | None = None,
    log: logging.Logger | None = None,
) -> bool:
    """Emite `message` a WARNING si la ventana de `key` lo permite. Devuelve si emitió."""
    if not throttle.allow(key, ttl):
        return False
    (log or logger).warning(message)
    return True

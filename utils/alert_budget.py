"""
utils/alert_budget.py — Presupuesto GLOBAL de telemetría de red hacia Telegram.

[REMEDIACIÓN 2026-09-10 · decisión del operador sobre el hallazgo B4/D6]

Problema medido: los throttles existentes son **por clave**, y las claves incluyen símbolo y
timeframe (38 símbolos × 2 TFs con TTL 120 s ⇒ hasta 1140 mensajes/hora). El
`TelegramLogHandler` no tenía presupuesto alguno: todo WARNING+ del logger root se convertía
en `AlertItem(priority=2)`, de modo que una tormenta de 429 inundaba el Inbox del operador
(fatiga de alertas: el silenciamiento de lo crítico cuando llega el cisne negro real).

Decisión vinculante del operador: **6-12 mensajes/hora** para telemetría de red.

Invariantes NO negociables (si se rompen, el presupuesto silencia la protección de capital):
  1. NUNCA se presupuesta `CRITICAL` — los avisos de halt por desync (A1) y de congelación
     por DD/atribución (B1) son CRITICAL y deben llegar siempre.
  2. NUNCA se presupuesta un logger ajeno a la telemetría de red — `DD SKIP`, `DD GUARD`,
     `SSOT HYDRATE`, `STRATEGY RISK DB`, `HALT`, `KILL SWITCH` quedan fuera.
  3. Los eventos suprimidos se CONTABILIZAN y se publican agregados en la siguiente emisión
     permitida: se agrega información, no se descarta en silencio.
  4. La decisión se toma en un ÚNICO punto (el handler de Telegram), no en cada logger.warning
     disperso: la consola sigue mostrando todo.
"""
from __future__ import annotations

import logging
import threading
import time

logger = logging.getLogger(__name__)

# ── Presupuesto (decisión del operador: 6-12 mensajes/hora) ─────────────────
BUDGET_PER_HOUR: int = 12
# Ritmo sostenido: 12/h ⇒ 1 ficha cada 300 s (5 min). El cubo arranca con 1 ficha, de modo que
# el ritmo real es "1 cada 5 min" y el techo duro es 12 por hora.
WINDOW_SECONDS: float = 3600.0 / BUDGET_PER_HOUR   # 300 s entre emisiones
BUCKET_CAPACITY: float = 1.0                       # sin ráfagas: no se acumulan fichas

# ── Alcance: SOLO telemetría de red ─────────────────────────────────────────
# El prefijo se compara contra `record.name.split(".")[0]` para tolerar submódulos.
# NOTA: `main` se excluye A PROPÓSITO. El orquestador emite advertencias de watchdog y de
# estado que pueden ser relevantes para la seguridad; su telemetría de red ya está acotada
# por su propio throttle de 300 s. El presupuesto sólo debe cubrir fuentes de ráfaga.
NETWORK_TELEMETRY_LOGGERS: frozenset[str] = frozenset({
    "exchange_client",
    "utils",                     # utils.rate_limiter / utils.fundamental_data
    "scanner",                   # scanner.market_data_service / scanner.signal_engine
    "alerts",                    # alerts.portfolio_manager / alerts.signal_engine
    "ws_client",                 # HyperliquidWSClient reconnect / PONG watchdog warnings
})

# ── Exclusión explícita: protección de capital / resiliencia de red ─────────
# [CORREGIDO tras la re-auditoría adversarial] Antes sólo se excluían por MARCADOR, y avisos de
# protección que no lo llevaban (p. ej. "Circuito L1 analytics ABIERTO por ráfaga o ban WAF",
# "🛡️ [WAF BAN] Bloqueo detectado") se SILENCIABAN con el cubo agotado — justo la información
# que explica por qué el bot dejó de operar. Medido: los 3 mensajes quedaban suprimidos.
# Doble blindaje: (1) nunca se presupuesta nivel >= ERROR, (2) marcadores para WARNING críticos.
CAPITAL_PROTECTION_MARKERS: tuple[str, ...] = (
    "DD SKIP", "DD GUARD", "SSOT HYDRATE", "STRATEGY RISK DB",
    "HALT", "ENTRY HALT", "KILL SWITCH", "SOFT-STOP", "FREEZE",
    "Circuito L1", "CIRCUIT OPEN", "CircuitOpen", "circuit open",
    "WAF BAN", "WAF Ban", "BAN WAF", "abierto por ráfaga",
)


class _TokenBucket:
    """
    Cubo de fichas con ritmo SOSTENIDO: `budget` fichas por hora, sin ráfagas.

    [CORREGIDO tras la re-auditoría adversarial] La versión anterior era una ventana deslizante
    de 300 s con cupo 12, lo que permitía **144 mensajes/hora**: 12 por cada ventana de 5 minutos.
    No cumplía la decisión del operador (6-12/h). Medido con reloj falso: 3600 intentos a 1/s
    ⇒ 144 permitidos. Ahora el ritmo es `budget/3600` fichas por segundo con capacidad 1:
    1 mensaje cada 300 s y techo duro de 12 por hora.
    """

    def __init__(self, budget: int = BUDGET_PER_HOUR, capacity: float = BUCKET_CAPACITY) -> None:
        # [CORREGIDO · Pyrefly] `budget` es int y `capacity` float por anotación: las
        # conversiones eran redundantes (y en Python 3 la división ya devuelve float).
        self.budget = budget
        self.rate = budget / 3600.0             # fichas por segundo
        self.capacity = capacity
        self._tokens = capacity
        self._last = time.monotonic()
        self._suppressed: dict[str, int] = {}
        self._lock = threading.Lock()

    def allow(self) -> bool:
        now = time.monotonic()
        with self._lock:
            self._tokens = min(self.capacity, self._tokens + (now - self._last) * self.rate)
            self._last = now
            if self._tokens >= 1.0:
                self._tokens -= 1.0
                return True
            return False

    def suppress(self, name: str) -> None:
        with self._lock:
            self._suppressed[name] = self._suppressed.get(name, 0) + 1

    def take_summary(self) -> str | None:
        """Devuelve y limpia el resumen de lo suprimido desde la última emisión."""
        with self._lock:
            if not self._suppressed:
                return None
            total = sum(self._suppressed.values())
            detail = ", ".join(
                f"{k}×{v}" for k, v in sorted(self._suppressed.items(), key=lambda kv: -kv[1])[:4]
            )
            self._suppressed.clear()
        return f"🔇 [ALERT BUDGET] {total} eventos de telemetría de red suprimidos (límite {self.budget}/h): {detail}"


_bucket = _TokenBucket()


def is_network_telemetry(logger_name: str, message: str) -> bool:
    """True sólo si el registro es telemetría de red y no protección de capital."""
    if any(marker in message for marker in CAPITAL_PROTECTION_MARKERS):
        return False
    root = (logger_name or "").split(".")[0]
    return root in NETWORK_TELEMETRY_LOGGERS


def should_emit(logger_name: str, level: int, message: str = "") -> bool:
    """
    Decide si un registro puede convertirse en alerta de Telegram.

    Devuelve SIEMPRE True para:
      • level >= ERROR — un ERROR/CRITICAL es un fallo operativo, no telemetría de ráfaga.
        [CORREGIDO] Antes sólo se eximía CRITICAL, y con el cubo agotado se silenciaban ERROR
        reales de resiliencia (p. ej. "Circuito L1 analytics ABIERTO por ráfaga o ban WAF").
      • loggers fuera del alcance de telemetría de red (protección de capital, trades, inbox)
      • mensajes que contienen marcadores de protección de capital o de circuito/WAF
    Para el resto (WARNING de red) aplica el presupuesto sostenido por hora.
    """
    if level >= logging.ERROR:
        return True
    if not is_network_telemetry(logger_name, message):
        return True
    if _bucket.allow():
        return True
    _bucket.suppress((logger_name or "unknown").split(".")[0])
    return False


def summary_line() -> str | None:
    """Resumen agregado de lo suprimido (se adjunta a la siguiente emisión permitida)."""
    return _bucket.take_summary()


def reset_budget() -> None:
    """Reinicia el presupuesto (uso en tests y en arranque limpio)."""
    global _bucket
    _bucket = _TokenBucket()

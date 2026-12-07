import asyncio
import logging
import os
import random
import time

logger = logging.getLogger(__name__)

class RateLimitTimeoutError(Exception):
    """Excepción lanzada cuando una petición excede el tiempo de espera máximo en el rate limiter."""
    pass

import abc
import socket


class RateLimitCoordinator(abc.ABC):
    @abc.abstractmethod
    def acquire(self, tokens: float) -> None:
        pass

class LocalOnlyCoordinator(RateLimitCoordinator):
    def acquire(self, tokens: float) -> None:
        pass

class UdsCoordinator(RateLimitCoordinator):
    def __init__(self, socket_path="/tmp/sofia_rate_limiter.sock"):
        self.socket_path = socket_path
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        
    def _send(self, msg: str):
        try:
            self.sock.sendto(msg.encode(), self.socket_path)
        except Exception:
            pass

    def acquire(self, tokens: float) -> None:
        self._send(f"ACQUIRE {tokens}")

class TokenBucketRateLimiter:
    def __init__(self, rate: float, capacity: float, min_interval: float = 0.0, coordinator: RateLimitCoordinator | None = None, max_queue_size: int = 50):
        """
        rate: número de tokens generados por segundo.
        capacity: capacidad máxima del cubo de tokens para absorber ráfagas.
        min_interval: espaciado mínimo obligatorio (segundos) entre peticiones consecutivas (Anti-Micro-Burst).
        max_queue_size: Límite estricto de peticiones encoladas esperando tokens.
        """
        self.base_rate = rate
        self.rate = rate
        self.capacity = capacity
        self.min_interval = min_interval
        self.tokens = capacity
        self.last_update = time.monotonic()
        self.last_dispatched = 0.0
        self.lock = asyncio.Lock()
        self.coordinator = coordinator or LocalOnlyCoordinator()
        self.max_queue_size = max_queue_size
        self.current_queue = 0
        self.last_429_reported = 0.0  # 🛡️ Centinela de debouncing
        self._last_queue_warn = 0.0   # 🛡️ [REVISIÓN 2] Debouncing del aviso de presión de cola

    def _queue_headroom_threshold(self) -> int:
        """Umbral a partir del cual se avisa de presión de cola (80 % de la capacidad)."""
        return max(1, int(self.max_queue_size * 0.8))

    def _warn_queue_pressure(self, debounce_window: float = 30.0) -> None:
        """Aviso AGREGADO de presión de cola (no uno por petición), con debouncing."""
        now = time.monotonic()
        if now - self._last_queue_warn < debounce_window:
            return
        self._last_queue_warn = now
        logger.warning(
            f"⏳ [RATE LIMITER] Presión de cola: {self.current_queue}/{self.max_queue_size} "
            f"peticiones esperando tokens (tasa={self.rate:.2f} rps). Riesgo de descarte si se "
            f"alcanza el máximo: reducir concurrencia o subir max_queue_size."
        )

    async def report_429(self, debounce_window: float = 10.0) -> None:
        """
        Reduce la tasa a la mitad ante un HTTP 429 con debouncing de 10s.
        Evita colapsar la tasa a 0 cuando múltiples corutinas reciben 429 en la misma ráfaga.
        """
        async with self.lock:
            now = time.monotonic()
            if now - self.last_429_reported < debounce_window:
                return  # Ignorar reportes duplicados dentro de la ventana de debounce
            self.last_429_reported = now
            old_rate = self.rate
            self.rate = max(0.5, self.rate * 0.5)
            # [F0.2 AUDITORÍA FORENSE 2026-09-10] Antes DEBUG ⇒ invisible en producción. Este
            # evento explica la caída ~2× de throughput del bootstrap (2.45 → 5.10 s/activo).
            if self.rate < old_rate:
                logger.warning(f"📉 [RATE LIMITER BACKOFF] 429 registrado: tasa adaptativa reducida de {old_rate:.2f} a {self.rate:.2f} rps.")
            else:
                logger.info(f"📉 [RATE LIMITER BACKOFF] 429 registrado: tasa ya en el piso mínimo ({self.rate:.2f} rps).")

    async def report_success(self) -> None:
        async with self.lock:
            # Enfriamiento mínimo de 60s tras el último 429 antes de re-escalar (+0.02 rps)
            if self.last_429_reported > 0.0 and (time.monotonic() - self.last_429_reported) < 60.0:
                return
            self.rate = min(self.base_rate, round(self.rate + 0.02, 4))

    async def acquire(self, tokens: float = 1.0, timeout: float = 10.0) -> bool:
        """
        Adquiere la cantidad especificada de tokens garantizando tasa sostenida
        y espaciado mínimo no bloqueante entre peticiones (Pacing).

        [REVISIÓN 2 · 2026-09-10] Guardia de HEADROOM contra el descarte silencioso.
        El limitador es ÚNICO para todo el proceso (bootstrap, walk-forward, cron de 15 min,
        refresco de emergencia) y serializa a 0,917 req/s. `sync_ohlcv_worker` ya ocupa ~38 s
        de limitador por ciclo (38 símbolos), así que una ráfaga concurrente puede acercar
        `current_queue` a `max_queue_size=50`; al superarlo, las peticiones se DESCARTABAN con
        un warning fácil de perder entre el ruido. Ahora, cuando la cola supera el umbral de
        headroom, se emite un WARNING agregado (con throttle) que nombra el límite alcanzado,
        de modo que un descarte sea atribuible en lugar de silencioso.
        """
        if self.current_queue >= self._queue_headroom_threshold():
            self._warn_queue_pressure()
        if self.current_queue >= self.max_queue_size:
            logger.error(
                f"⛔ [RATE LIMITER] Petición DESCARTADA: cola al máximo "
                f"({self.current_queue}/{self.max_queue_size}). El gateway está saturado por "
                f"ráfagas concurrentes (bootstrap/walk-forward/cron comparten este limitador)."
            )
            raise RateLimitTimeoutError(f"Rate limit dropped: queue size exceeded {self.max_queue_size}")

        self.current_queue += 1
        try:
            async with self.lock:
                now = time.monotonic()
                
                # 1. Regenerar tokens si ha transcurrido tiempo real
                if now > self.last_update:
                    elapsed = now - self.last_update
                    self.tokens = min(self.capacity, self.tokens + elapsed * self.rate)
                    self.last_update = now
                
                # 2. Calcular tiempo virtual de disponibilidad por tokens
                if self.tokens >= tokens:
                    new_tokens = self.tokens - tokens
                    virtual_token_time = now
                    new_last_update = self.last_update
                else:
                    needed = tokens - self.tokens
                    wait_from_virtual = needed / self.rate
                    virtual_token_time = max(now, self.last_update) + wait_from_virtual
                    new_tokens = 0.0
                    new_last_update = virtual_token_time

                # 3. Aplicar espaciado mínimo (Pacing / Anti-Micro-Bursting)
                virtual_dispatch_time = max(virtual_token_time, self.last_dispatched + self.min_interval)
                total_wait_time = max(0.0, virtual_dispatch_time - now)
                
                if total_wait_time > timeout:
                    logger.warning(
                        f"⏳ [RATE LIMITER] Petición abortada. Tiempo de espera requerido ({total_wait_time:.2f}s) "
                        f"supera el límite de tolerancia ({timeout}s)."
                    )
                    raise RateLimitTimeoutError(
                        f"Rate limit acquire timed out: needed wait {total_wait_time:.2f}s exceeds limit {timeout}s"
                    )
                
                # 3.b [FIX ORDEN DE DESPACHO 2026-09-10] El jitter forma parte del SLOT
                # reservado, por lo que debe commitearse en `last_dispatched`. Antes se sumaba
                # sólo al `sleep`, de modo que dos esperadores podían despertar en orden inverso
                # al de su slot y romper el pacing anti-micro-burst que este limitador garantiza.
                jitter = random.uniform(0.1, 0.5) if total_wait_time > 0 else 0.0

                # Commit transaccional del estado únicamente tras verificar que no excede el timeout
                self.tokens = new_tokens
                self.last_dispatched = virtual_dispatch_time + jitter
                self.last_update = max(new_last_update, virtual_dispatch_time)
                
            # Notificar al coordinador fuera del lock (solo si es remoto/UDS)
            if not isinstance(self.coordinator, LocalOnlyCoordinator):
                try:
                    self.coordinator.acquire(tokens)
                except Exception:
                    pass
                
            # 4. Realizar la espera no bloqueante fuera del lock para permitir encolamiento asíncrono
            if total_wait_time > 0:
                await asyncio.sleep(total_wait_time + jitter)
            return True
        finally:
            self.current_queue -= 1

_RATE = float(os.getenv("HL_RATE_RPS", str(55.0 / 60.0)))
_CAPACITY = float(os.getenv("HL_RATE_CAPACITY", "2.0"))
_MIN_INTERVAL = float(os.getenv("HL_RATE_MIN_INTERVAL", "1.0"))

coordinator_type = os.getenv("HL_RATE_COORDINATOR", "local")
coordinator: RateLimitCoordinator = (
    UdsCoordinator() if coordinator_type == "uds" else LocalOnlyCoordinator()
)

analytics_rate_limiter = TokenBucketRateLimiter(rate=_RATE, capacity=_CAPACITY, min_interval=_MIN_INTERVAL, coordinator=coordinator)
transactional_rate_limiter = TokenBucketRateLimiter(rate=_RATE, capacity=float(os.getenv("HL_TX_CAPACITY", "3.0")), min_interval=0.1, coordinator=coordinator)
global_rate_limiter = analytics_rate_limiter # Retro-compatibilidad para imports heredados

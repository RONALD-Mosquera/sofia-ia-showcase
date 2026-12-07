import asyncio
import inspect
import json
import logging
import os
import random
import time
from typing import Any, cast

import websockets
import websockets.exceptions

from config import HYPERLIQUID_WALLET_ADDRESS
from state_manager import state_manager

# [C2 CERO-I/O HOT PATH FIX] Import elevado al nivel de módulo: evita ~40 lookups/s
# de sys.modules dentro del handler allMids (~1Hz × 40 símbolos en 1 vCPU).
from strategy_params import get_required_timeframes as _get_required_timeframes

logger = logging.getLogger(__name__)

from config import PAPER_TRADE

HYPERLIQUID_WS_URL = "wss://api.hyperliquid-testnet.xyz/ws" if PAPER_TRADE else "wss://api.hyperliquid.xyz/ws"

background_tasks: set[asyncio.Task[Any]] = set()
_last_ws_inbox_alert: float = 0.0  # 🛡️ Throttle WS: limita alertas críticas al Inbox (máx 1 por 60s)
_cached_active_tf: str = "15m"
_last_tf_cache_time: float = 0.0

# 🛡️ [P0-1 FIX 2026-09-10] Vigilancia de la suscripción PRIVADA (webData2).
# El transporte puede estar sano (allMids fluye, pong responde) mientras la suscripción
# privada no entrega NADA — exactamente lo ocurrido el 2026-09-10: 77 min sin un solo
# frame, con el estado L1 refrescándose sólo por el REST de emergencia a 900 s.
#
# 🚨 [MIGRACIÓN 2026-09-10 · incidente del feed privado ROTO] El L1 RETIRÓ `webData2`
# del WebSocket: el servidor responde `{"channel":"error","data":"Error parsing JSON
# into valid websocket request: …"}` a CUALQUIER payload con `type=webData2`, con
# independencia del casing de la dirección (verificado en vivo contra
# wss://api.hyperliquid.xyz/ws con la wallet de producción). Ese mensaje es un error
# GENÉRICO de tipo de suscripción no reconocido: una sonda de control con un tipo
# inventado lo reproduce idénticamente. `webData2` sigue vivo como endpoint REST
# `/info`, pero YA NO es un canal WS válido.
#
# Canales VIGENTES que lo reemplazan (verificados en vivo, entregan frames):
#   • webData3           → userState (cumLedger, serverTime, agentAddress…)
#   • clearinghouseState → POSICIONES + marginSummary  ⇒ fuente de la salud del feed
#   • openOrders         → lista de órdenes
# ⚠️ Este fallo NO era detectable con los tests previos: inyectaban frames SINTÉTICOS en
# `_handle_message` y nunca hablaban con el servidor. Ver `tests/integration/
# test_l1_ws_contract.py`, que cierra ese agujero en CI.
_PRIVATE_CHANNELS: tuple[dict, ...] = (
    {"type": "webData3"},
    {"type": "clearinghouseState"},
    {"type": "openOrders"},
)
# Tipos cuyo `subscriptionResponse` acredita que el feed de estado privado va a fluir.
# `webData2` se mantiene por compatibilidad con despliegues antiguos que aún lo reciban.
_PRIVATE_CHANNEL_TYPES: frozenset[str] = frozenset(
    {c["type"] for c in _PRIVATE_CHANNELS} | {"webData2"}
)

_PRIVATE_FRAME_FIRST_GRACE: float = 60.0    # margen para el snapshot inicial tras suscribir
_PRIVATE_FRAME_STALE_ALERT: float = 180.0   # mudo tras haber recibido frames ⇒ alerta
_PRIVATE_FRAME_ALERT_THROTTLE: float = 300.0
# [DEUDA TÉCNICA declarada] Los nombres `_WEBDATA2_*`/`webdata2_*` se conservan como
# ALIAS para no romper la telemetría ni los tests existentes. El transporte ya no usa
# webData2: renombrar a `private_*` en un commit aparte, sin cambio de comportamiento.
_WEBDATA2_FIRST_FRAME_GRACE: float = _PRIVATE_FRAME_FIRST_GRACE
_WEBDATA2_STALE_ALERT: float = _PRIVATE_FRAME_STALE_ALERT
_WEBDATA2_ALERT_THROTTLE: float = _PRIVATE_FRAME_ALERT_THROTTLE

def start_background_task(coro):
    task = asyncio.create_task(coro)
    background_tasks.add(task)
    def _handle_task_result(t: asyncio.Task):
        background_tasks.discard(t)
        try:
            t.result()
        except asyncio.CancelledError:
            pass
        except websockets.exceptions.ConnectionClosed:
            # [F4] Esperado durante reconexiones: logueado en debug en _receiver_loop y gestionado en _main_loop.
            # No debe reportarse como CRASH (falso positivo que enmascara crashes reales).
            pass
        except Exception as e:
            logger.error(f"❌ [BACKGROUND TASK CRASH] Tarea falló sin control: {e}", exc_info=True)
    task.add_done_callback(_handle_task_result)
    return task


def is_nominal_ws_closure(e: websockets.exceptions.ConnectionClosed) -> bool:
    """Determina si el cierre de WS fue nominal (código 1000 o expiración de sesión por gateway)."""
    return (e.code == 1000) or (bool(e.reason) and "expired" in e.reason.lower())


class HyperliquidWSClient:

    # 🛡️ [P0-1 FIX 2026-09-10] Telemetría de frescura de la suscripción privada.
    # Declarada TAMBIÉN a nivel de CLASE (no sólo en __init__) para que cualquier instancia
    # —incluidas las creadas con `object.__new__` en tests o en rehidrataciones— disponga
    # siempre de los contadores y el handler nunca caiga por un AttributeError.
    _connected_at: float = 0.0
    _last_webdata2_at: float = 0.0
    _webdata2_frames: int = 0          # frames webData2 de la conexión ACTUAL
    _webdata2_frames_total: int = 0    # acumulado del proceso (observabilidad)
    _last_sub_ack_at: float = 0.0
    _last_desync_alert_at: float = 0.0
    _sub_ack_seen: bool = False
    # [MIGRACIÓN 2026-09-10] Frescura por componente + contadores del feed privado nuevo.
    _last_private_frame_at: float = 0.0    # CUALQUIER frame privado ⇒ LATIDO (vs. calidad)
    _last_chs_at: float = 0.0              # último clearinghouseState COMPLETO
    _last_orders_at: float = 0.0           # última lista de órdenes completa
    _private_subs_ok: int = 0              # acks REALES de canales privados
    _sub_rejections: int = 0               # rechazos consecutivos del canal `error`
    _full_snapshot_frames: int = 0         # frames que acreditan libro COMPLETO
    _partial_snapshot_frames: int = 0      # frames compuestos con caché
    _pong_missed: int = 0
    _ever_connected: bool = False
    _last_unexpected_close_warn_at: float = 0.0
    _last_unexpected_close_code: int | None = None

    def __init__(self):
        self.url = HYPERLIQUID_WS_URL
        self.wallet = os.getenv("HYPERLIQUID_WALLET_ADDRESS") or os.getenv("HL_WALLET_ADDRESS") or HYPERLIQUID_WALLET_ADDRESS
        self.running = False
        self.ws = None
        self._subscribed_coins = set()
        self._subscribed_candles = set()
        self.ws_latency_ms = 0.0
        self.last_ping_time = None
        self.pong_received = asyncio.Event()
        # [P0-1 FIX 2026-09-10] Telemetría de frescura de la suscripción privada.
        self._connected_at: float = 0.0
        self._last_webdata2_at: float = 0.0
        self._webdata2_frames: int = 0          # frames webData2 de la conexión ACTUAL
        self._webdata2_frames_total: int = 0    # acumulado del proceso (observabilidad)
        self._last_sub_ack_at: float = 0.0
        self._last_desync_alert_at: float = 0.0
        self._sub_ack_seen: bool = False
        # [MIGRACIÓN 2026-09-10] Estado de composición de canales privados.
        self._last_private_frame_at: float = 0.0
        self._last_chs_at: float = 0.0
        self._last_orders_at: float = 0.0
        self._private_subs_ok: int = 0
        self._sub_rejections: int = 0
        self._full_snapshot_frames: int = 0
        self._partial_snapshot_frames: int = 0
        self._pong_missed: int = 0
        self._ever_connected: bool = False
        self._last_unexpected_close_warn_at: float = 0.0
        self._last_unexpected_close_code: int | None = None

    def _private_feed_ok_within(self, ref: float, max_age: float) -> bool:
        """
        [MIGRACIÓN 2026-09-10] ¿Es `ref` una observación suficientemente reciente?

        Se usa con `ref=0.0` (nunca observado) ⇒ False. Cierra la ventana en la que un
        frame de `openOrders` recién llegado se combinaba con una foto de posiciones
        ARRANCADA POR REST minutos atrás y se etiquetaba como libro completo.
        """
        if not ref:
            return False
        return (time.perf_counter() - ref) <= max_age

    async def start(self):
        """Arranca el bucle del WebSocket en segundo plano con reconexión."""
        self.running = True
        start_background_task(self._main_loop())

    async def stop(self):
        self.running = False
        if self.ws:
            await self.ws.close()

    async def _receiver_loop(self, ws: Any) -> None:
        """Bucle receptor ejecutándose en segundo plano para procesar los mensajes entrantes sin bloquear."""
        try:
            while self.running and self.ws == ws:
                msg = await ws.recv()
                await self._handle_message(msg)
        except websockets.exceptions.ConnectionClosed as e:
            logger.debug(
                f"🔌 [WS L1] Conexión cerrada en el bucle receptor (Código {e.code}: {e.reason or ''}). "
                "Re-propagando para reconexión..."
            )
            raise e
        except Exception as e:
            if self.running and self.ws == ws:
                logger.error(f"❌ [WS L1 ERROR] Error inesperado en el bucle receptor: {e}")
                raise e

    async def _main_loop(self):
        backoff = 1.0
        while self.running:
            try:
                logger.info(f"🚀 [WS L1] Conectando a Hyperliquid WebSocket en {self.url}...")
                # Aumentar max_queue para tolerar ráfagas masivas de respuestas iniciales
                # Desactivar pings a nivel TCP (ping_interval=None) para delegar al heartbeat JSON y evitar conflictos con el WAF
                async with websockets.connect(self.url, max_queue=2**16, ping_interval=None, ping_timeout=None) as ws:
                    self.ws = ws
                    # 🚨 [MIGRACIÓN 2026-09-10 · backoff ACK-GATED] AQUÍ estaba `backoff = 1.0`.
                    # Se reseteaba al ABRIR el socket —antes de saber si la suscripción privada
                    # funciona—, así que el cierre posterior del watchdog heredaba SIEMPRE 1.0 y
                    # la curva 1→2→4→60 s era matemáticamente inalcanzable en esa ruta de fallo.
                    # MEDIDO en el incidente: 3 reconexiones consecutivas "Reintentando en 1.0s"
                    # ⇒ ~1.416 ciclos/día contra el L1 sin backoff real.
                    # El reset ahora vive en `_handle_message` (channel == subscriptionResponse)
                    # y SOLO se concede si el servidor confirma un canal privado.
                    # [P0-1 FIX] Reset del reloj de frescura del feed privado en cada conexión.
                    self._connected_at = time.perf_counter()
                    _connected_since = time.monotonic()
                    self._last_webdata2_at = 0.0
                    self._last_private_frame_at = 0.0
                    self._last_chs_at = 0.0
                    self._last_orders_at = 0.0
                    self._webdata2_frames = 0
                    self._sub_ack_seen = False
                    self._private_subs_ok = 0
                    self._sub_rejections = 0
                    self._pong_missed = 0
                    sub_log = logger.debug if self._ever_connected else logger.info
                    sub_log("✅ [WS L1] ¡Conexión WebSocket con Hyperliquid establecida con éxito!")
                    
                    # 1. Iniciar el bucle receptor inmediatamente para liberar la cola TCP
                    receiver_task = start_background_task(self._receiver_loop(ws))
                    ping_task: Any = None
                    try:
                        # 2. Warm-up Ping inmediato
                        sub_log("💓 [WS L1] Enviando Warm-up Ping inicial...")
                        self.last_ping_time = time.perf_counter()
                        await ws.send(json.dumps({"method": "ping"}))

                        # 3. Tarea de heartbeat / ping (lanzamiento temprano)
                        ping_task = start_background_task(self.heartbeat_daemon())

                        # 4. Suscripción PRIVADA a los canales VIGENTES del L1.
                        # `webData2` fue RETIRADO del WebSocket: el servidor lo rechaza con un error
                        # genérico de parseo. Ver el bloque de documentación en la cabecera del módulo.
                        if self.wallet:
                            user = self.wallet          # checksummed: el propio servidor normaliza el eco
                            for _sub in _PRIVATE_CHANNELS:
                                sub = {**_sub, "user": user}
                                sub_log(f"📝 [WS L1] Suscribiendo a {sub['type']} para la wallet: {user}")
                                await ws.send(json.dumps({"method": "subscribe", "subscription": sub}))
                                await asyncio.sleep(0.05)
                        else:
                            logger.warning("⚠️ [WS L1] No hay wallet configurada. Saltando suscripción privada.")

                        # 4.5. Suscribirse a allMids para el Anti-Mecha Time-in-Zone
                        sub_log("⚡ [WS L1] Suscribiendo a allMids para latencia submilisegundo en Anti-Mecha...")
                        await ws.send(json.dumps({
                            "method": "subscribe",
                            "subscription": {
                                "type": "allMids"
                            }
                        }))
                        await asyncio.sleep(0.05)

                        # 🛡️ [BACKOFF ACK-GATED] Ventana de confirmación: si tras ella NINGÚN canal
                        # privado fue confirmado, el fallo es PERSISTENTE (canal retirado o wallet
                        # inválida) y re-martillear cada 1 s no arregla nada: se conserva el backoff
                        # para que la curva exponencial actúe de verdad.
                        if self.wallet:
                            await asyncio.sleep(0.75)
                            if self._private_subs_ok > 0:
                                self._ever_connected = True
                                logger.info(
                                    f"✅ [WS L1] {self._private_subs_ok} canal(es) privado(s) confirmado(s); "
                                    f"el backoff ({backoff:.1f}s) solo se reiniciará tras >=60s continuos."
                                )
                            else:
                                logger.error(
                                    f"🚨 [WS L1] NINGÚN canal privado confirmado por el servidor. "
                                    f"NO se reinicia el backoff (se conserva en {backoff:.1f}s y escala): "
                                    f"el estado L1 seguiría alimentándose sólo por REST."
                                )
                                if ws:
                                    await ws.close()

                        # 5. Omitir suscripción masiva a activeAssetCtx y candle para evitar flood L2.
                        # Se utiliza REST de forma híbrida para el mercado y WS para el feed privado L1.

                        # Esperamos a que la tarea del receptor finalice (ej: desconexión)
                        await receiver_task
                    finally:
                        tasks_to_stop = [t for t in (receiver_task, ping_task) if t is not None]
                        for t in tasks_to_stop:
                            if hasattr(t, "cancel") and (not hasattr(t, "done") or not t.done()):
                                t.cancel()
                        awaitables = [t for t in tasks_to_stop if inspect.isawaitable(t)]
                        if awaitables:
                            await asyncio.gather(*awaitables, return_exceptions=True)
                        session_duration = time.monotonic() - _connected_since
                        if session_duration >= 60.0 and (not self.wallet or self._private_subs_ok > 0):
                            backoff = 1.0
            except websockets.exceptions.ConnectionClosed as e:
                is_nominal = is_nominal_ws_closure(e)
                if is_nominal:
                    delay = random.uniform(1.0, 2.5)
                    logger.info(f"🔌 [WS L1] Desconexión nominal por expiración de sesión L1 (Código {e.code}: {e.reason or 'Expired'}). Reconectando en {delay:.2f}s...")
                    backoff = 1.0
                    await asyncio.sleep(delay)
                else:
                    jittered_backoff = max(1.0, random.uniform(0.5, 1.5) * backoff)
                    now_mono = time.monotonic()
                    is_dup_close = (
                        self._last_unexpected_close_code == e.code
                        and (now_mono - self._last_unexpected_close_warn_at) < 60.0
                    )
                    if is_dup_close:
                        logger.debug(
                            f"⚠️ [WS L1] Conexión cerrada inesperadamente (Código {e.code}: {e.reason}). "
                            f"Reintentando en {jittered_backoff:.2f}s..."
                        )
                    else:
                        self._last_unexpected_close_code = e.code
                        self._last_unexpected_close_warn_at = now_mono
                        logger.warning(
                            f"⚠️ [WS L1] Conexión cerrada inesperadamente (Código {e.code}: {e.reason}). "
                            f"Reintentando en {jittered_backoff:.2f}s..."
                        )
                    await asyncio.sleep(jittered_backoff)
                    backoff = min(backoff * 2, 60.0)

            except Exception as e:
                # [F4/F5 FORENSIC FIX] Full Jitter calculado antes del log para reflejar el sleep real
                jittered_backoff = max(1.0, random.uniform(0.5, 1.5) * backoff)
                err_str = str(e).lower()
                if getattr(e, 'status_code', None) in (502, 504) or "502" in err_str or "504" in err_str or "bad gateway" in err_str:
                    logger.error(f"❌ [WS L1 GATEWAY] Nginx rechazó la conexión ({type(e).__name__}). Reintentando en {jittered_backoff:.2f}s... (Sin volcado HTML)")
                elif isinstance(e, (TimeoutError, OSError)):
                    logger.error(f"❌ [WS L1 NETWORK] Fallo de red/timeout ({type(e).__name__}: {e}). Reintentando en {jittered_backoff:.2f}s...")
                    logger.debug("Detalle traceback WS L1 network:", exc_info=True)
                else:
                    logger.error(f"❌ [WS L1 ERROR] Fallo en la conexión WebSocket: {e}. Reintentando en {jittered_backoff:.2f}s...", exc_info=True)
                await asyncio.sleep(jittered_backoff)
                backoff = min(backoff * 2, 60.0)



    async def _check_private_feed_freshness(self) -> bool:
        """
        [P0-1 FIX 2026-09-10] Discrimina los DOS fallos posibles del feed privado:

          1) NUNCA llegó un frame tras el periodo de gracia ⇒ la suscripción está ROTA
             (rechazada o silenciada) ⇒ devolver True para RECICLAR la conexión: el
             `_main_loop` reconecta, re-suscribe y aplica backoff.
          2) Llegaron frames pero el feed lleva >180 s mudo ⇒ mercado tranquilo o feed
             degradado ⇒ ALERTA CRITICAL con throttle, SIN reconectar (reconectar no
             aportaría y podría provocar tormentas de reconexión).

        Devuelve True sólo en el caso (1).
        """
        if not getattr(self, "wallet", ""):
            return False  # sin wallet no hay suscripción privada que vigilar

        now = time.perf_counter()
        # [MIGRACIÓN 2026-09-10] La LIVENESS se mide con CUALQUIER frame privado
        # (`_last_private_frame_at`), no sólo con los que acreditan libro completo: un feed
        # que entrega `openOrders` cada segundo está VIVO aunque su snapshot venga compuesto.
        # La CALIDAD (que el halt pueda levantarse) se mide aparte en `_last_webdata2_at`.
        if self._private_frames_this_conn() == 0:
            elapsed = now - self._connected_at
            if elapsed > _PRIVATE_FRAME_FIRST_GRACE:
                # [REMEDIACIÓN · C3h/H4] `_last_sub_ack_at` era un atributo write-only: se
                # rellenaba en cada ack y NADIE lo leía. Ahora forma parte del diagnóstico, que
                # es donde aporta valor (distingue "el servidor no confirmó" de "confirmó y no
                # llegó ningún frame").
                ack_age = (now - self._last_sub_ack_at) if self._last_sub_ack_at > 0 else -1.0
                logger.critical(
                    f"🚨 [WS L1] {elapsed:.0f}s sin un solo frame PRIVADO desde la conexión "
                    f"(acks_privados={self._private_subs_ok}, ack_recibido={self._sub_ack_seen}, "
                    f"ack_hace={ack_age:.0f}s). "
                    f"Canales {sorted(_PRIVATE_CHANNEL_TYPES)} sin entregar: feed privado ROTO."
                )
                return True
            return False

        stale = now - self._last_private_frame_at
        if stale > _PRIVATE_FRAME_STALE_ALERT and (now - self._last_desync_alert_at) >= _PRIVATE_FRAME_ALERT_THROTTLE:
            self._last_desync_alert_at = now
            logger.critical(
                f"🚨 [WS L1] Feed privado mudo por {stale:.0f}s (frames conexión="
                f"{self._webdata2_frames}, total={self._webdata2_frames_total}, "
                f"completos={self._full_snapshot_frames}, compuestos={self._partial_snapshot_frames}). "
                f"El estado L1 sólo se refresca por el REST de emergencia."
            )
        return False

    def _private_frames_this_conn(self) -> int:
        """Frames privados recibidos en la conexión ACTUAL (liveness, sin juicio de calidad)."""
        return int(getattr(self, "_webdata2_frames", 0) or 0)

    async def heartbeat_daemon(self):
        """Envía un ping cada 15 segundos, mide la latencia y reconecta tras 2 timeouts consecutivos."""
        while self.running and self.ws:
            try:
                await asyncio.sleep(15.0)
                if not self.ws:
                    continue

                # 🛡️ [P0-1 FIX] Vigilancia del feed privado en cada tick de keep-alive.
                if await self._check_private_feed_freshness():
                    if self.ws:
                        await self.ws.close()  # propaga ConnectionClosed → reconexión con backoff
                    break

                self.pong_received.clear()
                self.last_ping_time = time.perf_counter()
                
                await self.ws.send(json.dumps({"method": "ping"}))
                logger.debug("💓 [WS L1] Heartbeat Ping (Keep-Alive) enviado.")
                
                try:
                    await asyncio.wait_for(self.pong_received.wait(), timeout=10.0)
                    self._pong_missed = 0
                except TimeoutError:
                    self._pong_missed += 1
                    logger.warning(
                        f"⚠️ [WS L1 WARNING] Watchdog: PONG timeout # {self._pong_missed}/2 (10s)."
                    )
                    if self._pong_missed >= 2:
                        logger.warning("⚠️ [WS L1 WARNING] Watchdog: 2 timeouts consecutivos de PONG. Asumiendo conexión zombie.")
                        if self.ws:
                            await self.ws.close()
                        break
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"❌ [WS L1 ERROR] Fallo en bucle de heartbeat: {e}")

    async def _handle_message(self, message: str):
        try:
            # 🛡️ ANTI-STRANGULATION: En 1 vCPU, json.loads de payloads de 5-15KB (allMids) toma ~20µs.
            # Delegar a un hilo solo para payloads gigantescos (>64KB) previene overhead de context-switch.
            if len(message) > 65536:
                data = await asyncio.to_thread(json.loads, message)
            else:
                data = json.loads(message)
            channel = data.get("channel")
            if not channel:
                return

            if channel == "subscriptionResponse":
                # 🛡️ [P0-1 FIX 2026-09-10] El ack se descartaba sin validar: una suscripción
                # RECHAZADA era indistinguible de una aceptada, y de un feed simplemente mudo.
                payload = data.get("data")
                subscription = (payload or {}).get("subscription") or {}
                sub_type = subscription.get("type")
                self._last_sub_ack_at = time.perf_counter()
                self._sub_ack_seen = True
                if not payload or not sub_type:
                    logger.error(f"❌ [WS L1] Suscripción NO confirmada por el servidor: {data}")
                else:
                    # 🚨 [MIGRACIÓN 2026-09-10 · BACKOFF ACK-GATED] El ack de un canal PRIVADO
                    # es la ÚNICA prueba de que el feed de estado va a fluir. Sólo el ack privado
                    # habilita el reset del backoff en `_main_loop`.
                    if sub_type in _PRIVATE_CHANNEL_TYPES:
                        self._private_subs_ok += 1
                        self._sub_rejections = 0
                    ack_log = logger.debug if self._ever_connected else logger.info
                    ack_log(f"✅ [WS L1] Suscripción confirmada por el servidor: {sub_type}")
                return

            if channel == "error":
                # 🛡️ [P0-1 FIX 2026-09-10] Hyperliquid reporta los rechazos de suscripción por
                # este canal; antes caía al final del if/elif y se perdía sin dejar rastro.
                logger.error(f"❌ [WS L1] Error reportado por el servidor WebSocket: {data.get('data')}")
                # 🚨 [MIGRACIÓN 2026-09-10] Un rechazo de suscripción es un fallo PERSISTENTE
                # (canal retirado / wallet inválida), no un parpadeo de red: cerrar la conexión
                # tras 2 rechazos consecutivos para que el backoff exponencial actúe de verdad.
                self._sub_rejections += 1
                if self._sub_rejections >= 2 and self.ws:
                    logger.critical(
                        f"🚨 [WS L1] {self._sub_rejections} errores de suscripción consecutivos: "
                        f"cerrando la conexión para forzar backoff exponencial real "
                        f"(antes: reconexión perpetua cada ~61 s)."
                    )
                    await self.ws.close(code=1011, reason="private subscription rejected")
                return

            if channel == "pong":
                self._pong_missed = 0
                if self.last_ping_time is not None:
                    latency = (time.perf_counter() - self.last_ping_time) * 1000.0
                    self.ws_latency_ms = latency
                    self.pong_received.set()
                    if latency > 1000.0:
                        logger.warning(f"⚠️ [WS L1 LATENCY WARNING] Elevada latencia de red L1 detectada: {latency:.2f} ms")
                    else:
                        logger.debug(f"💓 [WS L1] Latencia L1: {latency:.2f} ms")
                else:
                    self.pong_received.set()
                return

            elif channel in _PRIVATE_CHANNEL_TYPES:
                # ══════════════════════════════════════════════════════════════════════════
                # [MIGRACIÓN 2026-09-10] Feed privado MULTI-CANAL con composición atómica.
                #
                # El L1 retiró `webData2` (que traía clearinghouseState + openOrders en UN
                # mensaje). Los canales vigentes los separan, así que se COMPONEN:
                #   webData3 / clearinghouseState → posiciones + marginSummary (snapshot)
                #   openOrders                    → lista de órdenes
                # Regla de oro: NUNCA degradar a vacío. Si el canal no trae una parte, ésta
                # se toma de la caché de `state_manager` en vez de sobreescribirla con [].
                #
                # ⚠️ CRÍTICO PARA EL HALT: una foto compuesta se etiqueta `webdata2_partial`
                # y NO acredita salud del feed. Sólo `l1_ws_full` —ambas partes observadas
                # por WS y vigentes— cuenta para levantar el halt de entradas. Sin esta
                # distinción, un frame de `openOrders` combinado con posiciones viejas
                # levantaría la protección con datos incompletos; y si TODO se etiquetase
                # `partial` "por prudencia", el halt NO se levantaría jamás (inoperancia
                # silenciosa). Ambos modos de fallo están cubiertos por tests.
                # ══════════════════════════════════════════════════════════════════════════
                self._last_private_frame_at = time.perf_counter()
                self._webdata2_frames += 1
                self._webdata2_frames_total += 1
                payload = data.get("data", {}) or {}

                # Caché atómica: posiciones/órdenes/equity de la MISMA generación de estado.
                _snap = await state_manager.get_l1_snapshot()
                _cached_positions = list(_snap.get("positions") or [])
                _cached_orders = list(_snap.get("open_orders") or [])
                _cached_active = set(_snap.get("active_bases") or set())

                # ── 1. Extraer posiciones + marginSummary (webData2 y clearinghouseState traen
                #       el bloque de forma directa; webData3 puede anidarlo bajo 'clearinghouseState')
                chs: dict[str, Any]
                if channel == "openOrders":
                    chs = {}
                elif channel == "webData3":
                    raw_chs = payload.get("clearinghouseState")
                    chs = raw_chs if isinstance(raw_chs, dict) else {}
                else:  # webData2 | clearinghouseState
                    raw_chs = payload.get("clearinghouseState")
                    chs = raw_chs if isinstance(raw_chs, dict) else (payload if isinstance(payload, dict) else {})


                # Un bloque sólo cuenta como OBSERVADO si trae marginSummary (aunque esté vacío):
                # distingue "no vino el componente" de "cuenta sin posiciones".
                _have_chs_field = isinstance(chs.get("marginSummary"), dict)

                if _have_chs_field:
                    raw_positions = []
                    active_bases = set()
                    for pos_item in chs.get("assetPositions", []) or []:
                        if not isinstance(pos_item, dict):
                            continue
                        pos = pos_item.get("position", pos_item)
                        if not isinstance(pos, dict):
                            continue
                        coin = pos.get("coin")
                        if not coin:
                            continue
                        try:
                            szi = float(pos.get("szi", 0.0))
                        except (TypeError, ValueError):
                            szi = 0.0
                        if abs(szi) > 0.0:
                            raw_positions.append(pos)
                            active_bases.add(coin)
                    self._last_chs_at = time.perf_counter()
                else:
                    # Composición: se conserva la última foto conocida (NUNCA []).
                    raw_positions = _cached_positions
                    active_bases = _cached_active

                # ── 2. Órdenes abiertas
                # El payload viene de la RED: se valida con isinstance en lugar de confiar en
                # el tipo. `payload.get(...)` es `Any`, así que sin esta guardia el tipo
                # declarado sería `Any | None` y podría inyectar None en el estado L1
                # (Pyrefly: bad-argument-type en `update_l1_state`). La validación es RUNTIME,
                # no una aserción de tipo: es la defensa correcta contra un cambio de contrato.
                _orders_raw = (payload.get("orders", []) if channel == "openOrders"
                               else payload.get("openOrders"))
                if isinstance(_orders_raw, list):
                    raw_open_orders: list[Any] = _orders_raw
                    self._last_orders_at = time.perf_counter()
                else:
                    # Composición: se conserva la última lista conocida (NUNCA []).
                    raw_open_orders = cast(list[Any], _cached_orders or [])

                # ── 3. Balance/equity/flotante a partir del marginSummary
                # [REVISIÓN 3] Se acepta `unrealizedPnl` (camelCase, esquema Hyperliquid) y su
                # variante snake_case por si el canal cambia de contrato, pero se resuelve UNA
                # sola vez por frame y se aplica a todas las posiciones: mezclar ambas claves
                # dentro del mismo frame sólo podía producir sumas parciales silenciosas.
                _pnl_attr = "unrealizedPnl" if any("unrealizedPnl" in p for p in raw_positions) else "unrealized_pnl"
                total_floating_pnl = 0.0
                for pos in raw_positions:
                    try:
                        total_floating_pnl += float(pos.get(_pnl_attr, 0.0) or 0.0)
                    except (TypeError, ValueError):
                        continue

                if _have_chs_field:
                    try:
                        equity = float((chs.get("marginSummary") or {}).get("accountValue", 0.0) or 0.0)
                    except (TypeError, ValueError):
                        equity = 0.0
                    balance = equity - total_floating_pnl
                else:
                    equity = float(_snap.get("account_state", {}).get("equity", 0.0) or 0.0)
                    balance = float(_snap.get("account_state", {}).get("balance", 0.0) or 0.0)

                # ── 4. Clasificación de la fuente (SSOT del halt): libro COMPLETO vs compuesto.
                # Condición de libro completo: la snapshot de posiciones/margen es de ESTE frame
                # Y la lista de órdenes proviene de un snapshot openOrders observado en la conexión
                # actual (openOrders es event-driven y puede silenciar >180s sin órdenes nuevas).
                _orders_observed_this_conn = (
                    self._last_orders_at > 0.0 and self._last_orders_at >= self._connected_at
                )
                _orders_fresh = _orders_observed_this_conn or self._private_feed_ok_within(
                    self._last_orders_at, _PRIVATE_FRAME_STALE_ALERT
                )
                _orders_from_this_frame = isinstance(_orders_raw, list)

                if _have_chs_field and (_orders_from_this_frame or _orders_fresh):
                    l1_source = "l1_ws_full"
                    self._full_snapshot_frames += 1
                    self._last_webdata2_at = time.perf_counter()
                else:
                    # Composición con caché (o snapshot ausente): estado VIVO pero NO acreditable.
                    l1_source = "webdata2_partial"
                    self._partial_snapshot_frames += 1
                    logger.debug(
                        f"🔶 [WS L1] Frame {channel} COMPUESTO (chs={_have_chs_field}, "
                        f"orders_frame={_orders_from_this_frame}, orders_fresh={_orders_fresh}): "
                        f"no acredita salud del feed privado."
                    )

                # 5. Actualización atómica del state_manager (método encapsulado)
                await state_manager.update_l1_state(
                    positions=raw_positions,
                    open_orders=raw_open_orders,
                    account_state={
                        "balance": balance,
                        "equity": equity,
                        "floating_pnl": total_floating_pnl,
                    },
                    active_bases=active_bases,
                    source=l1_source,
                )
                
            elif channel == "allMids":
                payload = data.get("data", {})
                mids = payload.get("mids", {})
                if not mids:
                    # [FASE 4] Contrato drift: allMids sin dict 'mids' — no sobrescribir caché.
                    logger.warning("⚠️ [WS L1] Mensaje allMids sin dict 'mids'. Posible cambio de contrato de API. Ignorando.")
                else:
                    # Convert to our tickers format: {symbol: {'last': price, 'close': price}}
                    formatted_mids = {}
                    for coin, price_str in mids.items():
                        try:
                            p = float(price_str)
                            formatted_mids[coin] = {'last': p, 'close': p}
                        except ValueError:
                            continue

                    if formatted_mids:
                        # 1. Actualizar caché de tickers (filtra por ACTIVE_UNIVERSE, adquiere lock atómico)
                        await state_manager.update_tickers(formatted_mids)

                        # ──────────────────────────────────────────────────────────────────
                        # 2. [HÍBRIDO RAM+WS] Actualizar la vela en curso en el OHLCV RAM
                        #    para cada activo que ya tiene historial cargado (ohlcv_data).
                        #    Cero-I/O: la actualización ocurre bajo _lock atómico sin REST.
                        #    El Doberman y el Circuit Breaker ven precio actualizado cada ~1s.
                        #    El sync_ohlcv_worker reconcilia el volumen exacto al cierre de vela.
                        # ──────────────────────────────────────────────────────────────────
                        if state_manager.ohlcv_data:
                            # [C2] Usa el timeframe en caché con TTL de 60s — cero overhead en hot path (1Hz)
                            global _cached_active_tf, _last_tf_cache_time
                            _now_sec = time.time()
                            if _now_sec - _last_tf_cache_time > 60.0:
                                _cached_active_tf = (_get_required_timeframes() or ["15m"])[0]
                                _last_tf_cache_time = _now_sec
                            _active_tf = _cached_active_tf
                            price_map = {
                                coin: price_data.get("last", 0.0) or 0.0
                                for coin, price_data in formatted_mids.items()
                                if (price_data.get("last", 0.0) or 0.0) > 0 and coin in state_manager.ohlcv_data
                            }
                            if price_map:
                                try:
                                    await state_manager.update_candles_batch_from_ws(price_map, _active_tf)
                                except Exception as e:
                                    logger.error(f"❌ [WS] Fallo en update_candles_batch_from_ws: {e}", exc_info=True)

        except Exception as e:
            # Blindaje total contra JSON malformado o cambios de contrato de API
            logger.error(f"⚠️ [WS L1 PARSE ERROR] Error procesando mensaje de Hyperliquid: {e}", exc_info=True)
            # 🚨 ALERTA CRÍTICA: Error persistente de parse es señal de stream corrupto.
            # Se escala al Inbox con throttle de 60s para no inundar la DB.
            global _last_ws_inbox_alert
            import time as _time
            now = _time.time()
            if now - _last_ws_inbox_alert > 60:
                _last_ws_inbox_alert = now
                try:
                    from alerts.portfolio_manager import portfolio_manager as _pm
                    start_background_task(
                        asyncio.to_thread(
                            _pm.save_inbox_message,
                            "🚨 STREAM CORRUPTO WS L1 — ERROR DE PARSE",
                            f"Error procesando mensaje del WebSocket de Hyperliquid: {e}. "
                            f"Puede indicar un cambio de contrato de API o stream masivamente corrupto."
                        )
                    )
                except Exception as inbox_err:
                    logger.error(f"[INBOX ALERT] No se pudo enviar alerta de WS parse error al Inbox: {inbox_err}")

hl_ws_client = HyperliquidWSClient()

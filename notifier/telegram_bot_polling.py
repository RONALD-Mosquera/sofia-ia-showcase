import asyncio
import inspect
import logging
import math
from typing import Any

import httpx

import config
from notifier.telegram_notifier import _queue, format_telegram_alert

logger = logging.getLogger(__name__)
_TELEGRAM_TIMEOUT = httpx.Timeout(10.0, connect=5.0)


def _should_send_alert(item: Any) -> bool:
    """Evalúa si el ítem de alerta cumple los filtros de prioridad/categoría activos."""
    if getattr(config, "ALERT_MODE", "live").lower() != "live":
        return False
    if item.priority == 1 and config.TELEGRAM_ERROR_ALERTS_ENABLED:
        return True
    if item.priority == 2 and config.TELEGRAM_SENTINEL_ALERTS_ENABLED:
        return True
    if item.priority == 3 and config.TELEGRAM_NOTIFICATIONS_ENABLED:
        return True
    if item.category == "SECURITY" and config.TELEGRAM_SECURITY_ALERTS_ENABLED:
        return True
    return bool(item.category == "TRADE" and config.TELEGRAM_TRADES_ALERTS_ENABLED)


def _extract_retry_after(response: httpx.Response) -> int:
    """Extrae el tiempo de espera Retry-After de una respuesta HTTP 429 de Telegram."""
    try:
        return int(response.json().get("parameters", {}).get("retry_after", 5))
    except Exception:
        header_val = response.headers.get("Retry-After", "")
        try:
            return math.ceil(float(header_val))
        except (ValueError, TypeError):
            return 5


async def _send_telegram_message_with_retry(
    client: httpx.AsyncClient, url: str, chat_id: str | int, text: str, max_retries: int = 3
) -> bool:
    """Envía un mensaje a Telegram con backoff exponencial ante timeouts o fallos de red."""
    payload = {"chat_id": chat_id, "text": text, "parse_mode": "HTML"}
    for attempt in range(1, max_retries + 1):
        try:
            response = await client.post(url, json=payload)
            if response.status_code == 429:
                await asyncio.sleep(_extract_retry_after(response) + 1)
                continue
            if response.status_code != 200:
                logger.error(f"Error enviando a Telegram: {response.status_code} {response.text}")
                return False
            return True
        except (httpx.TimeoutException, httpx.RequestError) as net_err:
            if attempt < max_retries:
                await asyncio.sleep(1.5 ** attempt)
            else:
                logger.warning(f"⚠️ [TELEGRAM] Fallo de red tras {max_retries} intentos ({type(net_err).__name__}): {net_err}")
    return False


async def _process_queue_item(
    client: httpx.AsyncClient, url: str, chat_ids: set[int] | list[Any], item: Any
) -> None:
    """Procesa y despacha un ítem de la cola de alertas hacia todos los chat_ids configurados."""
    if not _should_send_alert(item):
        return
    text = format_telegram_alert(item.title, item.content)
    any_sent = False
    for chat_id in chat_ids:
        if await _send_telegram_message_with_retry(client, url, chat_id, text):
            any_sent = True
    on_sent = getattr(item, "on_sent", None)
    if any_sent and callable(on_sent):
        try:
            res = on_sent()
            if inspect.isawaitable(res):
                await res
        except Exception as cb_err:
            logger.error(f"❌ [TELEGRAM] Error en callback on_sent: {cb_err}", exc_info=True)


async def polling_worker() -> None:
    """Worker asíncrono de despacho de notificaciones a Telegram con resiliencia de red."""
    token = config.TELEGRAM_BOT_TOKEN
    chat_ids = config.TELEGRAM_ADMIN_CHAT_IDS
    if not token or not chat_ids:
        logger.warning("Telegram Bot Token o Chat IDs no configurados. Poller en modo hibernación (Bypass).")
        while True:
            await asyncio.sleep(3600)
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    async with httpx.AsyncClient(timeout=_TELEGRAM_TIMEOUT) as client:
        while True:
            try:
                item = await _queue.get()
                try:
                    await _process_queue_item(client, url, chat_ids, item)
                finally:
                    _queue.task_done()
            except asyncio.CancelledError:
                logger.info("Telegram polling worker cancelled. Graceful shutdown.")
                break
            except Exception as e:
                logger.error(f"Excepción en polling worker de Telegram: {e}", exc_info=True)
                await asyncio.sleep(5)

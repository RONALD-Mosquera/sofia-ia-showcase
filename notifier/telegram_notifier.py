import asyncio
import heapq
import html
import threading

from notifier.alerts.alert_item import AlertItem

_QUEUE_SOFT_LIMIT = 200
_queue: asyncio.PriorityQueue = asyncio.PriorityQueue()  # Sin maxsize — soft-limit manual
_pending_lock = threading.Lock()
_pending_count = 0

def _safe_enqueue(q: asyncio.PriorityQueue, item: AlertItem) -> None:
    """Ejecutado DENTRO del Event Loop via call_soon_threadsafe. Nunca bloquea."""
    if q.qsize() >= _QUEUE_SOFT_LIMIT:
        if item.priority == 1:  # Kill Switch / Trade L1: forzar espacio
            worst_item = max(q._queue)  # type: ignore
            # 🛡️ FIX-AUDIT P1-vs-P1: Solo desalojar si el peor ítem NO es también un Kill Switch.
            # Invariante: los P1 jamás se desalojan mutuamente. Si la cola está llena de P1,
            # el entrante se descarta silenciosamente — es preferible a expulsar un Kill Switch.
            if worst_item.priority > 1:
                q._queue.remove(worst_item)  # type: ignore
                heapq.heapify(q._queue)  # type: ignore
                # 🛡️ FIX-AUDIT DEADLOCK: Sincronizar _unfinished_tasks con asyncio interno.
                # q._queue.remove() elimina físicamente el ítem sin llamar a task_done().
                # Sin esta corrección, q.join() en el Graceful Shutdown nunca retorna (deadlock ∞).
                q._unfinished_tasks = max(0, q._unfinished_tasks - 1)  # type: ignore
                if q._unfinished_tasks == 0:  # type: ignore
                    q._finished.set()  # type: ignore
                q.put_nowait(item)
            else:
                return  # Cola saturada de P1: descarte silencioso del entrante
        else:
            return  # P2/P3: descarte silencioso — protege la RAM de 1 GB
    else:
        q.put_nowait(item)

def _dispatch_callback(item: AlertItem):
    global _pending_count
    with _pending_lock:
        _pending_count = max(0, _pending_count - 1)
    _safe_enqueue(_queue, item)

def dispatch_sync(item: AlertItem, loop: asyncio.AbstractEventLoop) -> None:
    """Puente thread-safe entre hilos síncronos (BD/ThreadPool) y el Event Loop."""
    if loop is None or loop.is_closed():
        return
    global _pending_count
    with _pending_lock:
        if _pending_count >= _QUEUE_SOFT_LIMIT:
            if item.priority != 1:
                return
        _pending_count += 1
    loop.call_soon_threadsafe(_dispatch_callback, item)

async def dispatch_async(item: AlertItem) -> None:
    """Despacho directo desde contexto asíncrono (coroutines del Event Loop)."""
    _safe_enqueue(_queue, item)


def format_telegram_alert(title: str, content: str) -> str:
    escaped_title = html.escape(title.strip(), quote=True)
    max_payload_len = 3900 - len(escaped_title)

    escaped_content = html.escape(content.strip(), quote=True)

    if len(escaped_content) > max_payload_len:
        truncated = escaped_content[:max_payload_len]
        last_amp = truncated.rfind("&")
        last_semi = truncated.rfind(";")
        if last_amp > last_semi:
            truncated = truncated[:last_amp]
        escaped_content = truncated + "\n[TRUNCADO...]"

    return f"<b>{escaped_title}</b>\n<pre><code>{escaped_content}</code></pre>"

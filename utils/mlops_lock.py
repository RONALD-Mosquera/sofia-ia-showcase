"""Candado compartido lazy por event loop para serializar tareas pesadas MLOps (F-13)."""

from __future__ import annotations

import asyncio
import logging
import weakref
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

_mlops_locks: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = (
    weakref.WeakKeyDictionary()
)


def _terminate_pool_processes(pool: ProcessPoolExecutor, timeout: float, tag: str) -> None:
    """Termina o mata workers residuales de un ProcessPoolExecutor tras timeout/fallo."""
    processes = list(getattr(pool, "_processes", {}).values()) if hasattr(pool, "_processes") else []
    for proc in processes:
        try:
            proc.terminate()
            proc.join(timeout=timeout)
            if proc.is_alive():
                proc.kill()
                proc.join(timeout=timeout)
        except Exception as proc_err:
            logger.warning(f"⚠️ [{tag}] Error terminando worker residual: {proc_err}", exc_info=True)


def shutdown_process_pool_sync(
    pool: ProcessPoolExecutor,
    completed_cleanly: bool,
    timeout: float = 0.5,
    tag: str = "MLOPS",
) -> None:
    """Cierra el ProcessPoolExecutor spawn fuera del event loop (SIGTERM->SIGKILL si hubo timeout/fallo)."""
    if completed_cleanly:
        pool.shutdown(wait=True)
        return
    _terminate_pool_processes(pool, timeout=timeout, tag=tag)
    pool.shutdown(wait=False, cancel_futures=True)


def unlink_feather_sync(feather_path: str, tag: str = "MLOPS") -> None:
    """Elimina archivo Feather temporal de /dev/shm fuera del event loop."""
    try:
        Path(feather_path).unlink(missing_ok=True)
    except Exception as cleanup_err:
        logger.debug(f"[{tag}] Cleanup feather notice: {cleanup_err}")


def get_offline_mlops_lock() -> asyncio.Lock:
    """Retorna el asyncio.Lock compartido de MLOps ligado al event loop en ejecución."""
    loop = asyncio.get_running_loop()
    lock = _mlops_locks.get(loop)
    if lock is None:
        lock = asyncio.Lock()
        _mlops_locks[loop] = lock
    return lock


class _OfflineMlopsLockProxy:
    """Proxy async context manager que resuelve el Lock por event loop."""

    def locked(self) -> bool:
        return get_offline_mlops_lock().locked()

    async def acquire(self) -> bool:
        return await get_offline_mlops_lock().acquire()

    def release(self) -> None:
        get_offline_mlops_lock().release()

    async def __aenter__(self) -> asyncio.Lock:
        lock = get_offline_mlops_lock()
        await lock.acquire()
        return lock

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        get_offline_mlops_lock().release()


OFFLINE_MLOPS_LOCK = _OfflineMlopsLockProxy()

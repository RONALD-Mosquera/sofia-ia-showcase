import asyncio
import logging
import sys

from notifier.alerts.alert_item import AlertItem
from notifier.telegram_notifier import dispatch_sync


class TelegramLogHandler(logging.Handler):
    """
    logging.Handler con anti-recursión _is_logging_internally y fallback sys.stderr.
    """
    def __init__(self, loop: asyncio.AbstractEventLoop | None = None):
        super().__init__()
        self.loop = loop
        self._is_logging_internally = False
        
    def emit(self, record: logging.LogRecord) -> None:
        if self._is_logging_internally:
            return
            
        try:
            self._is_logging_internally = True
            
            # Prioridades alineadas al esquema del Búnker L1
            priority = 3 # P3 = Logs informativos / Noticias RSS
            if record.levelno >= logging.CRITICAL:
                priority = 1 # P1 = Kill Switch / Trades L1
            elif record.levelno >= logging.WARNING:
                priority = 2 # P2 = Sentinel Warnings / Errores API

            # ── [D6/B4 · REMEDIACIÓN 2026-09-10] PRESUPUESTO GLOBAL DE TELEMETRÍA DE RED ──
            # Decisión del operador: 6-12 mensajes/hora. Se aplica en el ÚNICO punto donde un
            # registro se convierte en mensaje de Telegram; la consola sigue mostrando todo.
            # NUNCA se presupuestan CRITICAL ni los avisos de protección de capital
            # (halt de entradas, congelaciones, DD SKIP, kill switch) — ver utils/alert_budget.py.
            from utils.alert_budget import should_emit, summary_line
            if not should_emit(record.name, record.levelno, record.getMessage()):
                return
            _suppressed_summary = summary_line()

            msg = self.format(record)
            if _suppressed_summary:
                # Se AGREGA información, no se descarta en silencio: el evento suprimido se
                # contabiliza y viaja en la siguiente emisión permitida.
                msg = f"{_suppressed_summary}\n\n{msg}"
            title = f"[{record.levelname}] {record.name}"
            item = AlertItem(priority=priority, title=title, content=msg, category="LOG")
            
            # Use provided loop or get current running loop. For sync calls, get_running_loop might fail,
            # so we ensure loop was either provided or we fallback.
            loop = self.loop
            if loop is None:
                try:
                    loop = asyncio.get_running_loop()
                except RuntimeError:
                    import sys as _sys
                    main_module = _sys.modules.get('backend.main') or _sys.modules.get('main')
                    if main_module:
                        loop = getattr(main_module, '_main_loop', None)
            
            if loop and not loop.is_closed():
                dispatch_sync(item, loop)
                
        except Exception as e:
            sys.stderr.write(f"Error in TelegramLogHandler: {e}\n")
        finally:
            self._is_logging_internally = False

import logging
from datetime import UTC, datetime

logger = logging.getLogger(__name__)


class DedupManager:
    """
    Gestor de desduplicación y antispam de señales en memoria (RAM).
    Previene el reenvío múltiple de señales para el mismo activo y estrategia en el mismo día.
    """

    def __init__(self) -> None:
        self.sent_alerts: dict[str, bool] = {}

    @staticmethod
    def _utc_today_str() -> str:
        return str(datetime.now(UTC).date())

    # ─────── Anti-spam en RAM ───────
    def is_duplicate(self, symbol: str, signal_type: str) -> bool:
        try:
            key = f"{symbol}_{signal_type}_{self._utc_today_str()}"
            return self.sent_alerts.get(key, False)
        except Exception as e:
            logger.error("Error validando duplicate: %s", e)
            return False

    def mark_sent(self, symbol: str, signal_type: str) -> None:
        try:
            key = f"{symbol}_{signal_type}_{self._utc_today_str()}"
            self.sent_alerts[key] = True
        except Exception as e:
            logger.error("Error marcando sent_alert: %s", e)

    def cleanup_old(self) -> None:
        try:
            today_str = self._utc_today_str()
            to_delete = [k for k in list(self.sent_alerts.keys()) if not k.endswith(today_str)]
            for k in to_delete:
                self.sent_alerts.pop(k, None)
        except Exception as e:
            logger.error("Error purgando logs antispam: %s", e)

# Instancia global para el motor
dedup_manager = DedupManager()
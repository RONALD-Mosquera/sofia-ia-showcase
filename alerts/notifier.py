import asyncio  # 🛡️ FIX P0: Import a nivel de módulo (elimina UnboundLocalError)
import json
import logging
import os

from pywebpush import WebPushException, webpush

logger = logging.getLogger(__name__)

async def broadcast_push(title: str, body: str):
    """
    Envía una notificación Push VAPID a todas las suscripciones de PWA guardadas en la BD.
    """
    private_key = os.getenv("VAPID_PRIVATE_KEY")
    public_key = os.getenv("VAPID_PUBLIC_KEY")
    claims_email = os.getenv("VAPID_CLAIMS_EMAIL", "mailto:test@test.com")
    
    if not private_key or not public_key:
        logger.warning("[PUSH] Faltan VAPID_PRIVATE_KEY / VAPID_PUBLIC_KEY en .env. Skipping Web Push.")
        return
        
    from alerts.portfolio_manager import portfolio_manager
    subs = await asyncio.to_thread(portfolio_manager.get_all_push_subscriptions)
    
    if not subs:
        logger.info("[PUSH] No hay suscripciones de clientes Web Push PWA registadas.")
        return
        
    payload = json.dumps({"title": title, "body": body})
    
    def send_sync(sub):
        if not isinstance(sub, dict) or not sub.get("endpoint"):
            return False
        endpoint = sub["endpoint"]
        p256dh = sub.get("p256dh")
        auth = sub.get("auth")
        if not p256dh or not auth:
            logger.warning(f"[PUSH] Suscripción incompleta para {endpoint[:25]}: falta p256dh o auth.")
            return False
        try:
            subscription_info = {
                "endpoint": endpoint,
                "keys": {
                    "p256dh": p256dh,
                    "auth": auth
                }
            }
            webpush(
                subscription_info=subscription_info,
                data=payload,
                vapid_private_key=private_key,
                vapid_claims={"sub": claims_email}
            )
            return True
        except WebPushException as ex:
            logger.error(f"[PUSH] Error Pushed to {endpoint[:20]}...: {ex}")
            return False
        except Exception as ex:
            logger.error(f"[PUSH] Error inesperado en webpush para {endpoint[:20]}...: {ex}")
            return False
            
    def _send_all_sync(subscriptions):
        s_count = 0
        f_count = 0
        for s in subscriptions:
            if send_sync(s):
                s_count += 1
            else:
                f_count += 1
        return s_count, f_count

    success_count, fail_count = await asyncio.to_thread(_send_all_sync, subs)
        
    logger.info(f"[PUSH] Notificación enviada. Éxitos: {success_count}. Fallos: {fail_count}.")

"""
config.py — Configuración centralizada del Crypto Scanner Bot.

Regla de arquitectura:
  - SECRETS  → se cargan desde .env via python-dotenv (API keys, tokens).
  - CONSTANTES → valores fijos en código, nunca en .env.
"""

import os
import warnings
from pathlib import Path

# 🛡️ Silenciar warnings de deprecación/internas de librerías de terceros en producción
warnings.filterwarnings("ignore", category=UserWarning, module="pandas_ta")
warnings.filterwarnings("ignore", category=DeprecationWarning, module="fastapi")
warnings.filterwarnings("ignore", category=DeprecationWarning, module="starlette")
warnings.filterwarnings("ignore", message=".*mode.copy_on_write.*")

from dotenv import load_dotenv

# Resuelve .env relativo al propio config.py, independiente del CWD
_ENV_PATH = Path(__file__).parent / ".env"
load_dotenv(dotenv_path=_ENV_PATH)

# ─────────────────────────────────────────────
# Hyperliquid  (secrets desde .env / constantes fijas en código)
# ─────────────────────────────────────────────
HYPERLIQUID_WALLET_ADDRESS: str = os.getenv("HYPERLIQUID_WALLET_ADDRESS", "").strip()
HYPERLIQUID_PRIVATE_KEY: str = os.getenv("HYPERLIQUID_PRIVATE_KEY", "").strip()

if not HYPERLIQUID_WALLET_ADDRESS or not HYPERLIQUID_PRIVATE_KEY or HYPERLIQUID_WALLET_ADDRESS == "INGRESAR_WALLET_AQUI":
    import warnings
    warnings.warn("FALTAN CREDENCIALES DE HYPERLIQUID EN .ENV. OCURRIRAN ERRORES DE L1.")

# ─────────────────────────────────────────────
# Observabilidad (12-Factor App)
# ─────────────────────────────────────────────
# Valores válidos: DEBUG, INFO, WARNING, ERROR, CRITICAL
# Prod por defecto: INFO (silencio operativo)
# Debug forense: set LOG_LEVEL=DEBUG en .env y reiniciar contenedor
LOG_LEVEL: str = os.getenv("LOG_LEVEL", "INFO").upper()



# DeepSeek Auth
DEEPSEEK_API_KEY: str = os.getenv("DEEPSEEK_API_KEY", "")



# ─────────────────────────────────────────────
# Sistema de Alertas
# ─────────────────────────────────────────────
# "dry_run" → solo loguea en consola | "live" → envía mensajes a Telegram
ALERT_MODE: str = os.getenv("ALERT_MODE", "dry_run")

TELEGRAM_BOT_TOKEN: str = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()

def _parse_chat_ids(val: str) -> set[int]:
    if not val:
        return set()
    return {int(x.strip()) for x in val.split(",") if x.strip().lstrip("-").isdigit()}

TELEGRAM_ADMIN_CHAT_IDS: set[int] = _parse_chat_ids(os.getenv("TELEGRAM_ADMIN_CHAT_IDS", ""))

TELEGRAM_NOTIFICATIONS_ENABLED: bool = os.getenv("TELEGRAM_NOTIFICATIONS_ENABLED", "false").lower() in ("true", "1", "yes")
TELEGRAM_ERROR_ALERTS_ENABLED: bool = os.getenv("TELEGRAM_ERROR_ALERTS_ENABLED", "false").lower() in ("true", "1", "yes")
TELEGRAM_SENTINEL_ALERTS_ENABLED: bool = os.getenv("TELEGRAM_SENTINEL_ALERTS_ENABLED", "false").lower() in ("true", "1", "yes")
TELEGRAM_SECURITY_ALERTS_ENABLED: bool = os.getenv("TELEGRAM_SECURITY_ALERTS_ENABLED", "false").lower() in ("true", "1", "yes")
TELEGRAM_TRADES_ALERTS_ENABLED: bool = os.getenv("TELEGRAM_TRADES_ALERTS_ENABLED", "false").lower() in ("true", "1", "yes")

# ─────────────────────────────────────────────
# Simulación / Live Mode (Mainnet)
# ─────────────────────────────────────────────
PAPER_TRADE: bool = os.getenv("PAPER_TRADE", "False").lower() in ("true", "1", "yes")


# ─────────────────────────────────────────────
# Módulo DeFi (Auto-Staking HLP — Profit Skimming Quincenal)
# ─────────────────────────────────────────────
ENABLE_DEFI_SWEEPER: bool = os.getenv("ENABLE_DEFI_SWEEPER", "False").lower() in ("true", "1", "yes")
HLP_VAULT_ADDRESS: str = os.getenv("HLP_VAULT_ADDRESS", "0xdfc24b077bc14252085303ec19b48afab4477341")
DEFI_DRY_RUN: bool = os.getenv("DEFI_DRY_RUN", "True").lower() in ("true", "1", "yes")
HLP_PROTOCOL_MIN_DEPOSIT_USDC: float = 5.0  # Mínimo nativo del protocolo Hyperliquid HLP
HLP_MIN_DEPOSIT_USDC: float = max(
    HLP_PROTOCOL_MIN_DEPOSIT_USDC,
    float(os.getenv("HLP_MIN_DEPOSIT_USDC", "10.0")),
)
DEFI_SKIM_MIN_PCT: float = 0.05
DEFI_SKIM_MAX_PCT: float = 0.20
DEFI_SKIM_DEFAULT_PCT: float = 0.08  # 8% default para priorizar interés compuesto
DEFI_MARGIN_BUFFER_PCT: float = float(os.getenv("DEFI_MARGIN_BUFFER_PCT", "0.25"))
DEFI_MARGIN_BUFFER_MULT: float = float(os.getenv("DEFI_MARGIN_BUFFER_MULT", "2.5"))
DEFI_MARGIN_BUFFER_USD: float = float(os.getenv("DEFI_MARGIN_BUFFER_USD", "100.0"))

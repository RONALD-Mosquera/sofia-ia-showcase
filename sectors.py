"""
sectors.py — Gatekeeper de Estrategias (Arquitectura FSM v2)
El control de riesgo se delega íntegramente al Max Heat global y a los SETS
de estrategias. SECTOR_MAP, BLACKLIST y MAX_TRADES_PER_SECTOR fueron purgados.
"""

import functools

from strategy_params import (
    ACTIVE_STRATEGIES,
    ELITE_CLUSTERS,
    FENIX_CLUSTERS,
    MACRO_ANCHORS,
)

# ─────────────────────────────────────────────
# Mapeo canónico para activos 1000x en Hyperliquid L1
# Hyperliquid usa estrictamente 'k' minúscula para pares multiplicados (kPEPE, kSHIB, etc.)
# ─────────────────────────────────────────────
CANONICAL_MAP = {
    "KPEPE": "kPEPE",
    "1000PEPE": "kPEPE",
    "KSHIB": "kSHIB",
    "1000SHIB": "kSHIB",
    "KBONK": "kBONK",
    "1000BONK": "kBONK",
    "KNEIRO": "kNEIRO",
    "1000NEIRO": "kNEIRO",
    "KFLOKI": "kFLOKI",
    "1000FLOKI": "kFLOKI",
    "KLUNC": "kLUNC",
    "1000LUNC": "kLUNC",
    "KDOGS": "kDOGS",
    "1000DOGS": "kDOGS",
}

# 🛡️ SSOT PURO: Universos derivados de los clústeres canónicos de strategy_params
# Memes purgados: MEME_CLUSTERS vacío y MEMES_SET es frozenset()
MEMES_SET: frozenset[str] = frozenset()
ELITE_SET: set[str] = set(ELITE_CLUSTERS.keys())
FENIX_SET: set[str] = set(FENIX_CLUSTERS.keys())

# Universo activo Bi-Motor Institucional (Exactamente 27 activos)
ACTIVE_UNIVERSE: set[str] = ELITE_SET | FENIX_SET

# ⚡ Índice canónico precomputado O(1) para erradicar escaneo lineal en clean_symbol
_CANONICAL_INDEX: dict[str, str] = {s.upper(): s for s in ACTIVE_UNIVERSE}
_CANONICAL_INDEX.update(CANONICAL_MAP)


@functools.lru_cache(maxsize=256)
def clean_symbol(symbol: str) -> str:
    """
    Normaliza símbolos (ej. 'XYZ-BTC', 'kPEPE/USDC:USDC', '1000PEPE', 'KPEPE', 'BTC:USDC', 'SOL-PERP')
    a su moneda base limpia canónica en Hyperliquid L1 (ej. 'BTC', 'kPEPE') en O(1) puro.
    """
    if not symbol:
        return ""
    base = symbol.split('/')[0].split(':')[0].strip()
    base = base.replace('XYZ-', '').replace('-PERP', '')

    for prefix in ['1000000', '100000', '10000', '1000', '100', '1M']:
        if base.upper().startswith(prefix) and base.upper() != prefix:
            unprefixed = base[len(prefix):]
            if f"k{unprefixed.upper()}" in CANONICAL_MAP.values():
                return f"k{unprefixed.upper()}"
            base = unprefixed
            break

    upper_base = base.upper()
    return _CANONICAL_INDEX.get(upper_base, upper_base)


def get_sector(symbol: str) -> str:
    """
    [PURGADO] Retorna siempre 'GLOBAL'.
    El control de correlación sectorial fue reemplazado por Max Heat global (15%).
    Firma preservada para compatibilidad de imports.
    """
    return "GLOBAL"


def is_strategy_allowed(symbol: str, strategy: str) -> bool:
    """
    Gatekeeper O(1): Valida si una estrategia está permitida para el activo.
    Bi-Motor Institucional: Vam_elite (Elite) + Fenix_elite (Fenix).
    """
    if strategy not in ACTIVE_STRATEGIES:
        return False

    base = clean_symbol(symbol)

    if strategy == "Vam_elite":
        return base in ELITE_SET

    if strategy == "Fenix_elite":
        return base in FENIX_SET

    return False


def owner_strategy_for(symbol: str) -> str | None:
    """
    Estrategia dueña por prioridad estática (ELITE_SET prioritario).
    Activos con membresía compartida (como AAVE) resuelven a Vam_elite.
    La exclusión mutua en vivo está garantizada en memoria por
    is_symbol_active_or_in_flight() y state_manager.get_symbol_lock(symbol).
    """
    base = clean_symbol(symbol)
    if base in ELITE_SET:
        return "Vam_elite"
    if base in FENIX_SET:
        return "Fenix_elite"
    return None


def is_blacklisted(symbol: str) -> bool:
    """Función legacy de compatibilidad: la blacklist fue purgada, siempre retorna False."""
    return False


@functools.lru_cache(maxsize=256)
def get_symbol_candle_limit(symbol: str) -> int:
    """
    Retorna el límite asimétrico basal de velas en RAM O(1) memoizado.
    - Vam_elite o MACRO_ANCHORS (BTC/ETH): 2500 velas (soporta resample 6H >= 65 velas).
    - Fenix_elite: 1000 velas (soporta resample 1H EMA 144/200 sin asfixia).
    - Default / Unknown: 500 velas (Anti-OOM, erradicando desperdicio de RAM e IPC).
    """
    if is_strategy_allowed(symbol, "Vam_elite") or clean_symbol(symbol) in MACRO_ANCHORS:
        return 2500
    if is_strategy_allowed(symbol, "Fenix_elite"):
        return 1000
    return 500
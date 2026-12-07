"""
utils/mark_price.py — Extracción de precio mark desde la caché RAM de tickers (SSOT).

[F8] Factorizado desde main.py y doberman.py para eliminar la duplicación DRY.
Consume el canonizador clean_symbol (sectors.py) para resolución O(1) por clave base o cruda.
"""
from sectors import clean_symbol


def extract_mark_price(symbol: str, tickers: dict) -> float | None:
    """Extrae el precio actual del ticker en RAM soportando prefijos o sufijos."""
    base = clean_symbol(symbol)
    if base in tickers:
        p = tickers[base].get('last') or tickers[base].get('close')
        if p is not None and float(p) > 0:
            return float(p)
    if symbol in tickers:
        p = tickers[symbol].get('last') or tickers[symbol].get('close')
        if p is not None and float(p) > 0:
            return float(p)
    return None

"""
utils/orders.py — Normalizador canónico de órdenes de Hyperliquid (L1).

[F5.0] Factorizado para erradicar el drift de esquema entre REST `info.open_orders`
y WS `webData2.openOrders`: ambos devuelven `oid`/`coin`, pero el código accedía de
forma inconsistente a `id`/`oid` y `symbol`/`coin` (p. ej. doberman.py leía `o['id']`).

`normalize_order` expone un contrato único (`coin`, `oid`, `id`, `symbol`, `side`,
`size`, `limit_px`, `reduce_only`, `order_type`, `timestamp`, `_raw`) para que TODO
consumidor pase por él. Nunca lanza: ante input malformado devuelve una orden vacía.
"""
import math
from typing import Any

from sectors import clean_symbol


def _to_int(value: Any) -> int | None:
    """Coerción defensiva a int; devuelve None si no es convertible."""
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _to_float(value: Any, default: float | None = 0.0) -> float | None:
    """Coerción defensiva a float finito; devuelve `default` si no es convertible."""
    if value is None or isinstance(value, bool):
        return default
    try:
        val = float(value)
        return val if math.isfinite(val) else default
    except (TypeError, ValueError):
        return default


def _parse_reduce_only(o: dict[str, Any]) -> bool:
    """Parsea reduceOnly/reduce_only tolerando strings ('false', '1', 'yes')."""
    raw_ro = o.get("reduceOnly")
    if raw_ro is None:
        raw_ro = o.get("reduce_only", False)
    if isinstance(raw_ro, str):
        return raw_ro.strip().lower() in ("true", "1", "yes")
    return bool(raw_ro)


def _positive_float_or_none(value: Any) -> float | None:
    """Convierte a float positivo ignorando None, '', '0', '0.0', 0.0 y no finitos."""
    parsed = _to_float(value, None)
    return parsed if (parsed is not None and parsed > 0.0) else None


def normalize_order(o: dict[str, Any]) -> dict[str, Any]:
    """
    Normaliza una orden cruda de Hyperliquid a un dict canónico.

    - `coin`/`symbol` resuelven a la base limpia vía `clean_symbol`.
    - `oid` (int) e `id` (str) se derivan de `oid` (o `id` como fallback).
    - `size` usa `sz` (o `origSz` como fallback).
    - No lanza nunca: input malformado (no-dict, oid no convertible) → orden vacía.
    """
    if not isinstance(o, dict):
        return {
            "coin": "", "symbol": "", "oid": None, "id": None,
            "side": None, "size": 0.0, "limit_px": None, "trigger_px": None,
            "reduce_only": False, "order_type": None, "timestamp": None, "_raw": o,
        }

    coin = clean_symbol(o.get("coin") or o.get("symbol") or "")
    raw_oid = o.get("oid") if o.get("oid") is not None else o.get("id")
    oid = _to_int(raw_oid)
    size_raw = o.get("sz") if o.get("sz") not in (None, "") else o.get("origSz")
    limit_px_raw = o.get("limitPx") if o.get("limitPx") not in (None, "") else o.get("limit_px")
    trigger_px_raw = next(
        (o.get(k) for k in ("triggerPx", "trigger_px", "stopPrice", "triggerPrice") if o.get(k) not in (None, "")),
        None,
    )
    order_type = o.get("orderType") if o.get("orderType") is not None else o.get("order_type")

    return {
        "coin": coin,
        "symbol": coin,
        "oid": oid,
        "id": str(oid) if oid is not None else None,
        "side": o.get("side"),
        "size": _to_float(size_raw, 0.0) or 0.0,
        "limit_px": _positive_float_or_none(limit_px_raw),
        "trigger_px": _positive_float_or_none(trigger_px_raw),
        "reduce_only": _parse_reduce_only(o),
        "order_type": order_type,
        "timestamp": o.get("timestamp"),
        "_raw": o,
    }

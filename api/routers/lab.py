"""
api/routers/lab.py — Router de Laboratorio Cuantitativo (Fenix Top 100 Screener en RAM).
"""

from typing import Any

from fastapi import APIRouter, HTTPException, Query

from scanner.fenix_top100_screener import run_fenix_top100_screener

router = APIRouter()


@router.get("/api/v1/lab/fenix-top100")
async def get_fenix_top100_screener(
    days: int = Query(default=30, ge=5, le=90),
    top_n: int = Query(default=100, ge=5, le=150),
) -> dict[str, Any]:
    """Ejecuta el Screener Efímero Top 100 para Fenix_elite en RAM y devuelve los 9-12 activos óptimos."""
    try:
        return await run_fenix_top100_screener(days=days, top_n=top_n)
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Fenix Top 100 Screener failed: {exc}") from exc

import asyncio
from datetime import UTC
from pathlib import Path

from fastapi import APIRouter, HTTPException

from sectors import clean_symbol
from state_manager import state_manager
from strategy_params import get_global_emergency_heat
from utils.api_expiry_monitor import compute_api_expiry_snapshot

router = APIRouter()


def _read_quant_summary_sync(data_file: Path) -> str:
    """Lee el resumen cuantitativo desde disco de forma síncrona (ejecutado vía to_thread)."""
    if not data_file.exists():
        return ""
    return data_file.read_text(encoding="utf-8").strip()

@router.get("/api/v1/telemetry")
async def get_telemetry():
    """
    Endpoint de telemetría en tiempo real (Latencia Cero).
    Consulta el estado de la cuenta, posiciones y órdenes directamente desde la RAM.
    """
    if not state_manager.is_ready:
        raise HTTPException(
            status_code=503,
            detail={"status": "booting", "message": "Telemetría L1 sincronizando... RAM cache warming up"}
        )
    
    try:
        # Lectura pasiva desde RAM
        account = await state_manager.get_global_account_state()
        positions = await state_manager.get_positions()
        open_orders = await state_manager.get_global_open_orders()
        
        # Obtener los datos históricos cacheados en RAM
        db_cache = await state_manager.get_cached_db_data()
        db_open_positions = db_cache.get("open_positions_db", [])
        
        # Cruce relacional de posiciones con órdenes y base de datos
        enriched_positions = []
        for pos in positions:
            symbol = pos.get("coin") or pos.get("symbol")
            szi = float(pos.get("szi") or pos.get("contracts") or 0.0)
            side = pos.get("side") or ("long" if szi > 0 else "short")
            entry_px = float(pos.get("entryPx") or pos.get("entryPrice") or 0.0)
            pnl = float(pos.get("unrealizedPnl") or 0.0)
            margin = float(pos.get("marginUsed") or pos.get("collateral") or pos.get("initialMargin") or 0.0)
            
            # Buscar en DB (normalizando formato L1 coin vs símbolo CCXT)
            norm_symbol = clean_symbol(symbol) if symbol else ""
            db_pos = next(
                (dp for dp in db_open_positions if clean_symbol(dp.get("symbol")) == norm_symbol),
                None,
            )
            
            # Buscar órdenes asociadas a este símbolo
            pos_orders = []
            for ord in open_orders:
                ord_coin = ord.get("coin") or ord.get("symbol")
                if ord_coin and clean_symbol(ord_coin) == norm_symbol:
                    trigger_px = ord.get("triggerPx") or ord.get("stopPrice")
                    stop_px = float(trigger_px) if trigger_px else None
                    limit_px = float(ord.get("limitPx") or ord.get("price") or 0.0)
                    ord_type = ord.get("orderType") or ord.get("type")
                    if not ord_type:
                        ord_type = "stop" if trigger_px else "limit"
                    
                    raw_side = ord.get("side", "")
                    ord_side = "buy" if raw_side in ("B", "buy") else "sell"
                    
                    pos_orders.append({
                        "id": str(ord.get("oid") or ord.get("id")),
                        "type": ord_type,
                        "side": ord_side,
                        "price": limit_px,
                        "stopPrice": stop_px,
                        "hl_order_type": ord.get("orderType") or ord.get("hl_order_type")
                    })
            
            enriched_positions.append({
                "symbol": symbol,
                "side": side,
                "contracts": abs(szi),
                "entryPrice": entry_px,
                "unrealizedPnl": pnl,
                "collateral": margin,
                "initialMargin": margin,
                "orders": pos_orders,
                "sl_price": float(db_pos.get("sl_price") or 0.0) if db_pos else 0.0,
                "is_break_even": (db_pos.get("is_breakeven") == 1) if db_pos else False,
                "scale_out_enabled": (db_pos.get("scale_out_enabled") is True) if db_pos else False,
                "scaled_out": (db_pos.get("scaled_out") is True) if db_pos else False,
                "take_profit_target": float(db_pos.get("tp_price") or 0.0) if db_pos else 0.0,
                "trigger_source": str(db_pos.get("trigger_source") or "UNKNOWN") if db_pos else "UNKNOWN"
            })
            
        # Leer el quant_summary si existe (reutiliza db_cache ya leído arriba — F-20)
        ai_quant_report = "Model parameters synchronizing. Pending quantitative verification."
        try:
            data_file = Path(__file__).parent.parent / "data" / "quant_summary.txt"
            content = await asyncio.to_thread(_read_quant_summary_sync, data_file)
            if content:
                ai_quant_report = content
        except Exception:
            pass
        
        ia_settings = db_cache.get("ia_settings", {})
        # 🛡️ [FIX H1] Leer market_regime desde db_cache (RAM) para evitar SQL síncrono en el event loop.
        _regime_tele = ia_settings.get("market_regime", "NORMAL").upper()
        strat_risk_states = await state_manager.get_all_strategy_risk_states()
        api_expiry_snap = compute_api_expiry_snapshot(db_cache.get("api_expiry"))
        live_equity = float(account.get("equity") or 0.0)
        live_balance = float(account.get("balance") or 0.0)
        raw_peak = db_cache.get("max_balance", 0.0)
        cached_peak = float(raw_peak) if isinstance(raw_peak, (int, float)) and not isinstance(raw_peak, bool) else 0.0
        peak_balance = max(cached_peak, live_balance, live_equity)
        current_dd_pct = (
            round(max(0.0, (peak_balance - live_equity) / peak_balance * 100.0), 2)
            if peak_balance > 0.0 and live_equity > 0.0
            else 0.0
        )
        system_state = {
            "pnl_total": db_cache.get("pnl_total", 0.0),
            "win_rate": db_cache.get("win_rate", 0.0),
            "total_trades": db_cache.get("total_trades", 0),
            "profit_factor": db_cache.get("profit_factor", 0.0),
            "net_deposits": float(db_cache.get("net_deposits", 0.0) or 0.0),
            "current_heat": db_cache.get("current_heat", 0.0) * 100.0,
            "total_unrealized_pnl": account.get("floating_pnl", 0.0),
            "total_exposure": 0.0, # Se recalcula en el Frontend
            "max_heat": get_global_emergency_heat(_regime_tele) * 100.0,
            "balance": live_balance,
            "equity": live_equity,
            "max_balance": round(peak_balance, 4),
            "current_drawdown_pct": current_dd_pct,
            "api_error": None,
            "ai_quant_report": ai_quant_report,
            "panic_score": db_cache.get("panic_score", 0),
            "ia_settings": ia_settings,
            "strategies_state": strat_risk_states,
            "days_to_expiration": api_expiry_snap["days_to_expiration"],
            "api_expiry": api_expiry_snap,
            "fundamental_sentiment_score": ia_settings.get("fundamental_sentiment_score", 0.0),
            "funding_rate_status": ia_settings.get("funding_rate_status", "NEUTRAL"),
            "macro_catalysts_active": ia_settings.get("macro_catalysts_active", False)
        }
            
        # [F5.5] Métricas de frescura/observabilidad del feed webData2 (migración de órdenes).
        # - l1_sync_age_seconds: edad del último push de estado L1 (debe ser < 60s en régimen).
        # - sweeper_rest_fallbacks: nº de fallbacks REST del sweeper (debe tender a 0).
        # - optimistic_invalidations: nº de órdenes invalidadas optimistamente tras cancel.
        # - webdata2_messages: nº de mensajes webData2 aplicados (tasa = mensajes/tiempo).
        from datetime import datetime
        last_l1_sync = state_manager.last_l1_sync_time
        l1_sync_age_s = None
        # [F5.5] Guarda defensiva: solo calcular la edad si es un datetime real (None en
        # arranque, o un mock en tests). Evita TypeError en la aritmética y en el bool.
        if isinstance(last_l1_sync, datetime):
            l1_sync_age_s = (datetime.now(UTC) - last_l1_sync).total_seconds()

        l1_feed = {
            "l1_sync_age_seconds": l1_sync_age_s,
            "l1_sync_stale": l1_sync_age_s is not None and l1_sync_age_s > 60.0,
            "sweeper_rest_fallbacks": state_manager.sweeper_rest_fallbacks,
            "optimistic_invalidations": state_manager.optimistic_invalidations,
            "webdata2_messages": state_manager.webdata2_messages,
        }

        return {
            "status": "online",
            "isWarmingUp": not state_manager.is_ready,
            "system_state": system_state,
            "strategies_state": strat_risk_states,
            "open_positions": enriched_positions,
            "closed_positions": db_cache.get("closed_positions", []),
            "macro_risk_inbox": db_cache.get("macro_risk_inbox", []),
            "equity_curve": db_cache.get("equity_curve", []),
            "l1_feed": l1_feed,
        }
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail={"status": "error", "message": f"Error interno en API de telemetría: {str(e)}"}
        )

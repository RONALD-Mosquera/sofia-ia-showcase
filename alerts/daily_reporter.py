import logging
import os

logger = logging.getLogger(__name__)

def get_recent_telemetry() -> str:
    """Extrae hasta 10.000 líneas de log, capturando el razonamiento cuantitativo completo."""
    log_path = "vam_telemetry.log"
    if not os.path.exists(log_path):
        return "SISTEMA ESTABLE: Sin anomalías técnicas registradas."
    
    try:
        with open(log_path, encoding='utf-8') as f:
            lines = f.readlines()[-10000:]
            
        filtered_lines = []
        keywords = [
            "ERROR", "WARNING", "[ML ENGINE]", "[ANTI-PYRAMIDING]", "[SPREAD REJECT]",
            "[CHANDELIER RATC]", "[FILTRO ADX]", "[MOMENTUM CULLING]", "[DOBERMAN]", 
            "ZOMBIE", "[L1 SYNC]", "LIQUIDATION"
        ]
        
        for line in lines:
            if any(k in line for k in keywords):
                filtered_lines.append(line.strip())
                
        if not filtered_lines:
            return "SISTEMA ESTABLE: Operación normal, sin eventos críticos."
            
        return "\n".join(filtered_lines)
    except Exception as e:
        logger.error(f"Error leyendo telemetría: {e}")
        return "SISTEMA ESTABLE: (Error de lectura de logs)"

def get_bot_configuration() -> str:
    """Extrae la configuración (FSM) desde PostgreSQL y SSOT para contexto LLM robusto."""
    from alerts.portfolio_manager import portfolio_manager
    from strategy_params import get_dynamic_strategy_config
    
    all_ia_params = portfolio_manager.get_active_ia_params()
    current_regime = all_ia_params.get("market_regime", "NORMAL")
    panic_score = all_ia_params.get("panic_score", 0)
    
    vam_config = get_dynamic_strategy_config("Vam_elite", current_regime)
    return (
        f"--- MATRIZ DE DECISIÓN DE LA IA (FSM) ---\n"
        f"Régimen Activo Actual: {current_regime}\n"
        f"Nivel de Pánico Macro: {panic_score}/10\n\n"
        f"Umbrales Operativos Dinámicos (SSOT):\n"
        f"  - VAM Threshold (Elite): {vam_config.get('VAM_THRESHOLD', 'N/A')}\n"
        f"  - VAM Heat SL Mult: {vam_config.get('STOP_LOSS_ATR_MULT', 'N/A')}\n"
    )
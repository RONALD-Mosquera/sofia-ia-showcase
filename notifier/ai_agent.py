import asyncio
import json
import logging
import random
import re
import sys
import time
from pathlib import Path
from typing import Any

sys.path.append(str(Path(__file__).resolve().parent.parent))

import openai
from openai import AsyncOpenAI

from alerts.portfolio_manager import portfolio_manager
from config import DEEPSEEK_API_KEY
from sectors import ACTIVE_UNIVERSE, clean_symbol
from state_manager import state_manager
from strategy_params import ACTIVE_STRATEGIES, MACRO_ANCHORS, STRATEGY_CONFIG, get_required_timeframes

logger = logging.getLogger(__name__)

client = AsyncOpenAI(api_key=DEEPSEEK_API_KEY, base_url="https://api.deepseek.com", timeout=30.0) if DEEPSEEK_API_KEY else None

# ─── EXCEPCIÓN TIPADA PARA CEGUERA L1 ───────────────────────────────────────
class L1RateLimitedError(Exception):
    """Señala un fallo de fetch causado por HTTP 429 transitorio (NO es ceguera L1 real).

    doberman.py captura esta excepción y NO incrementa el streak de ceguera,
    previniendo un falso 'Pánico Sistémico' por un error HTTP transitorio.
    """


class DeepSeekRateGate:
    """Token Bucket + Semaphore para todas las rutas DeepSeek.

    FIX B3: Corrige el bug "dormir sin reservar":
    - El lazo while True re-evalúa el refill Y reserva el token atómicamente dentro del lock.
    - N llamadas concurrentes NO despiertan juntas tras el refill.
    - Semaphore adicional (max_concurrency=1) acota concurrencia de red.
    """

    def __init__(self, req_per_min: float | None = None, capacity: int = 4, max_concurrency: int = 1, rate: float | None = None):
        if rate is not None:
            self.rate = rate
        elif req_per_min is not None:
            self.rate = req_per_min / 60.0
        else:
            self.rate = 14.0 / 60.0   # 14/min < cuota free-tier 15/min
        self.capacity = float(capacity)
        self.tokens = float(capacity)
        self.last = time.monotonic()
        self.max_concurrency = max_concurrency
        self._lock: asyncio.Lock | None = None
        self._sem: asyncio.Semaphore | None = None

    @property
    def lock(self) -> asyncio.Lock:
        if self._lock is None:
            self._lock = asyncio.Lock()
        return self._lock

    @property
    def sem(self) -> asyncio.Semaphore:
        if self._sem is None:
            self._sem = asyncio.Semaphore(self.max_concurrency)
        return self._sem

    async def acquire(self) -> None:
        """Adquiere UN token; bloquea hasta que haya disponibilidad, reservando al despertar."""
        while True:
            async with self.lock:
                now = time.monotonic()
                self.tokens = min(self.capacity, self.tokens + (now - self.last) * self.rate)
                self.last = now
                if self.tokens >= 1.0:
                    self.tokens -= 1.0   # 🔧 FIX B3: RESERVAR el token dentro del lock
                    return
                wait = (1.0 - self.tokens) / self.rate
            # Sleep FUERA del lock; al despertar, re-evalúa y reserva (no pierde el turno)
            await asyncio.sleep(max(wait, 0.05))

    async def run(self, coro):
        async with self.sem:
            await self.acquire()
            return await coro


deepseek_gate = DeepSeekRateGate()


def _is_resource_exhausted(e: Exception) -> bool:
    if isinstance(e, openai.RateLimitError):
        return True
    err_str = str(e)
    return ("429" in err_str or "RESOURCE_EXHAUSTED" in err_str
            or "quota" in err_str.lower() or "rate limit" in err_str.lower() or "insufficient balance" in err_str.lower())


def _extract_retry_delay(e: Exception) -> float | None:
    """Extrae Retry-After de un error de OpenAI."""
    try:
        if isinstance(e, openai.RateLimitError):
            headers = getattr(getattr(e, "response", None), "headers", None) or {}
            raw = headers.get("Retry-After") or headers.get("retry-after")
            if raw is not None:
                return float(raw)
    except Exception:
        pass
    return None


async def deepseek_with_retry(factory, max_retries: int = 2):
    """Reintenta 429 respetando Retry-After; el resto propaga."""
    for attempt in range(max_retries + 1):
        try:
            return await factory()
        except Exception as e:
            if _is_resource_exhausted(e) and attempt < max_retries:
                # Si es un error de saldo insuficiente, no reintentamos
                if "insufficient balance" in str(e).lower() or "payment required" in str(e).lower() or "402" in str(e):
                    raise
                retry_delay = _extract_retry_delay(e)
                if retry_delay is None:
                    # Fallback: full-jitter exponencial
                    retry_delay = random.uniform(2.0, 4.0 * (2 ** attempt))
                delay = min(retry_delay, 30.0)  # techo de seguridad
                logger.warning(
                    f"⏳ [DEEPSEEK RATE GATE] 429 RateLimitError. "
                    f"Retry-After={_extract_retry_delay(e)}s → reintento en {delay:.2f}s..."
                )
                await asyncio.sleep(delay)
                continue
            raise


# ─── AGENTE GEMINI HITL (Dual Payload) ───────────────────────────────────────

async def generate_analysis(signal_data: dict) -> dict:
    """
    Motor interactivo HITL (Human-In-The-Loop) para validación de señales en backend.
    Genera un Dual Payload (JSON) con Plan A y Plan B Seguro.
    """
    if not client:
        return _fallback_hitl_payload("DEEPSEEK_API_KEY no configurado.")
        
    try:
        logger.info("Generando Dual Payload Cuantitativo HITL para la señal de mercado...")
        
        # CTO FIX: Inyección del Códice Quant (Swing Trading) y limpieza de tokens inútiles
        timeframes_str = ", ".join(get_required_timeframes())
        active_strat = ACTIVE_STRATEGIES[0] if ACTIVE_STRATEGIES else "VAM"
        strategies_str = ", ".join([
            f"{s} (SL {STRATEGY_CONFIG.get(s, {}).get('TRAILING_ATR_MULT', '?')}x ATR)"
            for s in ACTIVE_STRATEGIES
        ])
        
        system_rules = (
            f"Eres SOFIA IA, Analista Cuantitativo Principal Forense ({active_strat} Quant). Trabajas en un servidor privado para el Director del fondo.\n\n"
            f"REGLAS ESTRATÉGICAS DEL FONDO (ALL-WEATHER):\n"
            f"- Temporalidad de análisis: {timeframes_str}.\n"
            f"- Gestión de Riesgo Asimétrica (Gatekeeper O(1)): {strategies_str}.\n"
            f"- Stop Loss y Trailing: El Búnker L1 asegura posiciones con VWAP Lock en Fase 3 y ejecuta un único Stop nativo en el Exchange para evitar Rate-Limits.\n\n"
            f"Tu tarea es doble: redactar un análisis cuantitativo despiadado y tomar una decisión para un 'Modo Seguro'.\n"
            f"Regla del Modo Seguro: Si percibes que la volatilidad (ATR/Ruido) es extrema, el mercado es lateral o hay baja liquidez, argumenta la necesidad de abortar la operación o reducir exposición.\n\n"
            f"REGLA ESTRICTA DE ENTREGA: Cero saludos. PnL o Veredicto en la primera línea. NO hagas preguntas al final.\n\n"
            f"ENTREGA ESTRICTAMENTE UN JSON. NO devuelvas markdown encasillado en ```json o texto adicional. "
            f"El JSON de salida DEBE ser exactamente este:\n"
            f"{{\n"
            f'  "telegram_message": "El texto en formato Markdown que leerá el usuario...",\n'
            f'  "plan_b_safe_mode": {{\n'
            f'      "decision_reason": "Breve explicación de por qué sugerirías un modo seguro u omitir el trade."\n'
            f'  }}\n'
            f"}}"
        )
        
        prompt = f"[Datos Cuantitativos a Evaluar]:\n{signal_data}"
        async def _build_request():
            return await client.chat.completions.create(
                model="deepseek-chat",
                messages=[
                    {"role": "system", "content": system_rules},
                    {"role": "user", "content": prompt}
                ],
                temperature=0.2,
                response_format={"type": "json_object"}
            )

        # FIX (BUG-2): Timeout fuerte de 30s para prevenir Deadlock.
        # Sin esto, un hang silencioso de la API congela esta tarea para siempre.
        try:
            response = await asyncio.wait_for(
                deepseek_gate.run(deepseek_with_retry(_build_request)),
                timeout=30.0
            )
        except TimeoutError:
            logger.error("⏳ [HITL TIMEOUT] La API de DeepSeek se colgó en generate_analysis. Activando fallback.")
            return _fallback_hitl_payload("API DeepSeek no respondió en 30 segundos. Timeout de seguridad activado.")
        raw_text = response.choices[0].message.content
        if not raw_text:
            return _fallback_hitl_payload("DeepSeek devolvió respuesta vacía.")
        
        # Extracción hiper-segura del JSON
        cleaned_text = re.sub(r"^```json", "", raw_text, flags=re.MULTILINE)
        cleaned_text = re.sub(r"^```*", "", cleaned_text, flags=re.MULTILINE).strip()
        
        parsed_payload = json.loads(cleaned_text)
        logger.info("Dual Payload JSON originado correctamente por DeepSeek.")
        return parsed_payload
        
    except json.JSONDecodeError as je:
        logger.error(f"DeepSeek alucinó rompiendo el formato JSON: {je}")
        return _fallback_hitl_payload("La IA entregó un JSON corrupto.")
    except Exception as e:
        logger.error(f"Error dialogando con DeepSeek en generate_analysis: {e}")
        return _fallback_hitl_payload("Fallo de conexión o timeout en API DeepSeek.")

def _fallback_hitl_payload(reason: str) -> dict:
    """Paracaídas táctico de seguridad cuando DeepSeek falla estructuralmente."""
    return {
        "telegram_message": f"⚠️ **Fallback Seguro Activado**\n{reason}\nAplicando gestión de riesgo severa codificada en backend.",
        "plan_b_safe_mode": {
            "decision_reason": "Fallback automático. Máxima preservación de capital forzada debido a falla de IA."
        }
    }

# ─── AGENTE DEEPSEEK MACRO RISK DESK ───────────────────────────────────────────

_cooldown_logged = False
_last_logged_sentiment: float | None = None

async def analyze_macro_risk(headlines: str, context: str) -> dict:
    """
    Evalúa feeds de noticias macroeconómicas (titulares RSS) y contexto de mercado
    devolviendo un índice de sentimiento fundamental determinista (Sensor NLP).
    """
    global _cooldown_logged, _last_logged_sentiment
    from state_manager import state_manager
    if not client:
        return _fallback_macro_risk_payload()
        
    # [F10 FORENSIC FIX] Fail-Closed: evitar llamada a DeepSeek si no hay titulares válidos
    clean_headlines = headlines.strip() if isinstance(headlines, str) else ""
    if not clean_headlines or clean_headlines == "No hay noticias macro disponibles." or len(clean_headlines) < 15:
        logger.info("ℹ️ [NLP SENSOR] Sin titulares macro válidos. Retornando sentimiento neutral (0.0) sin invocar LLM.")
        return _fallback_macro_risk_payload(degraded=False)

    if await state_manager.is_nlp_circuit_open():
        if not _cooldown_logged:
            logger.info("[NLP FALLBACK] Entrando en modo decaimiento aséptico por 2 horas (Fallos > 2). Fallback Neutral.")
            _cooldown_logged = True
        return _fallback_macro_risk_payload()
    
    _cooldown_logged = False  # Reset if circuit is closed
        
    try:
        logger.debug("Generando evaluación de sentimiento fundamental (NLP Sensor)...")
        
        system_rules = (
            "Eres el Sensor NLP Fundamental de SOFIA IA, un fondo de trading cuantitativo. "
            "Tu única misión es evaluar los titulares recientes y el contexto de mercado "
            "para determinar el sentimiento macroeconómico.\n\n"
            "DEBES RESPONDER ESTRICTAMENTE EN FORMATO JSON, SIN TEXTO ADICIONAL NI MARKDOWN. "
            "Formato exigido:\n"
            "{\n"
            '  "fundamental_sentiment": <float entre -1.0 y 1.0>\n'
            "}"
        )
        
        prompt = f"[Titulares]:\n{headlines}\n\n[Contexto L1]:\n{context}"
        logger.debug(f"[SENTINEL NLP PAYLOAD] {prompt}")
        
        async def _build_request():
            return await client.chat.completions.create(
                model="deepseek-chat",
                messages=[
                    {"role": "system", "content": system_rules},
                    {"role": "user", "content": prompt}
                ],
                temperature=0.1,
                response_format={"type": "json_object"}
            )
            
        try:
            # Timeout estricto de 8.0s (Fail-Fast institucional)
            response = await asyncio.wait_for(
                deepseek_gate.run(deepseek_with_retry(_build_request)),
                timeout=8.0
            )
            await state_manager.record_nlp_success()
        except (TimeoutError, Exception) as e:
            is_open, cooldown = await state_manager.record_nlp_failure()
            if is_open:
                cooldown_str = f"{cooldown / 60:.0f}m" if cooldown < 3600 else f"{cooldown / 3600:.1f}h"
                logger.error(
                    f"🚨 [CIRCUIT BREAKER ABIERTO] DeepSeek acumuló fallos ({type(e).__name__}). "
                    f"Silenciado por {cooldown_str} ({cooldown:.0f}s)."
                )
            else:
                fails = getattr(state_manager, "_nlp_circuit_fails", 1)
                logger.error(f"⏳ [SENTINEL TIMEOUT] Fallo oráculo ({type(e).__name__}). Intento {fails}/2.")
            return _fallback_macro_risk_payload()
            
        raw_text = response.choices[0].message.content
        if not raw_text:
            return _fallback_macro_risk_payload()
        
        cleaned_text = re.sub(r"^```json", "", raw_text, flags=re.MULTILINE)
        cleaned_text = re.sub(r"^```*", "", cleaned_text, flags=re.MULTILINE).strip()
        
        parsed_payload = json.loads(cleaned_text)
        if "fundamental_sentiment" not in parsed_payload:
            raise ValueError("Falta 'fundamental_sentiment' en el JSON devuelto.")
            
        parsed_payload["fundamental_sentiment"] = float(parsed_payload["fundamental_sentiment"])
        sent_val = parsed_payload["fundamental_sentiment"]

        if _last_logged_sentiment is None or abs(sent_val - _last_logged_sentiment) >= 0.10:
            logger.info(f"🧠 [SENTINEL NLP] Sentimiento macro fundamental: {sent_val:+.2f} (prev: {_last_logged_sentiment})")
            _last_logged_sentiment = sent_val
        else:
            logger.debug(f"[SENTINEL NLP] Sentimiento macro estable: {sent_val:+.2f}")

        return parsed_payload
        
    except (json.JSONDecodeError, ValueError) as je:
        logger.error(f"DeepSeek falló el parseo en macro risk: {je}")
        return _fallback_macro_risk_payload()
    except Exception as e:
        logger.error(f"Error dialogando con DeepSeek en analyze_macro_risk: {e}")
        return _fallback_macro_risk_payload()

def _fallback_macro_risk_payload(degraded: bool = True) -> dict:
    """Paracaídas táctico: sentimiento neutral (0.0) con indicador de degradación opcional."""
    payload: dict[str, Any] = {"fundamental_sentiment": 0.0}
    if degraded:
        payload["degraded"] = True
    return payload

# ─── REPORTES AUTOMATIZADOS (SHADOW MODE) ──────────────────────────────

async def get_fear_and_greed_index() -> int:
    """Obtiene el Fear & Greed Index usando el cliente HTTPX asíncrono centralizado."""
    try:
        from utils.fundamental_data import fetch_fear_and_greed
        return await fetch_fear_and_greed()
    except Exception as e:
        logger.warning(f"Error obteniendo Fear & Greed Index: {e}")
        return 50  # Fallback a Neutral (50)

# ─── [FASE 2] CACHÉ METADATA MACRO (prevDayPx) — cambia 1 vez/día, TTL 1h ──────
_prev_day_cache: dict = {"BTC": {"px": 0.0, "ts": 0.0}, "ETH": {"px": 0.0, "ts": 0.0}}
_prev_day_locks: dict = {}
_PREV_DAY_TTL = 3600.0  # segundos
_PREV_DAY_ERR_TTL = 60.0  # cooldown negativo ante errores no-429 / ausencia de moneda
# 🛡️ [FIX #2] Candado de creación del registro de locks per-coin (lazy initialization).
# Previene la race condition donde dos corutinas concurrentes instancian locks duplicados
# para una moneda nueva, rompiendo el mecanismo Single-Flight/Anti-Stampede.
import weakref

_prev_day_registry_locks: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = (
    weakref.WeakKeyDictionary()
)


def _get_prev_day_registry_lock() -> asyncio.Lock:
    """Lazy getter para el lock de registro por event loop activo."""
    loop = asyncio.get_running_loop()
    lock = _prev_day_registry_locks.get(loop)
    if lock is None:
        lock = asyncio.Lock()
        _prev_day_registry_locks[loop] = lock
    return lock


_PREV_DAY_ALLOWED_COINS: frozenset[str] = frozenset(ACTIVE_UNIVERSE | MACRO_ANCHORS)
_PREV_DAY_LOCKS_MAXSIZE: int = 64


async def _get_coin_lock(coin: str) -> asyncio.Lock:
    """Retorna (creando si necesario) el lock per-coin de forma atómica y acotada."""
    existing = _prev_day_locks.get(coin)
    if existing is not None:
        return existing
    async with _get_prev_day_registry_lock():
        if coin not in _prev_day_locks:
            if len(_prev_day_locks) >= _PREV_DAY_LOCKS_MAXSIZE:
                for k in list(_prev_day_locks.keys()):
                    if not _prev_day_locks[k].locked():
                        _prev_day_locks.pop(k, None)
                        break
            _prev_day_locks[coin] = asyncio.Lock()
        return _prev_day_locks[coin]


def _hydrate_prev_day_cache_filtered(tickers: dict[str, Any], now: float) -> None:
    """Actualiza _prev_day_cache restringido a ACTIVE_UNIVERSE | MACRO_ANCHORS y comparte metaAndAssetCtxs."""
    from utils.fundamental_data import update_shared_hl_caches_from_tickers

    for sym, data in tickers.items():
        canon = clean_symbol(sym)
        if canon not in _PREV_DAY_ALLOWED_COINS:
            continue
        info = data.get("info") if isinstance(data, dict) else None
        if isinstance(info, dict):
            pd_val = float(info.get("prevDayPx", 0.0) or 0.0)
            if pd_val > 0.0:
                sym_entry = _prev_day_cache.setdefault(canon, {"px": 0.0, "ts": 0.0})
                sym_entry["px"] = pd_val
                sym_entry["ts"] = now
                sym_entry["err_ts"] = 0.0
    update_shared_hl_caches_from_tickers(tickers, now_ts=now)


async def _get_prev_day_px(coin: str) -> float:
    """prevDayPx cacheado (TTL 1h) compartiendo caché metaAndAssetCtxs con protección Single-Flight."""
    from utils.fundamental_data import get_shared_prev_day_px

    now = time.time()
    entry = _prev_day_cache.setdefault(coin, {"px": 0.0, "ts": 0.0})
    if entry.get("px", 0.0) > 0.0 and (now - entry.get("ts", 0.0)) < _PREV_DAY_TTL:
        return entry["px"]
    if entry.get("px", 0.0) <= 0.0 and (now - entry.get("err_ts", 0.0)) < _PREV_DAY_ERR_TTL:
        return 0.0

    shared_px = get_shared_prev_day_px(coin, max_age=_PREV_DAY_TTL)
    if shared_px is not None:
        entry["px"] = shared_px
        entry["ts"] = now
        entry["err_ts"] = 0.0
        return shared_px

    lock = await _get_coin_lock(coin)
    async with lock:
        now = time.time()
        if entry.get("px", 0.0) > 0.0 and (now - entry.get("ts", 0.0)) < _PREV_DAY_TTL:
            return entry["px"]
        if entry.get("px", 0.0) <= 0.0 and (now - entry.get("err_ts", 0.0)) < _PREV_DAY_ERR_TTL:
            return 0.0
        shared_px = get_shared_prev_day_px(coin, max_age=_PREV_DAY_TTL)
        if shared_px is not None:
            entry["px"] = shared_px
            entry["ts"] = now
            entry["err_ts"] = 0.0
            return shared_px

        try:
            from exchange_client import get_exchange
            exchange = await get_exchange()
            tickers = await exchange.fetch_tickers()
            _hydrate_prev_day_cache_filtered(tickers, now)

            res_px = float(_prev_day_cache.get(coin, {}).get("px", 0.0) or 0.0)
            if res_px <= 0.0:
                entry["err_ts"] = now
            return res_px
        except Exception as e:
            err_str = str(e)
            if "429" in err_str or "rate limit" in err_str.lower() or "too many requests" in err_str.lower():
                raise L1RateLimitedError(f"429 transitorio cacheando prevDayPx de {coin}") from e
            entry["err_ts"] = time.time()
            logger.warning(f"[L1 CEGUERA] Error cacheando prevDayPx de {coin}: {e}")
            return 0.0


async def _get_live_mid(coin: str) -> float:
    """Precio medio vivo desde RAM (WS allMids). 0.0 si aún no hidratado."""
    try:
        tickers = await state_manager.get_tickers()
        data = tickers.get(coin)
        if data and data.get("last") is not None:
            return float(data["last"])
    except Exception as e:
        logger.warning(f"[L1 CEGUERA] Excepción en _get_live_mid al hidratar {coin}: {e}")
    return 0.0


async def get_btc_change() -> float | None:
    """Obtiene la variacion de precio de BTC en las ultimas 24h desde Hyperliquid.

    [VEC 7] Retorna None en fallo de API — distinguible de un cambio legitimo de 0.0%.
    doberman.py debe tratar None como senyal de ceguera L1 y activar modo de precaucion.

    [FASE 2] prevDayPx cacheado (REST, TTL 1h) + precio vivo desde RAM (allMids).
    """
    try:
        prev_day_px = await _get_prev_day_px("BTC")
        mid_px = await _get_live_mid("BTC")
        if prev_day_px <= 0.0 or mid_px <= 0.0:
            return None
        return round(((mid_px - prev_day_px) / prev_day_px) * 100, 2)
    except L1RateLimitedError:
        raise  # 🛡️ FIX B5: 429 transitorio se propaga — el Sentinel no lo toma como ceguera real
    except Exception as e:
        logger.warning(f"[L1 CEGUERA] Error obteniendo rendimiento BTC: {e}")
    # [VEC 7] None != 0.0: senyal explicita de fallo L1 para el Circuit Breaker
    return None


async def get_eth_change() -> float | None:
    """Obtiene la variacion de precio de ETH en las ultimas 24h desde Hyperliquid.

    [VEC 7] Retorna None en fallo de API — distinguible de un cambio legitimo de 0.0%.
    doberman.py debe tratar None como senyal de ceguera L1 y activar modo de precaucion.

    [FASE 2] prevDayPx cacheado (REST, TTL 1h) + precio vivo desde RAM (allMids).
    """
    try:
        prev_day_px = await _get_prev_day_px("ETH")
        mid_px = await _get_live_mid("ETH")
        if prev_day_px <= 0.0 or mid_px <= 0.0:
            return None
        return round(((mid_px - prev_day_px) / prev_day_px) * 100, 2)
    except L1RateLimitedError:
        raise  # 🛡️ FIX B5: 429 transitorio se propaga — el Sentinel no lo toma como ceguera real
    except Exception as e:
        logger.warning(f"[L1 CEGUERA] Error obteniendo rendimiento ETH: {e}")
    # [VEC 7] None != 0.0: senyal explicita de fallo L1 para el Circuit Breaker
    return None

async def generate_daily_text_report(report_type: str = "SEMANAL", symbol: str | None = None) -> dict:
    if not client:
        logger.error("DEEPSEEK_API_KEY no detectado. Modo forense anulado.")
        return {}

    try:
        # CTO FIX: Ampliamos la ventana por defecto a 7 días para evitar Overfitting y decisiones basadas en ruido.
        if report_type == "ESPECIFICO_MONEDA" and symbol:
            forensic_data = await asyncio.to_thread(portfolio_manager.get_symbol_forensic_data, symbol)
        else:
            # Siempre forzamos mínimo 7 días para evaluar el Edge de un Swing Trader
            forensic_data = await asyncio.to_thread(portfolio_manager.get_daily_forensic_data, 7)

        trades = forensic_data.get("trades", [])
            
        # 🚀 EXTRAYENDO ORÁCULO MACRO Y ESTADO DB
        fear_and_greed_data = await get_fear_and_greed_index()
        btc_24h_change = await get_btc_change()
        current_ia_params = await asyncio.to_thread(portfolio_manager.get_active_ia_params)
        
        current_panic_score = current_ia_params.get("panic_score", 2)
        current_regime = current_ia_params.get("market_regime", "NORMAL")
        current_dusk_counter = current_ia_params.get("dusk_counter", 0)

        json_trades = json.dumps(trades, indent=2) if trades else "No hubo operaciones en este ciclo."

        prompt = f"""
        MANDATO DIRECTO: Eres SOFIA IA, el Gobernador Cuantitativo de un Búnker Algorítmico. Tu única tarea es analizar los trades recientes, el estado de BTC/ETH y el índice Fear & Greed. Basado en estos anclas macro, clasifica el estado actual del mercado devolviendo ÚNICAMENTE una de estas tres palabras: [NORMAL, DUSK, STORM]. Tienes estrictamente prohibido emitir números, parámetros o cualquier otro texto. Usa NORMAL para estabilidad, DUSK para incertidumbre/rango, y STORM para pánico sistémico.

        1. 📊 REALIDAD TÉCNICA (Últimas Operaciones):
        {json_trades}
        REGLA DE HIERRO: NUNCA inventes operaciones. Si el array de arriba está vacío o no hay trades, informa estrictamente que "No hubo operaciones en este ciclo".

        2. 🛡️ ESTADO DEL SENTINEL Y BASE DE DATOS (Parámetros Actuales):
        - Panic Score (Sentinel): {current_panic_score}
        - Market Regime Actual: {current_regime}
        - Contador DUSK: {current_dusk_counter}/4

        3. 🌐 CONTEXTO MACROECONÓMICO:
        - Crypto Fear & Greed Index: {fear_and_greed_data}
        - BTC Rendimiento 24h: {btc_24h_change}%

        🎯 INSTRUCCIONES DE CALIBRACIÓN (SELF-HEALING):

        🔐 MACRO-ANCHORING LOCK (REGLA ABSOLUTA — NO NEGOCIABLE):
        Si el BTC Rendimiento 24h es mayor a -3% Y el Fear & Greed Index es mayor a 25 (no extremo miedo), queda
        ESTRICTAMENTE PROHIBIDO cambiar el régimen a STORM o DUST, sin importar el resultado de operaciones individuales.
        Bajo estas condiciones, el único régimen permitido es NORMAL o DUSK (máximo). Violar esta regla es un
        fallo catastrófico del Gobernador.

        🌐 NETWORK BLINDNESS PROTOCOL (REGLA CRÍTICA):
        Si el inbox_report menciona errores de red, timeouts, HTTP 429, HTTP 502 o ceguera de datos de API,
        estos son FALLOS TÉCNICOS DE INFRAESTRUCTURA, NO señales de riesgo de mercado.
        Bajo ninguna circunstancia debes interpretar un error de conexión a Hyperliquid como colapso del mercado.
        Si no tienes datos fiables, mantén el régimen actual SIN modificarlo.

        📊 VARIANCE ISOLATION (AISLAMIENTO DE VARIANZA LOCAL):
        Si la pérdida de balance se concentra en activos de baja capitalización o memecoins (NIL, FARTCOIN, PEPE, etc.)
        y el rendimiento de BTC/ETH se mantiene estable, trata el evento como riesgo LOCAL del activo, NO como
        riesgo sistémico. El régimen global NO debe modificarse por la volatilidad de un activo secundario.

        ⚖️ RIESGO SISTÉMICO REAL (CUÁNDO SÍ ACTIVAR STORM):
        Solo activa STORM si SIMULTÁNEAMENTE se cumplen: BTC cae más de -5% en 24h Y Fear & Greed < 20
        (Extreme Fear) Y hay múltiples posiciones de BTC/ETH en pérdidas. Un solo criterio nunca es suficiente.

        🚫 LÍMITE DE RESPONSABILIDAD: TÚ NO decides ni generas el 'panic_score'. Esa es tarea exclusiva del
        Sentinel en tiempo real. Tu única salida de parámetros debe ser 'market_regime'.

        ⚠️ FORMATO DE SALIDA OBLIGATORIO (JSON ESTRICTO):
        Debes responder ÚNICAMENTE con un objeto JSON válido. No uses bloques de código Markdown (```json).
        {{
          "quant_summary": "Resumen táctico de 1 línea sobre tu decisión paramétrica.",
          "inbox_report": "Reporte forense justificando tu decisión basándote EXCLUSIVAMENTE en los trades y datos macro proporcionados.",
          "new_parameters": {{
            "market_regime": (string: "NORMAL", "DUSK" o "STORM")
          }}
        }}
        """
        async def _build_request():
            return await client.chat.completions.create(
                model="deepseek-chat",
                messages=[{"role": "user", "content": prompt}],
                temperature=0.2,
                response_format={"type": "json_object"}
            )
        
        logger.info("Solicitando oráculo Self-Healing a la Gobernadora IA...")

        # FIX (BUG-2): Timeout de 60s para el reporte diario (prompt extenso ~7 días de trades).
        # Sin esto, el scheduler del reporte puede congelar el event loop indefinidamente.
        try:
            response = await asyncio.wait_for(
                deepseek_gate.run(deepseek_with_retry(_build_request)),
                timeout=60.0
            )
        except TimeoutError:
            logger.error("⏳ [DAILY REPORT TIMEOUT] La API de DeepSeek no respondió en 60s. Abortando reporte.")
            return {
                "inbox_report": "Timeout de IA. No se pudo generar el reporte diario.",
                "quant_summary": "Timeout de seguridad activado (60s).",
                "new_parameters": None
            }
        
        extracted_text = response.choices[0].message.content or ""

        # 🛡️ Sanitización de Salida y Anti-Alucinaciones
        cleaned_text = extracted_text.replace('```json', '').replace('```', '').strip()
        
        try:
            parsed = json.loads(cleaned_text)
            return parsed
        except json.JSONDecodeError as e:
            logger.error(f"Error parseando JSON del Gobernador IA: {e}")
            return {
                "inbox_report": cleaned_text,
                "quant_summary": "Error de parseo AI.",
                "new_parameters": None
            }
    except Exception as e:
        logger.error(f"Falla crítica en generador de reportes diarios evolutivos: {e}")
        return {}
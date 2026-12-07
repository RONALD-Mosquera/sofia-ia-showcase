import contextvars
import json
import logging
import math
import multiprocessing
import os
import threading
import time
from bisect import bisect_right
from collections.abc import Iterable
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import psycopg2
import psycopg2.extras
import psycopg2.pool
from psycopg2.extras import RealDictCursor

from config import DEFI_SKIM_DEFAULT_PCT, DEFI_SKIM_MAX_PCT, DEFI_SKIM_MIN_PCT
from sectors import clean_symbol
from strategy_params import compute_max_notional_size

logger = logging.getLogger(__name__)

# H2.6 (Directiva 3 - CTO Override): Variable de contexto para compartir la
# conexión de BD a través de la misma cadena de ejecución / hilo.
_db_conn_ctx = contextvars.ContextVar('db_connection', default=None)

# 🛡️ [FIX EC-3] Claves enteras estáticas para pg_try_advisory_xact_lock por estrategia.
# Sustituye hashtext(trigger_source) en can_open_position para:
# 1. Eliminar el overhead de hashing en PostgreSQL (CPU del DB server).
# 2. Suprimir a 0 el riesgo probabilístico de colisión de hashtext (1/2³²).
# 3. Garantizar que nuevas estrategias tengan una clave explícita y auditada.
# SSOT: Si se añade una estrategia nueva, agregar su clave aquí.
_ADVISORY_STRATEGY_LOCKS: dict[str, int] = {
    "Vam_elite":  1002,
    "COMBINED":   1003,
    "Fenix_elite": 1004,
}
_ADVISORY_STRATEGY_LOCK_DEFAULT = 1099  # Fallback para estrategias no registradas

class PortfolioManager:
    def __init__(self):
        self.db_url = os.getenv("DATABASE_URL")
        self.pool = None
        # 🛡️ C3 FIX — Lock de instancia. Impide que dos corrutinas (watchdog + ratchet)
        # reconstruyan la pool a la vez tras una caída de Railway, lo que dejaba
        # pools huérfanas fugando hasta 20 sockets cada una.
        self._pool_lock = threading.Lock()
        # 🛡️ ESCUDO DE CONCURRENCIA L1: Semáforo para prevenir saturación de DB
        self._db_sem = threading.Semaphore(10)
        if multiprocessing.current_process().name == "MainProcess":
            self._init_pool()
            self._init_db()

        self.balance = 1000.0
        self.risk_per_trade = 0.01   # Fallback predeterminado, controlado dinámicamente

    def _init_pool(self):
        if not self.db_url:
            logger.warning("DATABASE_URL no configurada, fallarán las conexiones a BD.")
            return

        retries = 5
        while retries > 0:
            try:
                # Pool acotado para VPS de recursos restringidos y defensa ante pool exhaustion
                self.pool = psycopg2.pool.ThreadedConnectionPool(2, 12, self.db_url, connect_timeout=5)
                logger.info("Conexión exitosa a PostgreSQL (Thread-Safe Pool - maxconn 12)")
                break
            except Exception as e:
                retries -= 1
                logger.error(f"Error conectando a BD: {e}. Reintentos restantes: {retries}")
                time.sleep(2)
                
        if not self.pool:
            logger.error("No se pudo establecer el pool de conexiones a PostgreSQL.")
        else:
            conn = None
            try:
                conn = self.pool.getconn()
                cursor = conn.cursor()
                cursor.execute("SELECT 1")
                conn.commit()
                cursor.close()
                logger.info("Health Check DB OK: Conexión y permisos verificados con éxito.")
            except Exception as e:
                logger.critical(f"HEALTH CHECK FAIL: PostgreSQL no responde a peticiones o faltan permisos. ERROR: {e}")
            finally:
                if conn:
                    self.pool.putconn(conn)

    @contextmanager
    def get_connection(self):
        # H2.6: Si hay una transacción activa en este context/thread, la reutilizamos
        # inmediatamente sin adquirir el semáforo ni tocar el pool, evitando deadlocks.
        active_conn = _db_conn_ctx.get()
        if active_conn is not None:
            yield active_conn
            return

        # 🛡️ Adquirir el semáforo para limitar la concurrencia en este hilo/corrutina
        acquired = self._db_sem.acquire(timeout=10.0)
        if not acquired:
            raise psycopg2.OperationalError("Database connection pool semaphore timeout - pool exhausted")
        conn = None
        try:
            for attempt in range(3):
                # 🛡️ C3 FIX — Doble verificación bajo lock.
                # `ThreadedConnectionPool.closed` existe en psycopg2 y refleja si la
                # pool fue cerrada (p.ej. por reinicio del proceso o error fatal).
                if not self.pool or getattr(self.pool, 'closed', 0):
                    with self._pool_lock:
                        if not self.pool or getattr(self.pool, 'closed', 0):
                            self._init_pool()
                try:
                    if not self.pool:
                        raise RuntimeError("Database connection pool is not available")
                    conn = self.pool.getconn()
                    # 🛡️ Pre-ping check
                    with conn.cursor() as ping_cursor:
                        ping_cursor.execute("SELECT 1")
                    break  # Conexión saludable obtenida
                except (psycopg2.OperationalError, psycopg2.InterfaceError) as ping_err:
                    logger.warning(f"⚠️ [DB PRE-PING FAIL] Conexión muerta en intento {attempt+1}/3: {ping_err}")
                    pool_broken = False
                    if conn is not None:
                        try:
                            if self.pool:
                                self.pool.putconn(conn, close=True)
                        except Exception:
                            pool_broken = True
                            try:
                                conn.close()
                            except Exception:
                                pass
                        conn = None
                    else:
                        pool_broken = True
                    # H-28: descartar solo la conexión individual muerta con putconn(close=True);
                    # no destruir conexiones activas de otros hilos con closeall().
                    if self.pool and (pool_broken or getattr(self.pool, "closed", 0)):
                        with self._pool_lock:
                            if self.pool and (pool_broken or getattr(self.pool, "closed", 0)):
                                self.pool = None
                    time.sleep(1)

            if not conn:
                raise psycopg2.OperationalError("No se pudo obtener una conexión saludable a la base de datos tras 3 intentos.")

            yield conn
            conn.commit()
        except Exception as e:
            if conn:
                try:
                    conn.rollback()
                except Exception:
                    pass
            raise e
        finally:
            try:
                if conn and self.pool and not getattr(self.pool, 'closed', 0):
                    # Determina si la conexión está rota y debe ser purgada del pool.
                    is_poisoned = conn.closed != 0
                    try:
                        self.pool.putconn(conn, close=is_poisoned)
                    except Exception:
                        try:
                            conn.close()
                        except Exception:
                            pass
            finally:
                self._db_sem.release()

    @contextmanager
    def transaction(self):
        """
        H2.6 (Directiva 3 — CTO Override): Context manager transaccional que usa
        contextvars.ContextVar para compartir implícitamente una conexión dentro
        del mismo contexto de ejecución (hilo del ThreadPoolExecutor).

        A diferencia de threading.local(), ContextVar es seguro con asyncio y con
        el reciclaje de hilos del ThreadPool: el token se resetea en el finally,
        garantizando que ninguna tarea posterior herede el estado de la conexión.

        Uso: `with self.transaction() as conn:` en can_open_position.
        Las llamadas internas a get_connection() reusarán la misma conexión
        sin abrir nuevas ni agotar el pool.
        """
        # Si ya existe una transacción activa (llamada anidada), reutilizarla
        existing = _db_conn_ctx.get()
        if existing is not None:
            yield existing
            return

        # Abrir nueva conexión real y registrarla en el ContextVar
        with self.get_connection() as conn:
            token = _db_conn_ctx.set(conn)
            try:
                yield conn
            finally:
                # Reset garantizado: ninguna tarea reciclada del pool heredará esta conexión
                _db_conn_ctx.reset(token)

    def _init_db(self):
        if not self.pool:
            return
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute('''
                        CREATE TABLE IF NOT EXISTS open_positions (
                            id SERIAL PRIMARY KEY,
                            symbol TEXT,
                            direction TEXT,
                            entry_price DOUBLE PRECISION,
                            sl_price DOUBLE PRECISION,
                            initial_sl_price DOUBLE PRECISION,
                            atr DOUBLE PRECISION,
                            position_size DOUBLE PRECISION,
                            risk_amount DOUBLE PRECISION,
                            margin_used DOUBLE PRECISION,
                            is_breakeven INTEGER DEFAULT 0,
                            opened_at TIMESTAMP,
                            extreme_price DOUBLE PRECISION,
                            pnl DOUBLE PRECISION DEFAULT 0.0,
                            realized_pnl DOUBLE PRECISION DEFAULT 0.0,
                            tp_price DOUBLE PRECISION DEFAULT 0.0,
                            ml_features JSONB,
                            status VARCHAR(50) DEFAULT 'OPEN',
                            trigger_source VARCHAR(100),
                            scale_out_enabled BOOLEAN DEFAULT FALSE,
                            trailing_distance_atr DOUBLE PRECISION DEFAULT 2.5,
                            scaled_out BOOLEAN DEFAULT FALSE
                        )
                    ''')
                    
                    cursor.execute('''
                        CREATE TABLE IF NOT EXISTS inbox_messages (
                            id SERIAL PRIMARY KEY,
                            timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                            title VARCHAR(255),
                            content TEXT,
                            is_read BOOLEAN DEFAULT FALSE
                        )
                    ''')

                    cursor.execute('''
                        CREATE TABLE IF NOT EXISTS closed_positions (
                            id SERIAL PRIMARY KEY,
                            symbol TEXT,
                            direction TEXT,
                            entry_price DOUBLE PRECISION,
                            exit_price DOUBLE PRECISION,
                            pnl DOUBLE PRECISION,
                            reason TEXT,
                            opened_at TIMESTAMP,
                            closed_at TIMESTAMP,
                            account_balance DOUBLE PRECISION DEFAULT 0.0,
                            ml_features JSONB
                        )
                    ''')
                    # 🛡️ CTO FIX (Equity Curve): Migración idempotente para producción.
                    # Las BD ya desplegadas no tienen la columna; ADD COLUMN IF NOT EXISTS
                    # garantiza un upgrade seguro sin tocar los registros históricos.
                    cursor.execute("ALTER TABLE closed_positions ADD COLUMN IF NOT EXISTS account_balance DOUBLE PRECISION DEFAULT 0.0")
                    cursor.execute("ALTER TABLE closed_positions ADD COLUMN IF NOT EXISTS initial_sl_price DOUBLE PRECISION")
                    cursor.execute("ALTER TABLE closed_positions ADD COLUMN IF NOT EXISTS fees DOUBLE PRECISION DEFAULT 0.0")
                    cursor.execute("ALTER TABLE open_positions ADD COLUMN IF NOT EXISTS realized_pnl DOUBLE PRECISION DEFAULT 0.0")
                    cursor.execute("ALTER TABLE open_positions ADD COLUMN IF NOT EXISTS entry_fees DOUBLE PRECISION DEFAULT 0.0")
                    cursor.execute("ALTER TABLE open_positions ADD COLUMN IF NOT EXISTS partial_fees DOUBLE PRECISION DEFAULT 0.0")
                    
                    cursor.execute('''
                        CREATE TABLE IF NOT EXISTS push_subscriptions (
                            id SERIAL PRIMARY KEY,
                            endpoint TEXT UNIQUE,
                            p256dh TEXT,
                            auth TEXT
                        )
                    ''')

                    cursor.execute('''
                        CREATE TABLE IF NOT EXISTS bot_settings (
                            id INT PRIMARY KEY,
                            status INT DEFAULT 1
                        )
                    ''')
                    
                    # ─── FRONTEND CACHE: Estado en vivo (equity real para Heat) ──
                    cursor.execute('''
                        CREATE TABLE IF NOT EXISTS system_state (
                            id INT PRIMARY KEY CHECK (id = 1),
                            balance DOUBLE PRECISION DEFAULT 0.0,
                            max_balance DOUBLE PRECISION DEFAULT 0.0,
                            equity DOUBLE PRECISION DEFAULT 0.0,
                            floating_pnl DOUBLE PRECISION DEFAULT 0.0,
                            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                        )
                    ''')    
                    
            # Migraciones y Seeders
            try:
                with self.get_connection() as conn:
                    with conn.cursor() as cursor:
                        cursor.execute("ALTER TABLE system_state ADD COLUMN IF NOT EXISTS defi_skimming_total DOUBLE PRECISION DEFAULT 0.0")
                        cursor.execute("ALTER TABLE open_positions ADD COLUMN IF NOT EXISTS extreme_price DOUBLE PRECISION")
                        cursor.execute("UPDATE open_positions SET extreme_price = entry_price WHERE extreme_price IS NULL")
                        cursor.execute("ALTER TABLE open_positions ADD COLUMN IF NOT EXISTS initial_sl_price DOUBLE PRECISION")
                        cursor.execute("UPDATE open_positions SET initial_sl_price = sl_price WHERE initial_sl_price IS NULL")
                        cursor.execute("ALTER TABLE open_positions ADD COLUMN IF NOT EXISTS pnl DOUBLE PRECISION DEFAULT 0.0")
                        cursor.execute("ALTER TABLE open_positions ADD COLUMN IF NOT EXISTS tp_price DOUBLE PRECISION DEFAULT 0.0")
                        cursor.execute("ALTER TABLE system_state ADD COLUMN IF NOT EXISTS max_balance DOUBLE PRECISION DEFAULT 0.0")
                        cursor.execute("ALTER TABLE closed_positions ADD COLUMN IF NOT EXISTS pnl DOUBLE PRECISION DEFAULT 0.0")
                        cursor.execute("ALTER TABLE closed_positions ADD COLUMN IF NOT EXISTS ml_features JSONB")
                        cursor.execute("ALTER TABLE open_positions ADD COLUMN IF NOT EXISTS ml_features JSONB")
                        cursor.execute("ALTER TABLE open_positions ADD COLUMN IF NOT EXISTS status VARCHAR(50) DEFAULT 'OPEN'")
                        cursor.execute("ALTER TABLE open_positions ADD COLUMN IF NOT EXISTS trigger_source VARCHAR(100)")
                        cursor.execute("ALTER TABLE open_positions ADD COLUMN IF NOT EXISTS scale_out_enabled BOOLEAN DEFAULT FALSE")
                        cursor.execute("ALTER TABLE open_positions ADD COLUMN IF NOT EXISTS trailing_distance_atr DOUBLE PRECISION DEFAULT 2.5")
                        cursor.execute("ALTER TABLE open_positions ADD COLUMN IF NOT EXISTS scaled_out BOOLEAN DEFAULT FALSE")
                        cursor.execute("ALTER TABLE inbox_messages ADD COLUMN IF NOT EXISTS is_hidden BOOLEAN DEFAULT FALSE")
                        cursor.execute("ALTER TABLE bot_settings ADD COLUMN IF NOT EXISTS system_paused BOOLEAN DEFAULT FALSE")
                        cursor.execute("ALTER TABLE bot_settings ADD COLUMN IF NOT EXISTS hard_kill_lock BOOLEAN DEFAULT FALSE")
                        cursor.execute("ALTER TABLE bot_settings ADD COLUMN IF NOT EXISTS risk_modifier DOUBLE PRECISION DEFAULT 1.0")
                        cursor.execute("ALTER TABLE closed_positions ADD COLUMN IF NOT EXISTS trigger_source VARCHAR(100)")
                        # NOTA [H7 de la re-auditoría]: los ALTER de `strategy_risk_state` NO van
                        # aquí. Todo este bloque comparte un único `try`, así que un ALTER sobre
                        # una tabla que aún no existe lanzaría UndefinedTable, el `except` lo
                        # degradaría a WARNING y ABORTARÍA el resto de migraciones (ia_settings, la
                        # propia tabla y los seeds). Se ejecutan justo DESPUÉS de su CREATE TABLE.

                        cursor.execute('''
                            CREATE TABLE IF NOT EXISTS ia_settings (
                                id INT PRIMARY KEY CHECK (id = 1),
                                market_regime VARCHAR(50) DEFAULT 'NORMAL',
                                panic_score INTEGER DEFAULT 2,
                                dusk_counter INTEGER DEFAULT 0
                            )
                        ''')

                        cursor.execute('''
                            CREATE TABLE IF NOT EXISTS "User" (
                                id SERIAL PRIMARY KEY,
                                wallet_address VARCHAR(255) UNIQUE NOT NULL,
                                status VARCHAR(50) DEFAULT 'ACTIVE',
                                role VARCHAR(50) DEFAULT 'ADMIN',
                                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                            )
                        ''')

                        # Auto-migración (añadir columnas SSOT y eliminar las obsoletas (Dormant Purge))
                        cursor.execute("ALTER TABLE ia_settings ADD COLUMN IF NOT EXISTS market_regime VARCHAR(50) DEFAULT 'NORMAL'")
                        cursor.execute("ALTER TABLE ia_settings ALTER COLUMN market_regime SET DEFAULT 'NORMAL'")
                        cursor.execute("ALTER TABLE ia_settings ADD COLUMN IF NOT EXISTS panic_score INTEGER DEFAULT 2")
                        cursor.execute("ALTER TABLE ia_settings ALTER COLUMN panic_score SET DEFAULT 2")
                        cursor.execute("ALTER TABLE ia_settings ADD COLUMN IF NOT EXISTS dusk_counter INTEGER DEFAULT 0")
                        
                        # Columnas cuantitativas para Sentinel 2.0 Fundamental Analysis
                        cursor.execute("ALTER TABLE ia_settings ADD COLUMN IF NOT EXISTS fundamental_sentiment_score DOUBLE PRECISION DEFAULT 0.0")
                        cursor.execute("ALTER TABLE ia_settings ADD COLUMN IF NOT EXISTS funding_rate_status VARCHAR(50) DEFAULT 'NEUTRAL'")
                        cursor.execute("ALTER TABLE ia_settings ADD COLUMN IF NOT EXISTS macro_catalysts_active BOOLEAN DEFAULT FALSE")
                        
                        # --- 🛡️ SISTEMA DE ÉPOCAS (AMNESIA TÁCTICA & HIGH-WATERMARK CLAWBACK) ---
                        # Migración segura e idempotente para producción (ADD COLUMN IF NOT EXISTS)
                        cursor.execute("ALTER TABLE ia_settings ADD COLUMN IF NOT EXISTS is_epoch_active BOOLEAN DEFAULT FALSE")
                        cursor.execute("ALTER TABLE ia_settings ADD COLUMN IF NOT EXISTS epoch_high_watermark DOUBLE PRECISION DEFAULT 0.0")
                        cursor.execute("ALTER TABLE ia_settings ADD COLUMN IF NOT EXISTS drawdown_cooldown_until TIMESTAMP WITH TIME ZONE DEFAULT NULL")
                        cursor.execute("ALTER TABLE ia_settings ADD COLUMN IF NOT EXISTS auto_recoveries_24h INTEGER DEFAULT 0")
                        cursor.execute("ALTER TABLE ia_settings ADD COLUMN IF NOT EXISTS last_drawdown_ts TIMESTAMP WITH TIME ZONE DEFAULT NULL")
                        cursor.execute("ALTER TABLE ia_settings ADD COLUMN IF NOT EXISTS warm_up_trades_remaining INTEGER DEFAULT 0")
                        cursor.execute("ALTER TABLE ia_settings ADD COLUMN IF NOT EXISTS defi_skim_pct DOUBLE PRECISION DEFAULT 0.08")
                        cursor.execute("ALTER TABLE closed_positions ADD COLUMN IF NOT EXISTS status VARCHAR(50) DEFAULT 'CLOSED'")

                        # H2.3: Migración faltante — anomaly_status referenciado por get/set_anomaly_status
                        # pero ausente en _init_db. Sin esta columna, la tabla bot_settings lanza
                        # un ProgrammingError silencioso en producción (BD ya desplegada).
                        cursor.execute("ALTER TABLE bot_settings ADD COLUMN IF NOT EXISTS anomaly_status INTEGER DEFAULT 0")

                        # Persistencia durable del ciclo de vida de la API Key de Hyperliquid (180 días)
                        cursor.execute("ALTER TABLE bot_settings ADD COLUMN IF NOT EXISTS hl_api_created_at TIMESTAMP WITH TIME ZONE DEFAULT NULL")
                        cursor.execute("ALTER TABLE bot_settings ADD COLUMN IF NOT EXISTS hl_api_expires_at TIMESTAMP WITH TIME ZONE DEFAULT NULL")
                        cursor.execute("ALTER TABLE bot_settings ADD COLUMN IF NOT EXISTS hl_api_source VARCHAR(32) DEFAULT 'UNCONFIGURED'")
                        cursor.execute("ALTER TABLE bot_settings ADD COLUMN IF NOT EXISTS hl_api_agent_address VARCHAR(64) DEFAULT NULL")
                        cursor.execute("ALTER TABLE bot_settings ADD COLUMN IF NOT EXISTS hl_api_agent_name VARCHAR(128) DEFAULT NULL")
                        cursor.execute("ALTER TABLE bot_settings ADD COLUMN IF NOT EXISTS hl_api_last_l1_sync_at TIMESTAMP WITH TIME ZONE DEFAULT NULL")
                        cursor.execute("ALTER TABLE bot_settings ADD COLUMN IF NOT EXISTS hl_api_last_alert_tier VARCHAR(32) DEFAULT NULL")
                        cursor.execute("ALTER TABLE bot_settings ADD COLUMN IF NOT EXISTS hl_api_last_alert_at TIMESTAMP WITH TIME ZONE DEFAULT NULL")
                        
                        # Purga explícita de columnas obsoletas (SSOT Enforcement) aislada con SAVEPOINT
                        # para no envenenar la transacción PostgreSQL si una dependencia bloquea el DROP.
                        try:
                            cursor.execute("SAVEPOINT ssot_drop")
                            cursor.execute("ALTER TABLE ia_settings DROP COLUMN IF EXISTS vam_threshold_day")
                            cursor.execute("ALTER TABLE ia_settings DROP COLUMN IF EXISTS vam_threshold_night")
                            cursor.execute("ALTER TABLE ia_settings DROP COLUMN IF EXISTS fit_k_multiplier")
                            cursor.execute("RELEASE SAVEPOINT ssot_drop")
                        except Exception as e:
                            cursor.execute("ROLLBACK TO SAVEPOINT ssot_drop")
                            logger.debug(f"Migración SSOT (Drop): {e}")

                        default_regime = 'NORMAL'
                        
                        cursor.execute("SELECT COUNT(*) FROM ia_settings WHERE id = 1")
                        if cursor.fetchone()[0] == 0:
                            cursor.execute('''
                                INSERT INTO ia_settings (
                                    id, market_regime, panic_score, dusk_counter
                                ) VALUES (1, %s, 2, 0)
                            ''', (default_regime,))

                        from config import HYPERLIQUID_WALLET_ADDRESS
                        if HYPERLIQUID_WALLET_ADDRESS and HYPERLIQUID_WALLET_ADDRESS != "INGRESAR_WALLET_AQUI":
                            cursor.execute('SELECT COUNT(*) FROM "User"')
                            if cursor.fetchone()[0] == 0:
                                cursor.execute(
                                    'INSERT INTO "User" (wallet_address, status, role) VALUES (%s, %s, %s)',
                                    (HYPERLIQUID_WALLET_ADDRESS.lower(), 'ACTIVE', 'ADMIN')
                                )
                        cursor.execute("""
                            UPDATE ia_settings 
                            SET market_regime = COALESCE(market_regime, %s)
                            WHERE id = 1
                        """, (default_regime,))

                        cursor.execute('INSERT INTO bot_settings (id, system_paused, hard_kill_lock) VALUES (1, FALSE, FALSE) ON CONFLICT DO NOTHING')
                        cursor.execute("INSERT INTO system_state (id, balance, max_balance, equity, floating_pnl) VALUES (1, 0.0, 0.0, 0.0, 0.0) ON CONFLICT (id) DO NOTHING")

                        # ─── CONTROL DE RIESGO DUAL-MOTOR: ESTADOS FROZEN & BACKOFF (SSOT) ──
                        cursor.execute('''
                            CREATE TABLE IF NOT EXISTS strategy_risk_state (
                                strategy_name VARCHAR(50) PRIMARY KEY,
                                status VARCHAR(20) DEFAULT 'ACTIVE',
                                frozen_reason TEXT,
                                frozen_at TIMESTAMP WITH TIME ZONE,
                                calibration_attempt INTEGER DEFAULT 0,
                                next_calibration_at TIMESTAMP WITH TIME ZONE,
                                last_calibration_at TIMESTAMP WITH TIME ZONE,
                                last_pf DOUBLE PRECISION,
                                last_max_dd DOUBLE PRECISION,
                                dd_calibrado DOUBLE PRECISION DEFAULT 10.0,
                                -- [REMEDIACIÓN · B2/D5] Estado de Drawdown DURABLE:
                                -- antes vivía sólo en RAM y se reseteba en cada reinicio.
                                initial_allocation DOUBLE PRECISION DEFAULT 0.0,
                                strategy_hwm DOUBLE PRECISION DEFAULT 0.0,
                                strategy_realized_pnl DOUBLE PRECISION DEFAULT 0.0,
                                last_calibration_json TEXT,
                                updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                            )
                        ''')
                        # ── [REMEDIACIÓN 2026-09-10 · B2/D5] ESTADO DE DD DURABLE ──────────
                        # Sin estas columnas, `strategy_realized_pnl` y `strategy_hwm` vivían
                        # SÓLO en RAM: cada reinicio reseteaba el Drawdown de estrategia a 0 y
                        # olvidaba las pérdidas ya cerradas (el FROZEN sobrevivía, la métrica
                        # que lo justifica no). `initial_allocation` es además el ANCLA DE ÉPOCA
                        # (decisión del operador: inmutable), que debe sobrevivir al reinicio.
                        # [H7 de la re-auditoría] Se ejecutan DESPUÉS del CREATE TABLE: en una BD
                        # nueva un ALTER sobre una tabla inexistente lanzaba UndefinedTable y el
                        # `except` de este bloque abortaba el resto de migraciones.
                        cursor.execute("ALTER TABLE strategy_risk_state ADD COLUMN IF NOT EXISTS initial_allocation DOUBLE PRECISION DEFAULT 0.0")
                        cursor.execute("ALTER TABLE strategy_risk_state ADD COLUMN IF NOT EXISTS strategy_hwm DOUBLE PRECISION DEFAULT 0.0")
                        cursor.execute("ALTER TABLE strategy_risk_state ADD COLUMN IF NOT EXISTS strategy_realized_pnl DOUBLE PRECISION DEFAULT 0.0")
                        cursor.execute("ALTER TABLE strategy_risk_state ADD COLUMN IF NOT EXISTS last_calibration_json TEXT")
                        cursor.execute("ALTER TABLE strategy_risk_state ADD COLUMN IF NOT EXISTS last_pf DOUBLE PRECISION")
                        cursor.execute("ALTER TABLE strategy_risk_state ADD COLUMN IF NOT EXISTS last_max_dd DOUBLE PRECISION")
                        cursor.execute("""
                            INSERT INTO strategy_risk_state (strategy_name, status, dd_calibrado)
                            VALUES ('Vam_elite', 'ACTIVE', 10.0), ('Fenix_elite', 'ACTIVE', 10.0)
                            ON CONFLICT (strategy_name) DO NOTHING
                        """)
                        cursor.execute("""
                            UPDATE strategy_risk_state SET status = 'PURGED', updated_at = NOW() WHERE strategy_name = 'Vam_meme'
                        """)
                        cursor.execute(
                            "ALTER TABLE system_state ADD COLUMN IF NOT EXISTS epoch_skimming_baseline "
                            "DOUBLE PRECISION DEFAULT 0.0"
                        )
                        cursor.execute(
                            "ALTER TABLE system_state ADD COLUMN IF NOT EXISTS skim_hwm "
                            "DOUBLE PRECISION DEFAULT 0.0"
                        )
                        cursor.execute(
                            "ALTER TABLE system_state ADD COLUMN IF NOT EXISTS pending_skim_usdc "
                            "DOUBLE PRECISION DEFAULT 0.0"
                        )
                        cursor.execute(
                            "ALTER TABLE system_state ADD COLUMN IF NOT EXISTS last_skim_at "
                            "TIMESTAMP DEFAULT NULL"
                        )
                        cursor.execute("""
                            CREATE TABLE IF NOT EXISTS defi_skim_ledger (
                                id SERIAL PRIMARY KEY,
                                period_key VARCHAR(16) UNIQUE NOT NULL,
                                biweekly_realized_pnl DOUBLE PRECISION DEFAULT 0.0,
                                skimmable_profit DOUBLE PRECISION DEFAULT 0.0,
                                skim_pct DOUBLE PRECISION DEFAULT 0.08,
                                amount_usdc DOUBLE PRECISION DEFAULT 0.0,
                                pending_after DOUBLE PRECISION DEFAULT 0.0,
                                skim_hwm_after DOUBLE PRECISION DEFAULT 0.0,
                                status VARCHAR(32) NOT NULL,
                                reason TEXT,
                                tx_response TEXT,
                                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                            )
                        """)
                        cursor.execute("""
                            CREATE TABLE IF NOT EXISTS capital_flows (
                                id SERIAL PRIMARY KEY,
                                flow_type VARCHAR(16) NOT NULL CHECK (flow_type IN ('DEPOSIT', 'WITHDRAWAL')),
                                amount_usdc DOUBLE PRECISION NOT NULL CHECK (amount_usdc > 0),
                                net_delta_usdc DOUBLE PRECISION NOT NULL,
                                balance_after DOUBLE PRECISION DEFAULT 0.0,
                                reason TEXT,
                                source VARCHAR(32) DEFAULT 'AUTO_FLOW_DETECTOR',
                                created_at TIMESTAMP NOT NULL
                            )
                        """)
                        cursor.execute("""
                            CREATE TABLE IF NOT EXISTS reconciled_l1_fills (
                                fill_key VARCHAR(128) PRIMARY KEY,
                                symbol VARCHAR(32),
                                reason VARCHAR(64),
                                reconciled_at TIMESTAMP NOT NULL
                            )
                        """)
                        cursor.execute(
                            "CREATE INDEX IF NOT EXISTS idx_reconciled_l1_fills_at "
                            "ON reconciled_l1_fills (reconciled_at DESC)"
                        )
                        cursor.execute(
                            "CREATE INDEX IF NOT EXISTS idx_capital_flows_created_at ON capital_flows (created_at)"
                        )
            except Exception as e:
                logger.error(f"❌ [DB MIGRATIONS] Error en migraciones _init_db: {e}", exc_info=True)
                
        except Exception as e:
            logger.error("Error inicializando DB de portfolio: %s", e, exc_info=True)

    def get_system_locks(self) -> dict:
        """
        Retorna el estado de los candados del sistema.
        - system_paused: Controlado por el Sentinel (Reactivo).
        - hard_kill_lock: Controlado por el Max Drawdown (Emergencia, requiere intervención manual).
        - risk_modifier: Modificador dinámico de riesgo (ej. DUCKS = 0.50).
        """
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute("SELECT system_paused, hard_kill_lock, risk_modifier FROM bot_settings WHERE id = 1")
                    row = cursor.fetchone()
                    if row:
                        return {"system_paused": bool(row[0]), "hard_kill_lock": bool(row[1]), "risk_modifier": float(row[2]) if row[2] is not None else 1.0}
                    return {"system_paused": False, "hard_kill_lock": False, "risk_modifier": 1.0}
        except Exception as e:
            logger.error(f"Error leyendo candados de BD: {e}", exc_info=True)
            return {"system_paused": True, "hard_kill_lock": False, "risk_modifier": 1.0}

    def update_risk_modifier(self, risk: float) -> bool:
        """
        Persiste el modificador de riesgo en la base de datos para evitar desincronización RAM-DB
        ante reinicios del watchdog.
        """
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute("UPDATE bot_settings SET risk_modifier = %s WHERE id = 1", (risk,))
                conn.commit()
            return True
        except Exception as e:
            logger.error(f"Error actualizando risk_modifier en BD: {e}", exc_info=True)
            return False

    @staticmethod
    def _empty_hl_api_expiry_state() -> dict[str, Any]:
        return {
            "created_at": None,
            "expires_at": None,
            "source": "UNCONFIGURED",
            "agent_address": None,
            "agent_name": None,
            "last_l1_sync_at": None,
            "last_alert_tier": None,
            "last_alert_at": None,
        }

    @staticmethod
    def _normalize_utc_dt(value: Any) -> datetime | None:
        if value is None:
            return None
        if isinstance(value, datetime):
            return value if value.tzinfo else value.replace(tzinfo=UTC)
        return None

    def get_hl_api_expiry_state(self, *, raise_on_error: bool = False) -> dict[str, Any]:
        """Obtiene el estado persistido del vencimiento de la API Key de Hyperliquid."""
        try:
            with self.get_connection() as conn:
                with conn.cursor(cursor_factory=RealDictCursor) as cursor:
                    cursor.execute("""
                        SELECT hl_api_created_at, hl_api_expires_at, hl_api_source,
                               hl_api_agent_address, hl_api_agent_name, hl_api_last_l1_sync_at,
                               hl_api_last_alert_tier, hl_api_last_alert_at
                        FROM bot_settings WHERE id = 1
                    """)
                    row = cursor.fetchone()
            if not row:
                return self._empty_hl_api_expiry_state()
            return {
                "created_at": self._normalize_utc_dt(row.get("hl_api_created_at")),
                "expires_at": self._normalize_utc_dt(row.get("hl_api_expires_at")),
                "source": str(row.get("hl_api_source") or "UNCONFIGURED"),
                "agent_address": row.get("hl_api_agent_address"),
                "agent_name": row.get("hl_api_agent_name"),
                "last_l1_sync_at": self._normalize_utc_dt(row.get("hl_api_last_l1_sync_at")),
                "last_alert_tier": row.get("hl_api_last_alert_tier"),
                "last_alert_at": self._normalize_utc_dt(row.get("hl_api_last_alert_at")),
            }
        except Exception as e:
            logger.error(f"Error leyendo estado de vencimiento API Hyperliquid en BD: {e}", exc_info=True)
            if raise_on_error:
                raise
            return self._empty_hl_api_expiry_state()

    def save_hl_api_expiry_state(
        self,
        *,
        created_at: datetime | None,
        expires_at: datetime | None,
        source: str,
        agent_address: str | None = None,
        agent_name: str | None = None,
        last_l1_sync_at: datetime | None = None,
        preserve_existing_agent: bool = False,
    ) -> dict[str, Any]:
        """Persiste fechas y metadatos del vencimiento API en PostgreSQL y resetea alertas al renovar."""
        now_utc = datetime.now(UTC)
        new_created = self._normalize_utc_dt(created_at)
        new_expires = self._normalize_utc_dt(expires_at)
        new_sync = self._normalize_utc_dt(last_l1_sync_at)

        with self.get_connection() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cursor:
                cursor.execute(
                    "INSERT INTO bot_settings (id, system_paused, hard_kill_lock) VALUES (1, FALSE, FALSE) ON CONFLICT DO NOTHING"
                )
                cursor.execute("""
                    SELECT hl_api_expires_at, hl_api_agent_address, hl_api_agent_name,
                           hl_api_last_l1_sync_at, hl_api_last_alert_tier, hl_api_last_alert_at
                    FROM bot_settings WHERE id = 1
                """)
                prev = cursor.fetchone() or {}

                prev_expires = self._normalize_utc_dt(prev.get("hl_api_expires_at"))
                prev_agent = prev.get("hl_api_agent_address")

                eff_agent_address = prev_agent if (preserve_existing_agent and agent_address is None) else agent_address
                eff_agent_name = prev.get("hl_api_agent_name") if (preserve_existing_agent and agent_name is None) else agent_name
                eff_last_sync = (
                    self._normalize_utc_dt(prev.get("hl_api_last_l1_sync_at"))
                    if (preserve_existing_agent and new_sync is None)
                    else new_sync
                )

                agent_changed = bool(
                    eff_agent_address
                    and (prev_agent or "").strip().lower() != eff_agent_address.strip().lower()
                )
                should_reset_alerts = (
                    (new_expires is not None and (new_expires - now_utc) > timedelta(days=15))
                    or (prev_expires is None and new_expires is not None)
                    or (prev_expires is not None and new_expires is not None and (new_expires - prev_expires) > timedelta(hours=1))
                    or agent_changed
                )

                next_alert_tier = None if should_reset_alerts else prev.get("hl_api_last_alert_tier")
                next_alert_at = None if should_reset_alerts else self._normalize_utc_dt(prev.get("hl_api_last_alert_at"))

                cursor.execute(
                    """
                    UPDATE bot_settings
                    SET hl_api_created_at = %s,
                        hl_api_expires_at = %s,
                        hl_api_source = %s,
                        hl_api_agent_address = %s,
                        hl_api_agent_name = %s,
                        hl_api_last_l1_sync_at = %s,
                        hl_api_last_alert_tier = %s,
                        hl_api_last_alert_at = %s
                    WHERE id = 1
                    """,
                    (
                        new_created,
                        new_expires,
                        source,
                        eff_agent_address,
                        eff_agent_name,
                        eff_last_sync,
                        next_alert_tier,
                        next_alert_at,
                    ),
                )
            conn.commit()
        return self.get_hl_api_expiry_state()

    def record_hl_api_alert_sent(self, tier: str, sent_at: datetime | None = None) -> bool:
        """Registra el último hito de alerta enviado a Telegram para evitar spam tras reinicios."""
        ts = self._normalize_utc_dt(sent_at) or datetime.now(UTC)
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute(
                        "UPDATE bot_settings SET hl_api_last_alert_tier = %s, hl_api_last_alert_at = %s WHERE id = 1",
                        (tier, ts),
                    )
                conn.commit()
            return True
        except Exception as e:
            logger.error(f"Error registrando alerta API Hyperliquid en BD: {e}", exc_info=True)
            return False

    def get_active_ia_params(self) -> dict:
        fallback_params = {
            'market_regime': 'NORMAL',
            'panic_score': 2,
            'dusk_counter': 0,
            'is_epoch_active': False,
            'epoch_high_watermark': 0.0,
            'drawdown_cooldown_until': None,
            'auto_recoveries_24h': 0,
            'last_drawdown_ts': None,
            'warm_up_trades_remaining': 0,
            'defi_skim_pct': DEFI_SKIM_DEFAULT_PCT,
        }
        try:
            with self.get_connection() as conn:
                import psycopg2.extras
                with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cursor:
                    cursor.execute("""
                        SELECT market_regime, panic_score, dusk_counter,
                               fundamental_sentiment_score, funding_rate_status, macro_catalysts_active,
                               is_epoch_active, epoch_high_watermark,
                               drawdown_cooldown_until, auto_recoveries_24h, last_drawdown_ts,
                               warm_up_trades_remaining, defi_skim_pct
                        FROM ia_settings WHERE id = 1 LIMIT 1
                    """)
                    row = cursor.fetchone()
            
            if not row:
                return fallback_params
            
            return {
                'market_regime': str(row.get('market_regime') or 'NORMAL'),
                'panic_score': int(row.get('panic_score') if row.get('panic_score') is not None else 2),
                'dusk_counter': int(row.get('dusk_counter') or 0),
                'fundamental_sentiment_score': float(row.get('fundamental_sentiment_score') or 0.0),
                'funding_rate_status': str(row.get('funding_rate_status') or 'NEUTRAL'),
                'macro_catalysts_active': bool(row.get('macro_catalysts_active')),
                'is_epoch_active': bool(row.get('is_epoch_active')),
                'epoch_high_watermark': float(row.get('epoch_high_watermark') or 0.0),
                'drawdown_cooldown_until': row.get('drawdown_cooldown_until'),
                'auto_recoveries_24h': int(row.get('auto_recoveries_24h') or 0),
                'last_drawdown_ts': row.get('last_drawdown_ts'),
                'warm_up_trades_remaining': int(row.get('warm_up_trades_remaining') or 0),
                'defi_skim_pct': min(
                    max(
                        float(row.get('defi_skim_pct') if row.get('defi_skim_pct') is not None else DEFI_SKIM_DEFAULT_PCT),
                        DEFI_SKIM_MIN_PCT,
                    ),
                    DEFI_SKIM_MAX_PCT,
                ),
            }
        except Exception as e:
            logger.error(f"Error consultando el estado macro FSM: {e}. Usando FALLBACK.", exc_info=True)
            return {**fallback_params, "_db_fallback": True}

    def update_ia_settings_full(self, new_params: dict):
        """
        Ejecuta la inyección autónoma (Self-Healing) dictada por la Gobernadora (IA).
        Aplica la Regla de Enfriamiento Asimétrico (Slow Recovery / Fast Panic).
        Solo actualiza el market_regime y dusk_counter.
        """
        try:
            # Extraer dictamen del Oráculo
            new_regime = new_params.get("market_regime", "NORMAL").upper()
            
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    # Obtener estado actual
                    cursor.execute("SELECT market_regime, dusk_counter FROM ia_settings WHERE id = 1")
                    row = cursor.fetchone()
                    
                    if row:
                        current_regime = (row[0] or "NORMAL").upper()
                        current_dusk_counter = row[1] or 0
                    else:
                        current_regime = "NORMAL"
                        current_dusk_counter = 0

                    # ⏳ Lógica de Enfriamiento Asimétrico
                    final_regime = new_regime
                    final_dusk_counter = current_dusk_counter
                    
                    if new_regime == "STORM":
                        final_regime = "STORM"
                        final_dusk_counter = 0
                    elif new_regime == "DUSK":
                        final_regime = "DUSK"
                        final_dusk_counter += 1
                    elif new_regime == "NORMAL":
                        if current_regime == "STORM":
                            # Bloquear salto directo STORM -> NORMAL. Forzar DUSK.
                            final_regime = "DUSK"
                            final_dusk_counter = 1
                            logger.warning("🛡️ [FSM] Oráculo pidió NORMAL desde STORM. Bloqueado. Forzando paso a DUSK.")
                        elif current_regime == "DUSK":
                            if current_dusk_counter < 4:
                                final_regime = "DUSK"
                                final_dusk_counter += 1
                                logger.info(f"⏳ [FSM] Enfriamiento Asimétrico: DUSK vela {final_dusk_counter}/4. Se retrasa paso a NORMAL.")
                            else:
                                final_regime = "NORMAL"
                                final_dusk_counter = 0
                                logger.info("☀️ [FSM] Enfriamiento Asimétrico superado (4 velas en DUSK). Pasando a NORMAL.")
                        else:
                            final_regime = "NORMAL"
                            final_dusk_counter = 0

                    cursor.execute("""
                        UPDATE ia_settings
                        SET market_regime = %s,
                            dusk_counter = %s
                        WHERE id = 1
                    """, (final_regime, final_dusk_counter))
                    conn.commit()
            logger.info(f"🦾 [SELF-HEALING] Gobernadora inyectó régimen en BD: REGIME={final_regime}, DUSK_COUNTER={final_dusk_counter}")
            
        except Exception as e:
            logger.error(f"❌ [SELF-HEALING] Error al inyectar parámetros del Gobernador IA: {e}", exc_info=True)

    def get_current_heat(self, trigger_source: str | None = None, fail_closed: bool = True) -> float:
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    # 🛡️ FIX HEAT: Suma el riesgo REAL en $ de las posiciones donde SL < Entry (Long) o SL > Entry (Short)
                    query = """
                        SELECT SUM(risk_amount) 
                        FROM open_positions 
                        WHERE (
                            (direction = 'LONG' AND sl_price < entry_price) OR 
                            (direction = 'SHORT' AND sl_price > entry_price)
                        )
                    """
                    if trigger_source:
                        query += " AND trigger_source = %s"
                        cursor.execute(query, (trigger_source,))
                    else:
                        cursor.execute(query)
                        
                    row = cursor.fetchone()
                    total_risk_usd = float(row[0]) if row and row[0] else 0.0
            state = self.get_system_state() or {}
            equity = float(state.get('equity') or 0.0)
            if equity <= 0:
                if fail_closed:
                    logger.error("❌ [HEAT] Equity <= 0 o system_state vacío en modo fail-closed (retornando 1.0).")
                    return 1.0
                equity = 1000.0
            return total_risk_usd / equity
        except Exception as e:
            fallback = 1.0 if fail_closed else 0.0
            mode_label = "fail-closed" if fail_closed else "fail-open visible"
            logger.error(f"❌ [HEAT] Lectura de heat fallida (se devuelve {fallback} — {mode_label}): {e}", exc_info=True)
            return fallback

    def _read_heat_fail_closed(self, trigger_source: str | None = None) -> float:
        """Consulta get_current_heat en modo fail-closed tolerando mocks legacy sin kwarg fail_closed."""
        try:
            return self.get_current_heat(trigger_source=trigger_source, fail_closed=True)
        except TypeError:
            return self.get_current_heat(trigger_source=trigger_source)
    

    
    def get_anomaly_status(self) -> int:
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute("SELECT anomaly_status FROM bot_settings WHERE id = 1")
                    row = cursor.fetchone()
                    return int(row[0]) if row else 0
        except Exception as e:
            # F-09 Fail-Closed: retornar estado degradado (1) ante fallo de BD.
            logger.error(f"❌ [ANOMALY STATUS] Fallo leyendo anomaly_status (fail-closed => 1): {e}", exc_info=True)
            return 1

    def set_anomaly_status(self, level: int) -> bool:
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute("UPDATE bot_settings SET anomaly_status = %s WHERE id = 1", (level,))
                conn.commit()
            if level > 0:
                logger.warning(f"⚠️ [LORENTZIAN BREAKER] Estado de anomalía activado: NIVEL {level}")
            return True
        except Exception as e:
            logger.error(f"Error actualizando anomaly_status a {level}: {e}", exc_info=True)
            return False
            
    def update_panic_score(self, panic_score: int) -> bool:
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute(
                        "UPDATE ia_settings SET panic_score = %s WHERE id = 1",
                        (panic_score,)
                    )
                conn.commit()
            return True
        except Exception as e:
            logger.error(f"Error actualizando panic_score en ia_settings: {e}", exc_info=True)
            return False

    def update_fundamental_params(self, sentiment_score: float, funding_status: str, catalysts_active: bool) -> bool:
        """
        Actualiza los parámetros cuantitativos inyectados por el Sentinel 2.0
        """
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute('''
                        UPDATE ia_settings
                        SET fundamental_sentiment_score = %s,
                            funding_rate_status = %s,
                            macro_catalysts_active = %s
                        WHERE id = 1
                    ''', (sentiment_score, funding_status, catalysts_active))
                    conn.commit()
                    return cursor.rowcount > 0
        except Exception as e:
            logger.error(f"Error actualizando datos fundamentales: {e}", exc_info=True)
            return False

    def set_system_pause(self, is_paused: bool) -> bool:
        """
        Pausa preventiva dictada por el Sentinel.
        Si hard_kill_lock es True, aborta silenciosamente para no anular la emergencia estructural.
        """
        try:
            locks = self.get_system_locks()
            if locks["hard_kill_lock"]:
                logger.warning("🔒 [LOCK] Intento de modificar system_paused bloqueado por hard_kill_lock activo.")
                return False
            if bool(locks.get("system_paused")) == is_paused:
                return True

            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute("UPDATE bot_settings SET system_paused = %s WHERE id = 1", (is_paused,))
                conn.commit()
            
            estado_str = "PAUSADO" if is_paused else "ACTIVO"
            logger.warning(f"🚨 [CIRCUIT BREAKER] Estado del sistema modificado a {estado_str} por el Sentinel.")
            return True
        except Exception as e:
            logger.error(f"Error modificando system_paused: {e}", exc_info=True)
            return False

    def update_epoch_state(self, is_epoch_active: bool, epoch_high_watermark: float) -> bool:
        """
        Actualiza el estado de la Época táctica y su High Watermark local en ia_settings.
        """
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute("""
                        UPDATE ia_settings
                        SET is_epoch_active = %s,
                            epoch_high_watermark = %s
                        WHERE id = 1
                    """, (is_epoch_active, epoch_high_watermark))
                conn.commit()
            logger.info(f"🔄 [EPOCH STATE] Actualizado en BD: is_epoch_active={is_epoch_active}, epoch_high_watermark={epoch_high_watermark}")
            return True
        except Exception as e:
            logger.error(f"Error actualizando epoch_state en BD: {e}", exc_info=True)
            return False


    def decrement_warm_up_trades(self, strategy: str | None = None) -> int:
        """
        Reduce en 1 el contador de trades en fase warm-up tras cada trade completado.
        """
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute("""
                        UPDATE ia_settings
                        SET warm_up_trades_remaining = GREATEST(0, COALESCE(warm_up_trades_remaining, 0) - 1)
                        WHERE id = 1
                        RETURNING warm_up_trades_remaining
                    """)
                    row = cursor.fetchone()
                    conn.commit()
                    if row:
                        return int(row[0])
            return 0
        except Exception as e:
            logger.error(f"Error decrementando warm_up_trades_remaining: {e}", exc_info=True)
            return 0

    # ─── CONTROL DE RIESGO DUAL-MOTOR: PERSISTENCIA FROZEN & BACKOFF ──────────

    def get_strategy_risk_states(self) -> dict | None:
        """
        Retorna el estado de riesgo y calibración de todas las estrategias desde PostgreSQL.

        [P0-3 FIX 2026-09-10] Distingue "tabla vacía" de "lectura fallida":
          • tabla vacía  → devuelve el fallback ACTIVE (no hay nada persistido aún: correcto).
          • excepción    → devuelve None (fail-closed). Antes devolvía el fallback ACTIVE, de
            modo que un fallo transitorio de DB DESCONGELABA una estrategia FROZEN en el arranque.
        """
        fallback = {
            "Vam_elite": {"status": "ACTIVE", "dd_calibrado": 10.0, "frozen_reason": None, "calibration_attempt": 0},
            "Fenix_elite": {"status": "ACTIVE", "dd_calibrado": 10.0, "frozen_reason": None, "calibration_attempt": 0},
        }
        try:
            with self.get_connection() as conn:
                with conn.cursor(cursor_factory=RealDictCursor) as cursor:
                    cursor.execute("SELECT * FROM strategy_risk_state")
                    rows = cursor.fetchall()
                    if rows:
                        result = {}
                        for r in rows:
                            strat_dict = dict(r)
                            result[strat_dict["strategy_name"]] = strat_dict
                        return result
            return fallback
        except Exception as e:
            logger.error(f"❌ [STRATEGY RISK] Lectura fallida en strategy_risk_state (fail-closed → None): {e}", exc_info=True)
            return None

    def set_strategy_frozen_status(
        self,
        strategy_name: str,
        is_frozen: bool,
        reason: str | None = None,
        attempt: int = 1,
        next_calibration_at: datetime | None = None,
        dd_calibrado: float | None = None
    ) -> bool:
        """
        Actualiza el estado FROZEN / ACTIVE de una estrategia en la BD con su motivo y próximo intento.
        """
        try:
            now_utc = datetime.now(UTC)
            status_str = "FROZEN" if is_frozen else "ACTIVE"
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    if is_frozen:
                        cursor.execute("""
                            INSERT INTO strategy_risk_state (
                                strategy_name, status, frozen_reason, frozen_at,
                                calibration_attempt, next_calibration_at, dd_calibrado, updated_at
                            ) VALUES (%s, %s, %s, %s, %s, %s, COALESCE(%s, 10.0), %s)
                            ON CONFLICT (strategy_name) DO UPDATE SET
                                status = EXCLUDED.status,
                                frozen_reason = EXCLUDED.frozen_reason,
                                frozen_at = COALESCE(strategy_risk_state.frozen_at, EXCLUDED.frozen_at),
                                calibration_attempt = EXCLUDED.calibration_attempt,
                                next_calibration_at = EXCLUDED.next_calibration_at,
                                dd_calibrado = COALESCE(EXCLUDED.dd_calibrado, strategy_risk_state.dd_calibrado),
                                updated_at = EXCLUDED.updated_at
                        """, (strategy_name, status_str, reason, now_utc, attempt, next_calibration_at, dd_calibrado, now_utc))
                    else:
                        cursor.execute("""
                            INSERT INTO strategy_risk_state (
                                strategy_name, status, frozen_reason, frozen_at,
                                calibration_attempt, next_calibration_at, dd_calibrado, updated_at
                            ) VALUES (%s, %s, NULL, NULL, 0, NULL, COALESCE(%s, 10.0), %s)
                            ON CONFLICT (strategy_name) DO UPDATE SET
                                status = 'ACTIVE',
                                frozen_reason = NULL,
                                frozen_at = NULL,
                                calibration_attempt = 0,
                                next_calibration_at = NULL,
                                dd_calibrado = COALESCE(EXCLUDED.dd_calibrado, strategy_risk_state.dd_calibrado),
                                updated_at = EXCLUDED.updated_at
                        """, (strategy_name, status_str, dd_calibrado, now_utc))
                    conn.commit()
            logger.info(f"💾 [STRATEGY RISK DB] {strategy_name} status={status_str} (Reason: {reason}, Attempt: {attempt})")
            return True
        except Exception as e:
            logger.error(f"Error actualizando strategy_risk_state para {strategy_name}: {e}", exc_info=True)
            return False

    def persist_strategy_risk_metrics(
        self,
        strategy_name: str,
        initial_allocation: float | None = None,
        strategy_hwm: float | None = None,
        strategy_realized_pnl: float | None = None,
    ) -> bool:
        """
        [REMEDIACIÓN 2026-09-10 · B2/D5] Persiste el estado de Drawdown DURABLE de la estrategia.

        Antes `strategy_hwm` y `strategy_realized_pnl` vivían SÓLO en RAM: cualquier reinicio
        reseteaba el Drawdown a 0 y olvidaba las pérdidas cerradas (el FROZEN sobrevivía, la
        métrica que lo justifica no). `initial_allocation` es además el ANCLA DE ÉPOCA, que por
        decisión del operador es inmutable y debe sobrevivir al reinicio.

        Sólo escribe las columnas informadas (COALESCE contra el valor persistido): pasar
        `None` deja la columna intacta.
        """
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute("""
                        INSERT INTO strategy_risk_state (
                            strategy_name, initial_allocation, strategy_hwm,
                            strategy_realized_pnl, updated_at
                        ) VALUES (%s, COALESCE(%s, 0.0), COALESCE(%s, 0.0), COALESCE(%s, 0.0), CURRENT_TIMESTAMP)
                        ON CONFLICT (strategy_name) DO UPDATE SET
                            initial_allocation    = COALESCE(%s, strategy_risk_state.initial_allocation),
                            strategy_hwm          = COALESCE(%s, strategy_risk_state.strategy_hwm),
                            strategy_realized_pnl = COALESCE(%s, strategy_risk_state.strategy_realized_pnl),
                            updated_at            = CURRENT_TIMESTAMP
                    """, (
                        strategy_name, initial_allocation, strategy_hwm, strategy_realized_pnl,
                        initial_allocation, strategy_hwm, strategy_realized_pnl,
                    ))
                conn.commit()
            logger.debug(
                f"💾 [STRATEGY RISK DB] Métricas de DD persistidas para {strategy_name} "
                f"(ancla={initial_allocation}, hwm={strategy_hwm}, realizado={strategy_realized_pnl})."
            )
            return True
        except Exception as e:
            logger.error(f"❌ [STRATEGY RISK DB] Fallo persistiendo métricas de DD de {strategy_name}: {e}", exc_info=True)
            return False

    def save_calibration_backoff(self, strategy_name: str, attempt: int, next_calibration_at: datetime) -> bool:
        """
        Persiste el contador de reintentos y la fecha del próximo backoff en PostgreSQL.
        """
        try:
            now_utc = datetime.now(UTC)
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute("""
                        UPDATE strategy_risk_state
                        SET calibration_attempt = %s,
                            next_calibration_at = %s,
                            updated_at = %s
                        WHERE strategy_name = %s
                    """, (attempt, next_calibration_at, now_utc, strategy_name))
                    conn.commit()
            return True
        except Exception as e:
            logger.error(f"Error guardando calibration_backoff en BD para {strategy_name}: {e}", exc_info=True)
            return False

    def reset_calibration_backoff(self, strategy_name: str) -> bool:
        """
        Restablece los contadores de calibración tras una calibración aprobada.
        """
        try:
            now_utc = datetime.now(UTC)
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute("""
                        UPDATE strategy_risk_state
                        SET status = 'ACTIVE',
                            frozen_reason = NULL,
                            frozen_at = NULL,
                            calibration_attempt = 0,
                            next_calibration_at = NULL,
                            last_calibration_at = %s,
                            updated_at = %s
                        WHERE strategy_name = %s
                    """, (now_utc, now_utc, strategy_name))
                    conn.commit()
            return True
        except Exception as e:
            logger.error(f"Error reseteando calibration_backoff para {strategy_name}: {e}", exc_info=True)
            return False

    def reset_epoch_realized_pnl(self) -> bool:
        """
        [P0 FIX]: Restablece a 0.0 el strategy_realized_pnl en strategy_risk_state
        durante aperturas de nueva época o re-anclajes contables explícitos.
        """
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute(
                        "UPDATE strategy_risk_state "
                        "SET strategy_realized_pnl = 0.0, updated_at = CURRENT_TIMESTAMP"
                    )
                conn.commit()
            logger.info("💾 [PORTFOLIO DB] strategy_realized_pnl restablecido a 0.0 en PostgreSQL.")
            return True
        except Exception as e:
            logger.error(f"❌ [PORTFOLIO DB ERROR] Fallo al resetear strategy_realized_pnl en DB: {e}", exc_info=True)
            return False

    @staticmethod
    def _safe_optional_float(val: object) -> float | None:
        """Convierte a float finito o devuelve None."""
        if val is None or isinstance(val, bool):
            return None
        try:
            f_val = float(val)  # type: ignore[arg-type]
            return f_val if math.isfinite(f_val) else None
        except (ValueError, TypeError):
            return None

    def save_strategy_calibration_json(self, strategy_name: str, payload_json: str) -> bool:
        """Persiste el JSON de calibración y sus métricas PF/MaxDD en strategy_risk_state."""
        last_pf: float | None = None
        last_max_dd: float | None = None
        try:
            parsed = json.loads(payload_json)
            if isinstance(parsed, dict):
                last_pf = self._safe_optional_float(parsed.get("pf"))
                last_max_dd = self._safe_optional_float(parsed.get("max_dd"))
        except (ValueError, TypeError) as parse_err:
            logger.warning(
                f"⚠️ [PORTFOLIO] Error parseando last_pf/last_max_dd en payload JSON de {strategy_name}: {parse_err}"
            )

        try:
            now_utc = datetime.now(UTC)
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute("""
                        INSERT INTO strategy_risk_state (
                            strategy_name, last_calibration_json, last_pf, last_max_dd, updated_at
                        ) VALUES (%s, %s, %s, %s, %s)
                        ON CONFLICT (strategy_name) DO UPDATE SET
                            last_calibration_json = EXCLUDED.last_calibration_json,
                            last_pf = COALESCE(EXCLUDED.last_pf, strategy_risk_state.last_pf),
                            last_max_dd = COALESCE(EXCLUDED.last_max_dd, strategy_risk_state.last_max_dd),
                            updated_at = EXCLUDED.updated_at
                    """, (strategy_name, payload_json, last_pf, last_max_dd, now_utc))
                    conn.commit()
            return True
        except Exception as e:
            logger.error(f"Error guardando calibration_json para {strategy_name}: {e}", exc_info=True)
            return False

    def update_calibration_metrics(
        self,
        strategy_name: str,
        pf: float | None,
        max_dd: float | None,
    ) -> bool:
        """Actualiza last_pf y last_max_dd de la última calibración (éxito o fallo) en DB."""
        safe_pf = self._safe_optional_float(pf)
        safe_dd = self._safe_optional_float(max_dd)
        try:
            now_utc = datetime.now(UTC)
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute("""
                        INSERT INTO strategy_risk_state (
                            strategy_name, last_pf, last_max_dd, updated_at
                        ) VALUES (%s, %s, %s, %s)
                        ON CONFLICT (strategy_name) DO UPDATE SET
                            last_pf = COALESCE(EXCLUDED.last_pf, strategy_risk_state.last_pf),
                            last_max_dd = COALESCE(EXCLUDED.last_max_dd, strategy_risk_state.last_max_dd),
                            updated_at = EXCLUDED.updated_at
                    """, (strategy_name, safe_pf, safe_dd, now_utc))
                    conn.commit()
            return True
        except Exception as e:
            logger.error(f"Error actualizando calibration metrics para {strategy_name}: {e}", exc_info=True)
            return False

    def get_strategy_calibration_json(self, strategy_name: str) -> str | None:
        """Consulta y retorna last_calibration_json de strategy_risk_state."""
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute(
                        "SELECT last_calibration_json FROM strategy_risk_state WHERE strategy_name = %s",
                        (strategy_name,)
                    )
                    row = cursor.fetchone()
                    if row and row[0]:
                        return str(row[0])
            return None
        except Exception as e:
            logger.error(f"Error consultando calibration_json para {strategy_name}: {e}", exc_info=True)
            return None

    def get_ml_training_data(self, symbol: str) -> list:
        """
        Extrae el historial de trades cerrados para un símbolo específico.
        Las etiquetas son estrictamente binarias [0, 1] para compatibilidad con
        RandomForestClassifier.predict_proba() de scikit-learn.
        Filtra anomalías forzadas (CIRCUIT_BREAKER, FORCED_PURGE, KILL_SWITCH, GHOST).
        """
        try:
            with self.get_connection() as conn:
                with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cursor:
                    cursor.execute("""
                        SELECT pnl, ml_features 
                        FROM closed_positions 
                        WHERE symbol = %s 
                          AND ml_features IS NOT NULL
                          AND reason NOT LIKE '%%CIRCUIT_BREAKER%%'
                          AND reason NOT LIKE '%%GHOST%%'
                          AND reason NOT LIKE '%%FORCED_PURGE%%'
                          AND reason NOT LIKE '%%KILL_SWITCH%%'
                          AND (status IS NULL OR status NOT IN ('FORCED_PURGE', 'CIRCUIT_BREAKER', 'AUDIT_EXCLUDED'))
                    """, (symbol,))
                    rows = cursor.fetchall()

            training_data = []
            for row in rows:
                if row['ml_features']:
                    # 🔒 CORRECCIÓN CRÍTICA: Etiquetas binarias estándar [0, 1]
                    # (-1 corrompía predict_proba en RandomForest/XGBoost)
                    label = 1 if row['pnl'] > 0 else 0
                    features = row['ml_features'] if isinstance(row['ml_features'], dict) else json.loads(row['ml_features'])
                    training_data.append({"features": features, "label": label})
                    
            return training_data
        except Exception as e:
            logger.error(f"❌ [ML DATA] Fallo extrayendo training data de {symbol}: {e}", exc_info=True)
            return []

    def get_ml_training_data_by_symbol(self, symbols: list[str]) -> dict[str, list]:
        """
        Extrae en una sola consulta SQL el historial ML por símbolo para eliminar N+1 queries en Signal Engine.
        Aplica los mismos filtros de exclusión y formato binario [0, 1] que get_ml_training_data().
        """
        if not symbols:
            return {}
        unique_syms = list(dict.fromkeys(symbols))
        training_by_sym: dict[str, list] = {sym: [] for sym in unique_syms}
        try:
            with self.get_connection() as conn:
                with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cursor:
                    cursor.execute("""
                        SELECT symbol, pnl, ml_features
                        FROM (
                            SELECT symbol, pnl, ml_features, id,
                                   ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY id DESC) AS rn
                            FROM closed_positions
                            WHERE symbol = ANY(%s)
                              AND ml_features IS NOT NULL
                              AND reason NOT LIKE '%%CIRCUIT_BREAKER%%'
                              AND reason NOT LIKE '%%GHOST%%'
                              AND reason NOT LIKE '%%FORCED_PURGE%%'
                              AND reason NOT LIKE '%%KILL_SWITCH%%'
                              AND (
                                  status IS NULL
                                  OR status NOT IN ('FORCED_PURGE', 'CIRCUIT_BREAKER', 'AUDIT_EXCLUDED')
                              )
                        ) sub
                        WHERE rn <= 500
                        ORDER BY symbol, id DESC
                    """, (unique_syms,))
                    rows = cursor.fetchall()

            for row in rows:
                sym = row.get("symbol")
                raw_feats = row.get("ml_features")
                if sym and raw_feats:
                    label = 1 if float(row.get("pnl") or 0.0) > 0 else 0
                    features = raw_feats if isinstance(raw_feats, dict) else json.loads(raw_feats)
                    training_by_sym.setdefault(sym, []).append({"features": features, "label": label})
            return training_by_sym
        except Exception as e:
            logger.error(f"❌ [ML DATA BATCH] Fallo extrayendo training data por lote: {e}", exc_info=True)
            return training_by_sym

    def get_ml_training_data_all(self) -> list:
        """
        Extrae el historial de trades cerrados de TODOS los símbolos (Cross-Asset).
        Usado por retrain_survival_model() para maximizar la base de entrenamiento.
        Las etiquetas son estrictamente binarias [0, 1].
        Filtra anomalías forzadas (CIRCUIT_BREAKER, FORCED_PURGE, KILL_SWITCH, GHOST).
        """
        try:
            with self.get_connection() as conn:
                with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cursor:
                    cursor.execute("""
                        SELECT pnl, ml_features
                        FROM closed_positions
                        WHERE ml_features IS NOT NULL
                          AND reason NOT LIKE '%%CIRCUIT_BREAKER%%'
                          AND reason NOT LIKE '%%GHOST%%'
                          AND reason NOT LIKE '%%FORCED_PURGE%%'
                          AND reason NOT LIKE '%%KILL_SWITCH%%'
                          AND (status IS NULL OR status NOT IN ('FORCED_PURGE', 'CIRCUIT_BREAKER', 'AUDIT_EXCLUDED'))
                        ORDER BY id DESC
                        LIMIT 2000
                    """)
                    rows = cursor.fetchall()

            training_data = []
            for row in rows:
                if row['ml_features']:
                    label = 1 if row['pnl'] > 0 else 0
                    features = row['ml_features'] if isinstance(row['ml_features'], dict) else json.loads(row['ml_features'])
                    training_data.append({"features": features, "label": label})

            return training_data
        except Exception as e:
            logger.error(f"❌ [ML DATA] Fallo extrayendo training data cross-asset: {e}", exc_info=True)
            return []


    def get_open_positions(self):
        try:
            with self.get_connection() as conn:
                with conn.cursor(cursor_factory=RealDictCursor) as cursor:
                    cursor.execute("SELECT * FROM open_positions WHERE status = 'OPEN' OR status IS NULL")
                    return [dict(row) for row in cursor.fetchall()]
        except Exception as e:
            # 🛡️ FIX: Propagar excepción para bloquear auto-liquidación errónea del Sweeper
            raise RuntimeError(f"❌ [DB CRITICAL] Fallo de conectividad leyendo open_positions SSOT: {e}")

    def has_open_position(self, symbol: str) -> bool:
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute("SELECT 1 FROM open_positions WHERE symbol = %s AND (status = 'OPEN' OR status IS NULL)", (symbol,))
                    return cursor.fetchone() is not None
        except Exception as e:
            logger.error(f"Error consultando open_positions para {symbol} (fail-closed True): {e}", exc_info=True)
            return True 

    def update_position_pnl(self, symbol: str, current_pnl: float) -> None:
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute('UPDATE open_positions SET pnl = %s WHERE symbol = %s', (current_pnl, symbol))
                conn.commit()
        except Exception as e:
            logger.error(f"❌ [SSOT] Fallo catastrófico actualizando PnL de {symbol} a {current_pnl}: {e}", exc_info=True)

    # 🔥 CIRUGÍA 1: FUNCIÓN INYECTADA PARA EL DOBERMAN (Break Even)
    def update_stop_loss(self, symbol: str, new_sl: float, direction: str) -> bool:
        """
        Permite al Doberman clavar el Break Even forzando la actualización del SL,
        pero cumpliendo ESTRICTAMENTE la Ley del Trinquete en SQL.

        🛡️ C1 FIX — Trinquete estricto desde t=0. Se extirpó la cláusula
        `OR is_breakeven = 0` que abría una ventana legal para aflojar el SL
        en el primer movimiento (alejándolo del precio por debajo del diseño
        institucional del 2.5 ATR). Ahora el SL JAMÁS retrocede, sin excepciones.
        El Doberman ya filtra (`current_sl < entry_price`) antes de llamar, así
        que el avance hacia el Break Even sigue siendo legítimo.
        Retorna True si se actualizó, False si el Trinquete lo bloqueó o hubo un error.
        """
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    if direction.upper() == "LONG":
                        cursor.execute('''
                            UPDATE open_positions
                            SET sl_price = %s, is_breakeven = 1
                            WHERE symbol = %s AND %s > sl_price
                            RETURNING sl_price
                        ''', (new_sl, symbol, new_sl))
                    else:
                        cursor.execute('''
                            UPDATE open_positions
                            SET sl_price = %s, is_breakeven = 1
                            WHERE symbol = %s AND %s < sl_price
                            RETURNING sl_price
                        ''', (new_sl, symbol, new_sl))
                    
                    row = cursor.fetchone()
                conn.commit() # 🛡️ CRÍTICO: El agente olvidó el commit.
                return row is not None
        except Exception as e:
            logger.error(f"Error forzando Stop Loss (Break Even) para {symbol}: {e}", exc_info=True)
            return False

    def update_ratchet_live(self, symbol: str, extreme_price: float, new_sl: float, direction: str) -> bool:
        """
        Actualiza el extreme_price y el sl_price en caliente en la BD,
        asegurando estricta monotonía del Trinquete.
        """
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    if direction.upper() == "LONG":
                        cursor.execute('''
                            UPDATE open_positions
                            SET extreme_price = GREATEST(COALESCE(extreme_price, entry_price), %s),
                                sl_price = %s,
                                is_breakeven = CASE WHEN %s >= entry_price THEN 1 ELSE is_breakeven END
                            WHERE symbol = %s AND %s > sl_price
                            RETURNING sl_price
                        ''', (extreme_price, new_sl, new_sl, symbol, new_sl))
                    else:
                        cursor.execute('''
                            UPDATE open_positions
                            SET extreme_price = LEAST(COALESCE(extreme_price, entry_price), %s),
                                sl_price = %s,
                                is_breakeven = CASE WHEN %s <= entry_price THEN 1 ELSE is_breakeven END
                            WHERE symbol = %s AND %s < sl_price
                            RETURNING sl_price
                        ''', (extreme_price, new_sl, new_sl, symbol, new_sl))
                    row = cursor.fetchone()
                conn.commit()
                return row is not None
        except Exception as e:
            logger.error(f"Error actualizando ratchet live para {symbol}: {e}", exc_info=True)
            return False

    def update_extreme_price(self, symbol: str, extreme_price: float, direction: str, position_id: int | None = None) -> bool:
        """
        Actualiza únicamente el extreme_price en la BD, respetando la monotonía del extremo.
        """
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    where_clause = "WHERE id = %s" if position_id is not None else "WHERE symbol = %s AND (status = 'OPEN' OR status IS NULL)"
                    target_val = position_id if position_id is not None else symbol
                    
                    if direction.upper() == "LONG":
                        cursor.execute(f'''
                            UPDATE open_positions
                            SET extreme_price = GREATEST(COALESCE(extreme_price, entry_price), %s)
                            {where_clause}
                            RETURNING extreme_price
                        ''', (extreme_price, target_val))
                    else:
                        cursor.execute(f'''
                            UPDATE open_positions
                            SET extreme_price = LEAST(COALESCE(extreme_price, entry_price), %s)
                            {where_clause}
                            RETURNING extreme_price
                        ''', (extreme_price, target_val))
                    row = cursor.fetchone()
                conn.commit()
                return row is not None
        except Exception as e:
            logger.error(f"Error actualizando extreme_price en DB para {symbol}: {e}", exc_info=True)
            return False

    def update_position_size(self, symbol: str, new_size: float, partial_pnl: float = 0.0) -> bool:
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute(
                        '''UPDATE open_positions 
                           SET position_size = %s, realized_pnl = COALESCE(realized_pnl, 0.0) + %s 
                           WHERE symbol = %s''', 
                        (new_size, partial_pnl, symbol)
                    )
                conn.commit()
            logger.info(f"✅ [BD UPDATE] Tamaño de {symbol} encogido pacíficamente a {new_size} con PnL parcial de {partial_pnl:.4f} (Take Profit Sincronizado)")
            return True
        except Exception as e:
            logger.error(f"Error actualizando tamaño/PnL de la posición {symbol}: {e}", exc_info=True)
            return False


    def execute_scale_out_db(
        self, symbol: str, new_size: float, new_sl: float, partial_pnl: float, partial_fees: float = 0.0
    ) -> tuple[bool, float]:
        """Registra scale-out en DB con monotonicidad del SL y retorna (ok, effective_sl)."""
        symbol = clean_symbol(symbol)
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute('''
                        UPDATE open_positions
                        SET position_size = %s,
                            realized_pnl = COALESCE(realized_pnl, 0.0) + %s,
                            sl_price = CASE
                                WHEN sl_price IS NULL OR sl_price <= 0 THEN %s
                                WHEN UPPER(direction) = 'LONG' THEN GREATEST(sl_price, %s)
                                ELSE LEAST(sl_price, %s)
                            END,
                            is_breakeven = 1,
                            scaled_out = TRUE
                        WHERE symbol = %s
                        RETURNING sl_price
                    ''', (new_size, partial_pnl, new_sl, new_sl, new_sl, symbol))
                    row = cursor.fetchone()
                    if row is not None and partial_fees > 0.0:
                        cursor.execute(
                            "UPDATE open_positions SET partial_fees = COALESCE(partial_fees, 0.0) + %s WHERE symbol = %s",
                            (partial_fees, symbol),
                        )
                conn.commit()
            if row is None:
                return False, 0.0
            effective_sl = float(row[0]) if row[0] is not None else new_sl
            logger.info(f"✅ [BD SCALE-OUT] {symbol} modificado: nuevo_size={new_size}, SL_BE={effective_sl}, realized_pnl_+={partial_pnl}")
            return True, effective_sl
        except Exception as e:
            logger.error(f"Error al ejecutar scale out en DB para {symbol}: {e}", exc_info=True)
            return False, 0.0

    def get_recent_closed_positions_for_cooldown(self, lookback_hours: float = 6.0) -> list[dict]:
        """Consulta los cierres más recientes por (symbol, direction) para hidratar cooldowns V2 al arranque."""
        try:
            with self.get_connection() as conn:
                with conn.cursor(cursor_factory=RealDictCursor) as cursor:
                    cursor.execute(
                        '''SELECT DISTINCT ON (symbol, UPPER(direction))
                               symbol, UPPER(direction) AS direction, COALESCE(pnl, 0.0) AS pnl, reason, closed_at
                           FROM closed_positions
                           WHERE closed_at >= (NOW() AT TIME ZONE 'UTC') - (%s * INTERVAL '1 hour')
                             AND COALESCE(status, 'CLOSED') != 'AUDIT_EXCLUDED'
                           ORDER BY symbol, UPPER(direction), closed_at DESC''',
                        (lookback_hours,),
                    )
                    return [dict(r) for r in cursor.fetchall()]
        except Exception as e:
            logger.error(f"Error hidratando cooldowns desde closed_positions: {e}", exc_info=True)
            return []

    def can_open_position(self, signal_data: dict, pending_strategy_heat: dict | None = None, pending_global_heat: float = 0.0) -> bool:
        raw_sym = signal_data.get('symbol')
        sym = clean_symbol(str(raw_sym)) if raw_sym else ""
        if not sym:
            logger.debug(f"[CAN_OPEN_POSITION] Falla: Símbolo inválido o vacío en signal_data: {signal_data}")
            return False

        try:
            # H2.6 (Directiva 3): Usar la transacción unificada (ContextVar).
            # Todas las lecturas anidadas de estado reusarán esta conexión, evitando el
            # agotamiento del pool (4 conexiones/señal -> 1 conexión/señal).
            with self.transaction() as conn:
                with conn.cursor() as cursor:
                    trigger_source = signal_data.get("trigger_source", "Vam_elite")

                    # Inyección de Advisory Lock (Protocolo DEFCON 1)
                    cursor.execute("SELECT pg_try_advisory_xact_lock(hashtext(%s))", (sym,))
                    if not cursor.fetchone()[0]:
                        logger.debug(f"🔒 [ADVISORY LOCK] Símbolo {sym} ocupado concurrentemente. Abortando trade.")
                        return False

                    # Advisory Lock por Estrategia
                    # 🛡️ [FIX EC-3] Clave entera estática en lugar de hashtext(trigger_source).
                    # hashtext() puede generar colisiones entre estrategias distintas (prob 1/2³²)
                    # y añade overhead de hashing en el servidor PostgreSQL.
                    # Las claves están definidas en _ADVISORY_STRATEGY_LOCKS al tope del módulo.
                    _strat_lock_id = _ADVISORY_STRATEGY_LOCKS.get(trigger_source, _ADVISORY_STRATEGY_LOCK_DEFAULT)
                    cursor.execute("SELECT pg_try_advisory_xact_lock(%s)", (_strat_lock_id,))
                    if not cursor.fetchone()[0]:
                        logger.debug(f"🔒 [ADVISORY LOCK] Estrategia {trigger_source} ocupada concurrentemente. Abortando trade.")
                        return False


                    # Early Return de Candados
                    locks = self.get_system_locks()
                    if locks["system_paused"] or locks["hard_kill_lock"]:
                        logger.warning("🚨 Sentinel detectó bot pausado, bloqueando envío manual.")
                        return False

                    # 🛡️ Control de Riesgo Dual-Motor: Early Return si la estrategia está FROZEN
                    cursor.execute("SELECT status, frozen_reason FROM strategy_risk_state WHERE strategy_name = %s", (trigger_source,))
                    strat_risk_row = cursor.fetchone()
                    if strat_risk_row and strat_risk_row[0] == "FROZEN":
                        logger.debug(f"🚫 [STRATEGY FROZEN] Estrategia '{trigger_source}' está en estado FROZEN (Razón: {strat_risk_row[1]}). Bloqueando apertura de {sym}.")
                        return False

                    from strategy_params import (
                        ACTIVE_STRATEGIES,
                        GLOBAL_MAX_TRADES,
                        MAX_STRATEGY_TRADES,
                        get_dynamic_strategy_config,
                        get_global_emergency_heat,
                    )
                    
                    cursor.execute("SELECT market_regime FROM ia_settings WHERE id = 1")
                    row = cursor.fetchone()
                    current_regime = row[0] if row else "NORMAL"
                    config = get_dynamic_strategy_config(trigger_source, current_regime)
                    if not config:
                        logger.warning(f"⚠️ [CAN_OPEN_POSITION] Config dinámica vacía para {trigger_source} (Regimen: {current_regime}). Se usará fallback.")
                        config = {}
                        
                    max_heat_for_strategy = float(config.get("MAX_HEAT_PCT", 0.15)) # Fallback 0.15 según STRATEGY_CONFIG base
                    if max_heat_for_strategy <= 0.0:
                        logger.debug(
                            f"🚫 [REGIME VETO] Estrategia '{trigger_source}' vetada en régimen '{current_regime}' "
                            f"(MAX_HEAT_PCT={max_heat_for_strategy:.4f}). Bloqueando apertura de {sym}."
                        )
                        return False

                    # 🚀 TICKET 1.2: Dynamic Capital Routing (Reasignador de FROZEN State)
                    # [Condición Preventiva 1]: Filtrar por ACTIVE_STRATEGIES para excluir motores purgados
                    # [Cap 50%]: Máximo el 50% del pool de riesgo congelado es transferible para limitar apalancamiento sistémico
                    cursor.execute("SELECT strategy_name, status FROM strategy_risk_state")
                    risk_states = cursor.fetchall()
                    raw_frozen_pool = 0.0
                    for s_name, s_status in risk_states:
                        if s_name in ACTIVE_STRATEGIES and s_name != trigger_source and s_status == "FROZEN":
                            s_config = get_dynamic_strategy_config(s_name, current_regime)
                            raw_frozen_pool += s_config.get("MAX_HEAT_PCT", 0.10)

                    frozen_pool = raw_frozen_pool * 0.5
                    max_heat_for_strategy += frozen_pool
                    if frozen_pool > 0:
                        logger.debug(f"🔀 [DYNAMIC CAPITAL ROUTING] {trigger_source} asume {frozen_pool*100:.1f}% (50% cap de {raw_frozen_pool*100:.1f}%) de motores FROZEN. Nuevo límite: {max_heat_for_strategy*100:.1f}%")
                    nominal_base_risk = float(config.get("BASE_RISK", 0.01) or 0.01)
                    raw_eff_risk = signal_data.get("effective_risk_pct")
                    if raw_eff_risk is not None:
                        try:
                            risk_per_trade = float(raw_eff_risk)
                        except (TypeError, ValueError):
                            risk_per_trade = nominal_base_risk
                    else:
                        risk_per_trade = nominal_base_risk

                        from scanner.backtest_unified import LAST_LOAD_FAILED_ITEMS
                        if sym in LAST_LOAD_FAILED_ITEMS:
                            risk_per_trade *= 0.5

                        from state_manager import state_manager
                        raw_rm = getattr(state_manager, "_risk_modifier", 1.0)
                        if isinstance(raw_rm, (int, float)) and not isinstance(raw_rm, bool) and math.isfinite(float(raw_rm)):
                            rm_val = max(0.25, min(1.0, float(raw_rm)))
                        elif raw_rm is None or hasattr(raw_rm, "_mock_name"):
                            rm_val = 1.0
                        else:
                            rm_val = 0.5
                        risk_per_trade *= rm_val


                    open_pos = self.get_open_positions()

                    # 🛡️ Compuerta Física Global SSOT (Límite máximo de trades en paralelo)
                    if len(open_pos) >= GLOBAL_MAX_TRADES:
                        logger.debug(f"🚫 [GLOBAL TRADES CAP] Denegando {sym}: Límite global alcanzado ({len(open_pos)}/{GLOBAL_MAX_TRADES}).")
                        return False

                    # 🛡️ Compuerta de Silo por Estrategia con soporte para Dynamic Capital Routing (anclada al nominal_base_risk)
                    strat_trades_count = sum(1 for p in open_pos if p.get("trigger_source") == trigger_source)
                    extra_slots = round(frozen_pool / nominal_base_risk) if nominal_base_risk > 0 else 0
                    strat_cap = min(GLOBAL_MAX_TRADES, MAX_STRATEGY_TRADES + extra_slots)
                    if strat_trades_count >= strat_cap:
                        logger.debug(f"🚫 [STRATEGY TRADES CAP] Denegando {sym}: Límite de {trigger_source} alcanzado ({strat_trades_count}/{strat_cap}).")
                        return False
                    
                    current_global_heat = self._read_heat_fail_closed()
                    total_global_heat = current_global_heat + risk_per_trade + pending_global_heat
                    emergency_heat = get_global_emergency_heat(current_regime)
                    if total_global_heat > emergency_heat:
                        logger.debug(f"[GLOBAL HEAT REACHED] Cancelando {sym} - Heat Global Actual (DB+RAM): {total_global_heat*100:.2f}%")
                        return False
                        
                    current_strategy_heat = self._read_heat_fail_closed(trigger_source=trigger_source)
                    pending_strat_heat = pending_strategy_heat.get(trigger_source, 0.0) if pending_strategy_heat else 0.0
                    total_strategy_heat = current_strategy_heat + risk_per_trade + pending_strat_heat
                    if total_strategy_heat > max_heat_for_strategy:
                        logger.debug(f"[STRATEGY HEAT REACHED] Cancelando {sym} - {trigger_source} Heat (DB+RAM): {total_strategy_heat*100:.2f}%")
                        return False

                    # 🛡️ Validación anti-duplicados por símbolo (Pyramiding guard)
                    for p in open_pos:
                        if clean_symbol(str(p.get("symbol", ""))) == sym:
                            logger.debug(f"🚫 [PYRAMIDING GUARD] Denegando {sym}: Ya existe una posición abierta.")
                            return False

                    return True
        except Exception as e:
            logger.error(f"Error verificando advisory lock y reglas para {sym}: {e}", exc_info=True)
            return False

    def check_pyramiding_before_l1(self, symbol: str) -> bool:
        """
        Verifica bajo bloqueo FOR UPDATE si existe una posición abierta para un símbolo.
        Retorna True si la posición está libre (no existe), False si ya está abierta o hay un error.
        """
        symbol = clean_symbol(symbol)
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute(
                        "SELECT 1 FROM open_positions WHERE symbol = %s AND (status = 'OPEN' OR status IS NULL) FOR UPDATE",
                        (symbol,)
                    )
                    if cursor.fetchone() is not None:
                        return False
            return True
        except Exception as e:
            logger.error(f"Error en check_pyramiding_before_l1 para {symbol}: {e}", exc_info=True)
            return False

    def save_open_position(self, symbol: str, entry_price: float, sl_price: float, atr: float, direction: str, real_free_margin: float | None = None, position_size: float | None = None, ml_features: dict | None = None, leverage: float = 10.0, tp_price: float = 0.0, trigger_source: str = "NEUTRAL", scale_out_enabled: bool = False, trailing_distance_atr: float = 2.5, scaled_out: bool = False, initial_sl_price: float | None = None) -> dict | None:
        symbol = clean_symbol(symbol)
        try:
            if entry_price is None or entry_price <= 0:
                logger.warning(f"🚫 [SAVE POSITION] Precio de entrada inválido ({entry_price}) para {symbol}. Abortando.")
                return None

            if atr is None or atr <= 0:
                from strategy_params import STRATEGY_CONFIG
                _atr_fallback = STRATEGY_CONFIG.get(trigger_source, {}).get("ATR_FALLBACK_PCT", 0.015)
                atr = entry_price * _atr_fallback
                
            if real_free_margin is None or real_free_margin <= 0:
                # [P0-4 FIX] None (lectura fallida) ⇒ {} seguro, con fallback a self.balance.
                sys_state = self.get_system_state() or {}
                real_free_margin = float(sys_state.get("balance") or self.balance)
                
            effective_balance = real_free_margin

            # Fetch regime & config dynamically
            try:
                with self.get_connection() as conn:
                    with conn.cursor() as cursor:
                        cursor.execute("SELECT market_regime FROM ia_settings WHERE id = 1")
                        row = cursor.fetchone()
                        current_regime = row[0] if row else "NORMAL"
            except Exception as e:
                logger.error(f"Error fetching regime for save_open_position: {e}", exc_info=True)
                current_regime = "DUSK"
                
            from strategy_params import get_dynamic_strategy_config
            config = get_dynamic_strategy_config(trigger_source, current_regime)
            
            # Dynamic risk sizing
            risk_pct = config.get("BASE_RISK", 0.01)
            fallback_sl_atr = config.get("STOP_LOSS_ATR_MULT", 2.0)
                
            risk_amount_dollars = effective_balance * risk_pct

            # 🔥 CIRUGÍA 2: Sincronización del Fallback SL al SSOT
            if sl_price == 0 or sl_price is None:
                sl_distance = (atr * fallback_sl_atr) if atr > 0 else (entry_price * 0.02)
            else:
                sl_distance = abs(entry_price - sl_price)

            if sl_distance <= 0:
                sl_distance = (atr * fallback_sl_atr) if (atr and atr > 0) else (entry_price * 0.02)
            if sl_distance <= 0:
                sl_distance = entry_price * 0.02

            sl_price_to_store = (
                sl_price
                if (sl_price is not None and sl_price > 0)
                else (
                    max(entry_price * 0.05, entry_price - sl_distance)
                    if direction.upper() == "LONG"
                    else entry_price + sl_distance
                )
            )
            sl_distance = max(abs(entry_price - sl_price_to_store), entry_price * 0.005)
            risk_ref_sl = (
                initial_sl_price
                if (initial_sl_price is not None and initial_sl_price > 0)
                else sl_price_to_store
            )
            risk_sl_distance = max(abs(entry_price - risk_ref_sl), entry_price * 0.005)

            dec_risk_amount = Decimal(str(risk_amount_dollars))
            dec_sl_distance = Decimal(str(sl_distance))
            dec_entry_price = Decimal(str(entry_price))
            dec_leverage = Decimal(str(leverage))
            dec_effective_balance = Decimal(str(effective_balance))
            pure_risk_size = dec_risk_amount / dec_sl_distance
            max_allowed_size = Decimal(
                str(
                    compute_max_notional_size(
                        float(dec_effective_balance),
                        float(dec_entry_price),
                        float(dec_leverage),
                    )
                )
            )

            if position_size is not None and position_size > 0:
                final_size = Decimal(str(position_size))
            else:
                final_size = min(pure_risk_size, max_allowed_size)

            if final_size <= Decimal('0'):
                return None

            margin_used = (final_size * dec_entry_price) / dec_leverage

            # 🛡️ [H-13] Riesgo REAL en $ calculado sobre Soft SL (initial_sl_price), sin inflación del Hard SL 4x
            real_risk_usd = final_size * Decimal(str(risk_sl_distance))

            features_json = json.dumps(ml_features) if ml_features else None

            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    # 🛡️ ANTI-PYRAMIDING: Bloqueo atómico a nivel BD
                    cursor.execute(
                        "SELECT 1 FROM open_positions WHERE symbol = %s AND (status = 'OPEN' OR status IS NULL) FOR UPDATE",
                        (symbol,)
                    )
                    if cursor.fetchone() is not None:
                        logger.warning(f"🚫 [ANTI-PYRAMIDING] Posición duplicada rechazada para {symbol}. Ya existe en BD.")
                        return None
                    
                    initial_sl_to_store = (
                        initial_sl_price
                        if (initial_sl_price is not None and initial_sl_price > 0)
                        else sl_price_to_store
                    )
                    cursor.execute(
                        """INSERT INTO open_positions (symbol, direction, entry_price, sl_price, initial_sl_price, atr, position_size, risk_amount, margin_used, is_breakeven, opened_at, extreme_price, realized_pnl, ml_features, tp_price, trigger_source, scale_out_enabled, trailing_distance_atr, scaled_out)
                           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
                        (symbol, direction, entry_price, sl_price_to_store, initial_sl_to_store, atr, float(final_size), float(real_risk_usd), float(margin_used), 0, datetime.now(UTC).replace(tzinfo=None), entry_price, 0.0, features_json, tp_price, trigger_source, scale_out_enabled, trailing_distance_atr, scaled_out)
                    )
                conn.commit()
            logger.info(f"Opened: {symbol} en {direction} | Riesgo: ${float(real_risk_usd):.2f} | Margen: ${float(margin_used):.2f} | Qty: {float(final_size):.4f}")
            
            return {
                "risk_amount": float(real_risk_usd),
                "position_size": float(final_size),
                "margin_used": float(margin_used),
                "current_heat": self.get_current_heat()
            }
        except Exception as e:
            logger.error(f"Error DB al guardar posición: {e}", exc_info=True)
            return None

    def get_daily_forensic_data(self, days: int = 1) -> dict:
        try:
            target_date = datetime.now(UTC).replace(tzinfo=None) - timedelta(days=days)
            with self.get_connection() as conn:
                with conn.cursor(cursor_factory=RealDictCursor) as cursor:
                    cursor.execute(
                        "SELECT * FROM closed_positions WHERE closed_at >= %s "
                        "AND COALESCE(status, 'CLOSED') != 'AUDIT_EXCLUDED'",
                        (target_date,),
                    )
                    closed_trades = [dict(row) for row in cursor.fetchall()]
                
            if not closed_trades:
                return {"pnl_total": 0.0, "win_rate": 0.0, "trades": [], "message": "SIN OPERACIONES EN ESTE PERIODO"}
                
            pnl_total = sum(t["pnl"] for t in closed_trades)
            wins = sum(1 for t in closed_trades if t["pnl"] > 0)
            win_rate = (wins / len(closed_trades)) * 100
            
            for t in closed_trades:
                for k, v in t.items():
                    if isinstance(v, datetime):
                        t[k] = v.isoformat()

            return {
                "pnl_total": round(pnl_total, 2),
                "win_rate": round(win_rate, 2),
                "total_trades": len(closed_trades),
                "trades": closed_trades,
                "message": ""
            }
        except Exception as e:
            logger.error(f"Error consultando datos forenses diarios ({days}d): {e}", exc_info=True)
            return {"pnl_total": 0.0, "win_rate": 0.0, "trades": [], "message": "SIN OPERACIONES EN ESTE PERIODO"}

    def get_symbol_forensic_data(self, symbol: str) -> dict:
        try:
            with self.get_connection() as conn:
                with conn.cursor(cursor_factory=RealDictCursor) as cursor:
                    cursor.execute(
                        "SELECT * FROM closed_positions WHERE symbol = %s "
                        "AND COALESCE(status, 'CLOSED') != 'AUDIT_EXCLUDED'",
                        (symbol,),
                    )
                    closed_trades = [dict(row) for row in cursor.fetchall()]

            if not closed_trades:
                return {"pnl_total": 0.0, "win_rate": 0.0, "trades": [], "message": "SIN OPERACIONES EN ESTE PERIODO"}
                
            pnl_total = sum(t["pnl"] for t in closed_trades)
            wins = sum(1 for t in closed_trades if t["pnl"] > 0)
            win_rate = (wins / len(closed_trades)) * 100
            
            for t in closed_trades:
                for k, v in t.items():
                    if isinstance(v, datetime):
                        t[k] = v.isoformat()

            return {
                "pnl_total": round(pnl_total, 2),
                "win_rate": round(win_rate, 2),
                "total_trades": len(closed_trades),
                "trades": closed_trades,
                "message": ""
            }
        except Exception as e:
            logger.error(f"Error consultando datos forenses para {symbol}: {e}", exc_info=True)
            return {"pnl_total": 0.0, "win_rate": 0.0, "trades": [], "message": "SIN OPERACIONES EN ESTE PERIODO"}

    def record_open_position_entry_fees(self, symbol: str, entry_fees: float) -> bool:
        """Persiste la comisión de apertura L1 en open_positions para deducción neta al cerrar."""
        clean_sym = clean_symbol(symbol)
        fee_val = max(0.0, entry_fees or 0.0)
        if not clean_sym or fee_val <= 0.0:
            return False
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute(
                        "UPDATE open_positions SET entry_fees = COALESCE(entry_fees, 0.0) + %s "
                        "WHERE symbol = %s AND (status = 'OPEN' OR status IS NULL) RETURNING id",
                        (fee_val, clean_sym),
                    )
                    row = cursor.fetchone()
                conn.commit()
            return row is not None
        except Exception as e:
            logger.error(f"Error registrando entry_fees para {clean_sym}: {e}", exc_info=True)
            return False

    def _compute_realized_pnl(self, pos, exit_price: float, exact_pnl: float | None = None) -> float:
        """PnL realizado neto total de una posición al cerrarse (cierre + parciales - entry_fees)."""
        realized_pnl = Decimal(str(pos.get('realized_pnl') or 0.0))
        entry_fees = Decimal(str(pos.get('entry_fees') or 0.0))

        if exact_pnl is not None:
            return float(Decimal(str(exact_pnl)) + realized_pnl - entry_fees)

        pnl_remanente = Decimal('0.0')
        if exit_price > 0:
            dec_exit = Decimal(str(exit_price))
            dec_entry = Decimal(str(pos['entry_price']))
            dec_size = Decimal(str(pos['position_size']))
            if pos['direction'] == 'LONG':
                pnl_remanente = (dec_exit - dec_entry) * dec_size
            else:
                pnl_remanente = (dec_entry - dec_exit) * dec_size

        return float(pnl_remanente + realized_pnl - entry_fees)

    def _archive_position(self, cursor, pos, exit_price: float, reason: str, exact_pnl: float | None = None, account_balance: float = 0.0, fees: float = 0.0, status: str = 'CLOSED'):
        pnl_total_operacion = self._compute_realized_pnl(pos, exit_price, exact_pnl)
        total_fees = (fees or 0.0) + float(pos.get('entry_fees') or 0.0) + float(pos.get('partial_fees') or 0.0)

        import json
        ml_features_val = pos.get('ml_features')
        features_json = json.dumps(ml_features_val) if isinstance(ml_features_val, dict) else ml_features_val
        initial_sl_price = float(pos.get('initial_sl_price') or 0.0)

        cursor.execute(
            """INSERT INTO closed_positions (symbol, direction, entry_price, exit_price, pnl, reason, opened_at, closed_at, ml_features, account_balance, initial_sl_price, fees, trigger_source, status)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
            (pos['symbol'], pos['direction'], pos['entry_price'], exit_price, pnl_total_operacion, reason, pos['opened_at'], datetime.now(UTC).replace(tzinfo=None), features_json, account_balance, initial_sl_price, total_fees, pos.get('trigger_source', 'NEUTRAL'), status)
        )

    @staticmethod
    def _resolve_post_close_account_balance(
        symbol: str,
        current_balance: float,
        pnl_total_operacion: float,
        pos_dict: dict[str, Any],
        reason: str,
    ) -> float:
        """Calcula el balance post-cierre evitando doble conteo de scale-outs o fills ya sincronizados por WS L1."""
        realized_prior = float(pos_dict.get("realized_pnl") or 0.0)
        marginal_close_pnl = pnl_total_operacion - realized_prior
        try:
            from state_manager import state_manager
            if getattr(state_manager, "is_ready", False):
                acct = getattr(state_manager, "global_account_state", None) or {}
                live_bal = float(acct.get("balance") or 0.0)
                l1_bases = getattr(state_manager, "active_l1_bases", None)
                last_sync = getattr(state_manager, "last_l1_sync_time", None)
                is_l1_passive = reason in ("L1_NATIVE_CLOSE", "L1_SYNC_GHOST", "L1_SYNC_GHOST_ZERO_SIZE", "PASSIVE_L1_PURGE")
                l1_already_flat = (
                    isinstance(l1_bases, set)
                    and clean_symbol(symbol) not in l1_bases
                    and isinstance(last_sync, datetime)
                    and (datetime.now(UTC) - last_sync).total_seconds() <= 15.0
                )
                if live_bal > 0.0 and (is_l1_passive or l1_already_flat):
                    return live_bal
        except Exception:
            pass
        return current_balance + marginal_close_pnl

    def delete_position(self, symbol: str, exit_price: float = 0.0, reason: str = "MANUAL_CLOSE", exact_pnl: float | None = None, exact_fees: float = 0.0, status: str = "CLOSED") -> dict | None:
        symbol = clean_symbol(symbol)
        try:
            state = self.get_system_state() or {}
            current_balance = float(state.get('balance') or state.get('equity') or 0.0)

            with self.get_connection() as conn:
                with conn.cursor(cursor_factory=RealDictCursor) as cursor:
                    cursor.execute("DELETE FROM open_positions WHERE symbol = %s RETURNING *", (symbol,))
                    pos = cursor.fetchone()
                    if pos:
                        pos_dict = dict(pos)
                        pnl_total_operacion = self._compute_realized_pnl(pos_dict, exit_price, exact_pnl)
                        account_balance = self._resolve_post_close_account_balance(
                            symbol, current_balance, pnl_total_operacion, pos_dict, reason
                        )

                        self._archive_position(
                            cursor, pos_dict, exit_price, reason, exact_pnl,
                            account_balance=account_balance, fees=exact_fees, status=status
                        )
                        conn.commit()
                        return pos_dict
                    logger.info(f"ℹ️ [DB DELETE] Posición {symbol} ya no existía en open_positions (no-op).")
            return None
        except Exception as e:
            logger.error(f"❌ [DB DELETE ERROR] Fallo al archivar/eliminar posición {symbol}: {e}", exc_info=True)
            return None

    def close_position_manually(
        self,
        symbol: str,
        exit_price: float = 0.0,
        reason: str | float = "MANUAL_CLOSE",
        exact_pnl: float | str | None = None,
        exact_fees: float = 0.0,
        status: str = "CLOSED",
    ) -> dict | None:
        """Alias para delete_position con compatibilidad posicional (reason, exact_pnl) o (exact_pnl, reason)."""
        resolved_pnl: float | None = None
        if isinstance(reason, (int, float)) and isinstance(exact_pnl, str):
            resolved_reason, resolved_pnl = exact_pnl, float(reason)
        else:
            resolved_reason = str(reason)
            resolved_pnl = float(exact_pnl) if isinstance(exact_pnl, (int, float)) else None
        return self.delete_position(symbol, exit_price, resolved_reason, resolved_pnl, exact_fees, status=status)

    def save_inbox_message(self, title: str, content: str):
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute(
                        "INSERT INTO inbox_messages (title, content, is_read, is_hidden) VALUES (%s, %s, %s, %s)",
                        (title, content, False, False)
                    )
                conn.commit()
                
            # --- TELEGRAM HOOK DIRECTO ---
            try:
                import sys

                from notifier.alerts.alert_item import AlertItem
                from notifier.telegram_notifier import dispatch_sync
                
                # 🛡️ FIX-AUDIT: Soporte dual para ejecución directa ('main') y modular ('backend.main').
                # En producción con uvicorn/gunicorn el módulo se registra como 'backend.main'.
                # Sin este fallback, el hook retornaba None silenciosamente y CERO mensajes
                # del Inbox llegaban a Telegram en entornos de contenedor.
                main_module = sys.modules.get('backend.main') or sys.modules.get('main')
                loop = getattr(main_module, '_main_loop', None)
                
                if loop and not loop.is_closed():
                    item = AlertItem(priority=2, title=title, content=content, category="INBOX")
                    dispatch_sync(item, loop)
            except Exception as hook_err:
                logger.error(f"Error dispatching to Telegram from inbox: {hook_err}")
                
        except Exception as e:
            logger.error(f"❌ [INBOX ERROR] Fallo al guardar mensaje '{title}': {e}", exc_info=True)

    def get_inbox_messages(self, limit: int = 50):
        try:
            with self.get_connection() as conn:
                with conn.cursor(cursor_factory=RealDictCursor) as cursor:
                    cursor.execute("SELECT * FROM inbox_messages WHERE is_hidden = FALSE ORDER BY timestamp DESC LIMIT %s", (limit,))
                    messages = [dict(row) for row in cursor.fetchall()]
                    
            for m in messages:
                for k, v in m.items():
                    if isinstance(v, datetime):
                        m[k] = v.isoformat()
            return messages
        except Exception as e:
            logger.warning(f"Error leyendo inbox_messages: {e}", exc_info=True)
            return []

    def get_closed_positions(self, limit: int = 50):
        try:
            with self.get_connection() as conn:
                with conn.cursor(cursor_factory=RealDictCursor) as cursor:
                    cursor.execute(
                        "SELECT symbol, direction, entry_price, exit_price, pnl, reason, "
                        "opened_at, closed_at, account_balance FROM closed_positions "
                        "WHERE COALESCE(status, 'CLOSED') != 'AUDIT_EXCLUDED' "
                        "ORDER BY closed_at DESC LIMIT %s",
                        (limit,),
                    )
                    rows = [dict(row) for row in cursor.fetchall()]
            for r in rows:
                for k, v in r.items():
                    if isinstance(v, datetime):
                        r[k] = v.isoformat()
            return rows
        except Exception as e:
            logger.warning(f"Error leyendo closed_positions: {e}", exc_info=True)
            return []

    @staticmethod
    def _safe_row_float(val: Any, default: float = 0.0) -> float:
        if val is None or isinstance(val, bool):
            return default
        try:
            num = float(val)
        except (TypeError, ValueError):
            return default
        return num if math.isfinite(num) else default

    @staticmethod
    def _normalize_utc_naive_dt(raw_ts: Any) -> datetime | None:
        if isinstance(raw_ts, datetime):
            dt_obj = raw_ts
        elif isinstance(raw_ts, str) and raw_ts.strip():
            try:
                dt_obj = datetime.fromisoformat(raw_ts.strip().replace("Z", "+00:00"))
            except ValueError:
                return None
        else:
            return None
        return dt_obj.astimezone(UTC).replace(tzinfo=None) if dt_obj.tzinfo is not None else dt_obj

    @classmethod
    def _parse_equity_flows(cls, raw_flows: list[Any]) -> list[tuple[datetime, float]]:
        parsed: list[tuple[datetime, float]] = []
        for item in raw_flows:
            if not isinstance(item, dict) or "created_at" not in item or "net_delta_usdc" not in item:
                continue
            flow_dt = cls._normalize_utc_naive_dt(item.get("created_at"))
            raw_delta = item.get("net_delta_usdc")
            if flow_dt is None or raw_delta is None or isinstance(raw_delta, bool):
                continue
            delta = cls._safe_row_float(raw_delta, math.nan)
            if math.isfinite(delta):
                parsed.append((flow_dt, delta))
        parsed.sort(key=lambda pair: pair[0])
        return parsed

    @classmethod
    def _apply_flow_neutralization(
        cls, rows: list[dict[str, Any]], parsed_flows: list[tuple[datetime, float]]
    ) -> list[dict[str, Any]]:
        flow_times = [dt for dt, _ in parsed_flows]
        prefix: list[float] = [0.0]
        for _, delta in parsed_flows:
            prefix.append(prefix[-1] + delta)
        first_ts = cls._normalize_utc_naive_dt(rows[0].get("timestamp"))
        base_flow = prefix[bisect_right(flow_times, first_ts)] if first_ts is not None else 0.0
        for row in rows:
            raw_bal = cls._safe_row_float(row.get("balance"))
            row_ts = cls._normalize_utc_naive_dt(row.get("timestamp"))
            cum = prefix[bisect_right(flow_times, row_ts)] if (row_ts and first_ts) else base_flow
            delta_flow = cum - base_flow
            row["raw_balance"] = round(raw_bal, 4)
            row["net_deposits"] = round(delta_flow, 4)
            row["balance"] = max(0.01, round(raw_bal - delta_flow, 4))
            if isinstance(row.get("timestamp"), datetime):
                row["timestamp"] = row["timestamp"].isoformat()
        return rows

    def _fetch_equity_flows_same_cursor(self, conn: Any, cursor: Any) -> list[Any]:
        try:
            cursor.execute("SELECT created_at, net_delta_usdc FROM capital_flows ORDER BY created_at ASC")
            return [dict(f) for f in cursor.fetchall()]
        except Exception as flow_err:
            logger.debug(f"⚠️ [EQUITY CURVE] capital_flows no disponible ({flow_err}).")
            try:
                conn.rollback()
            except Exception as rb_err:
                logger.debug(f"⚠️ [EQUITY CURVE] Error en rollback: {rb_err}")
            return []

    def _query_equity_rows_and_flows(self, limit: int) -> tuple[list[dict[str, Any]], list[Any]]:
        eq_sql = (
            "SELECT closed_at as timestamp, account_balance as balance FROM closed_positions "
            "WHERE account_balance IS NOT NULL AND account_balance > 0.0 "
            "AND COALESCE(status, 'CLOSED') != 'AUDIT_EXCLUDED' ORDER BY closed_at DESC LIMIT %s"
        )
        with self.get_connection() as conn, conn.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute(eq_sql, (limit,))
            rows = [dict(row) for row in cursor.fetchall()]
            return (rows, self._fetch_equity_flows_same_cursor(conn, cursor)) if rows else ([], [])

    def get_equity_curve(self, limit: int = 200) -> list[dict[str, Any]]:
        try:
            rows, raw_flows = self._query_equity_rows_and_flows(limit)
            if not rows:
                return []
            rows.reverse()
            return self._apply_flow_neutralization(rows, self._parse_equity_flows(raw_flows))
        except Exception as e:
            logger.debug(f"Error leyendo equity_curve: {e}")
            return []


    def hide_inbox_message(self, message_id: int):
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute("UPDATE inbox_messages SET is_hidden = TRUE, is_read = TRUE WHERE id = %s", (message_id,))
                conn.commit()
        except Exception as e:
            logger.error(f"❌ [SSOT] Fallo ocultando inbox_message {message_id}: {e}")

    def save_push_subscription(self, endpoint: str, p256dh: str, auth: str):
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute('''
                        INSERT INTO push_subscriptions (endpoint, p256dh, auth) 
                        VALUES (%s, %s, %s)
                        ON CONFLICT (endpoint) DO UPDATE 
                        SET p256dh = EXCLUDED.p256dh, auth = EXCLUDED.auth
                    ''', (endpoint, p256dh, auth))
                conn.commit()
        except Exception as e:
            logger.error(f"❌ [SSOT] Fallo guardando push_subscription '{endpoint}': {e}")

    def get_all_push_subscriptions(self):
        try:
            with self.get_connection() as conn:
                with conn.cursor(cursor_factory=RealDictCursor) as cursor:
                    cursor.execute("SELECT * FROM push_subscriptions")
                    return [dict(row) for row in cursor.fetchall()]
        except Exception as e:
            logger.debug(f"Error leyendo push_subscriptions: {e}")
            return []

    def _fetch_net_deposits_same_cursor(self, conn: Any, cursor: Any) -> float:
        try:
            cursor.execute("SELECT COALESCE(SUM(net_delta_usdc), 0.0) AS net_deposits FROM capital_flows")
            flow_row = cursor.fetchone()
            if isinstance(flow_row, dict) and "net_deposits" in flow_row:
                return round(self._safe_row_float(flow_row["net_deposits"]), 4)
        except Exception as flow_err:
            logger.debug(f"⚠️ [GLOBAL STATS] capital_flows no disponible ({flow_err}).")
            try:
                conn.rollback()
            except Exception as rb_err:
                logger.debug(f"⚠️ [GLOBAL STATS] Error en rollback: {rb_err}")
        return 0.0

    @staticmethod
    def _format_global_stats(row: dict[str, Any] | None, net_deposits: float) -> dict[str, Any]:
        if not row or not row.get("total_trades"):
            return {
                "win_rate_total": 0, "profit_factor": 0, "total_trades": 0,
                "gross_profit": 0, "gross_loss": 0, "net_deposits": net_deposits,
            }
        total_trades = row["total_trades"]
        gross_profit = row["gross_profit"] or 0.0
        gross_loss = row["gross_loss"] or 0.0
        win_rate = (row["winning_trades"] / total_trades) * 100
        profit_factor = gross_profit / gross_loss if gross_loss > 0 else gross_profit
        return {
            "win_rate_total": round(win_rate, 2),
            "profit_factor": round(profit_factor, 2),
            "total_trades": total_trades,
            "gross_profit": round(gross_profit, 2),
            "gross_loss": round(gross_loss, 2),
            "net_deposits": net_deposits,
        }

    def get_global_stats(self) -> dict[str, Any]:
        """Calcula los KPIs maestros usando delegación matemática a SQL (Previene Memory Leaks)."""
        try:
            with self.get_connection() as conn, conn.cursor(cursor_factory=RealDictCursor) as cursor:
                cursor.execute(
                    "SELECT COUNT(*) as total_trades, "
                    "SUM(CASE WHEN pnl > 0 THEN 1 ELSE 0 END) as winning_trades, "
                    "SUM(CASE WHEN pnl > 0 THEN pnl ELSE 0 END) as gross_profit, "
                    "SUM(CASE WHEN pnl <= 0 THEN ABS(pnl) ELSE 0 END) as gross_loss "
                    "FROM closed_positions WHERE COALESCE(status, 'CLOSED') != 'AUDIT_EXCLUDED'"
                )
                row = cursor.fetchone()
                net_deposits = self._fetch_net_deposits_same_cursor(conn, cursor)
            return self._format_global_stats(dict(row) if row else None, net_deposits)
        except Exception as e:
            logger.error(f"Error calculando global stats: {e}", exc_info=True)
            stats = self._format_global_stats(None, 0.0)
            stats["_db_fallback"] = True
            return stats

    # ─── FRONTEND CACHE (ESTADO EN VIVO) ─────────────────────────────────
    def update_system_state_max_balance(self, max_balance: float) -> None:
        """
        Sincroniza explícitamente el nuevo pico histórico (global_high_watermark) en system_state.

        [P0-4 FIX 2026-09-10] `GREATEST(...)`: antes era un `UPDATE` plano, de modo que el pico
        histórico podía DISMINUIR — y el HWM es un máximo por definición. Un fallo de lectura del
        balance bastaba para persistir un pico deprimido y corromper el epoch/clawback.
        """
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute("""
                        UPDATE system_state
                        SET max_balance = GREATEST(COALESCE(max_balance, 0.0), %s),
                            updated_at = CURRENT_TIMESTAMP
                        WHERE id = 1
                    """, (max_balance,))
                conn.commit()
        except Exception as e:
            logger.error(f"Error actualizando system_state max_balance: {e}", exc_info=True)

    def update_system_state(self, balance: float, equity: float, floating_pnl: float) -> None:
        """Actualiza la fila única de estado para los widgets del Frontend."""
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute("""
                        UPDATE system_state 
                        SET balance = %s, 
                            max_balance = GREATEST(COALESCE(max_balance, 0.0), %s),
                            equity = %s, 
                            floating_pnl = %s, 
                            updated_at = CURRENT_TIMESTAMP 
                        WHERE id = 1
                    """, (balance, balance, equity, floating_pnl))
                conn.commit()
        except Exception as e:
            logger.error(f"Error actualizando system_state: {e}", exc_info=True)

    def get_system_state(self) -> dict[str, Any] | None:
        """Estado en vivo de system_state (fail-closed None si falla o falta fila; retrocompatible 5-tupla)."""
        try:
            with self.get_connection() as conn, conn.cursor() as cursor:
                cursor.execute(
                    "SELECT balance, equity, floating_pnl, updated_at, max_balance, "
                    "COALESCE(epoch_skimming_baseline, 0.0) FROM system_state WHERE id = 1"
                )
                row = cursor.fetchone()
            if not row:
                logger.warning("⚠️ [SYSTEM STATE] Sin fila id=1 en system_state (lectura no fiable).")
                return None
            baseline = float(row[5]) if len(row) > 5 and row[5] is not None else 0.0
            return {
                "balance": row[0], "equity": row[1], "floating_pnl": row[2],
                "updated_at": str(row[3]), "max_balance": row[4] or row[0],
                "epoch_skimming_baseline": baseline if math.isfinite(baseline) else 0.0,
            }
        except Exception as e:
            logger.error(f"❌ [SYSTEM STATE] Lectura fallida (fail-closed, se devuelve None): {e}", exc_info=True)
            return None

    def get_defi_skimming_total_db(self) -> float:
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute("SELECT defi_skimming_total FROM system_state WHERE id = 1")
                    row = cursor.fetchone()
                    if row and row[0] is not None:
                        return float(row[0])
        except Exception as e:
            logger.error(f"Error leyendo defi_skimming_total: {e}", exc_info=True)
        return 0.0

    def update_defi_skimming_total_db(self, amount: float) -> None:
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute(
                        "UPDATE system_state SET defi_skimming_total = %s WHERE id = 1",
                        (amount,)
                    )
                conn.commit()
        except Exception as e:
            logger.error(f"Error actualizando defi_skimming_total: {e}", exc_info=True)

    def update_epoch_skimming_baseline(self, baseline: float) -> bool:
        """Persiste en system_state el baseline de skimming DeFi de la época activa."""
        if isinstance(baseline, bool) or not math.isfinite(baseline):
            return False
        safe_val = max(0.0, baseline)
        try:
            with self.get_connection() as conn, conn.cursor() as cursor:
                cursor.execute(
                    "UPDATE system_state SET epoch_skimming_baseline = %s WHERE id = 1",
                    (safe_val,),
                )
                conn.commit()
            return True
        except Exception as e:
            logger.error(f"❌ [EPOCH BASELINE] Error persistiendo epoch_skimming_baseline: {e}")
            return False

    def record_capital_flow(
        self,
        net_delta_usdc: float,
        balance_after: float = 0.0,
        reason: str = "",
        source: str = "AUTO_FLOW_DETECTOR",
        created_at: datetime | None = None,
    ) -> bool:
        """Registra un depósito o retiro neto en capital_flows con timestamp UTC naive."""
        delta = math.nan if isinstance(net_delta_usdc, bool) else self._safe_row_float(net_delta_usdc, math.nan)
        if not math.isfinite(delta) or abs(delta) <= 0.0:
            return False
        flow_type = "DEPOSIT" if delta > 0.0 else "WITHDRAWAL"
        flow_dt = self._normalize_utc_naive_dt(created_at) or datetime.now(UTC).replace(tzinfo=None)
        params = (flow_type, abs(delta), delta, self._safe_row_float(balance_after), reason[:500], source[:32], flow_dt)
        sql = (
            "INSERT INTO capital_flows (flow_type, amount_usdc, net_delta_usdc, balance_after, reason, "
            "source, created_at) VALUES (%s, %s, %s, %s, %s, %s, %s)"
        )
        try:
            with self.get_connection() as conn, conn.cursor() as cursor:
                cursor.execute(sql, params)
                conn.commit()
            return True
        except Exception as e:
            logger.error(f"❌ [CAPITAL FLOW DB] Error registrando capital_flow: {e}")
            return False

    def record_reconciled_l1_fills(self, fill_keys: Iterable[str], symbol: str, reason: str) -> int:
        """Persiste en PostgreSQL las claves de fills L1 consumidos tras confirmar cierre/scale-out."""
        clean_keys = list(dict.fromkeys(k.strip()[:128] for k in fill_keys if k and k.strip()))
        if not clean_keys:
            return 0
        now_naive = datetime.now(UTC).replace(tzinfo=None)
        sym_val = (symbol or "")[:32]
        reason_val = (reason or "")[:64]
        try:
            with self.get_connection() as conn, conn.cursor() as cursor:
                for key in clean_keys:
                    cursor.execute(
                        "INSERT INTO reconciled_l1_fills (fill_key, symbol, reason, reconciled_at) "
                        "VALUES (%s, %s, %s, %s) ON CONFLICT (fill_key) DO NOTHING",
                        (key, sym_val, reason_val, now_naive),
                    )
                conn.commit()
            return len(clean_keys)
        except Exception as e:
            logger.error(f"❌ [FILL DEDUP DB] Error persistiendo reconciled_l1_fills: {e}")
            return 0

    def get_recent_reconciled_fill_keys(self, limit: int = 500) -> list[str]:
        """Carga las últimas claves de fills L1 en orden cronológico ascendente para hidratación."""
        try:
            with self.get_connection() as conn, conn.cursor() as cursor:
                cursor.execute(
                    "SELECT fill_key FROM reconciled_l1_fills ORDER BY reconciled_at DESC LIMIT %s",
                    (limit,),
                )
                rows = cursor.fetchall()
            keys = [
                str(r["fill_key"] if isinstance(r, dict) else r[0])
                for r in rows
                if r is not None and (r.get("fill_key") if isinstance(r, dict) else r[0])
            ]
            keys.reverse()
            return keys
        except Exception as e:
            logger.error(f"❌ [FILL DEDUP DB] Error leyendo reconciled_l1_fills: {e}")
            return []

    # ─── TESORERÍA DeFi HLP (PROFIT SKIMMING QUINCENAL & LEDGER) ───

    def get_defi_skim_state(self, *, raise_on_error: bool = False) -> dict[str, Any]:
        """Lee el estado durable de profit skimming HLP (HWM, carry-over, último corte y total)."""
        default_state: dict[str, Any] = {
            "skim_hwm": 0.0,
            "pending_skim_usdc": 0.0,
            "last_skim_at": None,
            "defi_skimming_total": 0.0,
            "defi_skim_pct": DEFI_SKIM_DEFAULT_PCT,
        }
        try:
            with self.get_connection() as conn, conn.cursor(cursor_factory=RealDictCursor) as cursor:
                cursor.execute(
                    "SELECT COALESCE(skim_hwm, 0.0) AS skim_hwm, "
                    "COALESCE(pending_skim_usdc, 0.0) AS pending_skim_usdc, "
                    "last_skim_at, COALESCE(defi_skimming_total, 0.0) AS defi_skimming_total "
                    "FROM system_state WHERE id = 1"
                )
                sys_row = cursor.fetchone()
                cursor.execute("SELECT defi_skim_pct FROM ia_settings WHERE id = 1")
                ia_row = cursor.fetchone()
            if sys_row:
                default_state["skim_hwm"] = max(0.0, self._safe_row_float(sys_row.get("skim_hwm"), 0.0))
                default_state["pending_skim_usdc"] = max(
                    0.0, self._safe_row_float(sys_row.get("pending_skim_usdc"), 0.0)
                )
                default_state["last_skim_at"] = self._normalize_utc_naive_dt(sys_row.get("last_skim_at"))
                default_state["defi_skimming_total"] = max(
                    0.0, self._safe_row_float(sys_row.get("defi_skimming_total"), 0.0)
                )
            if ia_row and ia_row.get("defi_skim_pct") is not None:
                default_state["defi_skim_pct"] = self._safe_row_float(
                    ia_row.get("defi_skim_pct"), DEFI_SKIM_DEFAULT_PCT
                )
            return default_state
        except Exception as e:
            logger.error(f"❌ [DEFI SKIM DB] Error leyendo estado de skimming HLP: {e}", exc_info=True)
            if raise_on_error:
                raise
            return default_state

    def update_defi_skim_state(
        self,
        *,
        skim_hwm: float | None = None,
        pending_skim_usdc: float | None = None,
        last_skim_at: datetime | None = None,
        defi_skimming_total: float | None = None,
    ) -> bool:
        """Actualiza atómicamente los campos provistos del estado DeFi HLP en system_state."""
        updates: list[str] = []
        params: list[Any] = []
        if skim_hwm is not None and not isinstance(skim_hwm, bool) and math.isfinite(skim_hwm):
            updates.append("skim_hwm = %s")
            params.append(max(0.0, skim_hwm))
        if (
            pending_skim_usdc is not None
            and not isinstance(pending_skim_usdc, bool)
            and math.isfinite(pending_skim_usdc)
        ):
            updates.append("pending_skim_usdc = %s")
            params.append(max(0.0, pending_skim_usdc))
        if last_skim_at is not None:
            norm_dt = self._normalize_utc_naive_dt(last_skim_at)
            if norm_dt is not None:
                updates.append("last_skim_at = %s")
                params.append(norm_dt)
        if (
            defi_skimming_total is not None
            and not isinstance(defi_skimming_total, bool)
            and math.isfinite(defi_skimming_total)
        ):
            updates.append("defi_skimming_total = %s")
            params.append(max(0.0, defi_skimming_total))
        if not updates:
            return True
        sql = f"UPDATE system_state SET {', '.join(updates)} WHERE id = 1"
        try:
            with self.get_connection() as conn, conn.cursor() as cursor:
                cursor.execute(sql, tuple(params))
                conn.commit()
            return True
        except Exception as e:
            logger.error(f"❌ [DEFI SKIM DB] Error actualizando estado de skimming HLP: {e}")
            return False

    def adjust_skim_hwm_for_deposit(self, deposit_usdc: float) -> float | None:
        """Incrementa skim_hwm cuando entra un depósito manual para que nunca cuente como profit."""
        if isinstance(deposit_usdc, bool) or not math.isfinite(deposit_usdc) or deposit_usdc <= 0.0:
            return None
        try:
            with self.get_connection() as conn, conn.cursor() as cursor:
                cursor.execute(
                    "UPDATE system_state "
                    "SET skim_hwm = CASE WHEN COALESCE(skim_hwm, 0.0) > 0.0 "
                    "THEN skim_hwm + %s ELSE 0.0 END "
                    "WHERE id = 1 RETURNING skim_hwm",
                    (deposit_usdc,),
                )
                row = cursor.fetchone()
                conn.commit()
            return self._safe_row_float(row[0], 0.0) if row else None
        except Exception as e:
            logger.error(f"❌ [DEFI SKIM DB] Error ajustando skim_hwm por depósito (+{deposit_usdc:.2f}): {e}")
            return None

    def adjust_skim_hwm_for_withdrawal(self, withdrawal_usdc: float) -> float | None:
        """Reduce skim_hwm ante un retiro manual confirmado para evitar parálisis indefinida del skimming."""
        if isinstance(withdrawal_usdc, bool) or not math.isfinite(withdrawal_usdc) or withdrawal_usdc <= 0.0:
            return None
        try:
            with self.get_connection() as conn, conn.cursor() as cursor:
                cursor.execute(
                    "UPDATE system_state "
                    "SET skim_hwm = CASE WHEN COALESCE(skim_hwm, 0.0) > 0.0 "
                    "THEN GREATEST(0.0, skim_hwm - %s) ELSE 0.0 END "
                    "WHERE id = 1 RETURNING skim_hwm",
                    (withdrawal_usdc,),
                )
                row = cursor.fetchone()
                conn.commit()
            return self._safe_row_float(row[0], 0.0) if row else None
        except Exception as e:
            logger.error(f"❌ [DEFI SKIM DB] Error ajustando skim_hwm por retiro (-{withdrawal_usdc:.2f}): {e}")
            return None

    def update_defi_skim_pct(self, pct: float) -> bool:
        """Persiste el porcentaje de skimming en ia_settings (validado entre 5% y 20%)."""
        if isinstance(pct, bool) or not math.isfinite(pct):
            return False
        clamped = min(max(pct, DEFI_SKIM_MIN_PCT), DEFI_SKIM_MAX_PCT)
        try:
            with self.get_connection() as conn, conn.cursor() as cursor:
                cursor.execute("UPDATE ia_settings SET defi_skim_pct = %s WHERE id = 1", (clamped,))
                conn.commit()
            return True
        except Exception as e:
            logger.error(f"❌ [DEFI SKIM DB] Error actualizando defi_skim_pct: {e}")
            return False

    def get_realized_pnl_since(self, since_dt: datetime | None = None, *, raise_on_error: bool = False) -> float:
        """Suma el PnL neto realizado (`closed_positions.pnl` ya incluye fees) desde since_dt (default últimos 15 días)."""
        cutoff = self._normalize_utc_naive_dt(since_dt) or (
            datetime.now(UTC).replace(tzinfo=None) - timedelta(days=15)
        )
        sql = (
            "SELECT COALESCE(SUM(COALESCE(pnl, 0.0)), 0.0) "
            "FROM closed_positions "
            "WHERE closed_at > %s AND COALESCE(status, 'CLOSED') != 'AUDIT_EXCLUDED'"
        )
        try:
            with self.get_connection() as conn, conn.cursor() as cursor:
                cursor.execute(sql, (cutoff,))
                row = cursor.fetchone()
            return self._safe_row_float(row[0], 0.0) if row else 0.0
        except Exception as e:
            logger.error(f"❌ [DEFI SKIM DB] Error calculando realized PnL desde {cutoff}: {e}", exc_info=True)
            if raise_on_error:
                raise
            return 0.0

    def get_defi_skim_ledger_entry(self, period_key: str, *, raise_on_error: bool = False) -> dict[str, Any] | None:
        """Obtiene el registro de auditoría/idempotencia para un periodo quincenal."""
        clean_key = (period_key or "").strip()[:16]
        if not clean_key:
            return None
        try:
            with self.get_connection() as conn, conn.cursor(cursor_factory=RealDictCursor) as cursor:
                cursor.execute(
                    "SELECT period_key, biweekly_realized_pnl, skimmable_profit, skim_pct, "
                    "amount_usdc, pending_after, skim_hwm_after, status, reason, tx_response, "
                    "created_at, updated_at FROM defi_skim_ledger WHERE period_key = %s",
                    (clean_key,),
                )
                row = cursor.fetchone()
            return dict(row) if row else None
        except Exception as e:
            logger.error(f"❌ [DEFI SKIM DB] Error leyendo defi_skim_ledger ({clean_key}): {e}", exc_info=True)
            if raise_on_error:
                raise
            return None

    def claim_defi_skim_period_in_flight(
        self,
        *,
        period_key: str,
        biweekly_realized_pnl: float,
        skimmable_profit: float,
        skim_pct: float,
        amount_usdc: float,
        pending_after: float,
        skim_hwm_after: float,
        reason: str = "Transferencia HLP en vuelo (two-phase claim).",
    ) -> bool:
        """Reserva atómicamente el periodo en estado IN_FLIGHT antes de ejecutar vault_transfer L1."""
        clean_key = (period_key or "").strip()[:16]
        if not clean_key:
            return False
        now_naive = datetime.now(UTC).replace(tzinfo=None)
        sql = (
            "INSERT INTO defi_skim_ledger ("
            "period_key, biweekly_realized_pnl, skimmable_profit, skim_pct, amount_usdc, "
            "pending_after, skim_hwm_after, status, reason, tx_response, created_at, updated_at"
            ") VALUES (%s, %s, %s, %s, %s, %s, %s, 'IN_FLIGHT', %s, '', %s, %s) "
            "ON CONFLICT (period_key) DO UPDATE SET "
            "biweekly_realized_pnl = EXCLUDED.biweekly_realized_pnl, "
            "skimmable_profit = EXCLUDED.skimmable_profit, "
            "skim_pct = EXCLUDED.skim_pct, "
            "amount_usdc = EXCLUDED.amount_usdc, "
            "pending_after = EXCLUDED.pending_after, "
            "skim_hwm_after = EXCLUDED.skim_hwm_after, "
            "status = 'IN_FLIGHT', "
            "reason = EXCLUDED.reason, "
            "updated_at = EXCLUDED.updated_at "
            "WHERE defi_skim_ledger.status NOT IN ('EXECUTED', 'SKIPPED_LOSS', 'DEFERRED_MIN', 'IN_FLIGHT') "
            "RETURNING period_key"
        )
        params = (
            clean_key,
            self._safe_row_float(biweekly_realized_pnl, 0.0),
            self._safe_row_float(skimmable_profit, 0.0),
            self._safe_row_float(skim_pct, 0.08),
            max(0.0, self._safe_row_float(amount_usdc, 0.0)),
            max(0.0, self._safe_row_float(pending_after, 0.0)),
            max(0.0, self._safe_row_float(skim_hwm_after, 0.0)),
            (reason or "")[:500],
            now_naive,
            now_naive,
        )
        with self.get_connection() as conn, conn.cursor() as cursor:
            cursor.execute(sql, params)
            row = cursor.fetchone()
            conn.commit()
        return row is not None

    def upsert_defi_skim_ledger(
        self,
        *,
        period_key: str,
        biweekly_realized_pnl: float,
        skimmable_profit: float,
        skim_pct: float,
        amount_usdc: float,
        pending_after: float,
        skim_hwm_after: float,
        status: str,
        reason: str = "",
        tx_response: str = "",
    ) -> bool:
        """Inserta o actualiza el estado del periodo quincenal en defi_skim_ledger (idempotente)."""
        clean_key = (period_key or "").strip()[:16]
        if not clean_key:
            return False
        now_naive = datetime.now(UTC).replace(tzinfo=None)
        sql = (
            "INSERT INTO defi_skim_ledger ("
            "period_key, biweekly_realized_pnl, skimmable_profit, skim_pct, amount_usdc, "
            "pending_after, skim_hwm_after, status, reason, tx_response, created_at, updated_at"
            ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) "
            "ON CONFLICT (period_key) DO UPDATE SET "
            "biweekly_realized_pnl = EXCLUDED.biweekly_realized_pnl, "
            "skimmable_profit = EXCLUDED.skimmable_profit, "
            "skim_pct = EXCLUDED.skim_pct, "
            "amount_usdc = EXCLUDED.amount_usdc, "
            "pending_after = EXCLUDED.pending_after, "
            "skim_hwm_after = EXCLUDED.skim_hwm_after, "
            "status = EXCLUDED.status, "
            "reason = EXCLUDED.reason, "
            "tx_response = EXCLUDED.tx_response, "
            "updated_at = EXCLUDED.updated_at"
        )
        params = (
            clean_key,
            self._safe_row_float(biweekly_realized_pnl, 0.0),
            self._safe_row_float(skimmable_profit, 0.0),
            self._safe_row_float(skim_pct, 0.08),
            max(0.0, self._safe_row_float(amount_usdc, 0.0)),
            max(0.0, self._safe_row_float(pending_after, 0.0)),
            max(0.0, self._safe_row_float(skim_hwm_after, 0.0)),
            (status or "UNKNOWN")[:32],
            (reason or "")[:500],
            (tx_response or "")[:1000],
            now_naive,
            now_naive,
        )
        try:
            with self.get_connection() as conn, conn.cursor() as cursor:
                cursor.execute(sql, params)
                conn.commit()
            return True
        except Exception as e:
            logger.error(f"❌ [DEFI SKIM DB] Error guardando defi_skim_ledger ({clean_key}): {e}")
            return False

    def commit_defi_skim_state_and_ledger(
        self,
        *,
        period_key: str,
        biweekly_realized_pnl: float,
        skimmable_profit: float,
        skim_pct: float,
        amount_usdc: float,
        pending_after: float,
        skim_hwm_after: float,
        status: str,
        reason: str = "",
        tx_response: str = "",
        skim_hwm: float | None = None,
        pending_skim_usdc: float | None = None,
        last_skim_at: datetime | None = None,
        defi_skimming_total: float | None = None,
    ) -> bool:
        """Persiste system_state y defi_skim_ledger en una única transacción atómica PostgreSQL."""
        clean_key = (period_key or "").strip()[:16]
        if not clean_key:
            return False
        updates: list[str] = []
        state_params: list[Any] = []
        if skim_hwm is not None and not isinstance(skim_hwm, bool) and math.isfinite(skim_hwm):
            updates.append("skim_hwm = %s")
            state_params.append(max(0.0, skim_hwm))
        if (
            pending_skim_usdc is not None
            and not isinstance(pending_skim_usdc, bool)
            and math.isfinite(pending_skim_usdc)
        ):
            updates.append("pending_skim_usdc = %s")
            state_params.append(max(0.0, pending_skim_usdc))
        if last_skim_at is not None:
            norm_dt = self._normalize_utc_naive_dt(last_skim_at)
            if norm_dt is not None:
                updates.append("last_skim_at = %s")
                state_params.append(norm_dt)
        if (
            defi_skimming_total is not None
            and not isinstance(defi_skimming_total, bool)
            and math.isfinite(defi_skimming_total)
        ):
            updates.append("defi_skimming_total = %s")
            state_params.append(max(0.0, defi_skimming_total))

        now_naive = datetime.now(UTC).replace(tzinfo=None)
        ledger_sql = (
            "INSERT INTO defi_skim_ledger ("
            "period_key, biweekly_realized_pnl, skimmable_profit, skim_pct, amount_usdc, "
            "pending_after, skim_hwm_after, status, reason, tx_response, created_at, updated_at"
            ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) "
            "ON CONFLICT (period_key) DO UPDATE SET "
            "biweekly_realized_pnl = EXCLUDED.biweekly_realized_pnl, "
            "skimmable_profit = EXCLUDED.skimmable_profit, "
            "skim_pct = EXCLUDED.skim_pct, "
            "amount_usdc = EXCLUDED.amount_usdc, "
            "pending_after = EXCLUDED.pending_after, "
            "skim_hwm_after = EXCLUDED.skim_hwm_after, "
            "status = EXCLUDED.status, "
            "reason = EXCLUDED.reason, "
            "tx_response = EXCLUDED.tx_response, "
            "updated_at = EXCLUDED.updated_at"
        )
        ledger_params = (
            clean_key,
            self._safe_row_float(biweekly_realized_pnl, 0.0),
            self._safe_row_float(skimmable_profit, 0.0),
            self._safe_row_float(skim_pct, 0.08),
            max(0.0, self._safe_row_float(amount_usdc, 0.0)),
            max(0.0, self._safe_row_float(pending_after, 0.0)),
            max(0.0, self._safe_row_float(skim_hwm_after, 0.0)),
            (status or "UNKNOWN")[:32],
            (reason or "")[:500],
            (tx_response or "")[:1000],
            now_naive,
            now_naive,
        )
        try:
            with self.get_connection() as conn, conn.cursor() as cursor:
                if updates:
                    cursor.execute(f"UPDATE system_state SET {', '.join(updates)} WHERE id = 1", tuple(state_params))
                cursor.execute(ledger_sql, ledger_params)
                conn.commit()
            return True
        except Exception as e:
            logger.error(
                f"❌ [DEFI SKIM DB] Error en commit atómico state+ledger ({clean_key}, {status}): {e}",
                exc_info=True,
            )
            return False

    def get_recent_defi_skim_ledger(self, limit: int = 12, *, raise_on_error: bool = False) -> list[dict[str, Any]]:
        """Retorna el historial reciente de ejecuciones/evaluaciones de skimming HLP."""
        safe_limit = max(1, min(limit, 50))
        try:
            with self.get_connection() as conn, conn.cursor(cursor_factory=RealDictCursor) as cursor:
                cursor.execute(
                    "SELECT period_key, biweekly_realized_pnl, skimmable_profit, skim_pct, "
                    "amount_usdc, pending_after, skim_hwm_after, status, reason, created_at, updated_at "
                    "FROM defi_skim_ledger ORDER BY created_at DESC LIMIT %s",
                    (safe_limit,),
                )
                return [dict(r) for r in cursor.fetchall()]
        except Exception as e:
            logger.error(f"❌ [DEFI SKIM DB] Error leyendo historial defi_skim_ledger: {e}", exc_info=True)
            if raise_on_error:
                raise
            return []

portfolio_manager = PortfolioManager()
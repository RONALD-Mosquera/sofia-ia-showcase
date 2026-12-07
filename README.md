# SOFIA IA — Backend Python, Docker y Operación Zero-Trust sobre Linux

> **Repositorio showcase limpio** (historial desde cero sin credenciales ni artefactos operativos) del backend de **SOFIA IA**, diseñado en Python y operado de forma continua con Docker sobre servidor VPS Linux (Vultr), monitoreo contra fallos silenciosos y accesos protegidos mediante túneles SSH sobre Cloudflare Zero-Trust.

---

## Arquitectura e Infraestructura

```text
sofia-ia-showcase/
├── api/                    # API FastAPI (routers de telemetría, expiración API, DeFi y lab)
├── alerts/                 # Motor de señales, deduplicación, filtro de riesgo y reportes diarios
├── core/                   # Tipos y contratos centrales
├── notifier/               # Agente IA, notificaciones Telegram (logs, errores, alertas)
├── scanner/                # Escáner de mercado, calibración automática, backtesting y optimización
├── utils/                  # Rate limiter, throttle, frescura de feed, monitoreo de expiración API
├── tests/                  # Pruebas unitarias y de integración (pytest)
├── docker-compose.yml      # Stack Docker con aislamiento loopback (127.0.0.1) Zero-Trust
├── Dockerfile              # Imagen Python 3.12 slim
├── .env.example            # Plantilla de configuración (sin credenciales reales)
├── pyproject.toml          # Configuración de Ruff y Mypy
└── pytest.ini              # Configuración de suite pytest
```

---

## Aspectos Clave de Ingeniería

- **Operación continua en Linux / Docker:** Contenedores configurados en [`docker-compose.yml`](./docker-compose.yml) con límites explícitos de memoria (`mem_limit`, `mem_reservation`), rotación de logs JSON (`max-size: 10m`, `max-file: 3`), reinicio automático y variables de control de RSS (`SIGNAL_WORKER_MAX_RSS_MIB`, `TOTAL_PROCESS_MAX_RSS_MIB`).
- **Seguridad Zero-Trust:** Los puertos de la API (`8000`) y PostgreSQL (`5432`) quedan vinculados exclusivamente a `127.0.0.1` en el host; ningún puerto de aplicación queda expuesto a Internet y el acceso administrativo se realiza mediante túneles SSH autenticados con Cloudflare Zero-Trust.
- **Monitoreo activo contra fallos silenciosos:** Watchdogs internos (`doberman.py`), detección de frescura de datos (`utils/l1_freshness.py`), monitorización de expiración de credenciales (`utils/api_expiry_monitor.py`) y envío estructurado de alertas de error/seguridad por Telegram.
- **Calidad y tipado:** Verificación estática con **Ruff** y **Mypy** (`pyproject.toml`) y pruebas automatizadas con **Pytest** (`tests/`).

---

## Puesta en Marcha Local

> Copia `.env.example` a `.env` y sustituye los placeholders por tus credenciales de prueba antes de ejecutar.

### Con Docker Compose
```bash
cp .env.example .env
docker compose up --build
```

### Entorno local Python (3.12+)
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env

# Checks y tests unitarios
ruff check .
mypy .
pytest -m "not integration and not network"
```

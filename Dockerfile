# ==========================================
# 🏗️ SOFIA IA - DOCKERFILE (BACKEND HFT)
# ==========================================

# 1. Imagen base: Usamos Python 3.12 (ligero) para coincidir con tu entorno local
FROM python:3.12-slim

# 2. Variables de entorno estructurales
ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

# 3. Directorio de trabajo dentro del contenedor
WORKDIR /app

# 4. Dependencias del Sistema Operativo (Necesarias para PostgreSQL y Machine Learning)
RUN apt-get update && apt-get install -y \
    gcc \
    libpq-dev \
    && rm -rf /var/lib/apt/lists/*

# 5. Caché de dependencias: Copiamos solo requirements primero
COPY requirements.txt .

# 6. Instalación de librerías Python
RUN pip install --upgrade pip
RUN pip install --no-cache-dir -r requirements.txt

# 7. Copiar el resto del código (tu .dockerignore bloqueará la basura automáticamente)
COPY . .

# 8. Exponer el puerto de telemetría FastAPI
EXPOSE 8000

# 9. Comando de ignición (El bucle principal que levanta el Worker y la API)
CMD ["python", "main.py"]
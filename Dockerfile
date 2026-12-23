# syntax=docker/dockerfile:1

# -- Stage 1: build the Vue 3 console -------------------------------------
FROM node:22-slim AS frontend-build

WORKDIR /app/frontend

COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci --no-audit --no-fund

COPY frontend/ ./
RUN npm run build


# -- Stage 2: FastAPI service + original rules engine ---------------------
FROM python:3.12-slim AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    AUDIT_ENGINE_BACKEND=standalone \
    AUDIT_MODE=standalone \
    AUDIT_HOST=0.0.0.0 \
    AUDIT_PORT=8080 \
    AUDIT_DATA_DIR=local-runs/service-data \
    AUDIT_ARTIFACTS_DIR=local-runs/standalone-engine

WORKDIR /app

ARG INSTALL_DISTRIBUTED=0

COPY requirements-service.txt requirements-distributed.txt ./

RUN pip install --no-cache-dir -r requirements-service.txt \
    && if [ "$INSTALL_DISTRIBUTED" = "1" ]; then pip install --no-cache-dir -r requirements-distributed.txt; fi

# Dedicated non-root runtime account (UID/GID 1000).
RUN groupadd --system --gid 1000 appuser \
    && useradd --system --uid 1000 --gid 1000 --create-home --home-dir /home/appuser --shell /usr/sbin/nologin appuser

COPY --chown=root:root service/ ./service/
COPY --chown=root:root scripts/ ./scripts/
COPY --from=frontend-build --chown=root:root /app/frontend/dist/ ./frontend/dist/

RUN mkdir -p /app/local-runs \
    && chown -R appuser:appuser /app/local-runs

ENV HOME=/home/appuser
USER appuser

EXPOSE 8080

HEALTHCHECK --interval=10s --timeout=3s --start-period=15s --retries=5 \
    CMD ["python", "-c", "import json, os, sys, urllib.request; port = os.environ.get('AUDIT_PORT', '8080'); r = urllib.request.urlopen('http://127.0.0.1:%s/api/v1/health' % port, timeout=2); sys.exit(0 if r.status == 200 and json.loads(r.read().decode()).get('status') == 'ok' else 1)"]

CMD ["sh", "-c", "exec uvicorn service.main:app --host \"$AUDIT_HOST\" --port \"$AUDIT_PORT\""]

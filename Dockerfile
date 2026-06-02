FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PORT=5002

WORKDIR /app

# System deps for pandas/openpyxl wheels are pulled in by pip; keep image lean.
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --upgrade pip && pip install -r requirements.txt

COPY . .

# Non-root user for safer runtime.
RUN useradd --create-home --shell /bin/bash appuser \
    && chown -R appuser:appuser /app
USER appuser

EXPOSE 5002

HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
    CMD curl -fsS http://localhost:${PORT}/health || exit 1

# Production entrypoint: gunicorn with the eventlet worker (single worker is
# required for Socket.IO sticky sessions).
CMD ["sh", "-c", "gunicorn -k eventlet -w 1 --timeout 120 --bind 0.0.0.0:${PORT} server:app"]

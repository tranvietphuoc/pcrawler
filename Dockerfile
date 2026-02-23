# --- STAGE 1: BASE (Dependencies & Shared Config) ---
FROM mcr.microsoft.com/playwright/python:v1.48.0-noble AS base
WORKDIR /app
COPY --from=ghcr.io/astral-sh/uv:latest /uv /bin/uv
ENV PYTHONPATH=/app
ENV PYTHONUNBUFFERED=1
ENV UV_SYSTEM_PYTHON=1

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    sqlite3 \
    && rm -rf /var/lib/apt/lists/*

COPY pyproject.toml ./
RUN touch README.md && uv pip install .

# --- STAGE 2: DEVELOPMENT ---
# Used for hot-reloading with volume mounts
FROM base AS development
RUN python3 -m playwright install chromium
CMD ["uvicorn", "app.api.main:app", "--host", "0.0.0.0", "--port", "8000", "--reload"]

# --- STAGE 3: PRODUCTION ---
# Self-contained image with code included
FROM base AS production
COPY . .
RUN python3 -m playwright install chromium
CMD ["uvicorn", "app.api.main:app", "--host", "0.0.0.0", "--port", "8000"]

# app/api/main.py
import os
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI
from fastapi.middleware.cors import CORSMiddleware
from app.api.routers import data, crawl, flows, llm
from app.api.security import require_api_key
from app.tasks.broker import broker

# Comma-separated list, e.g. "http://localhost:5678,https://n8n.example.com"
CORS_ORIGINS = [o.strip() for o in os.getenv("CORS_ORIGINS", "").split(",") if o.strip()]

@asynccontextmanager
async def lifespan(_app: FastAPI):
    import asyncio

    from app.database.models import init_db

    await asyncio.to_thread(init_db)
    # Taskiq broker in the API process is used as a client (to enqueue tasks)
    if not broker.is_worker_process:
        await broker.startup()
    yield
    if not broker.is_worker_process:
        await broker.shutdown()


app = FastAPI(
    lifespan=lifespan,
    title="PCrawler API",
    description="Crawler Orchestration Platform",
    version="2.0.0",
)


# Configure CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=CORS_ORIGINS,
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
    expose_headers=["Content-Disposition"],
)

# Expose Prometheus metrics endpoint
try:
    from prometheus_client import make_asgi_app

    metrics_app = make_asgi_app()
    app.mount("/metrics", metrics_app)
except ImportError:
    import logging

    logging.warning("prometheus_client not installed, /metrics endpoint disabled")

# Include routers
protected = [Depends(require_api_key)]
app.include_router(data.router, prefix="/data", tags=["data"], dependencies=protected)
app.include_router(crawl.router, prefix="/crawl", tags=["crawl"], dependencies=protected)
app.include_router(flows.router, prefix="/flows", tags=["flows"], dependencies=protected)
app.include_router(llm.router, prefix="/llm", tags=["llm"], dependencies=protected)


@app.get("/health")
async def health_check():
    from app.engine.utils.health_monitor import health_monitor

    return await health_monitor.get_global_health()


@app.get("/")
async def root():
    return {
        "service": "PCrawler API",
        "version": "2.0.0",
        "description": "Crawler Orchestration Platform",
        "docs": "/docs",
        "endpoints": {
            "crawl_yaml": "/crawl/yaml",
            "crawl_dynamic": "/crawl/dynamic",
            "crawl_status": "/crawl/status/{execution_id}",
            "crawl_results": "/crawl/results/{execution_id}",
            "health": "/health",
        },
        "metrics": "/metrics",
    }

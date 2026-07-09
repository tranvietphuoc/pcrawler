# app/api/main.py
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from app.api.routers import data, crawl
from app.tasks.broker import broker

app = FastAPI(
    title="PCrawler API",
    description="Crawler Orchestration Platform",
    version="2.0.0",
)


@app.on_event("startup")
async def startup_event():
    from app.database.models import init_db

    init_db()
    # Startup Taskiq broker in API process (for client/result capabilities)
    if not broker.is_worker_process:
        await broker.startup()


@app.on_event("shutdown")
async def shutdown_event():
    if not broker.is_worker_process:
        await broker.shutdown()


# Configure CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # Allow all origins for development
    allow_credentials=True,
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
app.include_router(data.router, prefix="/data", tags=["data"])
app.include_router(crawl.router, prefix="/crawl", tags=["crawl"])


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

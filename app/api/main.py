from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from app.api.routers import data, n8n

app = FastAPI(
    title="PCrawler API",
    description="N8N-powered Crawler Orchestration Platform",
    version="2.0.0",
)


@app.on_event("startup")
def startup_event():
    from app.database.models import init_db

    init_db()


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
app.include_router(n8n.router, prefix="/n8n", tags=["n8n"])  # N8N Integration


@app.get("/health")
async def health_check():
    from app.engine.utils.health_monitor import health_monitor

    return await health_monitor.get_global_health()


@app.get("/")
async def root():
    return {
        "service": "PCrawler API",
        "version": "2.0.0",
        "description": "N8N-powered Crawler Orchestration Platform",
        "docs": "/docs",
        "n8n_endpoints": {
            "crawl": "/n8n/crawl",
            "batch_crawl": "/n8n/crawl/batch",
            "status": "/n8n/status/{execution_id}",
            "results": "/n8n/results/{execution_id}",
            "health": "/n8n/health",
        },
        "metrics": "/metrics",  # Prometheus metrics
    }

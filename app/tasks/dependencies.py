# app/tasks/dependencies.py
import os
import httpx
from app.tasks.broker import broker
from app.engine.browser_service import BrowserService
from app.database.data_service import DataService

# Singletons per worker process
_browser_service = BrowserService()
_httpx_client = None

@broker.on_event("startup")
async def startup():
    from app.database.models import init_db
    init_db()

    global _httpx_client
    _httpx_client = httpx.AsyncClient(
        timeout=httpx.Timeout(60.0, connect=10.0),
        limits=httpx.Limits(max_connections=100, max_keepalive_connections=50),
        follow_redirects=True,
        http2=True,
    )

@broker.on_event("shutdown")
async def shutdown():
    global _httpx_client
    if _httpx_client:
        await _httpx_client.aclose()

    # Clean up BrowserService's Playwright objects
    if BrowserService._browser:
        try:
            await BrowserService._browser.close()
        except Exception:
            pass
        BrowserService._browser = None
    if BrowserService._playwright:
        try:
            await BrowserService._playwright.stop()
        except Exception:
            pass
        BrowserService._playwright = None

_data_service = None

def get_browser_service() -> BrowserService:
    return _browser_service

def get_httpx_client() -> httpx.AsyncClient:
    return _httpx_client

def get_data_service() -> DataService:
    global _data_service
    if _data_service is None:
        db_url = os.getenv("DATABASE_URL", "sqlite:///./data/crawler_orchestrator.db")
        _data_service = DataService(db_url)
    return _data_service

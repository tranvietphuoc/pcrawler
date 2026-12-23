"""Real-Chromium check that the browser request guard stops SSRF before requests leave."""

import asyncio
import os
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

os.environ.setdefault("DATABASE_URL", f"sqlite:///{tempfile.mkdtemp()}/g.db")

import pytest  # noqa: E402

from app.flow import fetcher as fm  # noqa: E402
from app.flow.schema import FetchConfig  # noqa: E402


def _chromium_available() -> bool:
    try:
        from playwright.sync_api import sync_playwright

        with sync_playwright() as p:
            return os.path.exists(p.chromium.executable_path)
    except Exception:
        return False


pytestmark = pytest.mark.skipif(not _chromium_available(), reason="playwright chromium not installed")

HITS = []


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        HITS.append((self.headers.get("Host", "").split(":")[0], self.path))
        if self.path == "/page":
            port = self.server.server_address[1]
            evil = f"http://127.0.0.2:{port}"
            body = (
                f'<h1>ok</h1><img src="{evil}/img.png"><script src="{evil}/x.js"></script>'
                f'<iframe src="{evil}/frame"></iframe>'
                f"<script>fetch('{evil}/xhr').catch(() => {{}})</script>"
            )
        else:
            body = "secret"
        data = body.encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/html")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *a):
        pass


def test_page_scripts_and_subresources_cannot_reach_private_hosts(monkeypatch):
    server = ThreadingHTTPServer(("0.0.0.0", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    port = server.server_address[1]

    async def treat_127_0_0_2_as_private(url):
        if urlparse(url).hostname == "127.0.0.2":
            raise fm.BlockedURLError(f"blocked {url}")

    monkeypatch.setattr(fm, "ensure_public_url", treat_127_0_0_2_as_private)
    monkeypatch.setattr(fm, "ALLOW_PRIVATE_URLS", False)

    async def run():
        result = await fm.EngineFetcher(polite=False).fetch(
            f"http://127.0.0.1:{port}/page",
            FetchConfig(render="browser", respect_robots=False, wait_after_ms=1500),
        )
        from app.engine.crawl import browser_service

        await browser_service.cleanup()
        return result

    result = asyncio.run(run())
    server.shutdown()
    assert "<h1>ok</h1>" in result.html
    assert ("127.0.0.1", "/page") in HITS
    assert not [h for h in HITS if h[0] == "127.0.0.2"], HITS

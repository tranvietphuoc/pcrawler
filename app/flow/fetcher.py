"""Page fetching for flows: static HTTP, Playwright with interactions, or auto."""

import asyncio
import ipaddress
import json
import logging
import os
import socket
from dataclasses import dataclass
from typing import List, Optional, Protocol

from app.flow.extract import parse_json_payload, visible_text_length
from app.flow.schema import BrowserAction, FetchConfig

logger = logging.getLogger(__name__)

# Users choose the URLs, so block internal targets (Redis, cloud metadata, LAN)
# unless explicitly allowed for local development.
ALLOW_PRIVATE_URLS = os.getenv("FLOW_ALLOW_PRIVATE_URLS", "false").lower() == "true"


class BlockedURLError(ValueError):
    pass


async def ensure_public_url(url: str) -> None:
    from urllib.parse import urlparse

    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise BlockedURLError(f"Only http(s) URLs are allowed: {url!r}")
    if ALLOW_PRIVATE_URLS:
        return
    try:
        infos = await asyncio.get_running_loop().getaddrinfo(parsed.hostname, None)
    except socket.gaierror as e:
        raise BlockedURLError(f"Cannot resolve host {parsed.hostname!r}: {e}") from e
    for info in infos:
        ip = ipaddress.ip_address(info[4][0])
        if not ip.is_global:
            raise BlockedURLError(f"URL resolves to a non-public address ({ip}): {url}")


# Below this much visible text a static response is treated as a JS shell
AUTO_RENDER_MIN_TEXT = 200


@dataclass
class FetchResult:
    html: str
    final_url: str


class Fetcher(Protocol):
    async def fetch(self, url: str, config: FetchConfig) -> FetchResult: ...


async def _run_actions(page, actions: List[BrowserAction], timeout_ms: int) -> None:
    for action in actions:
        for _ in range(action.times):
            if action.type == "click":
                await page.click(action.selector, timeout=timeout_ms)
            elif action.type == "type":
                await page.fill(action.selector, action.value or "", timeout=timeout_ms)
            elif action.type == "scroll":
                await page.evaluate("window.scrollBy(0, document.body.scrollHeight)")
            elif action.type == "wait_for":
                await page.wait_for_selector(action.selector, timeout=timeout_ms)
            if action.ms:
                await page.wait_for_timeout(action.ms)


class EngineFetcher:
    """Production fetcher reusing the crawl engine's httpx client and browser pool."""

    def __init__(self, polite: bool = True):
        self.polite = polite

    def _proxy(self, config: FetchConfig) -> Optional[dict]:
        if not config.use_proxy:
            return None
        from app.engine.utils.proxy_manager import proxy_manager

        return proxy_manager.get_proxy() if proxy_manager.enabled else None

    async def fetch_static(self, url: str, config: FetchConfig) -> FetchResult:
        from app.engine.crawl import fetch_page_fast

        html = await fetch_page_fast(
            url,
            respect_robots=config.respect_robots,
            polite=self.polite,
            proxy=self._proxy(config),
            timeout=config.timeout_s,
        )
        return FetchResult(html=html, final_url=url)

    async def fetch_browser(self, url: str, config: FetchConfig) -> FetchResult:
        from app.engine.crawl import browser_service
        from app.engine.utils.rate_limiter import polite_delay
        from app.engine.utils.robots_checker import check_robots

        if config.respect_robots and not await check_robots(url):
            raise PermissionError(f"Blocked by robots.txt: {url}")
        if self.polite:
            await polite_delay(url)

        timeout_ms = config.timeout_s * 1000
        context, page = await browser_service.create_context(proxy=self._proxy(config))
        captured: List[asyncio.Task] = []
        needle = config.capture_json_url_contains

        async def _read_json(response):
            try:
                return await response.json()
            except Exception:  # non-JSON body, aborted request, page closed
                return None

        if needle:
            def _on_response(response):
                content_type = response.headers.get("content-type", "")
                if needle in response.url and "json" in content_type:
                    captured.append(asyncio.ensure_future(_read_json(response)))

            page.on("response", _on_response)
        try:
            await page.goto(url, wait_until="domcontentloaded", timeout=timeout_ms)
            if config.wait_for:
                await page.wait_for_selector(config.wait_for, timeout=timeout_ms)
            if config.wait_after_ms:
                await page.wait_for_timeout(config.wait_after_ms)
            await _run_actions(page, config.actions, timeout_ms)
            if needle:
                bodies = [b for b in await asyncio.gather(*captured) if b is not None]
                logger.info(f"[Flow] captured {len(bodies)} JSON responses matching {needle!r}")
                return FetchResult(html=json.dumps(bodies, ensure_ascii=False), final_url=page.url)
            return FetchResult(html=await page.content(), final_url=page.url)
        finally:
            await browser_service.close_context(context)

    async def fetch(self, url: str, config: FetchConfig) -> FetchResult:
        # Note: redirects are not re-checked; acceptable for the threat model
        # (blocks direct targeting), tighten if exposed to untrusted users.
        await ensure_public_url(url)
        needs_browser = bool(config.actions or config.wait_for or config.capture_json_url_contains)
        if config.render == "browser" or (config.render == "auto" and needs_browser):
            return await self.fetch_browser(url, config)
        result = await self.fetch_static(url, config)
        if (
            config.render == "auto"
            and parse_json_payload(result.html) is None
            and visible_text_length(result.html) < AUTO_RENDER_MIN_TEXT
        ):
            logger.info(f"[Flow] {url} looks JS-rendered, retrying with browser")
            return await self.fetch_browser(url, config)
        return result

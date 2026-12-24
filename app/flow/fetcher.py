"""Page fetching for flows: static HTTP, Playwright with interactions, or auto."""

import asyncio
import ipaddress
import json
import logging
import os
import socket
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Protocol

from app.flow.extract import parse_json_payload, visible_text_length
from app.flow.schema import BrowserAction, FetchConfig, SessionConfig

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


async def install_request_guard(context) -> None:
    """
    Abort every browser request (page, subresources, XHR/fetch from page scripts,
    iframes) aimed at a non-public address before it is sent. Playwright does not
    re-route redirect hops, so the navigation redirect chain is still checked
    after loading (_check_redirect_chain).
    """
    if ALLOW_PRIVATE_URLS:
        return
    from urllib.parse import urlparse

    verdicts: Dict[str, bool] = {}  # host -> allowed (per browser context)

    async def guard(route) -> None:
        url = route.request.url
        parsed = urlparse(url)
        if parsed.scheme not in ("http", "https"):
            # data:, blob:, about: never leave the browser; anything else is refused
            if parsed.scheme in ("data", "blob", "about"):
                await route.continue_()
            else:
                await route.abort("blockedbyclient")
            return
        host = parsed.hostname or ""
        if host not in verdicts:
            try:
                await ensure_public_url(url)
                verdicts[host] = True
            except BlockedURLError:
                verdicts[host] = False
        if verdicts[host]:
            await route.continue_()
        else:
            logger.warning(f"[Flow] blocked browser request to non-public address: {url}")
            await route.abort("blockedbyclient")

    await context.route("**/*", guard)


def is_retryable(exc: Exception) -> bool:
    """Transient failures worth retrying: network errors, timeouts, 429 and 5xx."""
    import httpx

    if isinstance(exc, (BlockedURLError, PermissionError)):
        return False
    if isinstance(exc, BrowserHTTPError):
        return exc.status == 429 or exc.status >= 500
    if isinstance(exc, httpx.HTTPStatusError):
        code = exc.response.status_code
        return code == 429 or code >= 500
    if isinstance(exc, (httpx.TransportError, asyncio.TimeoutError, ConnectionError)):
        return True
    # Playwright raises its own TimeoutError / Error for navigation failures
    return type(exc).__name__ in ("TimeoutError", "Error") and "playwright" in type(exc).__module__


# A static response is treated as a JS shell (and re-fetched with the browser)
# only if it has scripts and less than this much visible text.
AUTO_RENDER_MIN_TEXT = 200


class BrowserHTTPError(RuntimeError):
    def __init__(self, status: int, url: str):
        super().__init__(f"HTTP {status} for {url}")
        self.status = status


@dataclass
class FetchResult:
    html: str
    final_url: str


class Fetcher(Protocol):
    async def fetch(self, url: str, config: FetchConfig) -> FetchResult: ...


MAX_REDIRECTS = 10


@dataclass
class SessionState:
    """Auth applied to every fetch: cookies (Playwright cookie dicts) + extra headers."""

    cookies: List[dict] = field(default_factory=list)
    headers: Dict[str, str] = field(default_factory=dict)

    def cookie_header(self, url: str) -> Optional[str]:
        from urllib.parse import urlparse

        parsed = urlparse(url)
        host = parsed.hostname or ""
        path = parsed.path or "/"
        pairs = []
        for c in self.cookies:
            domain = (c.get("domain") or "").lstrip(".")
            if domain and (host == domain or host.endswith("." + domain)) and path.startswith(
                c.get("path") or "/"
            ):
                pairs.append(f"{c['name']}={c['value']}")
        return "; ".join(pairs) or None


async def _run_actions(page, actions: List[BrowserAction], timeout_ms: int) -> None:
    from app.flow.secrets import resolve_secrets

    for action in actions:
        for _ in range(action.times):
            if action.type == "click":
                await page.click(action.selector, timeout=timeout_ms)
            elif action.type == "type":
                await page.fill(action.selector, resolve_secrets(action.value or ""), timeout=timeout_ms)
            elif action.type == "scroll":
                await page.evaluate("window.scrollBy(0, document.body.scrollHeight)")
            elif action.type == "wait_for":
                await page.wait_for_selector(action.selector, timeout=timeout_ms)
            if action.ms:
                await page.wait_for_timeout(action.ms)


async def _check_redirect_chain(response) -> None:
    """Refuse content reached through a redirect to an internal address."""
    request = response.request if response else None
    while request is not None:
        await ensure_public_url(request.url)
        request = request.redirected_from


class EngineFetcher:
    """Production fetcher reusing the crawl engine's httpx client and browser pool."""

    def __init__(self, polite: bool = True, session: Optional[SessionState] = None):
        self.polite = polite
        self.session = session

    async def prepare_session(self, config: SessionConfig) -> None:
        """Log in once per run (if configured) and keep cookies/headers for all fetches."""
        from app.flow.secrets import resolve_mapping, resolve_secrets

        cookies = [
            {"name": c.name, "value": resolve_secrets(c.value), "domain": c.domain, "path": c.path}
            for c in config.cookies
        ]
        headers = resolve_mapping(config.headers)

        if config.login_url:
            from app.engine.crawl import browser_service

            await ensure_public_url(config.login_url)
            context, page = await browser_service.create_context()
            await install_request_guard(context)
            try:
                if cookies:
                    await context.add_cookies(cookies)
                if headers:
                    await context.set_extra_http_headers(headers)
                response = await page.goto(config.login_url, wait_until="domcontentloaded", timeout=60000)
                await _check_redirect_chain(response)
                await _run_actions(page, config.actions, 60000)
                if config.success_selector:
                    try:
                        await page.wait_for_selector(config.success_selector, timeout=30000)
                    except Exception as e:
                        raise PermissionError(
                            f"Login failed: success_selector {config.success_selector!r} not found"
                        ) from e
                cookies = await context.cookies()
            finally:
                await browser_service.close_context(context)
            logger.info(f"[Flow] Logged in via {config.login_url} ({len(cookies)} cookies)")

        self.session = SessionState(cookies=cookies, headers=headers)

    def _proxy(self, config: FetchConfig) -> Optional[dict]:
        if not config.use_proxy:
            return None
        from app.engine.utils.proxy_manager import proxy_manager

        return proxy_manager.get_proxy() if proxy_manager.enabled else None

    async def fetch_static(self, url: str, config: FetchConfig) -> FetchResult:
        """httpx fetch that follows redirects manually so every hop is SSRF-checked."""
        import random

        import httpx

        from app.engine.crawl import _HTTPX_USER_AGENTS, _get_httpx_client
        from app.engine.utils.rate_limiter import polite_delay
        from app.engine.utils.robots_checker import check_robots, get_recommended_delay

        if config.respect_robots:
            if not await check_robots(url):
                raise PermissionError(f"Blocked by robots.txt: {url}")
            delay = await get_recommended_delay(url)
            if delay:
                await asyncio.sleep(delay)
        if self.polite:
            await polite_delay(url)

        proxy = self._proxy(config)
        own_client = None
        if proxy and proxy.get("server"):
            own_client = httpx.AsyncClient(timeout=float(config.timeout_s), proxy=proxy["server"])
            client = own_client
        else:
            client = await _get_httpx_client()

        from app.flow.secrets import resolve_mapping, resolve_secrets

        base_headers = {
            "User-Agent": random.choice(_HTTPX_USER_AGENTS),
            "Accept": "text/html,application/xhtml+xml,application/json;q=0.9,*/*;q=0.8",
            "Accept-Language": "vi-VN,vi;q=0.9,en;q=0.8",
        }
        base_headers.update(resolve_mapping(config.headers))
        body = resolve_secrets(config.body) if config.body else None
        method = config.method
        try:
            current = url
            for _ in range(MAX_REDIRECTS + 1):
                await ensure_public_url(current)
                headers = dict(base_headers)
                if self.session:
                    headers = {**base_headers, **self.session.headers, **resolve_mapping(config.headers)}
                    cookie = self.session.cookie_header(current)
                    if cookie:
                        headers["Cookie"] = cookie
                response = await client.request(
                    method,
                    current,
                    headers=headers,
                    content=body.encode() if body is not None else None,
                    follow_redirects=False,
                    timeout=config.timeout_s,
                )
                if response.is_redirect and response.headers.get("location"):
                    current = str(response.url.join(response.headers["location"]))
                    if response.status_code in (301, 302, 303):
                        method, body = "GET", None  # browsers switch to GET here
                    continue
                response.raise_for_status()
                return FetchResult(html=response.text, final_url=str(response.url))
            raise RuntimeError(f"Too many redirects: {url}")
        finally:
            if own_client:
                await own_client.aclose()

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
        await install_request_guard(context)
        from app.flow.secrets import resolve_mapping

        extra_headers = {**(self.session.headers if self.session else {}), **resolve_mapping(config.headers)}
        if self.session and self.session.cookies:
            await context.add_cookies(self.session.cookies)
        if extra_headers:
            await context.set_extra_http_headers(extra_headers)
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
            response = await page.goto(url, wait_until="domcontentloaded", timeout=timeout_ms)
            await _check_redirect_chain(response)
            if response is not None and response.status >= 400:
                # Same contract as the static fetcher: error pages are failures
                # (retryable for 429/5xx), never extracted as data.
                raise BrowserHTTPError(response.status, response.url)
            if config.wait_for:
                await page.wait_for_selector(config.wait_for, timeout=timeout_ms)
            if config.wait_after_ms:
                await page.wait_for_timeout(config.wait_after_ms)
            await _run_actions(page, config.actions, timeout_ms)
            await ensure_public_url(page.url)  # JS-driven navigation after load
            if needle:
                bodies = [b for b in await asyncio.gather(*captured) if b is not None]
                logger.info(f"[Flow] captured {len(bodies)} JSON responses matching {needle!r}")
                return FetchResult(html=json.dumps(bodies, ensure_ascii=False), final_url=page.url)
            return FetchResult(html=await page.content(), final_url=page.url)
        finally:
            await browser_service.close_context(context)

    async def fetch(self, url: str, config: FetchConfig) -> FetchResult:
        # Static fetch checks every redirect hop before requesting it. The browser
        # checks the redirect chain after loading (requests already sent, but
        # internal responses are never returned to the user).
        await ensure_public_url(url)
        needs_browser = bool(config.actions or config.wait_for or config.capture_json_url_contains)
        if config.method == "POST":
            # POST bodies are only supported by the HTTP client
            return await self.fetch_static(url, config)
        if config.render == "browser" or (config.render == "auto" and needs_browser):
            return await self.fetch_browser(url, config)
        result = await self.fetch_static(url, config)
        if (
            config.render == "auto"
            and parse_json_payload(result.html) is None
            and "<script" in result.html.lower()
            and visible_text_length(result.html) < AUTO_RENDER_MIN_TEXT
        ):
            logger.info(f"[Flow] {url} looks JS-rendered, retrying with browser")
            return await self.fetch_browser(url, config)
        return result

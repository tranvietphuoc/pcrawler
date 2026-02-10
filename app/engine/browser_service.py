import random
import logging
import asyncio
from typing import Dict, Any, Optional
from playwright.async_api import (
    async_playwright,
    Playwright,
    Browser,
    BrowserContext,
    Page,
)

logger = logging.getLogger(__name__)


class BrowserService:
    """
    Manages Playwright Browsers and Contexts efficiently.
    Singleton-like behavior for the browser instance (launched once),
    but creates separate Contexts for different workflows to ensure isolation.
    """

    _playwright: Optional[Playwright] = None
    _browser: Optional[Browser] = None
    _active_contexts = set()  # Track active contexts
    _lock = asyncio.Lock()

    def __init__(self):
        # User Agent rotation
        self.user_agents = [
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
            "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
        ]
        self.viewports = [
            {"width": 1920, "height": 1080},
            {"width": 1366, "height": 768},
            {"width": 1536, "height": 864},
        ]

    async def _ensure_browser(self):
        """Lazy init of Playwright and Browser"""
        async with self._lock:
            if not self._playwright:
                logger.info("[BrowserService] Starting Playwright...")
                self._playwright = await async_playwright().start()

            if not self._browser:
                logger.info("[BrowserService] Launching Browser (Chromium)...")
                self._browser = await self._playwright.chromium.launch(
                    headless=True,
                    args=[
                        "--no-sandbox",
                        "--disable-dev-shm-usage",
                    ],  # Docker friendly args
                )

    async def create_context(
        self, proxy: Optional[Dict[str, str]] = None
    ) -> (BrowserContext, Page):
        """
        Creates a new Browser Context and a Page.
        This context should be kept and reused across operations.

        Args:
            proxy: Optional proxy configuration dict with keys:
                  'server', 'username', 'password'
        """
        await self._ensure_browser()

        ua = random.choice(self.user_agents)
        vp = random.choice(self.viewports)

        # Context options
        context_args = {"user_agent": ua, "viewport": vp, "locale": "vi-VN"}

        if proxy:
            # Playwright expects { 'server': '...', 'username': '...', 'password': '...' }
            context_args["proxy"] = proxy
            logger.info(f"[BrowserService] Using proxy: {proxy.get('server')}")

        context = await self._browser.new_context(**context_args)
        self._active_contexts.add(context)  # Track context
        page = await context.new_page()

        # Block resources to save bandwidth
        await page.route(
            "**/*.{png,jpg,jpeg,gif,webp,svg,woff,woff2}", lambda route: route.abort()
        )

        return context, page

    async def close_context(self, context: BrowserContext):
        """Cleanly close a context"""
        if context:
            try:
                await context.close()
                if context in self._active_contexts:
                    self._active_contexts.remove(context)
            except Exception as e:
                logger.error(f"Error closing context: {e}")

    async def cleanup(self):
        """Global cleanup (shutdown browser)"""
        async with self._lock:
            if self._browser:
                logger.info("[BrowserService] Closing Browser...")
                await self._browser.close()
                self._browser = None

            if self._playwright:
                logger.info("[BrowserService] Stopping Playwright...")
                await self._playwright.stop()
                self._playwright = None

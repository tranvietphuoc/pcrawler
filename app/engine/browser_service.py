import random
import logging
import asyncio
from typing import Dict, Optional, Tuple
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
    _active_contexts: set = set()
    _lock: Optional[asyncio.Lock] = None

    @classmethod
    def _get_lock(cls) -> asyncio.Lock:
        """Get or create lock bound to current event loop"""
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = None

        # Recreate lock if it doesn't exist or is bound to a dead loop
        if cls._lock is None:
            cls._lock = asyncio.Lock()
        else:
            try:
                # Test if lock is usable in current loop
                if (
                    hasattr(cls._lock, "_loop")
                    and cls._lock._loop is not None
                    and cls._lock._loop != loop
                ):
                    cls._lock = asyncio.Lock()
            except Exception:
                cls._lock = asyncio.Lock()
        return cls._lock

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
        """Lazy init of Playwright and Browser, auto-recover if crashed"""
        async with self._get_lock():
            if not self._playwright:
                logger.info("[BrowserService] Starting Playwright...")
                self._playwright = await async_playwright().start()

            # Check if browser is still alive AND responsive
            if self._browser:
                try:
                    if not self._browser.is_connected():
                        logger.warning(
                            "[BrowserService] Browser disconnected, re-launching..."
                        )
                        self._browser = None
                    else:
                        # Real health check: try to create a test context
                        test_ctx = await asyncio.wait_for(
                            self._browser.new_context(), timeout=5
                        )
                        await test_ctx.close()
                except asyncio.TimeoutError:
                    logger.warning(
                        "[BrowserService] Browser unresponsive (zombie), force re-launching..."
                    )
                    try:
                        await self._browser.close()
                    except Exception:
                        pass
                    self._browser = None
                except Exception:
                    logger.warning(
                        "[BrowserService] Browser check failed, re-launching..."
                    )
                    self._browser = None

            if not self._browser:
                logger.info("[BrowserService] Launching Browser (Chromium)...")
                self._browser = await self._playwright.chromium.launch(
                    headless=True,
                    args=[
                        "--no-sandbox",
                        "--disable-dev-shm-usage",
                        "--disable-gpu",
                        "--disable-extensions",
                        "--disable-background-networking",
                    ],
                )

    async def create_context(
        self, proxy: Optional[Dict[str, str]] = None
    ) -> Tuple[BrowserContext, Page]:
        """
        Creates a new Browser Context and a Page.

        Args:
            proxy: Optional proxy configuration dict with keys:
                  'server', 'username', 'password'
        """
        await self._ensure_browser()

        ua = random.choice(self.user_agents)
        vp = random.choice(self.viewports)

        context_args = {"user_agent": ua, "viewport": vp, "locale": "vi-VN"}

        if proxy:
            context_args["proxy"] = proxy
            logger.info(f"[BrowserService] Using proxy: {proxy.get('server')}")

        context = await self._browser.new_context(**context_args)
        self._active_contexts.add(context)
        page = await context.new_page()

        # Block heavy resources to save bandwidth
        await page.route(
            "**/*.{png,jpg,jpeg,gif,webp,svg,woff,woff2}", lambda route: route.abort()
        )

        return context, page

    async def close_context(self, context: BrowserContext):
        """Cleanly close a context"""
        if context:
            try:
                await context.close()
                self._active_contexts.discard(context)
            except Exception as e:
                logger.error(f"Error closing context: {e}")

    async def cleanup(self):
        """Global cleanup (shutdown browser)"""
        async with self._get_lock():
            # Close all active contexts first
            for ctx in list(self._active_contexts):
                try:
                    await ctx.close()
                except Exception:
                    pass
            self._active_contexts.clear()

            if self._browser:
                logger.info("[BrowserService] Closing Browser...")
                try:
                    await self._browser.close()
                except Exception:
                    pass
                self._browser = None

            if self._playwright:
                logger.info("[BrowserService] Stopping Playwright...")
                try:
                    await self._playwright.stop()
                except Exception:
                    pass
                self._playwright = None

    async def restart(self):
        """Force restart browser (call between batches to prevent zombie)"""
        logger.info("[BrowserService] Restarting browser...")
        await self.cleanup()
        # Browser will be re-created lazily on next create_context()


class BrowserPool:
    """
    Pool of reusable browser contexts for high-performance batch crawling.

    Instead of creating/destroying a context per page (50-100MB each),
    this pool reuses contexts from a queue, dramatically reducing memory churn.

    Usage:
        pool = BrowserPool(max_size=5)
        context, page = await pool.acquire()
        try:
            await page.goto("https://example.com")
            html = await page.content()
        finally:
            await pool.release(context, page)
        await pool.close()
    """

    def __init__(self, max_size: int = 5):
        self.max_size = max_size
        self._service = BrowserService()
        self._pool: asyncio.Queue = asyncio.Queue(maxsize=max_size)
        self._created = 0
        self._lock = None

    def _get_lock(self) -> asyncio.Lock:
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = None

        if self._lock is None:
            self._lock = asyncio.Lock()
        else:
            try:
                if (
                    hasattr(self._lock, "_loop")
                    and self._lock._loop is not None
                    and self._lock._loop != loop
                ):
                    self._lock = asyncio.Lock()
            except Exception:
                self._lock = asyncio.Lock()
        return self._lock

    async def acquire(
        self, proxy: Optional[Dict[str, str]] = None
    ) -> Tuple[BrowserContext, Page]:
        """
        Acquire a context+page from the pool.

        If the pool has idle contexts, reuse one.
        If the pool is empty but under max_size, create a new one.
        If at max_size, wait for one to be released.
        """
        # Try to get from pool (non-blocking)
        try:
            context, page = self._pool.get_nowait()
            # Verify the page is still usable
            try:
                await page.evaluate("1 + 1")
                logger.debug("[BrowserPool] Reused pooled context")
                return context, page
            except Exception:
                # Page is stale, close and create fresh
                await self._service.close_context(context)
                async with self._get_lock():
                    self._created -= 1
        except asyncio.QueueEmpty:
            pass

        # Create new if under limit
        async with self._get_lock():
            if self._created < self.max_size:
                self._created += 1
                context, page = await self._service.create_context(proxy=proxy)
                logger.info(
                    f"[BrowserPool] Created new context ({self._created}/{self.max_size})"
                )
                return context, page

        # At max capacity - wait for one to be released
        logger.info("[BrowserPool] At capacity, waiting for release...")
        context, page = await self._pool.get()
        try:
            await page.evaluate("1 + 1")
            return context, page
        except Exception:
            await self._service.close_context(context)
            async with self._get_lock():
                self._created -= 1
            return await self.acquire(proxy=proxy)

    async def release(self, context: BrowserContext, page: Page):
        """
        Release a context+page back to the pool for reuse.

        Clears cookies and navigates to about:blank to reset state.
        """
        try:
            # Reset the page state for reuse
            await context.clear_cookies()
            await page.goto("about:blank")

            # Put back into pool
            try:
                self._pool.put_nowait((context, page))
                logger.debug("[BrowserPool] Released context back to pool")
            except asyncio.QueueFull:
                # Pool is full, just close it
                await self._service.close_context(context)
                async with self._get_lock():
                    self._created -= 1
        except Exception as e:
            logger.warning(f"[BrowserPool] Error releasing context: {e}")
            await self._service.close_context(context)
            async with self._get_lock():
                self._created -= 1

    async def close(self):
        """Close all pooled contexts and the browser"""
        while not self._pool.empty():
            try:
                context, page = self._pool.get_nowait()
                await self._service.close_context(context)
            except asyncio.QueueEmpty:
                break
        await self._service.cleanup()
        async with self._get_lock():
            self._created = 0
        logger.info("[BrowserPool] All contexts closed")

    @property
    def stats(self) -> dict:
        """Pool statistics"""
        return {
            "max_size": self.max_size,
            "created": self._created,
            "idle": self._pool.qsize(),
            "in_use": self._created - self._pool.qsize(),
        }

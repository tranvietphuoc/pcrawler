"""
Robots.txt Parser and Checker

Implements:
- Parse robots.txt files
- Cache parsed rules
- Check if URL is allowed to crawl
- Extract crawl-delay directive
"""

from urllib.robotparser import RobotFileParser
from urllib.parse import urlparse, urljoin
from typing import Dict, Optional, Tuple
import logging
import time
import httpx

logger = logging.getLogger(__name__)

# Import metrics if available
try:
    from app.engine.utils.metrics import record_robots_check
    METRICS_ENABLED = True
except ImportError:
    METRICS_ENABLED = False
    logger.warning("Metrics not available, will skip metric recording")


class RobotsChecker:
    """
    Robots.txt checker with caching

    Respects:
    - User-agent rules
    - Disallow/Allow directives
    - Crawl-delay directive
    """

    def __init__(self, user_agent: str = "*", cache_ttl: int = 3600):
        """
        Args:
            user_agent: User agent to check rules for (default: "*")
            cache_ttl: Cache time-to-live in seconds (default: 1 hour)
        """
        self.user_agent = user_agent
        self.cache_ttl = cache_ttl

        # Cache: domain -> (RobotFileParser, timestamp)
        self._cache: Dict[str, Tuple[RobotFileParser, float]] = {}

        # Cache: domain -> crawl_delay
        self._delay_cache: Dict[str, Optional[float]] = {}

    def _get_domain(self, url: str) -> str:
        """Extract domain from URL"""
        parsed = urlparse(url)
        return f"{parsed.scheme}://{parsed.netloc}"

    def _get_robots_url(self, url: str) -> str:
        """Get robots.txt URL for given URL"""
        domain = self._get_domain(url)
        return urljoin(domain, "/robots.txt")

    async def _fetch_robots(self, domain: str) -> Optional[RobotFileParser]:
        """Fetch and parse robots.txt"""
        robots_url = urljoin(domain, "/robots.txt")

        # Skip robots.txt for domains with known issues (redirects, blocks, etc)
        # Zalo.me returns 302 redirect instead of proper robots.txt
        skip_domains = ['zalo.me', 'oa.zalo.me']
        if any(skip_domain in domain for skip_domain in skip_domains):
            logger.info(f"Skipping robots.txt check for known domain: {domain}")
            return None

        try:
            async with httpx.AsyncClient(timeout=10.0, follow_redirects=False) as client:
                response = await client.get(robots_url)

                if response.status_code == 200:
                    # Parse robots.txt
                    rp = RobotFileParser()
                    rp.parse(response.text.splitlines())

                    logger.info(f"Fetched robots.txt from {robots_url}")
                    return rp
                elif response.status_code == 404:
                    # No robots.txt = allow all
                    logger.info(f"No robots.txt found at {robots_url}")
                    return None
                elif response.status_code in [301, 302, 303, 307, 308]:
                    # Redirect = treat as no robots.txt (allow all)
                    logger.info(f"robots.txt redirects ({response.status_code}), treating as allow all: {robots_url}")
                    return None
                else:
                    logger.warning(
                        f"Failed to fetch robots.txt from {robots_url}: "
                        f"status {response.status_code}"
                    )
                    return None

        except Exception as e:
            logger.error(f"Error fetching robots.txt from {robots_url}: {e}")
            return None

    async def _get_parser(self, url: str) -> Optional[RobotFileParser]:
        """Get cached or fetch robots.txt parser"""
        domain = self._get_domain(url)
        current_time = time.time()

        # Check cache
        if domain in self._cache:
            parser, timestamp = self._cache[domain]
            if current_time - timestamp < self.cache_ttl:
                # Cache still valid
                return parser

        # Fetch new
        parser = await self._fetch_robots(domain)
        self._cache[domain] = (parser, current_time)

        return parser

    async def is_allowed(self, url: str) -> bool:
        """
        Check if URL is allowed to crawl

        Returns:
            True if allowed, False if blocked by robots.txt
        """
        parser = await self._get_parser(url)

        if parser is None:
            # No robots.txt = allow all
            return True

        allowed = parser.can_fetch(self.user_agent, url)
        domain = self._get_domain(url)

        # Record metrics
        if METRICS_ENABLED:
            record_robots_check(domain, allowed)

        if not allowed:
            logger.warning(f"Blocked by robots.txt: {url}")

        return allowed

    async def get_crawl_delay(self, url: str) -> Optional[float]:
        """
        Get crawl-delay directive from robots.txt

        Returns:
            Crawl delay in seconds, or None if not specified
        """
        domain = self._get_domain(url)

        # Check cache
        if domain in self._delay_cache:
            return self._delay_cache[domain]

        # Get parser
        parser = await self._get_parser(url)

        if parser is None:
            self._delay_cache[domain] = None
            return None

        # Extract crawl-delay
        try:
            delay = parser.crawl_delay(self.user_agent)
            self._delay_cache[domain] = delay

            if delay:
                logger.info(f"Crawl-delay for {domain}: {delay}s")

            return delay
        except Exception as e:
            logger.error(f"Error getting crawl-delay: {e}")
            self._delay_cache[domain] = None
            return None


# Global robots checker instance
_global_robots_checker: Optional[RobotsChecker] = None


def get_robots_checker(user_agent: str = "PCrawler/2.1") -> RobotsChecker:
    """
    Get or create global robots checker

    Example:
        checker = get_robots_checker()
        if await checker.is_allowed(url):
            # OK to crawl
    """
    global _global_robots_checker

    if _global_robots_checker is None:
        _global_robots_checker = RobotsChecker(user_agent=user_agent)

    return _global_robots_checker


async def check_robots(url: str, user_agent: str = "PCrawler/2.1") -> bool:
    """
    Check if URL is allowed by robots.txt

    Args:
        url: URL to check
        user_agent: User agent string

    Returns:
        True if allowed, False if blocked

    Example:
        if await check_robots(url):
            # Safe to crawl
        else:
            # Blocked by robots.txt
    """
    checker = get_robots_checker(user_agent)
    return await checker.is_allowed(url)


async def get_recommended_delay(url: str) -> Optional[float]:
    """
    Get recommended crawl delay from robots.txt

    Returns:
        Delay in seconds, or None if not specified

    Example:
        delay = await get_recommended_delay(url)
        if delay:
            await asyncio.sleep(delay)
    """
    checker = get_robots_checker()
    return await checker.get_crawl_delay(url)

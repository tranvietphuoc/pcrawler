"""
Rate Limiter for Polite Crawling

Implements:
- Random delays between requests
- Domain-based rate limiting
- Configurable delay ranges
- Burst protection
- Prometheus metrics
"""

import asyncio
import random
import time
from typing import Dict, Optional
from collections import defaultdict
import logging

logger = logging.getLogger(__name__)

# Import metrics if available
try:
    from app.engine.utils.metrics import record_rate_limit_wait

    METRICS_ENABLED = True
except ImportError:
    METRICS_ENABLED = False
    logger.warning("Metrics not available, will skip metric recording")


class RateLimiter:
    """
    Domain-based rate limiter with random delays

    Ensures polite crawling by:
    1. Adding random delays between requests
    2. Per-domain rate limiting
    3. Configurable min/max delays
    """

    def __init__(
        self,
        min_delay: float = 1.0,
        max_delay: float = 3.0,
        requests_per_domain: int = 10,
        time_window: float = 60.0,
    ):
        """
        Args:
            min_delay: Minimum delay between requests (seconds)
            max_delay: Maximum delay between requests (seconds)
            requests_per_domain: Max requests per domain in time window
            time_window: Time window in seconds for rate limiting
        """
        self.min_delay = min_delay
        self.max_delay = max_delay
        self.requests_per_domain = requests_per_domain
        self.time_window = time_window

        # Track last request time per domain
        self._last_request: Dict[str, float] = {}

        # Track request count per domain
        self._request_counts: Dict[str, list] = defaultdict(list)

    def _get_domain(self, url: str) -> str:
        """Extract domain from URL"""
        from urllib.parse import urlparse

        parsed = urlparse(url)
        return parsed.netloc

    def _clean_old_requests(self, domain: str):
        """Remove requests outside time window"""
        current_time = time.time()
        cutoff_time = current_time - self.time_window

        self._request_counts[domain] = [
            req_time
            for req_time in self._request_counts[domain]
            if req_time > cutoff_time
        ]

    async def wait_if_needed(self, url: str) -> float:
        """
        Wait if needed before making request

        Returns:
            Actual delay time in seconds
        """
        domain = self._get_domain(url)
        current_time = time.time()

        # Clean old requests
        self._clean_old_requests(domain)

        # Check if we've exceeded rate limit
        if len(self._request_counts[domain]) >= self.requests_per_domain:
            # Calculate how long to wait
            oldest_request = min(self._request_counts[domain])
            wait_time = self.time_window - (current_time - oldest_request)

            if wait_time > 0:
                logger.warning(
                    f"Rate limit reached for {domain}. Waiting {wait_time:.2f}s"
                )
                await asyncio.sleep(wait_time)
                current_time = time.time()

        # Calculate delay since last request to this domain
        if domain in self._last_request:
            time_since_last = current_time - self._last_request[domain]
            min_delay_needed = self.min_delay - time_since_last

            if min_delay_needed > 0:
                # Need to wait more
                delay = random.uniform(min_delay_needed, self.max_delay)
            else:
                # Already waited enough, just add small random delay
                delay = random.uniform(0.1, 0.5)
        else:
            # First request to this domain
            delay = random.uniform(self.min_delay, self.max_delay)

        # Wait
        await asyncio.sleep(delay)

        # Record this request
        self._last_request[domain] = time.time()
        self._request_counts[domain].append(time.time())

        # Record metrics
        if METRICS_ENABLED:
            record_rate_limit_wait(domain, delay)

        logger.debug(f"Waited {delay:.2f}s before requesting {domain}")
        return delay


# Global rate limiter instance
_global_rate_limiter: Optional[RateLimiter] = None


def get_rate_limiter(
    min_delay: float = None,
    max_delay: float = None,
    requests_per_domain: int = None,
    time_window: float = None,
) -> RateLimiter:
    """
    Get or create global rate limiter.

    Configurable via environment variables:
        RATE_LIMIT_MIN_DELAY: Min delay between requests (default: 0.5s)
        RATE_LIMIT_MAX_DELAY: Max delay between requests (default: 1.5s)
        RATE_LIMIT_REQUESTS: Max requests per domain per window (default: 30)
        RATE_LIMIT_WINDOW: Time window in seconds (default: 60)
    """
    import os

    global _global_rate_limiter

    if _global_rate_limiter is None:
        _min = min_delay or float(os.getenv("RATE_LIMIT_MIN_DELAY", "0.5"))
        _max = max_delay or float(os.getenv("RATE_LIMIT_MAX_DELAY", "1.5"))
        _reqs = requests_per_domain or int(os.getenv("RATE_LIMIT_REQUESTS", "30"))
        _window = time_window or float(os.getenv("RATE_LIMIT_WINDOW", "60"))

        _global_rate_limiter = RateLimiter(
            min_delay=_min,
            max_delay=_max,
            requests_per_domain=_reqs,
            time_window=_window,
        )
        logger.info(
            f"[RateLimiter] Initialized: {_reqs} req/{_window}s, delay={_min}-{_max}s"
        )

    return _global_rate_limiter


async def polite_delay(url: str, custom_delay: Optional[tuple] = None):
    """
    Add polite delay before crawling URL

    Args:
        url: URL to crawl
        custom_delay: Optional (min, max) delay override

    Example:
        await polite_delay(url)
        # or with custom delay:
        await polite_delay(url, custom_delay=(2.0, 5.0))
    """
    if custom_delay:
        min_delay, max_delay = custom_delay
        rate_limiter = RateLimiter(min_delay=min_delay, max_delay=max_delay)
    else:
        rate_limiter = get_rate_limiter()

    await rate_limiter.wait_if_needed(url)

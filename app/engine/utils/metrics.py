"""
Prometheus Metrics for PCrawler

Tracks:
- Crawl counts
- Crawl duration
- Success/failure rates
- Rate limit hits
- Robots.txt blocks
"""

from prometheus_client import Counter, Histogram, Gauge, Info
import time
from functools import wraps
from typing import Callable
import logging

logger = logging.getLogger(__name__)

# ============================================================================
# Metrics Definitions
# ============================================================================

# Crawl Counters
CRAWL_TOTAL = Counter(
    'pcrawler_crawls_total',
    'Total number of crawl attempts',
    ['status', 'domain']  # status: success/failed/blocked
)

CRAWL_PAGES_TOTAL = Counter(
    'pcrawler_pages_crawled_total',
    'Total number of pages crawled successfully'
)

# Robots.txt Metrics
ROBOTS_BLOCKS_TOTAL = Counter(
    'pcrawler_robots_blocks_total',
    'Total number of URLs blocked by robots.txt',
    ['domain']
)

ROBOTS_CHECKS_TOTAL = Counter(
    'pcrawler_robots_checks_total',
    'Total number of robots.txt checks',
    ['domain', 'result']  # result: allowed/blocked
)

# Rate Limiting Metrics
RATE_LIMIT_DELAYS_TOTAL = Counter(
    'pcrawler_rate_limit_delays_total',
    'Total number of rate limit delays applied',
    ['domain']
)

RATE_LIMIT_WAIT_SECONDS = Histogram(
    'pcrawler_rate_limit_wait_seconds',
    'Time spent waiting for rate limits',
    ['domain'],
    buckets=[0.1, 0.5, 1.0, 2.0, 3.0, 5.0, 10.0, 30.0, 60.0]
)

# Crawl Duration
CRAWL_DURATION_SECONDS = Histogram(
    'pcrawler_crawl_duration_seconds',
    'Time spent crawling URLs',
    ['domain'],
    buckets=[0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0]
)

FETCH_DURATION_SECONDS = Histogram(
    'pcrawler_fetch_duration_seconds',
    'Time spent fetching pages',
    ['domain'],
    buckets=[0.1, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0]
)

PARSE_DURATION_SECONDS = Histogram(
    'pcrawler_parse_duration_seconds',
    'Time spent parsing pages',
    ['strategy'],  # lxml, crawl4ai, regex, auto
    buckets=[0.01, 0.05, 0.1, 0.5, 1.0, 2.0, 5.0]
)

# Data Extraction Metrics
FIELDS_EXTRACTED_TOTAL = Counter(
    'pcrawler_fields_extracted_total',
    'Total number of fields extracted',
    ['field_type']  # text, email, phone, url, etc.
)

EXTRACTION_ERRORS_TOTAL = Counter(
    'pcrawler_extraction_errors_total',
    'Total number of extraction errors',
    ['extractor']  # lxml, crawl4ai, regex
)

# System Metrics
ACTIVE_CRAWLS = Gauge(
    'pcrawler_active_crawls',
    'Number of currently active crawls'
)

CELERY_TASKS_ACTIVE = Gauge(
    'pcrawler_celery_tasks_active',
    'Number of active Celery tasks'
)

CELERY_TASKS_TOTAL = Counter(
    'pcrawler_celery_tasks_total',
    'Total number of Celery tasks',
    ['status']  # queued, started, success, failure
)

# Info Metrics
BUILD_INFO = Info(
    'pcrawler_build',
    'PCrawler build information'
)

# Set build info
BUILD_INFO.info({
    'version': '2.1',
    'python_version': '3.12',
    'features': 'rate_limiting,robots_txt,monitoring'
})


# ============================================================================
# Decorator Helpers
# ============================================================================

def track_crawl_duration(domain_extractor: Callable = None):
    """
    Decorator to track crawl duration

    Example:
        @track_crawl_duration(lambda url: urlparse(url).netloc)
        async def crawl_url(url):
            ...
    """
    def decorator(func):
        @wraps(func)
        async def wrapper(*args, **kwargs):
            # Extract domain
            if domain_extractor and args:
                domain = domain_extractor(args[0])
            else:
                domain = "unknown"

            # Track duration
            start_time = time.time()
            ACTIVE_CRAWLS.inc()

            try:
                result = await func(*args, **kwargs)
                duration = time.time() - start_time

                # Record metrics
                CRAWL_DURATION_SECONDS.labels(domain=domain).observe(duration)
                CRAWL_TOTAL.labels(status="success", domain=domain).inc()
                CRAWL_PAGES_TOTAL.inc()

                logger.debug(f"Crawl completed in {duration:.2f}s: {domain}")
                return result

            except Exception as e:
                duration = time.time() - start_time
                CRAWL_DURATION_SECONDS.labels(domain=domain).observe(duration)
                CRAWL_TOTAL.labels(status="failed", domain=domain).inc()

                logger.error(f"Crawl failed after {duration:.2f}s: {domain} - {e}")
                raise

            finally:
                ACTIVE_CRAWLS.dec()

        return wrapper
    return decorator


def track_parse_duration(strategy: str):
    """
    Decorator to track parse duration

    Example:
        @track_parse_duration("lxml")
        async def parse_with_lxml(...):
            ...
    """
    def decorator(func):
        @wraps(func)
        async def wrapper(*args, **kwargs):
            start_time = time.time()

            try:
                result = await func(*args, **kwargs)
                duration = time.time() - start_time

                PARSE_DURATION_SECONDS.labels(strategy=strategy).observe(duration)
                logger.debug(f"Parse completed in {duration:.2f}s using {strategy}")

                return result

            except Exception as e:
                EXTRACTION_ERRORS_TOTAL.labels(extractor=strategy).inc()
                logger.error(f"Parse failed with {strategy}: {e}")
                raise

        return wrapper
    return decorator


# ============================================================================
# Helper Functions
# ============================================================================

def record_robots_check(domain: str, allowed: bool):
    """Record a robots.txt check"""
    result = "allowed" if allowed else "blocked"
    ROBOTS_CHECKS_TOTAL.labels(domain=domain, result=result).inc()

    if not allowed:
        ROBOTS_BLOCKS_TOTAL.labels(domain=domain).inc()


def record_rate_limit_wait(domain: str, wait_time: float):
    """Record a rate limit delay"""
    RATE_LIMIT_DELAYS_TOTAL.labels(domain=domain).inc()
    RATE_LIMIT_WAIT_SECONDS.labels(domain=domain).observe(wait_time)


def record_field_extraction(field_type: str, count: int = 1):
    """Record successful field extraction"""
    FIELDS_EXTRACTED_TOTAL.labels(field_type=field_type).inc(count)


def record_celery_task(status: str):
    """Record Celery task status"""
    CELERY_TASKS_TOTAL.labels(status=status).inc()


def update_active_tasks(count: int):
    """Update active Celery tasks count"""
    CELERY_TASKS_ACTIVE.set(count)

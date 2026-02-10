"""
Simple crawl functions - direct and efficient

Direct async functions for better performance and maintainability.

Features:
- Rate limiting for polite crawling
- Robots.txt respect
- Smart extraction
"""

from typing import Dict, Any, Optional
from urllib.parse import urlparse
from app.engine.extractors import SmartExtractor
from app.engine.browser_service import BrowserService
from app.database.data_service import DataService
from app.engine.utils.rate_limiter import polite_delay
from app.engine.utils.robots_checker import check_robots, get_recommended_delay
import os
from datetime import datetime
import logging

logger = logging.getLogger(__name__)

# Import metrics if available
try:
    from app.engine.utils.metrics import track_crawl_duration, FETCH_DURATION_SECONDS

    METRICS_ENABLED = True
except ImportError:
    METRICS_ENABLED = False
    logger.warning("Metrics not available, will skip metric recording")

# Shared browser service (singleton pattern)
browser_service = BrowserService()


async def fetch_page(
    url: str,
    wait_after: int = 0,
    respect_robots: bool = True,
    polite: bool = True,
    proxy: Optional[Dict[str, str]] = None,
    timeout: int = 60000,  # Default 60s timeout (increased from 30s for Zalo-like sites)
) -> str:
    """
    Fetch HTML from URL using Playwright browser

    Args:
        url: Target URL to fetch
        wait_after: Wait time in milliseconds after page load (default: 0)
        respect_robots: Check robots.txt before crawling (default: True)
        polite: Add random delay for politeness (default: True)
        proxy: Optional proxy configuration
        timeout: Page load timeout in milliseconds (default: 60000)

    Returns:
        HTML content as string

    Raises:
        Exception: If blocked by robots.txt or fetch fails

    Example:
        html = await fetch_page("https://example.com", wait_after=2000, timeout=90000)
    """
    import time

    start_time = time.time()
    domain = urlparse(url).netloc

    # Check robots.txt
    if respect_robots:
        is_allowed = await check_robots(url)
        if not is_allowed:
            raise Exception(f"Blocked by robots.txt: {url}")

        # Check for crawl-delay directive
        recommended_delay = await get_recommended_delay(url)
        if recommended_delay:
            logger.info(f"Robots.txt recommends {recommended_delay}s delay")
            import asyncio

            await asyncio.sleep(recommended_delay)

    # Add polite delay
    if polite:
        await polite_delay(url)

    # Fetch page
    context, page = await browser_service.create_context(proxy=proxy)

    try:
        await page.goto(url, wait_until="domcontentloaded", timeout=timeout)

        if wait_after:
            await page.wait_for_timeout(wait_after)

        # Check for iframe redirect (common with oa.zalo.me)
        # If page only contains an iframe, fetch iframe content instead
        iframe = await page.query_selector("iframe")
        if iframe:
            iframe_src = await iframe.get_attribute("src")
            if iframe_src and iframe_src.startswith("http"):
                # Check if page is mostly empty except iframe
                body_text = await page.evaluate("document.body.innerText")
                if not body_text or len(body_text.strip()) < 100:
                    logger.info(f"Detected iframe redirect: {iframe_src}")
                    # Navigate to iframe content directly
                    await page.goto(iframe_src, wait_until="domcontentloaded", timeout=timeout)
                    if wait_after:
                        await page.wait_for_timeout(wait_after)

        html = await page.content()

        # Record fetch duration
        if METRICS_ENABLED:
            duration = time.time() - start_time
            FETCH_DURATION_SECONDS.labels(domain=domain).observe(duration)

        logger.info(f"Successfully fetched {url}")
        return html

    except Exception as e:
        logger.error(f"Failed to fetch {url}: {e}")
        raise
    finally:
        await browser_service.close_context(context)


async def parse_page(html: str, config: Dict[str, Any]) -> Dict[str, Any]:
    """
    Extract data from HTML using SmartExtractor

    Args:
        html: HTML content to parse
        config: Extraction configuration
            {
                "strategy": "auto",  # auto, lxml, crawl4ai, regex
                "selectors": {
                    "field_name": "css_selector",
                    "field_name": {
                        "selector": "css_selector",
                        "attr": "href",  # optional
                        "method": "css",  # css or xpath
                        "multiple": False  # optional
                    }
                },
                "extract_emails": True,  # optional
                "extract_phones": True   # optional
            }

    Returns:
        Extracted data as dictionary

    Example:
        config = {
            "strategy": "auto",
            "selectors": {
                "title": "h1",
                "price": "span.price"
            },
            "extract_emails": True
        }
        data = await parse_page(html, config)
    """
    strategy = config.get("strategy", "auto")

    # Build extraction config for SmartExtractor
    extraction_config = {}

    # Convert selectors to lxml format
    if "selectors" in config:
        lxml_rules = []
        for field_name, selector in config["selectors"].items():
            if isinstance(selector, dict):
                # Detailed selector config
                lxml_rules.append({"name": field_name, **selector})
            elif isinstance(selector, list):
                # List of fallback selectors - try each until one works
                # Use the first selector as primary, rest as fallbacks
                for idx, sel in enumerate(selector):
                    lxml_rules.append(
                        {
                            "name": field_name,
                            "selector": sel,
                            "method": "xpath" if sel.startswith("//") else "css",
                            "fallback_priority": idx,  # Lower = higher priority
                        }
                    )
            else:
                # Simple CSS selector (string)
                lxml_rules.append(
                    {
                        "name": field_name,
                        "selector": selector,
                        "method": "xpath" if selector.startswith("//") else "css",
                    }
                )

        extraction_config["lxml_rules"] = lxml_rules

    # Add Crawl4AI/LLM extraction if enabled
    if config.get("use_llm"):
        # Build schema for LLM extraction
        schema_def = config.get("schema_def", [])
        if schema_def:
            fields = [{"name": field["name"]} for field in schema_def]
            extraction_config["crawl4ai_schema"] = {"fields": fields}

    # Add regex patterns
    if config.get("extract_emails"):
        if "regex_patterns" not in extraction_config:
            extraction_config["regex_patterns"] = {}
        extraction_config["regex_patterns"]["emails"] = "email"

    if config.get("extract_phones"):
        if "regex_patterns" not in extraction_config:
            extraction_config["regex_patterns"] = {}
        extraction_config["regex_patterns"]["phones"] = "phone_vn"

    # Extract using SmartExtractor
    extractor = SmartExtractor()
    data = await extractor.extract(html, extraction_config)

    return data


async def save_data(
    url: str,
    data: Dict[str, Any],
    execution_id: Optional[str] = None,
    table_name: Optional[str] = None,
) -> None:
    """
    Save extracted data to database with auto table creation

    Args:
        url: Source URL
        data: Extracted data to save
        execution_id: Optional execution ID (auto-generated if not provided)
        table_name: Optional table name (auto from execution_id if not provided)

    Example:
        # Auto table creation từ execution_id
        await save_data(
            url="https://example.com",
            data={"title": "Example", "price": "100"},
            execution_id="companies_20250204"
        )
        # Tạo bảng "companies_20250204" nếu chưa có

        # Custom table name
        await save_data(
            url="https://example.com",
            data={"company_name": "ABC", "address": "123 Main St"},
            execution_id="crawl_001",
            table_name="my_companies"
        )
    """
    if not execution_id:
        execution_id = f"crawl_{datetime.now().strftime('%Y%m%d_%H%M%S')}"

    db_url = os.getenv("DATABASE_URL", "sqlite:///./data/crawler_orchestrator.db")
    data_service = DataService(db_url)

    # Use new auto-table-creation method
    data_service.save_execution_data(
        execution_id=execution_id, url=url, data=data, table_name=table_name
    )


async def crawl_url(
    url: str,
    config: Dict[str, Any],
    execution_id: Optional[str] = None,
    table_name: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Complete crawl workflow: fetch + parse + save

    This is the main function that combines all steps:
    1. Fetch HTML from URL
    2. Parse and extract data
    3. Save to database (auto-create table if needed)

    Args:
        url: Target URL to crawl
        config: Extraction configuration (same as parse_page)
        execution_id: Optional execution ID
        table_name: Optional table name (auto from execution_id if not provided)

    Returns:
        Extracted data

    Example:
        config = {
            "strategy": "auto",
            "selectors": {
                "company_name": "h1.name",
                "address": ".address",
                "phone": ".phone"
            },
            "extract_emails": True,
            "extract_phones": True,
            "wait_after": 2000  # Wait 2s after page load
        }

        # Auto table creation
        data = await crawl_url(
            url="https://example.com/company/123",
            config=config,
            execution_id="companies_20250204"
        )
        # Tạo bảng "companies_20250204" với columns từ extracted data

        # Custom table name
        data = await crawl_url(
            url="https://example.com/company/123",
            config=config,
            execution_id="crawl_001",
            table_name="my_companies"
        )
    """
    # Wrap with metrics tracking if available
    if METRICS_ENABLED:
        return await _crawl_url_with_metrics(url, config, execution_id, table_name)
    else:
        return await _crawl_url_impl(url, config, execution_id, table_name)


async def _crawl_url_impl(
    url: str,
    config: Dict[str, Any],
    execution_id: Optional[str] = None,
    table_name: Optional[str] = None,
) -> Dict[str, Any]:
    """Internal implementation of crawl_url"""
    # Step 1: Fetch (with configurable timeout, default 60s)
    timeout = config.get("timeout", 60) * 1000  # Convert seconds to milliseconds
    html = await fetch_page(
        url,
        wait_after=config.get("wait_after", 0),
        proxy=config.get("proxy"),
        timeout=timeout
    )

    # Step 2: Parse
    data = await parse_page(html, config)

    # Step 3: Save with auto table creation
    await save_data(url, data, execution_id, table_name)

    return data


# Decorated version with metrics
if METRICS_ENABLED:

    @track_crawl_duration(lambda url, *args, **kwargs: urlparse(url).netloc)
    async def _crawl_url_with_metrics(
        url: str,
        config: Dict[str, Any],
        execution_id: Optional[str] = None,
        table_name: Optional[str] = None,
    ) -> Dict[str, Any]:
        return await _crawl_url_impl(url, config, execution_id, table_name)


async def crawl_list_page(
    url: str,
    link_selector_config: Dict[str, Any],
    wait_after: int = 0,
    config: Optional[Dict[str, Any]] = None,
) -> list:
    """
    Specialized function for crawling listing pages to extract URLs

    Args:
        url: Listing page URL
        link_selector_config: Selector config for links
            {
                "selector": "a.company-link",
                "attr": "href",  # optional, default: href
                "multiple": True
            }
        wait_after: Wait time in ms after page load
        config: Optional full config dictionary (for passing proxies, etc.)

    Returns:
        List of extracted URLs

    Example:
        urls = await crawl_list_page(
            url="https://example.com/list?page=1",
            link_selector_config={
                "selector": "a.company-link",
                "attr": "href",
                "multiple": True
            },
            wait_after=2000
        )
    """
    # Fetch HTML
    proxy = config.get("proxy") if config else None
    html = await fetch_page(url, wait_after, proxy=proxy)

    # Extract links
    config = {
        "strategy": "lxml",  # Use fast lxml for simple extraction
        "selectors": {"links": link_selector_config},
    }

    data = await parse_page(html, config)

    # Return list of URLs
    links = data.get("links", [])

    # If single link extracted (not multiple), wrap in list
    if not isinstance(links, list):
        links = [links] if links else []

    # Filter out None/empty values
    links = [link for link in links if link]

    return links

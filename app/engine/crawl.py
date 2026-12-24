"""
Simple crawl functions - direct and efficient

Direct async functions for better performance and maintainability.

Features:
- Rate limiting for polite crawling
- Robots.txt respect
- Smart extraction
- httpx fast fetch for non-JS pages (10-20x faster than Playwright)
- Playwright browser fetch for JS-heavy pages
"""

import random
import asyncio
from typing import Dict, Any, Optional
from urllib.parse import urlparse
from app.engine.extractors import SmartExtractor
from app.engine.browser_service import BrowserService
from app.database.data_service import DataService
from app.engine.utils.rate_limiter import polite_delay
from app.engine.utils.robots_checker import check_robots, get_recommended_delay
from app.engine.utils.proxy_manager import proxy_manager, init_proxy_manager
import os
from datetime import datetime
import logging
import httpx
import hashlib
import redis
from app.timeutil import utcnow

logger = logging.getLogger(__name__)

# Redis client for search-result caching. Kept in a separate DB from the task
# broker (REDIS_URL, db 0) so cache keys never mix with queue/result keys.
# Short socket timeouts: these are sync calls inside async code, so a dead
# Redis must fail fast instead of freezing the worker event loop.
REDIS_CACHE_URL = os.getenv("REDIS_CACHE_URL", "redis://redis:6379/1")
try:
    redis_client = redis.from_url(
        REDIS_CACHE_URL,
        decode_responses=True,
        socket_timeout=2,
        socket_connect_timeout=2,
    )
    logger.info(f"[Cache] Redis cache configured: {REDIS_CACHE_URL}")
except Exception as e:
    logger.warning(f"[Cache] Redis connection failed: {e}")
    redis_client = None

# Import metrics if available
try:
    from app.engine.utils.metrics import track_crawl_duration, FETCH_DURATION_SECONDS

    METRICS_ENABLED = True
except ImportError:
    METRICS_ENABLED = False
    logger.warning("Metrics not available, will skip metric recording")

# Shared browser service (singleton pattern)
browser_service = BrowserService()

# Initialize proxy manager from environment
init_proxy_manager()

# User agents for httpx fast fetcher
_HTTPX_USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
]

# Shared httpx client (connection pooling)
_httpx_client: Optional[httpx.AsyncClient] = None


async def _get_httpx_client() -> httpx.AsyncClient:
    """Get or create shared httpx client with connection pooling"""
    global _httpx_client
    if _httpx_client is None or _httpx_client.is_closed:
        _httpx_client = httpx.AsyncClient(
            timeout=httpx.Timeout(60.0, connect=10.0),
            limits=httpx.Limits(max_connections=50, max_keepalive_connections=20),
            follow_redirects=True,
            http2=True,
        )
    return _httpx_client


async def fetch_page_fast(
    url: str,
    respect_robots: bool = True,
    polite: bool = True,
    proxy: Optional[Dict[str, str]] = None,
    timeout: int = 60,
) -> str:
    """
    Fast HTTP fetch using httpx (no browser, 10-20x faster)

    Use this for pages that DON'T require JavaScript rendering.
    Uses connection pooling, HTTP/2, and minimal memory.

    Args:
        url: Target URL
        respect_robots: Check robots.txt (default: True)
        polite: Add delay (default: True)
        proxy: Optional proxy dict {'server': '...'}
        timeout: Timeout in seconds (default: 60)

    Returns:
        HTML content as string
    """
    import time

    start_time = time.time()
    domain = urlparse(url).netloc

    if respect_robots:
        is_allowed = await check_robots(url)
        if not is_allowed:
            raise Exception(f"Blocked by robots.txt: {url}")
        recommended_delay = await get_recommended_delay(url)
        if recommended_delay:
            import asyncio

            await asyncio.sleep(recommended_delay)

    if polite:
        await polite_delay(url)

    headers = {
        "User-Agent": random.choice(_HTTPX_USER_AGENTS),
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "vi-VN,vi;q=0.9,en;q=0.8",
        "Accept-Encoding": "gzip, deflate, br",
    }

    proxy_url = None
    if proxy and proxy.get("server"):
        proxy_url = proxy["server"]

    try:
        if proxy_url:
            # Use a one-off client for proxy requests
            async with httpx.AsyncClient(
                timeout=httpx.Timeout(float(timeout), connect=10.0),
                follow_redirects=True,
                proxy=proxy_url,
            ) as client:
                response = await client.get(url, headers=headers)
        else:
            client = await _get_httpx_client()
            response = await client.get(url, headers=headers)

        response.raise_for_status()
        html = response.text

        if METRICS_ENABLED:
            duration = time.time() - start_time
            FETCH_DURATION_SECONDS.labels(domain=domain).observe(duration)

        logger.info(
            f"[httpx] Fetched {url} ({len(html)} bytes, {time.time() - start_time:.1f}s)"
        )
        return html

    except Exception as e:
        logger.error(f"[httpx] Failed to fetch {url}: {e}")
        raise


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
                    await page.goto(
                        iframe_src, wait_until="domcontentloaded", timeout=timeout
                    )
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
                "strategy": "auto",  # auto, lxml, llm, regex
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
                for idx, sel in enumerate(selector):
                    if not isinstance(sel, str):
                        logger.warning(
                            f"[parse_page] Skipping non-string selector for "
                            f"'{field_name}' at index {idx}: {sel!r} (type: {type(sel).__name__})"
                        )
                        continue
                    lxml_rules.append(
                        {
                            "name": field_name,
                            "selector": sel,
                            "method": "xpath" if sel.startswith("//") else "css",
                            "fallback_priority": idx,
                        }
                    )
            elif isinstance(selector, str):
                # Simple CSS selector (string)
                lxml_rules.append(
                    {
                        "name": field_name,
                        "selector": selector,
                        "method": "xpath" if selector.startswith("//") else "css",
                    }
                )
            else:
                # Not a valid selector type (int, bool, etc.) - skip
                logger.warning(
                    f"[parse_page] Skipping invalid selector for "
                    f"'{field_name}': {selector!r} (type: {type(selector).__name__})"
                )

        extraction_config["lxml_rules"] = lxml_rules

    # Add LLM extraction if enabled
    if config.get("use_llm"):
        # Build schema for LLM extraction
        schema_def = config.get("schema_def", [])
        if schema_def:
            fields = [{"name": field["name"]} for field in schema_def]
            extraction_config["llm_schema"] = {"fields": fields}

    # Add regex patterns
    if config.get("extract_emails"):
        if "regex_patterns" not in extraction_config:
            extraction_config["regex_patterns"] = {}
        extraction_config["regex_patterns"]["emails"] = "email"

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


async def download_url(
    url: str,
    config: Dict[str, Any],
    execution_id: str,
    data_service: DataService = None,
) -> str:
    """
    Stage 1 (ELT): Download raw HTML and save to disk.

    Only fetches the page content and persists it as a file.
    No parsing or extraction is performed.

    Returns:
        The storage path of the saved HTML file.
    """
    use_browser = config.get("use_browser", True)
    timeout_sec = config.get("timeout", 60)

    proxy = config.get("proxy")
    if not proxy and config.get("use_proxy_rotation", False) and proxy_manager.enabled:
        proxy = proxy_manager.get_proxy()

    try:
        if use_browser:
            html = await fetch_page(
                url,
                wait_after=config.get("wait_after", 0),
                proxy=proxy,
                timeout=timeout_sec * 1000,
            )
        else:
            html = await fetch_page_fast(url, proxy=proxy, timeout=timeout_sec)

        if proxy and proxy.get("server"):
            proxy_manager.mark_success(proxy["server"])
    except Exception as e:
        if proxy and proxy.get("server"):
            proxy_manager.mark_failed(proxy["server"], str(e))
        raise

    if data_service is None:
        db_url = os.getenv("DATABASE_URL", "sqlite:///./data/crawler_orchestrator.db")
        data_service = DataService(db_url)

    storage_path = data_service.save_raw_html(url, html, execution_id)
    return storage_path


async def parse_html_content(
    html: str,
    url: str,
    config: Dict[str, Any],
) -> Dict[str, Any]:
    """
    Stage 2 (ELT): Parse raw HTML content and extract structured data.

    Runs the full extraction pipeline (selectors, enrichment, etc.)
    on pre-downloaded HTML content. Does NOT fetch from the network.

    Args:
        html: Raw HTML string (loaded from disk).
        url: Original URL (used for enrichment context).
        config: Extraction configuration (same format as crawl_url).

    Returns:
        Extracted and enriched data dict.
    """
    # Sanitize selectors
    parse_config = dict(config)
    if "selectors" in parse_config and isinstance(parse_config["selectors"], dict):
        _NON_SELECTOR_KEYS = {
            "table_name", "url_pattern", "ids", "extraction_strategy",
            "enrich_website", "enrich_google", "batch_size", "max_concurrent",
            "wait_after", "extract_emails", "extract_phones", "use_llm",
            "timeout", "use_browser", "use_proxy_rotation", "proxy",
            "llm_prompt", "schema_def", "strategy", "use_cache",
        }
        raw_selectors = parse_config["selectors"]
        clean_selectors = {
            k: v for k, v in raw_selectors.items() if k not in _NON_SELECTOR_KEYS
        }
        if clean_selectors:
            parse_config["selectors"] = clean_selectors

    data = await parse_page(html, parse_config)

    # Enrichment
    timeout_sec = config.get("timeout", 60)
    if config.get("enrich_website", False) and data.get("website"):
        enriched = await enrich_from_website(
            data["website"],
            proxy=config.get("proxy"),
            timeout=timeout_sec,
        )
        data.update(enriched)

    if config.get("enrich_google", False) and not data.get("website"):
        company_name = data.get("company_name")
        if company_name:
            enriched = await enrich_from_google_search(
                company_name,
                proxy=config.get("proxy"),
                timeout=timeout_sec,
            )
            data.update(enriched)

    data["source_url"] = url
    data["crawled_at"] = utcnow().isoformat()

    return data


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


async def enrich_from_website(
    website_url: str,
    proxy: Optional[Dict[str, str]] = None,
    timeout: int = 30,
    use_browser: bool = False,
) -> Dict[str, Any]:
    """
    Fetch a website and extract contact info.

    Strategy:
    1. Try fast httpx fetch first
    2. If no contact info found AND use_browser=True, fallback to Playwright

    Uses context-aware phone extraction to prioritize hotline/contact numbers.
    """
    import re
    from bs4 import BeautifulSoup

    enriched = {}

    # Normalize URL: add scheme if missing
    if website_url and not website_url.startswith(("http://", "https://")):
        website_url = "http://" + website_url.lstrip("/")
        logger.info(f"[Enrich] Normalized URL to: {website_url}")

    # Strategy 1: Fast httpx fetch (no JS rendering)
    try:
        html = await fetch_page_fast(
            website_url,
            respect_robots=False,
            polite=False,
            proxy=proxy,
            timeout=timeout,
        )
    except Exception as e:
        logger.warning(f"[Enrich] Failed to fetch {website_url}: {e}")
        # If httpx fails and browser is allowed, try Playwright
        if use_browser:
            logger.info(f"[Enrich] Retrying {website_url} with Playwright...")
            try:
                html = await fetch_page(
                    website_url, timeout=timeout * 1000, wait_after=3000
                )
            except Exception as browser_error:
                logger.warning(
                    f"[Enrich] Playwright also failed for {website_url}: {browser_error}"
                )
                return enriched
        else:
            return enriched

    soup = BeautifulSoup(html, "html.parser")

    # Remove script, style, noscript, svg tags
    for tag in soup(["script", "style", "noscript", "svg"]):
        tag.decompose()

    # --- Extract from visible text (clean, no JS/CSS noise) ---
    visible_text = soup.get_text(separator=" ")

    # ============================================================
    # SMART PHONE EXTRACTION - Context-aware approach
    # ============================================================

    def extract_phone_with_context(html_soup, text):
        """
        Extract phone numbers with priority based on context.
        Returns list of (phone, priority_score) tuples.
        """
        candidate_phones = []

        # Strategy 1: Phone from <a href="tel:"> (highest priority)
        for a_tag in html_soup.find_all("a", href=True):
            href = a_tag.get("href", "")
            if href.startswith("tel:"):
                phone = re.sub(r"[^\d+]", "", href.replace("tel:", ""))
                if len(phone) >= 10:
                    candidate_phones.append((phone, 100))  # Highest priority

        # Strategy 2: Phone near context keywords
        context_keywords = [
            r"hotline",
            r"điện\s+thoại",
            r"phone",
            r"tel",
            r"contact",
            r"liên\s+hệ",
            r"gọi\s+ngay",
            r"call",
            r"tư\s+vấn",
            r"hỗ\s+trợ",
        ]

        # Split text into chunks around context keywords
        for keyword in context_keywords:
            # Find text around keyword (100 chars before/after)
            pattern = rf".{0, 100}{keyword}.{0, 100}"
            matches = re.finditer(pattern, text, re.IGNORECASE)

            for match in matches:
                chunk = match.group(0)
                # Find phone numbers in this chunk
                # Pattern handles: (028) xxx, 09x xxx, +84 xxx, 1900 xxx, 1800 xxx
                phone_pattern = r"(?:(?:\+?84\s*\(?0?\d{2,3}\)?|\(?0\d{2,3}\)?|1900|1800)[\s\-\.]?(?:\d[\s\-\.]?){4,8})"
                phones = re.findall(phone_pattern, chunk)
                for phone in phones:
                    # Clean phone (remove spaces, dashes, dots, parentheses)
                    clean_phone = re.sub(r"[^\d\+]", "", phone)
                    if 8 <= len(clean_phone) <= 12:
                        candidate_phones.append((clean_phone, 80))  # High priority

        # Strategy 3: Phone with good format (has dashes/spaces)
        phone_pattern = r"(?:(?:\+?84\s*\(?0?\d{2,3}\)?|\(?0\d{2,3}\)?|1900|1800)[\s\-\.]?(?:\d[\s\-\.]?){4,8})"
        formatted_phones = re.findall(phone_pattern, text)
        for phone in formatted_phones:
            clean_phone = re.sub(r"[^\d\+]", "", phone)
            if 8 <= len(clean_phone) <= 12:
                candidate_phones.append((clean_phone, 60))  # Medium-high priority

        # Strategy 4: Phone in header/footer/contact sections
        for section in html_soup.find_all(["header", "footer", "nav"]):
            section_text = section.get_text(separator=" ")
            phones = re.findall(phone_pattern, section_text)
            for phone in phones:
                clean_phone = re.sub(r"[^\d\+]", "", phone)
                if 8 <= len(clean_phone) <= 12:
                    candidate_phones.append((clean_phone, 70))  # Medium-high priority

        # Strategy 5: Plain phone numbers (lowest priority - might be tax ID)
        plain_phones = re.findall(r"(?:0|\+84)\d{9,10}|(?:1900|1800)\d{4,6}", text)
        for phone in plain_phones:
            clean_phone = re.sub(r"[^\d\+]", "", phone)
            if 8 <= len(clean_phone) <= 12:
                # Check if it's likely a tax ID (10-13 consecutive digits with no formatting)
                # Tax IDs are usually in specific patterns, skip if too long
                if len(clean_phone) == 10 or len(clean_phone) == 11:
                    candidate_phones.append((clean_phone, 20))  # Low priority

        # Remove duplicates and sort by priority
        phone_dict = {}
        for phone, priority in candidate_phones:
            # Normalize phone format
            normalized = phone.replace("+84", "0").lstrip("0")
            normalized = (
                "0" + normalized if not normalized.startswith("0") else normalized
            )

            # Keep highest priority for each normalized phone
            if normalized not in phone_dict or phone_dict[normalized] < priority:
                phone_dict[normalized] = priority

        # Sort by priority descending
        sorted_phones = sorted(phone_dict.items(), key=lambda x: x[1], reverse=True)

        return [phone for phone, _ in sorted_phones]

    # Extract phones with context awareness
    phones = extract_phone_with_context(soup, visible_text)

    # Filter out likely non-phone numbers (tax IDs, account numbers)
    def is_likely_phone(phone_num):
        """Check if number is likely a real phone vs tax ID/account number"""
        # Vietnamese phone numbers start with specific prefixes
        valid_prefixes = [
            "1900",
            "1800",
            "090",
            "091",
            "092",
            "093",
            "094",
            "096",
            "097",
            "098",
            "099",  # Mobifone, Viettel, Vinaphone
            "070",
            "076",
            "077",
            "078",
            "079",  # Viettel
            "081",
            "082",
            "083",
            "084",
            "085",  # Vinaphone
            "086",
            "088",
            "089",  # Mobifone
            "032",
            "033",
            "034",
            "035",
            "036",
            "037",
            "038",
            "039",  # Viettel
            "052",
            "056",
            "058",
            "059",  # Vietnamobile
            "062",
            "063",
            "064",
            "065",
            "066",
            "067",
            "068",
            "069",
        ]  # Gmobile

        # Landline prefixes (area codes)
        landline_prefixes = [
            "024",
            "028",
            "0254",
            "0256",
            "0258",
            "0260",
            "0262",
            "0263",
            "0269",
            "0271",
            "0272",
            "0274",
            "0275",
            "0276",
            "0277",
            "0290",
            "0291",
            "0292",
            "0293",
            "0294",
            "0296",
            "0297",
            "0299",
        ]

        phone_clean = phone_num.lstrip("+84").lstrip("0")
        phone_clean = "0" + phone_clean

        # Check if starts with valid prefix
        for prefix in valid_prefixes + landline_prefixes:
            if phone_clean.startswith(prefix):
                return True

        return False

    valid_phones = [p for p in phones if is_likely_phone(p)]

    if valid_phones:
        enriched["phone_website"] = valid_phones[0]
        logger.info(
            f"[Enrich] Extracted phone from {website_url}: {valid_phones[0]} (from {len(phones)} candidates)"
        )

    # ============================================================
    # EMAIL EXTRACTION (existing logic - works fine)
    # ============================================================

    # Emails from visible text
    emails = re.findall(
        r"[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}", visible_text
    )
    junk = {"example.com", "sentry.io", "wixpress.com", "w3.org", "email.com"}
    emails = list(
        dict.fromkeys(  # dedupe, keep order
            e for e in emails if not any(e.endswith(f"@{d}") for d in junk)
        )
    )
    if emails:
        enriched["email"] = emails[0]

    # --- Extract from <a href> links (most reliable for social media) ---
    all_hrefs = [a.get("href", "") for a in soup.find_all("a", href=True)]

    for href in all_hrefs:
        # Facebook
        if "facebook.com/" in href and "facebook" not in enriched:
            fb = re.search(r"https?://(?:www\.)?facebook\.com/[a-zA-Z0-9._\-]+/?", href)
            if fb:
                enriched["facebook"] = fb.group(0)

        # Zalo
        if "zalo.me/" in href and "zalo_link" not in enriched:
            zl = re.search(r"https?://zalo\.me/\d+", href)
            if zl:
                enriched["zalo_link"] = zl.group(0)

    # Also check mailto: links for emails
    for href in all_hrefs:
        if href.startswith("mailto:") and "email" not in enriched:
            email = href.replace("mailto:", "").split("?")[0].strip()
            if "@" in email:
                enriched["email"] = email

    # ============================================================
    # FALLBACK: If no contact found with httpx, try Playwright
    # ============================================================
    if not enriched and use_browser:
        logger.info(
            f"[Enrich] No contact info found with httpx, retrying {website_url} with Playwright..."
        )
        try:
            browser_html = await fetch_page(
                website_url,
                timeout=timeout * 1000,
                wait_after=3000,  # Wait 3s for JS frameworks (React/Vue) to render content
            )
            browser_soup = BeautifulSoup(browser_html, "html.parser")

            # Remove scripts again
            for tag in browser_soup(["script", "style", "noscript", "svg"]):
                tag.decompose()

            browser_text = browser_soup.get_text(separator=" ")

            # Re-extract with browser-rendered content
            browser_phones = extract_phone_with_context(browser_soup, browser_text)
            browser_valid_phones = [p for p in browser_phones if is_likely_phone(p)]

            if browser_valid_phones:
                enriched["phone_website"] = browser_valid_phones[0]
                logger.info(
                    f"[Enrich] Extracted phone from {website_url} (Playwright): {browser_valid_phones[0]}"
                )

            # Re-extract emails
            browser_emails = re.findall(
                r"[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}", browser_text
            )
            browser_emails = [
                e for e in browser_emails if not any(e.endswith(f"@{d}") for d in junk)
            ]
            if browser_emails:
                enriched["email"] = browser_emails[0]

            # Re-extract social links
            browser_hrefs = [
                a.get("href", "") for a in browser_soup.find_all("a", href=True)
            ]
            for href in browser_hrefs:
                if "facebook.com/" in href and "facebook" not in enriched:
                    fb = re.search(
                        r"https?://(?:www\.)?facebook\.com/[a-zA-Z0-9._\-]+/?", href
                    )
                    if fb:
                        enriched["facebook"] = fb.group(0)
                if "zalo.me/" in href and "zalo_link" not in enriched:
                    zl = re.search(r"https?://zalo\.me/\d+", href)
                    if zl:
                        enriched["zalo_link"] = zl.group(0)
                if href.startswith("mailto:") and "email" not in enriched:
                    email = href.replace("mailto:", "").split("?")[0].strip()
                    if "@" in email:
                        enriched["email"] = email

            if enriched:
                logger.info(
                    f"[Enrich] Found from {website_url} (Playwright retry): {list(enriched.keys())}"
                )
        except Exception as e:
            logger.warning(f"[Enrich] Playwright retry failed for {website_url}: {e}")

    if enriched:
        logger.info(f"[Enrich] Found from {website_url}: {list(enriched.keys())}")
    else:
        logger.info(f"[Enrich] No contact info found from {website_url}")

    return enriched


async def duckduckgo_search_first_result(
    query: str,
    timeout: int = 15,
    use_cache: bool = True,
) -> Optional[str]:
    """
    Search DuckDuckGo and return the first result URL.
    DuckDuckGo is easier to scrape and rarely blocks.

    Args:
        query: Search query (e.g., company name)
        timeout: Timeout in seconds
        use_cache: Use Redis cache (default True)

    Returns:
        First result URL or None if failed
    """
    import re
    from bs4 import BeautifulSoup
    from urllib.parse import urlparse, unquote
    import unicodedata

    # ============================================================
    # REDIS CACHE CHECK
    # ============================================================
    if use_cache and redis_client:
        cache_key = f"search:ddg:{hashlib.md5(query.lower().encode()).hexdigest()}"
        try:
            cached = redis_client.get(cache_key)
            if cached:
                logger.info(f"[Cache] HIT for DuckDuckGo '{query}' → {cached}")
                return cached if cached != "NULL" else None
        except Exception as e:
            logger.warning(f"[Cache] Error reading cache: {e}")

    # Random delay 2-5s to avoid pattern detection
    delay = random.uniform(2, 5)
    logger.info(f"[DuckDuckGo] Delaying {delay:.1f}s before search...")
    await asyncio.sleep(delay)

    def normalize_name(text: str) -> str:
        """Normalize text for domain matching"""
        nfd = unicodedata.normalize("NFD", text)
        text_no_diacritics = "".join(c for c in nfd if unicodedata.category(c) != "Mn")
        return re.sub(r"[^a-z0-9]", "", text_no_diacritics.lower())

    def domain_matches_name(url: str, company_name: str) -> bool:
        """Check if domain name matches company name"""
        try:
            domain = urlparse(url).netloc
            domain_clean = re.sub(r"^www\.", "", domain)
            domain_clean = re.sub(r"\.(com|vn|net|org|io|co).*$", "", domain_clean)

            domain_normalized = normalize_name(domain_clean)
            name_normalized = normalize_name(company_name)

            if (
                domain_normalized in name_normalized
                or name_normalized in domain_normalized
            ):
                return True

            shorter_len = min(len(domain_normalized), len(name_normalized))
            if shorter_len == 0:
                return False

            matches = sum(
                1 for a, b in zip(domain_normalized, name_normalized) if a == b
            )
            match_ratio = matches / shorter_len

            return match_ratio >= 0.7

        except Exception:
            return False

    try:
        search_query = f"{query} Vietnam"
        # DuckDuckGo HTML version (easier to scrape than JS version)
        search_url = (
            f"https://html.duckduckgo.com/html/?q={search_query.replace(' ', '+')}"
        )

        logger.info(f"[DuckDuckGo Search] Searching for: {search_query}")

        # Use httpx (fast, no browser needed)
        html = await fetch_page_fast(
            search_url,
            respect_robots=False,
            polite=False,
            timeout=timeout,
        )

        logger.info(f"[DuckDuckGo Search] Fetched HTML ({len(html)} bytes)")

        soup = BeautifulSoup(html, "html.parser")

        candidate_urls = []

        # Strategy 1: Find result links (DuckDuckGo uses .result__a class)
        for link in soup.find_all("a", class_="result__a"):
            href = link.get("href", "")
            if href:
                # DuckDuckGo may use redirect URLs, extract actual URL
                if "uddg=" in href:
                    match = re.search(r"uddg=([^&]+)", href)
                    if match:
                        href = unquote(match.group(1))

                # Filter junk domains
                junk_patterns = [
                    "duckduckgo.com",
                    "youtube.com",
                    "facebook.com/pages",
                    "wikipedia.org",
                    "linkedin.com/company",
                ]
                if href.startswith("http") and not any(
                    junk in href for junk in junk_patterns
                ):
                    candidate_urls.append(href)

        # Strategy 2: Find .result__url class (visible URL text)
        if not candidate_urls:
            for url_elem in soup.find_all(class_="result__url"):
                url_text = url_elem.get_text(strip=True)
                # Clean URL text (remove extra spaces, "›" markers)
                url_text = url_text.replace("›", "/").replace(" ", "")
                if not url_text.startswith("http"):
                    url_text = "https://" + url_text

                if url_text.startswith("http"):
                    candidate_urls.append(url_text)

        # Strategy 3: Find any http/https links
        if not candidate_urls:
            for link in soup.find_all("a", href=True):
                href = link.get("href", "")
                if href.startswith("http"):
                    junk_patterns = ["duckduckgo.com", "youtube.com", "wikipedia.org"]
                    if not any(junk in href for junk in junk_patterns):
                        candidate_urls.append(href)

        # Remove duplicates
        seen = set()
        unique_urls = []
        for url in candidate_urls:
            if url not in seen:
                seen.add(url)
                unique_urls.append(url)

        if not unique_urls:
            logger.warning(f"[DuckDuckGo Search] No valid results for '{search_query}'")
            # Cache negative result for 1 day
            if use_cache and redis_client:
                try:
                    redis_client.setex(cache_key, 86400, "NULL")
                except Exception as e:
                    logger.warning(f"[Cache] Error writing cache: {e}")
            return None

        logger.info(
            f"[DuckDuckGo Search] Found {len(unique_urls)} candidate URLs for '{query}'"
        )
        for i, url in enumerate(unique_urls[:5], 1):
            logger.info(f"  {i}. {url}")

        # Prioritize URLs whose domain matches company name
        matching_urls = [url for url in unique_urls if domain_matches_name(url, query)]

        result_url = None
        if matching_urls:
            result_url = matching_urls[0]
            logger.info(
                f"[DuckDuckGo Search] Found MATCHING domain for '{query}': {result_url}"
            )
        else:
            result_url = unique_urls[0]
            logger.info(
                f"[DuckDuckGo Search] No domain match, using first result for '{query}': {result_url}"
            )

        # Cache successful result for 30 days
        if use_cache and redis_client and result_url:
            try:
                redis_client.setex(cache_key, 30 * 86400, result_url)
            except Exception as e:
                logger.warning(f"[Cache] Error writing cache: {e}")

        return result_url

    except Exception as e:
        logger.warning(f"[DuckDuckGo Search] Failed for '{query}': {e}")
        return None


async def brave_search_first_result(
    query: str,
    api_key: Optional[str] = None,
    use_cache: bool = True,
) -> Optional[str]:
    """
    Search using Brave Search API.
    Free tier: 2000 requests/month (no credit card needed).

    Args:
        query: Search query (e.g., company name)
        api_key: Optional Brave API key (can use free tier without key)
        use_cache: Use Redis cache (default True)

    Returns:
        First result URL or None if failed
    """
    import re
    from urllib.parse import urlparse
    import unicodedata

    # ============================================================
    # REDIS CACHE CHECK
    # ============================================================
    if use_cache and redis_client:
        cache_key = f"search:brave:{hashlib.md5(query.lower().encode()).hexdigest()}"
        try:
            cached = redis_client.get(cache_key)
            if cached:
                logger.info(f"[Cache] HIT for Brave Search '{query}' → {cached}")
                return cached if cached != "NULL" else None
        except Exception as e:
            logger.warning(f"[Cache] Error reading cache: {e}")

    # Random delay 2-5s
    delay = random.uniform(2, 5)
    logger.info(f"[Brave Search] Delaying {delay:.1f}s before search...")
    await asyncio.sleep(delay)

    def normalize_name(text: str) -> str:
        """Normalize text for domain matching"""
        nfd = unicodedata.normalize("NFD", text)
        text_no_diacritics = "".join(c for c in nfd if unicodedata.category(c) != "Mn")
        return re.sub(r"[^a-z0-9]", "", text_no_diacritics.lower())

    def domain_matches_name(url: str, company_name: str) -> bool:
        """Check if domain name matches company name"""
        try:
            domain = urlparse(url).netloc
            domain_clean = re.sub(r"^www\.", "", domain)
            domain_clean = re.sub(r"\.(com|vn|net|org|io|co).*$", "", domain_clean)

            domain_normalized = normalize_name(domain_clean)
            name_normalized = normalize_name(company_name)

            if (
                domain_normalized in name_normalized
                or name_normalized in domain_normalized
            ):
                return True

            shorter_len = min(len(domain_normalized), len(name_normalized))
            if shorter_len == 0:
                return False

            matches = sum(
                1 for a, b in zip(domain_normalized, name_normalized) if a == b
            )
            match_ratio = matches / shorter_len

            return match_ratio >= 0.7

        except Exception:
            return False

    try:
        search_query = f"{query} Vietnam"

        logger.info(f"[Brave Search] Searching for: {search_query}")

        # Brave Search API endpoint
        url = "https://api.search.brave.com/res/v1/web/search"

        headers = {"Accept": "application/json", "Accept-Encoding": "gzip"}

        # Add API key if provided (optional for free tier)
        if api_key:
            headers["X-Subscription-Token"] = api_key

        params = {"q": search_query, "count": 10, "search_lang": "vi", "country": "VN"}

        # Use httpx for API call
        client = await _get_httpx_client()
        response = await client.get(url, headers=headers, params=params)

        if response.status_code != 200:
            logger.warning(f"[Brave Search] API returned status {response.status_code}")
            # Cache negative result for 1 day
            if use_cache and redis_client:
                try:
                    redis_client.setex(cache_key, 86400, "NULL")
                except Exception as e:
                    logger.warning(f"[Cache] Error writing cache: {e}")
            return None

        data = response.json()

        # Extract results from response
        web_results = data.get("web", {}).get("results", [])

        if not web_results:
            logger.warning(f"[Brave Search] No results for '{search_query}'")
            # Cache negative result
            if use_cache and redis_client:
                try:
                    redis_client.setex(cache_key, 86400, "NULL")
                except Exception as e:
                    logger.warning(f"[Cache] Error writing cache: {e}")
            return None

        # Collect candidate URLs
        candidate_urls = []
        for result in web_results:
            url = result.get("url", "")
            if url:
                # Filter junk
                junk_patterns = ["youtube.com", "facebook.com/pages", "wikipedia.org"]
                if not any(junk in url for junk in junk_patterns):
                    candidate_urls.append(url)

        if not candidate_urls:
            logger.warning(f"[Brave Search] No valid URLs after filtering")
            return None

        logger.info(
            f"[Brave Search] Found {len(candidate_urls)} candidate URLs for '{query}'"
        )
        for i, url in enumerate(candidate_urls[:5], 1):
            logger.info(f"  {i}. {url}")

        # Prioritize URLs whose domain matches company name
        matching_urls = [
            url for url in candidate_urls if domain_matches_name(url, query)
        ]

        result_url = None
        if matching_urls:
            result_url = matching_urls[0]
            logger.info(
                f"[Brave Search] Found MATCHING domain for '{query}': {result_url}"
            )
        else:
            result_url = candidate_urls[0]
            logger.info(
                f"[Brave Search] No domain match, using first result for '{query}': {result_url}"
            )

        # Cache successful result for 30 days
        if use_cache and redis_client and result_url:
            try:
                redis_client.setex(cache_key, 30 * 86400, result_url)
            except Exception as e:
                logger.warning(f"[Cache] Error writing cache: {e}")

        return result_url

    except Exception as e:
        logger.warning(f"[Brave Search] Failed for '{query}': {e}")
        return None


async def google_search_first_result(
    query: str,
    timeout: int = 15,
) -> Optional[str]:
    """
    Search Google and return the first result URL using Stealth Playwright.
    Prioritizes URLs whose domain matches the company name.

    Args:
        query: Search query (e.g., company name)
        timeout: Timeout in seconds

    Returns:
        First result URL or None if failed
    """
    import re
    from bs4 import BeautifulSoup
    from urllib.parse import urlparse, unquote
    import unicodedata

    def normalize_name(text: str) -> str:
        """Normalize text for domain matching (remove diacritics, lowercase, remove spaces)"""
        # Remove Vietnamese diacritics
        nfd = unicodedata.normalize("NFD", text)
        text_no_diacritics = "".join(c for c in nfd if unicodedata.category(c) != "Mn")
        # Lowercase, remove spaces and special chars
        return re.sub(r"[^a-z0-9]", "", text_no_diacritics.lower())

    def domain_matches_name(url: str, company_name: str) -> bool:
        """Check if domain name matches company name"""
        try:
            domain = urlparse(url).netloc
            # Remove www. and .com/.vn etc
            domain_clean = re.sub(r"^www\.", "", domain)
            domain_clean = re.sub(r"\.(com|vn|net|org|io|co).*$", "", domain_clean)

            # Normalize both
            domain_normalized = normalize_name(domain_clean)
            name_normalized = normalize_name(company_name)

            # Check if domain contains company name or vice versa
            if (
                domain_normalized in name_normalized
                or name_normalized in domain_normalized
            ):
                return True

            # Also check if significant portion matches (>70% of shorter string)
            shorter_len = min(len(domain_normalized), len(name_normalized))
            if shorter_len == 0:
                return False

            # Count matching characters in order
            matches = sum(
                1 for a, b in zip(domain_normalized, name_normalized) if a == b
            )
            match_ratio = matches / shorter_len

            return match_ratio >= 0.7

        except Exception:
            return False

    try:
        # Add Vietnam context to improve results
        search_query = f"{query} Vietnam"
        search_url = f"https://www.google.com/search?q={search_query.replace(' ', '+')}"

        logger.info(f"[Google Search] Using Stealth Playwright for: {search_query}")

        # Use module-level browser_service
        global browser_service
        context, page = await browser_service.create_context()

        try:
            # ============================================================
            # STEALTH PATCHES - Apply BEFORE navigating to avoid detection
            # ============================================================
            await page.add_init_script("""
                // 1. Hide webdriver flag
                Object.defineProperty(navigator, 'webdriver', {
                    get: () => undefined
                });
                
                // 2. Fake plugins (real browsers have plugins)
                Object.defineProperty(navigator, 'plugins', {
                    get: () => [1, 2, 3, 4, 5]
                });
                
                // 3. Fix languages array
                Object.defineProperty(navigator, 'languages', {
                    get: () => ['vi-VN', 'vi', 'en-US', 'en']
                });
                
                // 4. Override permissions API
                const originalQuery = window.navigator.permissions.query;
                window.navigator.permissions.query = (parameters) => (
                    parameters.name === 'notifications' ?
                        Promise.resolve({ state: Notification.permission }) :
                        originalQuery(parameters)
                );
                
                // 5. Add chrome runtime (remove headless indicator)
                if (!window.chrome) {
                    window.chrome = {};
                }
                if (!window.chrome.runtime) {
                    window.chrome.runtime = {};
                }
                
                // 6. Override toString to hide modifications
                const getParameter = WebGLRenderingContext.prototype.getParameter;
                WebGLRenderingContext.prototype.getParameter = function(parameter) {
                    // Hide UNMASKED_VENDOR_WEBGL & UNMASKED_RENDERER_WEBGL
                    if (parameter === 37445) {
                        return 'Intel Inc.';
                    }
                    if (parameter === 37446) {
                        return 'Intel Iris OpenGL Engine';
                    }
                    return getParameter.call(this, parameter);
                };
            """)

            logger.info(
                f"[Google Search] Applied stealth patches, navigating to: {search_url}"
            )

            # Navigate to Google search
            await page.goto(
                search_url, wait_until="domcontentloaded", timeout=timeout * 1000
            )

            # ============================================================
            # REALISTIC HUMAN BEHAVIOR - Avoid bot detection
            # ============================================================

            # Random initial delay (humans take time to read)
            initial_delay = random.randint(2000, 4000)
            logger.info(
                f"[Google Search] Waiting {initial_delay}ms (human-like delay)..."
            )
            await page.wait_for_timeout(initial_delay)

            # Random scroll (humans scroll to see results)
            scroll_amount = random.randint(200, 500)
            await page.evaluate(f"window.scrollBy(0, {scroll_amount})")
            await page.wait_for_timeout(random.randint(500, 1500))

            # Get page HTML
            html = await page.content()

            logger.info(
                f"[Google Search] Fetched HTML ({len(html)} bytes) via Stealth Playwright"
            )

        finally:
            await browser_service.close_context(context)

        soup = BeautifulSoup(html, "html.parser")

        # Collect all candidate URLs
        candidate_urls = []

        # Strategy 1: Find <a> tags with /url?q= pattern (desktop)
        for link in soup.find_all("a", href=True):
            href = link.get("href", "")

            if href.startswith("/url?q="):
                # Extract actual URL from Google redirect
                match = re.search(r"/url\?q=([^&]+)", href)
                if match:
                    result_url = unquote(match.group(1))

                    # Filter specific junk domains
                    junk_patterns = [
                        "www.google.com/search",
                        "accounts.google.com",
                        "support.google.com",
                        "youtube.com",
                        "facebook.com/pages",
                        "facebook.com/profile",
                        "wikipedia.org",
                        "linkedin.com/company",
                        "linkedin.com/in",
                    ]
                    if not any(junk in result_url for junk in junk_patterns):
                        candidate_urls.append(result_url)

        # Strategy 2: Direct <a> with http/https (mobile format)
        for link in soup.find_all("a", href=True):
            href = link.get("href", "")

            if href.startswith("http"):
                # Filter junk
                junk_patterns = [
                    "www.google.com/search",
                    "accounts.google.com",
                    "support.google.com",
                    "youtube.com",
                    "facebook.com/pages",
                    "facebook.com/profile",
                    "wikipedia.org",
                    "linkedin.com/company",
                    "gstatic.com",
                ]
                if not any(junk in href for junk in junk_patterns):
                    candidate_urls.append(href)

        # Strategy 3: Find any URL in text content (fallback)
        url_pattern = r"https?://[a-zA-Z0-9\-\.]+\.[a-zA-Z]{2,}(?:/[^\s]*)?"
        urls = re.findall(url_pattern, html)

        for url in urls:
            junk_patterns = [
                "www.google.com/search",
                "accounts.google.com",
                "youtube.com",
                "facebook.com/pages",
                "wikipedia.org",
                "gstatic.com",
                "googleusercontent.com",
            ]
            if not any(junk in url for junk in junk_patterns):
                candidate_urls.append(url)

        # Remove duplicates while preserving order
        seen = set()
        unique_urls = []
        for url in candidate_urls:
            if url not in seen:
                seen.add(url)
                unique_urls.append(url)

        if not unique_urls:
            logger.warning(f"[Google Search] No valid results for '{search_query}'")
            return None

        # Log all found URLs for debugging
        logger.info(
            f"[Google Search] Found {len(unique_urls)} candidate URLs for '{query}'"
        )
        for i, url in enumerate(unique_urls[:5], 1):
            logger.info(f"  {i}. {url}")

        # Prioritize URLs whose domain matches company name
        matching_urls = [url for url in unique_urls if domain_matches_name(url, query)]

        if matching_urls:
            best_url = matching_urls[0]
            logger.info(
                f"[Google Search] Found MATCHING domain for '{query}': {best_url}"
            )
            return best_url
        else:
            # Fallback to first URL if no domain matches
            first_url = unique_urls[0]
            logger.info(
                f"[Google Search] No domain match, using first result for '{query}': {first_url}"
            )
            return first_url

    except Exception as e:
        logger.warning(f"[Google Search] Failed for '{query}': {e}")
        import traceback

        logger.error(traceback.format_exc())
        return None


async def enrich_from_google_search(
    company_name: str,
    proxy: Optional[Dict[str, str]] = None,
    timeout: int = 30,
    use_browser_fallback: bool = True,
) -> Dict[str, Any]:
    """
    Search for company website using DuckDuckGo (primary) or Brave Search (fallback),
    then crawl it for contact info.

    Includes circuit breaker: auto-skips after 10 consecutive search failures
    to avoid wasting time when search engines are down/blocked.
    """
    enriched = {}

    # Circuit breaker: skip if too many consecutive failures
    if not hasattr(enrich_from_google_search, "_consecutive_failures"):
        enrich_from_google_search._consecutive_failures = 0
        enrich_from_google_search._circuit_open_at = 0

    import time as _time

    if enrich_from_google_search._consecutive_failures >= 10:
        # Check if enough time has passed to retry (5 minutes cooldown)
        elapsed = _time.time() - enrich_from_google_search._circuit_open_at
        if elapsed < 300:
            logger.debug(
                f"[Enrich] Circuit breaker OPEN - skipping search for '{company_name}' "
                f"({int(300 - elapsed)}s until retry)"
            )
            return enriched
        else:
            # Reset circuit breaker
            logger.info("[Enrich] Circuit breaker RESET - retrying searches")
            enrich_from_google_search._consecutive_failures = 0

    # Step 1: Try DuckDuckGo search first (unlimited free)
    website_url = await duckduckgo_search_first_result(company_name, timeout=10)

    # Step 2: Fallback to Brave Search if DuckDuckGo fails
    if not website_url:
        logger.info(
            f"[Enrich] DuckDuckGo failed for '{company_name}', trying Brave Search..."
        )
        website_url = await brave_search_first_result(company_name)

    # Step 3: If both failed, update circuit breaker and give up
    if not website_url:
        enrich_from_google_search._consecutive_failures += 1
        if enrich_from_google_search._consecutive_failures >= 10:
            enrich_from_google_search._circuit_open_at = _time.time()
            logger.warning(
                "[Enrich] Circuit breaker OPENED after 10 consecutive search failures. "
                "Skipping Google enrichment for 5 minutes."
            )
        logger.info(
            f"[Enrich] No search results for '{company_name}' (tried DuckDuckGo + Brave)"
        )
        return enriched

    # Search succeeded - reset circuit breaker
    enrich_from_google_search._consecutive_failures = 0

    # Save the discovered website
    enriched["website"] = website_url

    # Step 4: Crawl the website for contact info (with browser fallback)
    try:
        contact_info = await enrich_from_website(
            website_url,
            proxy=proxy,
            timeout=timeout,
            use_browser=use_browser_fallback,  # Enable Playwright fallback
        )
        enriched.update(contact_info)

        if contact_info:
            logger.info(
                f"[Enrich] Found from search '{company_name}' → {website_url}: "
                f"{list(contact_info.keys())}"
            )
    except Exception as e:
        logger.warning(f"[Enrich] Failed to crawl {website_url}: {e}")

    return enriched


async def _crawl_url_impl(
    url: str,
    config: Dict[str, Any],
    execution_id: Optional[str] = None,
    table_name: Optional[str] = None,
) -> Dict[str, Any]:
    """Internal implementation of crawl_url"""
    # Step 1: Fetch - auto-select between httpx (fast) and Playwright (browser)
    use_browser = config.get("use_browser", True)  # Default: use browser
    timeout_sec = config.get("timeout", 60)

    # Proxy selection: use explicit proxy from config, or auto-rotate if enabled
    proxy = config.get("proxy")
    proxy_server_url = None  # Track for health reporting
    if not proxy and config.get("use_proxy_rotation", False) and proxy_manager.enabled:
        proxy = proxy_manager.get_proxy()
        if proxy:
            proxy_server_url = proxy.get("server")
            logger.info(f"[ProxyRotation] Using proxy: {proxy_server_url}")

    try:
        if use_browser:
            timeout_ms = timeout_sec * 1000
            html = await fetch_page(
                url,
                wait_after=config.get("wait_after", 0),
                proxy=proxy,
                timeout=timeout_ms,
            )
        else:
            html = await fetch_page_fast(
                url,
                proxy=proxy,
                timeout=timeout_sec,
            )

        # Mark proxy as successful
        if proxy_server_url:
            proxy_manager.mark_success(proxy_server_url)

    except Exception as e:
        # Mark proxy as failed for health tracking
        if proxy_server_url:
            proxy_manager.mark_failed(proxy_server_url, str(e))
        raise

    # Step 2: Parse - sanitize config to prevent non-selector fields from
    # leaking into selectors dict (can happen if FastAPI misparses JSON body)
    parse_config = dict(config)
    if "selectors" in parse_config and isinstance(parse_config["selectors"], dict):
        # Known config keys that are NOT selectors
        _NON_SELECTOR_KEYS = {
            "table_name",
            "url_pattern",
            "ids",
            "extraction_strategy",
            "enrich_website",
            "enrich_google",
            "batch_size",
            "max_concurrent",
            "wait_after",
            "extract_emails",
            "extract_phones",
            "use_llm",
            "timeout",
            "use_browser",
            "use_proxy_rotation",
            "proxy",
            "llm_prompt",
            "schema_def",
            "strategy",
            "use_cache",
        }
        raw_selectors = parse_config["selectors"]
        contaminated_keys = [k for k in raw_selectors if k in _NON_SELECTOR_KEYS]
        if contaminated_keys:
            logger.warning(
                f"[crawl_url] Selectors contaminated with config keys: {contaminated_keys}. "
                f"Filtering them out and applying defaults."
            )
            # Remove non-selector keys
            clean_selectors = {
                k: v for k, v in raw_selectors.items() if k not in _NON_SELECTOR_KEYS
            }
            # If after cleaning there are no real selectors, use Zalo OA defaults
            if not clean_selectors:
                clean_selectors = {
                    "company_name": [
                        "h1",
                        ".main__name",
                        "h1.main__name",
                        ".oa-name",
                        ".profile-name",
                        "meta[property='og:title']",
                        "title",
                    ],
                    "business_type": [".main__profile-type", ".profile-type"],
                    "phone": [
                        ".profile__list-item a[href^='tel:']",
                        "a[href^='tel:']",
                        ".za-profile-phone a",
                    ],
                    "website": [
                        ".profile__list-item a[href^='http']:not([href^='tel:'])",
                        ".profile__list-item a[href^='https']",
                        "a[href^='http']:not([href^='tel:'])",
                    ],
                    "description": [
                        "div.profile__description",
                        ".description",
                        "meta[property='og:description']",
                    ],
                    "zalo_link": ["meta[property='og:url']", "link[rel='canonical']"],
                }
                logger.info("[crawl_url] Applied default Zalo OA selectors")
            parse_config["selectors"] = clean_selectors

    data = await parse_page(html, parse_config)

    # Step 2.5: Enrich from website (if website found and enabled)
    if config.get("enrich_website", False) and data.get("website"):
        enriched = await enrich_from_website(
            data["website"],
            proxy=config.get("proxy"),
            timeout=timeout_sec,
        )
        data.update(enriched)

    # Step 2.6: Enrich from Google search (if NO website and Google enrich enabled)
    if config.get("enrich_google", False) and not data.get("website"):
        company_name = data.get("company_name")
        if company_name:
            logger.info(
                f"[Enrich Google] No website found, searching Google for: {company_name}"
            )
            enriched = await enrich_from_google_search(
                company_name,
                proxy=config.get("proxy"),
                timeout=timeout_sec,
            )
            data.update(enriched)
        else:
            logger.warning("[Enrich Google] Enabled but no company_name to search")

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

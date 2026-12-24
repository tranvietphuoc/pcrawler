"""Start-node URL sources beyond plain lists: sitemaps."""

import re
from typing import Awaitable, Callable, List, Optional

_LOC_RE = re.compile(r"<loc>\s*(.*?)\s*</loc>", re.IGNORECASE | re.DOTALL)
MAX_CHILD_SITEMAPS = 50

FetchText = Callable[[str], Awaitable[str]]


def parse_sitemap(xml: str) -> tuple:
    """Return (is_index, locs)."""
    locs = [
        loc.replace("&amp;", "&") for loc in _LOC_RE.findall(xml or "") if loc.strip()
    ]
    return ("<sitemapindex" in (xml or "")[:2000].lower(), locs)


async def collect_sitemap_urls(
    sitemap_url: str,
    fetch_text: FetchText,
    url_filter: Optional[str] = None,
    limit: Optional[int] = None,
    depth: int = 2,
) -> List[str]:
    """Walk a sitemap (or sitemap index, nested up to `depth`) and return page URLs."""
    pattern = re.compile(url_filter) if url_filter else None
    urls: List[str] = []
    seen = set()

    async def walk(url: str, level: int) -> None:
        if url in seen or (limit and len(urls) >= limit):
            return
        seen.add(url)
        is_index, locs = parse_sitemap(await fetch_text(url))
        if is_index:
            if level >= depth:
                return
            for child in locs[:MAX_CHILD_SITEMAPS]:
                await walk(child, level + 1)
            return
        for loc in locs:
            if pattern and not pattern.search(loc):
                continue
            urls.append(loc)
            if limit and len(urls) >= limit:
                return

    await walk(sitemap_url, 0)
    return list(dict.fromkeys(urls))

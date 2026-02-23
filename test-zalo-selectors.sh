#!/bin/bash
# Test crawl Zalo OA để xem HTML structure

docker exec pcrawler-api python3 << 'PYTHON'
import asyncio
from app.engine.crawl import fetch_page

async def test():
    url = "https://oa.zalo.me/3725096146518008018"
    html = await fetch_page(url, wait_after=2000, timeout=60000)

    # Extract company name với nhiều selectors
    from lxml import html as lxml_html
    tree = lxml_html.fromstring(html)

    selectors_to_try = [
        ".main__name",
        "h1.main__name",
        ".oa-name",
        "h1",
        ".profile-name",
        "meta[property='og:title']/@content",
        "title"
    ]

    print(f"\n=== Testing selectors for {url} ===\n")

    for selector in selectors_to_try:
        try:
            if selector.endswith("/@content"):
                # Meta tag
                elements = tree.xpath(f"//{selector.replace('/@content', '')}")
                if elements:
                    value = elements[0].get("content", "").strip()
                    print(f"✅ {selector}: {value}")
                else:
                    print(f"❌ {selector}: Not found")
            elif selector == "title":
                elements = tree.xpath("//title/text()")
                if elements:
                    print(f"✅ {selector}: {elements[0].strip()}")
                else:
                    print(f"❌ {selector}: Not found")
            else:
                # CSS selector via cssselect
                from lxml.cssselect import CSSSelector
                sel = CSSSelector(selector)
                elements = sel(tree)
                if elements:
                    text = elements[0].text_content().strip()
                    print(f"✅ {selector}: {text}")
                else:
                    print(f"❌ {selector}: Not found")
        except Exception as e:
            print(f"⚠️ {selector}: Error - {e}")

    # Print raw HTML sample (first 2000 chars)
    print(f"\n=== HTML Sample ===\n{html[:2000]}\n")

asyncio.run(test())
PYTHON

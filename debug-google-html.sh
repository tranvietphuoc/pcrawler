#!/bin/bash
# Debug Google search HTML

docker exec pcrawler-api python3 << 'PYTHON'
import asyncio
import httpx
from bs4 import BeautifulSoup
import re
from urllib.parse import unquote

async def test_google_search():
    query = "UniVini Vietnam"
    search_url = f"https://www.google.com/search?q={query.replace(' ', '+')}"

    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9,vi;q=0.8",
    }

    async with httpx.AsyncClient(timeout=10, headers=headers) as client:
        response = await client.get(search_url)
        html = response.text

    print(f"=== HTML LENGTH: {len(html)} bytes ===\n")

    soup = BeautifulSoup(html, "html.parser")

    # Strategy 1: /url?q= pattern
    print("=== STRATEGY 1: /url?q= PATTERN ===")
    count = 0
    for link in soup.find_all("a", href=True):
        href = link.get("href", "")
        if href.startswith("/url?q="):
            match = re.search(r"/url\?q=([^&]+)", href)
            if match:
                result_url = unquote(match.group(1))
                count += 1
                print(f"{count}. {result_url}")
                if count >= 10:
                    break

    # Strategy 2: Direct http/https
    print("\n=== STRATEGY 2: DIRECT HTTP/HTTPS ===")
    count = 0
    for link in soup.find_all("a", href=True):
        href = link.get("href", "")
        if href.startswith("http"):
            count += 1
            print(f"{count}. {href}")
            if count >= 10:
                break

    # Find all unique domains
    print("\n=== ALL UNIQUE DOMAINS ===")
    all_urls = []
    for link in soup.find_all("a", href=True):
        href = link.get("href", "")
        if href.startswith("/url?q="):
            match = re.search(r"/url\?q=([^&]+)", href)
            if match:
                all_urls.append(unquote(match.group(1)))
        elif href.startswith("http"):
            all_urls.append(href)

    from urllib.parse import urlparse
    domains = set()
    for url in all_urls:
        try:
            domain = urlparse(url).netloc
            if domain:
                domains.add(domain)
        except:
            pass

    for domain in sorted(domains)[:20]:
        print(f"  - {domain}")

asyncio.run(test_google_search())
PYTHON

import asyncio
import sys
import os

# Add root to sys.path
sys.path.append(os.getcwd())

from app.engine.browser_service import BrowserService
from app.engine.crawl import fetch_page


async def test_proxy_config():
    service = BrowserService()

    # Target URL that shows IP
    url = "https://api.ipify.org?format=json"

    # 1. Test without proxy
    print("--- Test 1: No Proxy ---")
    try:
        html = await fetch_page(url, polite=False, respect_robots=False)
        print(f"Result without proxy: {html}")
    except Exception as e:
        print(f"Error: {e}")

    # 2. Test with invalid proxy (to see if it hits the proxy config logic)
    print("\n--- Test 2: Invalid Proxy (expected to fail connection) ---")
    proxy = {"server": "http://1.2.3.4:8080", "username": "user", "password": "pass"}
    try:
        # We expect this to fail or timeout because the proxy is fake
        # but it proves the argument reaches Playwright
        html = await fetch_page(
            url, polite=False, respect_robots=False, proxy=proxy, wait_after=1000
        )
        print(f"Result with proxy: {html}")
    except Exception as e:
        print(f"Caught expected error/timeout with proxy: {e}")

    await service.cleanup()


if __name__ == "__main__":
    asyncio.run(test_proxy_config())

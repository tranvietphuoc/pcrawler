#!/usr/bin/env python3
"""Test Zalo OA URL thật"""
import asyncio
from app.engine.browser_service import BrowserService

async def test_fetch():
    browser = BrowserService()
    context, page = await browser.create_context()

    try:
        url = 'https://oa.zalo.me/1967905539750115938'
        print(f'Fetching: {url}')
        await page.goto(url, wait_until='domcontentloaded', timeout=60000)
        await page.wait_for_timeout(5000)  # Wait 5s for full load

        html = await page.content()
        print(f'\n✅ HTML size: {len(html)} bytes')

        # Save HTML
        with open('/tmp/zalo_oa_real.html', 'w', encoding='utf-8') as f:
            f.write(html)

        # Page title
        title = await page.title()
        print(f'Page title: "{title}"')

        # Try selectors
        selectors = [
            'h1',
            '.profile-name',
            '.oa-name',
            'title',
            'h1[class*="name"]',
            'div[class*="name"]',
            'span[class*="name"]',
            'a[href^="tel:"]',
            'iframe'
        ]

        print('\n🔍 Testing selectors:')
        for sel in selectors:
            elems = await page.query_selector_all(sel)
            if elems:
                print(f'  ✅ {sel}: {len(elems)} element(s)')
                if sel == 'iframe':
                    for idx, elem in enumerate(elems[:3]):
                        src = await elem.get_attribute('src')
                        print(f'     iframe[{idx}] src: {src}')
                else:
                    for idx, elem in enumerate(elems[:2]):
                        text = await elem.text_content()
                        if text and text.strip():
                            print(f'     [{idx}]: {text.strip()[:80]}')
            else:
                print(f'  ❌ {sel}: không tìm thấy')

    finally:
        await browser.close_context(context)
        await browser.cleanup()

if __name__ == '__main__':
    asyncio.run(test_fetch())

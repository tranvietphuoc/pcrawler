#!/usr/bin/env python3
"""Test fetch Zalo OA HTML và inspect selectors"""
import asyncio
from app.engine.browser_service import BrowserService

async def test_fetch():
    browser = BrowserService()
    context, page = await browser.create_context()

    try:
        url = 'https://oa.zalo.me/4148211442051417284'
        print(f'Fetching: {url}')
        await page.goto(url, wait_until='domcontentloaded', timeout=60000)
        await page.wait_for_timeout(3000)  # Wait 3s for JS

        html = await page.content()

        # Save HTML to file
        with open('/tmp/zalo_oa_sample.html', 'w', encoding='utf-8') as f:
            f.write(html)

        print(f'✅ HTML saved ({len(html)} bytes)')

        # Try to find title/h1
        title = await page.title()
        print(f'\nPage title: {title}')

        # Try some selectors
        selectors_to_try = [
            ('h1', 'text'),
            ('h1.profile-name', 'text'),
            ('.profile-name', 'text'),
            ('.oa-name', 'text'),
            ('title', 'text'),
            ('[class*="name"]', 'text'),
            ('[class*="title"]', 'text'),
            ('a[href^="tel:"]', 'href'),
            ('a[href^="mailto:"]', 'href'),
        ]

        print('\n🔍 Testing selectors:')
        for sel, attr_type in selectors_to_try:
            try:
                elems = await page.query_selector_all(sel)
                if elems:
                    for idx, elem in enumerate(elems[:3]):  # Max 3 results
                        if attr_type == 'text':
                            text = await elem.text_content()
                            text = text.strip() if text else ''
                            if text:
                                print(f'  ✅ {sel}[{idx}]: {text[:60]}')
                        elif attr_type == 'href':
                            href = await elem.get_attribute('href')
                            if href:
                                print(f'  ✅ {sel}[{idx}]: {href}')
                else:
                    print(f'  ❌ {sel}: không tìm thấy')
            except Exception as e:
                print(f'  ❌ {sel}: lỗi - {e}')

    finally:
        await browser.close_context(context)
        await browser.cleanup()

if __name__ == '__main__':
    asyncio.run(test_fetch())

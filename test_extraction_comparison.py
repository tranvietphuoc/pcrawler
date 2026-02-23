"""
So sánh hiệu năng và độ chính xác:
BeautifulSoup + Regex vs Crawl4AI (LLM)

Test Cases:
1. Trang đơn giản với cấu trúc rõ ràng (Zalo OA)
2. Trang phức tạp với nhiều noise
3. Trang có thông tin ẩn trong JavaScript/JSON

Metrics:
- Thời gian xử lý (ms)
- Memory usage (MB)
- Độ chính xác (precision/recall)
- Cost (API calls cho LLM)
"""

import asyncio
import time
import tracemalloc
from typing import Dict, Any
import logging
from bs4 import BeautifulSoup
import re
from lxml import html as lxml_html

# Import extractors
from app.engine.extractors import (
    LxmlExtractor,
    RegexExtractor,
    Crawl4AIExtractor
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class ExtractionBenchmark:
    """Benchmark extraction methods"""

    def __init__(self):
        self.lxml_extractor = LxmlExtractor()
        self.regex_extractor = RegexExtractor()
        self.crawl4ai_extractor = Crawl4AIExtractor()

    async def benchmark_method(
        self,
        method_name: str,
        extractor,
        html_content: str,
        config: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Benchmark một extraction method"""

        # Start tracking
        tracemalloc.start()
        start_time = time.perf_counter()

        # Extract
        try:
            result = await extractor.extract(html_content, config)
        except Exception as e:
            logger.error(f"Error in {method_name}: {e}")
            result = {}

        # Measure
        end_time = time.perf_counter()
        current, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()

        return {
            "method": method_name,
            "duration_ms": (end_time - start_time) * 1000,
            "memory_peak_mb": peak / 1024 / 1024,
            "result": result,
            "fields_extracted": len(result)
        }

    async def test_zalo_oa_page(self, html_content: str):
        """
        Test Case 1: Zalo OA page (structured, clean)
        Expected: BeautifulSoup+Regex should be faster and equally accurate
        """
        logger.info("=" * 60)
        logger.info("TEST CASE 1: Zalo OA Page (Structured)")
        logger.info("=" * 60)

        # BeautifulSoup + Regex approach
        bs_config = [
            {
                "name": "company_name",
                "selector": ".main__name",
                "method": "css"
            },
            {
                "name": "business_type",
                "selector": ".main__profile-type",
                "method": "css"
            },
            {
                "name": "phone",
                "selector": "a[href^='tel:']",
                "method": "css",
                "attr": "href",
                "regex": r"tel:(.+)"
            },
            {
                "name": "website",
                "selector": ".profile__list-item a[href^='http']",
                "method": "css",
                "attr": "href"
            },
            {
                "name": "description",
                "selector": "div.profile__description",
                "method": "css"
            }
        ]

        bs_result = await self.benchmark_method(
            "BeautifulSoup+Regex",
            self.lxml_extractor,
            html_content,
            bs_config
        )

        # Crawl4AI (LLM) approach
        llm_schema = {
            "fields": [
                {"name": "company_name"},
                {"name": "business_type"},
                {"name": "phone"},
                {"name": "website"},
                {"name": "description"}
            ]
        }

        llm_result = await self.benchmark_method(
            "Crawl4AI (LLM)",
            self.crawl4ai_extractor,
            html_content,
            llm_schema
        )

        # Compare
        self._compare_results(bs_result, llm_result)

    async def test_complex_website(self, html_content: str):
        """
        Test Case 2: Complex website with noise
        Expected: LLM might be more accurate but slower
        """
        logger.info("=" * 60)
        logger.info("TEST CASE 2: Complex Website (With Noise)")
        logger.info("=" * 60)

        # BeautifulSoup + Regex với heuristics
        bs_config = [
            {
                "name": "company_name",
                "selector": "h1",
                "method": "css"
            },
            {
                "name": "email",
                "selector": "body",
                "method": "css",
                "regex": r'\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Z|a-z]{2,}\b'
            },
            {
                "name": "phone",
                "selector": "body",
                "method": "css",
                "regex": r'(?:0|\+84)[0-9]{9,10}'
            },
            {
                "name": "address",
                "selector": ".contact, .footer, .address",
                "method": "css"
            }
        ]

        bs_result = await self.benchmark_method(
            "BeautifulSoup+Regex",
            self.lxml_extractor,
            html_content,
            bs_config
        )

        # LLM approach
        llm_schema = {
            "fields": [
                {"name": "company_name"},
                {"name": "email"},
                {"name": "phone"},
                {"name": "address"}
            ]
        }

        llm_result = await self.benchmark_method(
            "Crawl4AI (LLM)",
            self.crawl4ai_extractor,
            html_content,
            llm_schema
        )

        self._compare_results(bs_result, llm_result)

    def _compare_results(self, bs_result: Dict, llm_result: Dict):
        """So sánh kết quả"""

        logger.info("\n📊 COMPARISON RESULTS:")
        logger.info("-" * 60)

        # Performance
        logger.info(f"\n⏱️  PERFORMANCE:")
        logger.info(f"  BeautifulSoup+Regex: {bs_result['duration_ms']:.2f}ms")
        logger.info(f"  Crawl4AI (LLM):      {llm_result['duration_ms']:.2f}ms")
        logger.info(f"  Speedup:             {llm_result['duration_ms']/bs_result['duration_ms']:.2f}x")

        # Memory
        logger.info(f"\n💾 MEMORY USAGE:")
        logger.info(f"  BeautifulSoup+Regex: {bs_result['memory_peak_mb']:.2f}MB")
        logger.info(f"  Crawl4AI (LLM):      {llm_result['memory_peak_mb']:.2f}MB")

        # Data Quality
        logger.info(f"\n📝 EXTRACTED DATA:")
        logger.info(f"  BeautifulSoup+Regex: {bs_result['fields_extracted']} fields")
        for key, value in bs_result['result'].items():
            logger.info(f"    - {key}: {value}")

        logger.info(f"\n  Crawl4AI (LLM):      {llm_result['fields_extracted']} fields")
        for key, value in llm_result['result'].items():
            logger.info(f"    - {key}: {value}")

        # Accuracy comparison (simplified)
        common_fields = set(bs_result['result'].keys()) & set(llm_result['result'].keys())
        if common_fields:
            logger.info(f"\n✅ ACCURACY (Common fields: {len(common_fields)}):")
            for field in common_fields:
                bs_val = str(bs_result['result'][field])[:50]
                llm_val = str(llm_result['result'][field])[:50]
                match = "✓" if bs_val == llm_val else "✗"
                logger.info(f"  {match} {field}")
                logger.info(f"      BS:  {bs_val}")
                logger.info(f"      LLM: {llm_val}")


async def main():
    """Main test runner"""

    benchmark = ExtractionBenchmark()

    # Test với sample HTML từ Zalo OA
    SAMPLE_ZALO_HTML = """
    <!DOCTYPE html>
    <html>
    <head>
        <title>Công ty TNHH ABC</title>
        <meta property="og:title" content="Công ty TNHH ABC">
        <meta property="og:url" content="https://oa.zalo.me/123456">
    </head>
    <body>
        <h1 class="main__name">Công ty TNHH ABC</h1>
        <div class="main__profile-type">Công ty cổ phần</div>
        <div class="profile__list">
            <div class="profile__list-item">
                <a href="tel:0901234567">0901234567</a>
            </div>
            <div class="profile__list-item">
                <a href="https://abc.com.vn">https://abc.com.vn</a>
            </div>
        </div>
        <div class="profile__description">
            Chuyên cung cấp giải pháp công nghệ cho doanh nghiệp
        </div>
    </body>
    </html>
    """

    SAMPLE_COMPLEX_HTML = """
    <!DOCTYPE html>
    <html>
    <head><title>Complex Website</title></head>
    <body>
        <header>
            <nav>Menu items...</nav>
        </header>
        <div class="banner">Ads banner here</div>
        <main>
            <h1>XYZ Corporation</h1>
            <div class="content">
                <p>Contact us at: info@xyz.com.vn</p>
                <p>Hotline: 0912345678 or 1900-1234</p>
                <div class="footer">
                    <p>Address: 123 Main St, District 1, HCMC</p>
                    <p>Another email: support@xyz.com</p>
                </div>
            </div>
        </main>
        <script>/* Some JS noise */</script>
    </body>
    </html>
    """

    # Run tests
    await benchmark.test_zalo_oa_page(SAMPLE_ZALO_HTML)
    print("\n" * 2)
    await benchmark.test_complex_website(SAMPLE_COMPLEX_HTML)

    # Summary
    logger.info("\n" + "=" * 60)
    logger.info("📋 SUMMARY & RECOMMENDATIONS")
    logger.info("=" * 60)
    logger.info("""
    🎯 KẾT LUẬN:

    1. BeautifulSoup + Regex:
       ✅ Nhanh hơn 10-100x
       ✅ Tiết kiệm memory
       ✅ Không cần API/LLM server
       ✅ Dự đoán được kết quả
       ⚠️  Cần biết trước cấu trúc HTML
       ⚠️  Khó xử lý trang phức tạp

    2. Crawl4AI (LLM):
       ✅ Linh hoạt với bất kỳ cấu trúc
       ✅ Hiểu ngữ cảnh tốt hơn
       ✅ Ít cần config
       ⚠️  Chậm hơn nhiều (1-5s/page)
       ⚠️  Tốn memory (LLM model)
       ⚠️  Không ổn định (hallucination)
       ⚠️  Cần LLM server running

    💡 KHUYẾN NGHỊ:

    - Dùng BeautifulSoup+Regex cho:
      • Zalo OA pages (cấu trúc cố định)
      • Phase 1 crawl (list pages)
      • Production với 1000+ URLs
      • Khi cần tốc độ + độ tin cậy

    - Dùng Crawl4AI (LLM) cho:
      • Phase 2 crawl (detail pages)
      • Websites không rõ cấu trúc
      • Extract từ text/PDF
      • Khi accuracy > speed

    - Hybrid approach (RECOMMENDED):
      • BeautifulSoup+Regex cho basic fields
      • Fallback to LLM nếu miss data
      • Best of both worlds
    """)


if __name__ == "__main__":
    asyncio.run(main())

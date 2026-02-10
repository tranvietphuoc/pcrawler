"""
Enhanced Extraction Strategies for PCrawler
Supports: lxml, Crawl4AI, BeautifulSoup, Regex
"""

from typing import Dict, Any, List, Optional, Union
from abc import ABC, abstractmethod
from lxml import html as lxml_html
from lxml import etree
import re
import logging

logger = logging.getLogger(__name__)


class BaseExtractor(ABC):
    """Base class for all extractors"""

    def __init__(self, config: Dict[str, Any] = None):
        self.config = config or {}

    @abstractmethod
    async def extract(self, html_content: str, rules: List[Dict[str, Any]]) -> Dict[str, Any]:
        """Extract data from HTML using given rules"""
        pass

    def _clean_text(self, text: str) -> str:
        """Clean extracted text"""
        if not text:
            return ""
        # Remove extra whitespace
        text = re.sub(r'\s+', ' ', text)
        return text.strip()


class LxmlExtractor(BaseExtractor):
    """
    Fast extraction using lxml (XPath & CSS selectors)
    Best for: Production, performance-critical tasks
    """

    async def extract(self, html_content: str, rules: List[Dict[str, Any]]) -> Dict[str, Any]:
        """
        Rules format:
        [
            {
                "name": "company_name",
                "selector": "h1.title",
                "method": "css",  # or "xpath"
                "attr": None,  # or "href", "src", etc.
                "multiple": False,  # True to get all matches
                "regex": None,  # Optional regex to apply to result
            }
        ]
        """
        try:
            tree = lxml_html.fromstring(html_content)
        except Exception as e:
            logger.error(f"Failed to parse HTML with lxml: {e}")
            return {}

        extracted_data = {}

        for rule in rules:
            field_name = rule.get("name")
            selector = rule.get("selector")
            method = rule.get("method", "css").lower()
            attr = rule.get("attr")
            multiple = rule.get("multiple", False)
            regex_pattern = rule.get("regex")

            if not field_name or not selector:
                continue

            try:
                # Get elements
                if method == "css":
                    elements = tree.cssselect(selector)
                else:  # xpath
                    elements = tree.xpath(selector)

                if not elements:
                    continue

                # Extract values
                values = []
                for elem in elements:
                    if isinstance(elem, str):
                        # XPath can return strings directly
                        value = elem
                    elif attr:
                        # Get attribute
                        value = elem.get(attr, "")
                    else:
                        # Get text content
                        value = elem.text_content()

                    value = self._clean_text(value)

                    # Apply regex if specified
                    if regex_pattern and value:
                        match = re.search(regex_pattern, value)
                        if match:
                            value = match.group(1) if match.groups() else match.group(0)

                    if value:
                        values.append(value)

                    if not multiple:
                        break  # Only take first match

                # Store result
                if values:
                    extracted_data[field_name] = values if multiple else values[0]

            except Exception as e:
                logger.error(f"Error extracting {field_name}: {e}")
                continue

        return extracted_data


class Crawl4AIExtractor(BaseExtractor):
    """
    AI-powered extraction using local Llama 8B via LM Studio
    Server: http://192.168.1.101:4321/v1
    """

    async def extract(self, html_content: str, schema: Dict[str, Any]) -> Dict[str, Any]:
        """
        Extract company information using local Llama model via OpenAI-compatible API

        Args:
            html_content: Raw HTML content
            schema: Expected schema with fields to extract

        Returns:
            Extracted data matching the schema
        """
        try:
            from openai import AsyncOpenAI
            import json

            # Initialize OpenAI client pointing to LM Studio server
            client = AsyncOpenAI(
                base_url="http://192.168.1.101:4321/v1",
                api_key="lm-studio"  # Key giả cho đúng format
            )

            # Extract text from HTML (simple clean-up)
            from lxml import html as lxml_html
            try:
                tree = lxml_html.fromstring(html_content)
                # Get text content, remove excessive whitespace
                text_content = tree.text_content()
                text_content = re.sub(r'\s+', ' ', text_content).strip()
                # Limit to first 4000 chars to avoid context limit
                text_content = text_content[:4000]
            except:
                text_content = html_content[:4000]

            # Build field list from schema
            fields = schema.get("fields", [])
            field_names = [f.get("name") for f in fields]
            field_list = ", ".join(field_names)

            # Build prompt (Vietnamese)
            prompt = f"""Trích xuất thông tin công ty từ nội dung web sau.

Các trường cần trích xuất: {field_list}

Nội dung web:
{text_content}

Trả về JSON với các trường đã yêu cầu. Nếu không tìm thấy thông tin, để null."""

            # Call local Llama model via LM Studio
            response = await client.chat.completions.create(
                model="meta-llama-3.1-8b-instruct",
                messages=[
                    {"role": "system", "content": "Bạn là chuyên gia trích xuất dữ liệu. Trả về JSON."},
                    {"role": "user", "content": prompt}
                ],
                response_format={"type": "json_object"},  # Quan trọng để N8N đọc được
                temperature=0.1,
                max_tokens=500
            )

            # Parse response
            extracted_text = response.choices[0].message.content.strip()

            # Parse JSON (response_format đảm bảo valid JSON)
            extracted_data = json.loads(extracted_text)

            logger.info(f"Llama extraction completed: {list(extracted_data.keys())}")
            return extracted_data

        except ImportError:
            logger.error("OpenAI library not installed. Install with: pip install openai")
        except Exception as e:
            logger.error(f"Llama extraction failed: {e}")
            import traceback
            logger.error(traceback.format_exc())

        return {}


class RegexExtractor(BaseExtractor):
    """
    Regex-based extraction
    Best for: Emails, phones, specific patterns
    """

    PATTERNS = {
        'email': r'\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Z|a-z]{2,}\b',
        'phone_vn': r'(?:0|\+84)[0-9]{9,10}',
        'phone_intl': r'\+?[1-9]\d{1,14}',
        'url': r'https?://(?:www\.)?[-a-zA-Z0-9@:%._\+~#=]{1,256}\.[a-zA-Z0-9()]{1,6}\b(?:[-a-zA-Z0-9()@:%_\+.~#?&/=]*)',
    }

    async def extract(self, text: str, patterns: Dict[str, str]) -> Dict[str, Any]:
        """
        Patterns can be:
        - Predefined: {"emails": "email", "phones": "phone_vn"}
        - Custom: {"custom_field": r"your-regex-pattern"}
        """
        extracted_data = {}

        for field_name, pattern_key in patterns.items():
            # Get pattern (predefined or custom)
            if pattern_key in self.PATTERNS:
                pattern = self.PATTERNS[pattern_key]
            else:
                pattern = pattern_key

            # Find all matches
            matches = re.findall(pattern, text)

            if matches:
                # Deduplicate and clean
                unique_matches = list(set(match.strip() for match in matches if match.strip()))
                extracted_data[field_name] = unique_matches

        return extracted_data


class SmartExtractor:
    """
    Unified extractor that automatically chooses best strategy
    """

    def __init__(self):
        self.lxml_extractor = LxmlExtractor()
        self.crawl4ai_extractor = Crawl4AIExtractor()
        self.regex_extractor = RegexExtractor()

    async def extract(
        self,
        html_content: str,
        config: Dict[str, Any]
    ) -> Dict[str, Any]:
        """
        Unified extraction with multiple strategies

        Config format:
        {
            "lxml_rules": [...],  # lxml rules
            "crawl4ai_schema": {...},  # Crawl4AI schema
            "regex_patterns": {...},  # Regex patterns
        }
        """
        results = {}

        # Extract with lxml
        if "lxml_rules" in config:
            lxml_data = await self.lxml_extractor.extract(
                html_content,
                config["lxml_rules"]
            )
            results.update(lxml_data)

        # Extract with Crawl4AI
        if "crawl4ai_schema" in config:
            crawl4ai_data = await self.crawl4ai_extractor.extract(
                html_content,
                config["crawl4ai_schema"]
            )
            results.update(crawl4ai_data)

        # Extract with regex (from HTML or extracted text)
        if "regex_patterns" in config:
            # Try to extract from full HTML first
            regex_data = await self.regex_extractor.extract(
                html_content,
                config["regex_patterns"]
            )
            results.update(regex_data)

        return results

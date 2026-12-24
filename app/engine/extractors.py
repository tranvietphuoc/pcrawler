"""
Enhanced Extraction Strategies for PCrawler
Supports: lxml, LLM (any configured provider), Regex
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


class LlmExtractor(BaseExtractor):
    """
    LLM extraction for the legacy crawl path (use_llm=True), using the default
    connection from Cài đặt → Kết nối LLM (or LLM_* env). Flows use the
    llm_extract node instead.
    """

    async def extract(self, html_content: str, schema: Dict[str, Any]) -> Dict[str, Any]:
        import asyncio

        from app.flow.extract import page_text
        from app.flow.llm import build_prompt, normalize_llm_output
        from app.flow.schema import LlmExtractConfig
        from app.llm.base import GenerationOptions, OutputSpec
        from app.llm.service import (
            UsageTracker, build_client, resolve_connection, save_usage,
        )

        names = [f.get("name") for f in schema.get("fields", []) if f.get("name")]
        if not names:
            return {}
        config = LlmExtractConfig(
            instructions="Trích xuất thông tin công ty từ nội dung web.",
            fields=[{"name": n} for n in names],
        )
        tracker = UsageTracker()
        try:
            resolved = await asyncio.to_thread(resolve_connection, None, None)
            client = build_client(resolved)
            system, user = build_prompt(config, page_text(html_content), "")
            result = await client.complete_json(
                system, user, OutputSpec(fields=names), GenerationOptions()
            )
            tracker.record(resolved, result.model, result.usage, result.cost_usd)
            rows = normalize_llm_output(config, result.data)
            return rows[0] if rows else {}
        except Exception as e:
            logger.error(f"LLM extraction failed: {e}")
            return {}
        finally:
            await asyncio.to_thread(save_usage, "legacy", tracker.summary())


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
        self.llm_extractor = LlmExtractor()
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
            "llm_schema": {...},  # LLM fields ("crawl4ai_schema" accepted for old configs)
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

        llm_schema = config.get("llm_schema") or config.get("crawl4ai_schema")
        if llm_schema:
            results.update(await self.llm_extractor.extract(html_content, llm_schema))

        # Extract with regex (from HTML or extracted text)
        if "regex_patterns" in config:
            # Try to extract from full HTML first
            regex_data = await self.regex_extractor.extract(
                html_content,
                config["regex_patterns"]
            )
            results.update(regex_data)

        return results

"""Field extraction and transforms for extract/follow/paginate nodes (lxml based)."""

import json
import logging
import re
from typing import Dict, List, Optional, Union
from urllib.parse import urljoin

from lxml import html as lxml_html
from lxml.etree import ParserError, XPathError
from cssselect import SelectorError

from app.flow.schema import ExtractConfig, FieldRule, Transform

logger = logging.getLogger(__name__)

Value = Union[str, float, None, List[str]]

_WS_RE = re.compile(r"\s+")
_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
# Vietnamese numbers: 0xx / +84 / 1900 / 1800, with common separators
_PHONE_RE = re.compile(
    r"(?:(?:\+?84\s*\(?0?\d{2,3}\)?|\(?0\d{2,3}\)?|1900|1800)[\s\-.]?(?:\d[\s\-.]?){4,8}\d)"
)
_NUMBER_RE = re.compile(r"-?\d[\d.,]*")
_URL_ATTRS = {"href", "src", "action", "data-src", "data-href"}


class SelectorSyntaxError(ValueError):
    pass


# ------------------------------------------------------------------ JSON paths

_PATH_TOKEN_RE = re.compile(r"\[(\*|\d+)\]|([^.\[\]]+)")


def parse_json_payload(text: str):
    """Return parsed JSON if the payload is a JSON document, else None."""
    stripped = (text or "").lstrip()
    if not stripped or stripped[0] not in "{[":
        return None
    try:
        return json.loads(stripped)
    except ValueError:
        return None


def json_path(data, path: str) -> list:
    """
    Minimal JSON path: dotted keys, [n] index, [*] wildcard.
    "data.items[*].name" -> list of matches (empty if nothing matches).
    """
    path = (path or "").strip().lstrip("$").lstrip(".")
    if not path:
        return [data]
    tokens = []
    pos = 0
    for m in _PATH_TOKEN_RE.finditer(path):
        gap = path[pos:m.start()]
        if gap not in ("", "."):
            raise SelectorSyntaxError(f"Invalid JSON path {path!r}")
        tokens.append(m.group(1) if m.group(1) is not None else m.group(2))
        pos = m.end()
    if path[pos:]:
        raise SelectorSyntaxError(f"Invalid JSON path {path!r}")

    current = [data]
    for token in tokens:
        nxt = []
        for node in current:
            if token == "*":
                if isinstance(node, list):
                    nxt.extend(node)
                elif isinstance(node, dict):
                    nxt.extend(node.values())
            elif token.isdigit() and isinstance(node, list):
                idx = int(token)
                if idx < len(node):
                    nxt.append(node[idx])
            elif isinstance(node, dict) and token in node:
                nxt.append(node[token])
        current = nxt
    return current


def _json_scalar(value) -> str:
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False)
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def parse_html(html: str):
    try:
        return lxml_html.fromstring(html or "<html></html>")
    except (ParserError, ValueError):
        return lxml_html.fromstring("<html></html>")


def _normalize(text: str) -> str:
    return _WS_RE.sub(" ", text or "").strip()


def select(root, selector: str, kind: str = "css") -> list:
    try:
        if kind == "xpath":
            return root.xpath(selector)
        return root.cssselect(selector)
    except (SelectorError, XPathError) as e:
        raise SelectorSyntaxError(f"Invalid {kind} selector {selector!r}: {e}") from e


def _element_value(el, attr: Optional[str], base_url: str) -> str:
    if isinstance(el, str):  # xpath text()/@attr results
        return _normalize(el)
    if attr in (None, "", "text"):
        return _normalize(el.text_content())
    if attr == "html":
        inner = (el.text or "") + "".join(
            lxml_html.tostring(child, encoding="unicode") for child in el
        )
        return inner.strip()
    value = (el.get(attr) or "").strip()
    if value and attr in _URL_ATTRS:
        value = urljoin(base_url, value)
    return value


def _apply_one(t: Transform, value: str, base_url: str) -> Value:
    if t.type == "trim":
        return value.strip()
    if t.type == "lower":
        return value.lower()
    if t.type == "upper":
        return value.upper()
    if t.type == "absolute_url":
        return urljoin(base_url, value) if value else value
    if t.type == "regex":
        m = re.search(t.pattern or "", value)
        if not m:
            return None
        return m.group(t.group) if t.group <= len(m.groups()) else m.group(0)
    if t.type == "replace":
        return re.sub(t.pattern or "", t.replacement, value)
    if t.type == "number":
        m = _NUMBER_RE.search(value)
        if not m:
            return None
        digits = m.group(0)
        # "1.234.567" / "1,234,567" → thousands separators; "12.5" → decimal
        if digits.count(".") + digits.count(",") > 1 or re.search(r"[.,]\d{3}$", digits):
            digits = re.sub(r"[.,]", "", digits)
        return float(digits.replace(",", "."))
    return value


def apply_transforms(value: Value, transforms: List[Transform], base_url: str) -> Value:
    for t in transforms:
        if t.type == "default":
            if value in (None, "", []):
                value = t.value
            continue
        if t.type == "first":
            value = value[0] if isinstance(value, list) and value else value
            continue
        if t.type == "join":
            value = t.separator.join(str(v) for v in value) if isinstance(value, list) else value
            continue
        if value is None:
            continue
        if isinstance(value, list):
            mapped = [_apply_one(t, str(v), base_url) for v in value]
            value = [v for v in mapped if v not in (None, "")]
        else:
            value = _apply_one(t, str(value), base_url)
    return value


def extract_field(scope, page_text: str, rule: FieldRule, base_url: str) -> Value:
    if rule.kind in ("css", "xpath") and isinstance(scope, (dict, list)):
        raise SelectorSyntaxError(
            f"field '{rule.name}' uses a {rule.kind} selector but the page is JSON; use kind=json"
        )
    if rule.kind in ("css", "xpath"):
        values = [
            v for v in (_element_value(el, rule.attr, base_url)
                        for el in select(scope, rule.selector, rule.kind)) if v
        ]
    elif rule.kind == "json":
        if not isinstance(scope, (dict, list)):
            raise SelectorSyntaxError(
                f"field '{rule.name}' uses kind=json but the page is not JSON"
            )
        values = [_json_scalar(v) for v in json_path(scope, rule.selector) if v is not None]
        values = [v for v in values if v != ""]
    elif rule.kind == "regex":
        try:
            pattern = re.compile(rule.selector)
        except re.error as e:
            raise SelectorSyntaxError(f"Invalid regex {rule.selector!r}: {e}") from e
        values = [m.group(1) if pattern.groups else m.group(0) for m in pattern.finditer(page_text)]
    elif rule.kind == "emails":
        values = _EMAIL_RE.findall(page_text)
    else:  # phones
        values = [_normalize(p) for p in _PHONE_RE.findall(page_text)]

    if rule.kind in ("regex", "emails", "phones"):
        values = list(dict.fromkeys(values))  # dedupe, keep order

    value: Value = values if rule.multiple else (values[0] if values else None)
    return apply_transforms(value, rule.transforms, base_url)


def extract_records(html: str, config: ExtractConfig, base_url: str) -> List[Dict[str, Value]]:
    """One record per page, or one per `item_selector` match. Required-empty records are dropped."""
    data = parse_json_payload(html)
    if data is not None:
        scopes = json_path(data, config.item_path) if config.item_path else [data]
    else:
        root = parse_html(html)
        scopes = select(root, config.item_selector) if config.item_selector else [root]

    records = []
    for scope in scopes:
        # Text-based kinds look at the item when scoped, the whole page otherwise
        if data is not None:
            text = _json_scalar(scope)
        else:
            text = _normalize(scope.text_content()) if hasattr(scope, "text_content") else ""
        record: Dict[str, Value] = {}
        for rule in config.fields:
            record[rule.name] = extract_field(scope, text, rule, base_url)
        if any(r.required and record.get(r.name) in (None, "", []) for r in config.fields):
            continue
        records.append(record)
    return records


def extract_links(html: str, selector: str, base_url: str) -> List[str]:
    """CSS/XPath links for HTML pages; `selector` is a JSON path for JSON payloads."""
    data = parse_json_payload(html)
    if data is not None:
        urls = [v for v in json_path(data, selector) if isinstance(v, str) and v]
        return list(dict.fromkeys(urljoin(base_url, u) for u in urls))
    root = parse_html(html)
    links = []
    for el in select(root, selector):
        href = el.get("href") if not isinstance(el, str) else el
        if href and not href.startswith(("javascript:", "mailto:", "tel:", "#")):
            links.append(urljoin(base_url, href.strip()))
    return list(dict.fromkeys(links))


def visible_text_length(html: str) -> int:
    root = parse_html(html)
    for bad in root.xpath("//script|//style|//noscript"):
        bad.drop_tree()
    return len(_normalize(root.text_content()))


def page_text(html: str) -> str:
    """Readable text for LLMs: JSON as-is, HTML without scripts/styles."""
    if parse_json_payload(html) is not None:
        return html
    root = parse_html(html)
    for bad in root.xpath("//script|//style|//noscript|//svg"):
        bad.drop_tree()
    return _normalize(root.text_content())

"""Prompt building and output normalization for llm_extract nodes (provider-agnostic)."""

import json
from typing import Dict, List, Optional

from app.flow.schema import LlmExtractConfig


def build_prompt(config: LlmExtractConfig, page_text: str, url: str) -> tuple:
    fields = "\n".join(f'- "{f.name}": {f.description or "(no description)"}' for f in config.fields)
    shape = (
        '{"items": [ {<fields>}, ... ]} — one object per entry found on the page'
        if config.multiple
        else "{<fields>}"
    )
    system = (
        "You extract structured data from web pages. Reply with a single JSON object only. "
        "Use null for anything not present on the page; never invent values."
    )
    user = (
        f"URL: {url}\n"
        f"{config.instructions.strip()}\n\n"
        f"Fields:\n{fields}\n\n"
        f"Return JSON shaped as: {shape}\n\n"
        f"Page text:\n{page_text[: config.max_chars]}"
    )
    return system, user


def normalize_llm_output(config: LlmExtractConfig, data: dict) -> List[Dict[str, object]]:
    """Keep only requested fields; coerce nested values to JSON strings for storage."""
    names = [f.name for f in config.fields]
    rows = data.get("items", []) if config.multiple else [data]
    if not isinstance(rows, list):
        return []
    out = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        record: Dict[str, Optional[object]] = {}
        for name in names:
            value = row.get(name)
            if isinstance(value, (dict, list)):
                value = json.dumps(value, ensure_ascii=False)
            record[name] = value
        if any(v not in (None, "") for v in record.values()):
            out.append(record)
    return out

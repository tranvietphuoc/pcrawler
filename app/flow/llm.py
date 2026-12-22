"""LLM extraction via any OpenAI-compatible endpoint (OpenAI, LM Studio, vLLM, Ollama...)."""

import asyncio
import json
import os
from typing import Dict, List, Optional, Protocol

from app.flow.schema import LlmExtractConfig

LLM_BASE_URL = os.getenv("LLM_BASE_URL")  # unset = api.openai.com
LLM_API_KEY = os.getenv("LLM_API_KEY", "not-needed")
LLM_MODEL = os.getenv("LLM_MODEL")
LLM_MAX_CONCURRENCY = int(os.getenv("LLM_MAX_CONCURRENCY", "2"))
LLM_TIMEOUT_S = float(os.getenv("LLM_TIMEOUT_S", "120"))


def llm_enabled() -> bool:
    return bool(LLM_MODEL)


class LlmClient(Protocol):
    async def complete_json(self, system: str, user: str) -> dict: ...


class OpenAICompatibleLlm:
    def __init__(self):
        from openai import AsyncOpenAI

        if not LLM_MODEL:
            raise RuntimeError("LLM is not configured: set LLM_MODEL (and LLM_BASE_URL for local servers)")
        self._client = AsyncOpenAI(base_url=LLM_BASE_URL, api_key=LLM_API_KEY, timeout=LLM_TIMEOUT_S)
        self._semaphore = asyncio.Semaphore(LLM_MAX_CONCURRENCY)

    async def complete_json(self, system: str, user: str) -> dict:
        async with self._semaphore:
            response = await self._client.chat.completions.create(
                model=LLM_MODEL,
                messages=[{"role": "system", "content": system}, {"role": "user", "content": user}],
                response_format={"type": "json_object"},
                temperature=0,
            )
        content = response.choices[0].message.content or "{}"
        return json.loads(content)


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

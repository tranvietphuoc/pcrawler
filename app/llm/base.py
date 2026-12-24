"""Common types for LLM adapters."""

import json
import re
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Protocol


@dataclass
class TokenUsage:
    input_tokens: int = 0
    output_tokens: int = 0
    cache_read_tokens: int = 0
    cache_write_tokens: int = 0

    def add(self, other: "TokenUsage") -> None:
        self.input_tokens += other.input_tokens
        self.output_tokens += other.output_tokens
        self.cache_read_tokens += other.cache_read_tokens
        self.cache_write_tokens += other.cache_write_tokens


@dataclass
class LlmResult:
    data: dict
    usage: TokenUsage
    model: str  # model that actually served the request
    # Billed cost as reported by the provider in the response (OpenRouter, xAI).
    # None when the provider doesn't report it: we never estimate from price lists.
    cost_usd: Optional[float] = None


@dataclass
class OutputSpec:
    """Expected JSON shape: field names; `multiple` wraps them in {"items": [...]}."""

    fields: List[str]
    multiple: bool = False


@dataclass
class GenerationOptions:
    max_output_tokens: int = 16000
    temperature: Optional[float] = None  # ignored by models that reject sampling params
    effort: Optional[str] = None  # Anthropic output_config.effort
    extra: Dict[str, object] = field(default_factory=dict)


class LlmClient(Protocol):
    provider: str

    async def complete_json(
        self, system: str, user: str, spec: OutputSpec, options: GenerationOptions
    ) -> LlmResult: ...

    async def list_models(self) -> List[str]: ...


class LlmResponseError(RuntimeError):
    pass


_FENCE_RE = re.compile(r"^```(?:json)?\s*|\s*```$", re.MULTILINE)


def parse_json_text(text: str) -> dict:
    """Parse model text as JSON, tolerating ``` fences and leading prose."""
    cleaned = _FENCE_RE.sub("", (text or "").strip())
    try:
        value = json.loads(cleaned)
    except ValueError:
        start, end = cleaned.find("{"), cleaned.rfind("}")
        if start < 0 or end <= start:
            raise LlmResponseError(f"Model did not return JSON: {text[:200]!r}") from None
        value = json.loads(cleaned[start : end + 1])
    if not isinstance(value, dict):
        raise LlmResponseError("Model returned JSON that is not an object")
    return value


def json_schema_for(spec: OutputSpec) -> dict:
    """Strict JSON schema: every field required, value string/number/bool/list or null."""
    value_schema = {
        "anyOf": [
            {"type": "string"}, {"type": "number"}, {"type": "boolean"},
            {"type": "array", "items": {"type": "string"}}, {"type": "null"},
        ]
    }
    obj = {
        "type": "object",
        "properties": {name: value_schema for name in spec.fields},
        "required": list(spec.fields),
        "additionalProperties": False,
    }
    if not spec.multiple:
        return obj
    return {
        "type": "object",
        "properties": {"items": {"type": "array", "items": obj}},
        "required": ["items"],
        "additionalProperties": False,
    }

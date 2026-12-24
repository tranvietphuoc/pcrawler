"""Adapter for Claude via the official Anthropic SDK (structured outputs + usage)."""

import json
from typing import List, Optional

from app.llm.base import (
    GenerationOptions,
    LlmResponseError,
    LlmResult,
    OutputSpec,
    TokenUsage,
    json_schema_for,
)

TIMEOUT_S = 300
# Models that accept the server-side refusal fallback in its "default" form:
# a policy decline is re-run on a fallback model inside the same request.
FALLBACK_MODELS = {"claude-fable-5-1", "claude-opus-5-5", "claude-opus-5", "claude-sonnet-5-5"}
FALLBACK_BETA = "server-side-fallback-2026-07-01"


class AnthropicClient:
    provider = "anthropic"

    def __init__(self, api_key: Optional[str], base_url: Optional[str], model: str):
        from anthropic import AsyncAnthropic

        self.model = model
        # api_key=None lets the SDK resolve ANTHROPIC_API_KEY / `ant auth login` profiles
        self._client = AsyncAnthropic(api_key=api_key, base_url=base_url, timeout=TIMEOUT_S)

    async def complete_json(
        self, system: str, user: str, spec: OutputSpec, options: GenerationOptions
    ) -> LlmResult:
        output_config: dict = {"format": {"type": "json_schema", "schema": json_schema_for(spec)}}
        if options.effort:
            output_config["effort"] = options.effort
        request = dict(
            model=self.model,
            max_tokens=options.max_output_tokens,
            system=system,
            messages=[{"role": "user", "content": user}],
            output_config=output_config,
        )
        # Sampling params are rejected (400) by current Claude models: never sent.
        if self.model in FALLBACK_MODELS:
            response = await self._client.beta.messages.create(
                **request, betas=[FALLBACK_BETA], fallbacks="default"
            )
        else:
            response = await self._client.messages.create(**request)

        if response.stop_reason == "refusal":
            details = getattr(response, "stop_details", None)
            category = getattr(details, "category", None) if details else None
            raise LlmResponseError(f"Claude declined the request (category: {category})")
        if response.stop_reason == "max_tokens":
            raise LlmResponseError("Output hit max_output_tokens; raise it on the node")

        text = next((b.text for b in response.content if b.type == "text"), "")
        u = response.usage
        usage = TokenUsage(
            input_tokens=u.input_tokens or 0,
            output_tokens=u.output_tokens or 0,
            cache_read_tokens=u.cache_read_input_tokens or 0,
            cache_write_tokens=u.cache_creation_input_tokens or 0,
        )
        # output_config.format guarantees the text block is valid JSON
        return LlmResult(data=json.loads(text), usage=usage, model=response.model)

    async def list_models(self) -> List[str]:
        return sorted([m.id async for m in self._client.models.list()])

"""Adapter for OpenAI and every provider exposing the OpenAI Chat Completions API
(xAI Grok, Gemini, Groq, DeepSeek, OpenRouter, Ollama, LM Studio, vLLM...)."""

from typing import List, Optional

from app.llm.base import GenerationOptions, LlmResult, OutputSpec, TokenUsage, parse_json_text

TIMEOUT_S = 120
XAI_TICKS_PER_USD = 10_000_000_000  # xAI usage.cost_in_usd_ticks


def reported_cost(usage) -> Optional[float]:
    """Cost the provider put in the response usage, if any (fields are provider extras)."""
    if usage is None:
        return None
    cost = getattr(usage, "cost", None)  # OpenRouter: USD
    if isinstance(cost, (int, float)):
        return float(cost)
    ticks = getattr(usage, "cost_in_usd_ticks", None)  # xAI
    if isinstance(ticks, (int, float)):
        return ticks / XAI_TICKS_PER_USD
    return None


class OpenAICompatibleClient:
    def __init__(self, provider: str, api_key: Optional[str], base_url: Optional[str],
                 model: str, json_mode: bool = True):
        from openai import AsyncOpenAI

        self.provider = provider
        self.model = model
        self.json_mode = json_mode
        # Local servers ignore the key but the SDK requires a non-empty value
        self._client = AsyncOpenAI(api_key=api_key or "not-needed", base_url=base_url, timeout=TIMEOUT_S)

    async def complete_json(
        self, system: str, user: str, spec: OutputSpec, options: GenerationOptions
    ) -> LlmResult:
        from openai import BadRequestError

        shape = '{"items": [...]}' if spec.multiple else "a single JSON object"
        messages = [
            {"role": "system", "content": f"{system}\nRespond with {shape} only."},
            {"role": "user", "content": user},
        ]
        kwargs = {"model": self.model, "messages": messages, "max_tokens": options.max_output_tokens}
        if options.temperature is not None:
            kwargs["temperature"] = options.temperature
        if self.json_mode:
            kwargs["response_format"] = {"type": "json_object"}
        try:
            response = await self._client.chat.completions.create(**kwargs)
        except BadRequestError as e:
            # Some servers/models reject response_format or max_tokens: retry plainly
            if "response_format" not in str(e) and "max_tokens" not in str(e):
                raise
            kwargs.pop("response_format", None)
            if "max_tokens" in str(e):
                kwargs["max_completion_tokens"] = kwargs.pop("max_tokens")
            response = await self._client.chat.completions.create(**kwargs)

        usage = TokenUsage()
        if response.usage:
            usage.input_tokens = response.usage.prompt_tokens or 0
            usage.output_tokens = response.usage.completion_tokens or 0
            details = getattr(response.usage, "prompt_tokens_details", None)
            usage.cache_read_tokens = getattr(details, "cached_tokens", 0) or 0
        text = response.choices[0].message.content if response.choices else ""
        return LlmResult(
            data=parse_json_text(text or ""),
            usage=usage,
            model=response.model or self.model,
            cost_usd=reported_cost(response.usage),
        )

    async def list_models(self) -> List[str]:
        page = await self._client.models.list()
        return sorted(m.id for m in page.data)

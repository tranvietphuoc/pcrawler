"""
Supported providers. Most expose an OpenAI-compatible Chat Completions API;
Anthropic uses its own SDK. Base URLs are defaults the user can override.
"""

from dataclasses import asdict, dataclass
from typing import Dict, List, Literal, Optional

AdapterKind = Literal["openai_compatible", "anthropic"]


@dataclass(frozen=True)
class ProviderInfo:
    key: str
    label: str
    adapter: AdapterKind
    default_base_url: Optional[str]
    needs_api_key: bool
    # JSON mode via response_format={"type": "json_object"} (else prompt-only JSON)
    json_mode: bool = True
    # Billed cost returned in each response's usage (no price lists are kept)
    reports_cost: bool = False


PROVIDERS: Dict[str, ProviderInfo] = {
    p.key: p
    for p in [
        ProviderInfo("openai", "OpenAI", "openai_compatible", None, True),
        ProviderInfo("anthropic", "Anthropic (Claude)", "anthropic", None, True),
        ProviderInfo("xai", "xAI (Grok)", "openai_compatible", "https://api.x.ai/v1", True,
                     reports_cost=True),
        ProviderInfo("gemini", "Google Gemini", "openai_compatible",
                     "https://generativelanguage.googleapis.com/v1beta/openai/", True),
        ProviderInfo("groq", "Groq", "openai_compatible", "https://api.groq.com/openai/v1", True),
        ProviderInfo("deepseek", "DeepSeek", "openai_compatible", "https://api.deepseek.com/v1", True),
        ProviderInfo("openrouter", "OpenRouter", "openai_compatible", "https://openrouter.ai/api/v1", True,
                     reports_cost=True),
        ProviderInfo("ollama", "Ollama (local)", "openai_compatible", "http://localhost:11434/v1", False),
        ProviderInfo("lmstudio", "LM Studio (local)", "openai_compatible", "http://localhost:1234/v1", False),
        ProviderInfo("custom", "OpenAI-compatible (custom)", "openai_compatible", None, False),
    ]
}


def provider_list() -> List[dict]:
    return [asdict(p) for p in PROVIDERS.values()]

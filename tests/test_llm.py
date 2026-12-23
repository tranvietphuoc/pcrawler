"""LLM connections (encrypted keys), adapters' request shape, usage & cost tracking."""

import asyncio
import os
import tempfile
from types import SimpleNamespace

_tmp = tempfile.mkdtemp()
os.environ.setdefault("DATABASE_URL", f"sqlite:///{_tmp}/llm.db")
os.environ["PCRAWLER_SECRET_KEY_FILE"] = os.path.join(_tmp, ".secret_key")

import pytest  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

from app.llm.base import GenerationOptions, OutputSpec, TokenUsage, json_schema_for, parse_json_text  # noqa: E402


@pytest.fixture(scope="module")
def client():
    from app.api.main import app
    from app.database.models import LlmConnection, LlmUsage, SessionLocal, init_db

    init_db()
    with SessionLocal() as db:
        db.query(LlmConnection).delete()
        db.query(LlmUsage).delete()
        db.commit()
    return TestClient(app)


# ------------------------------------------------------------------ crypto


def test_encrypt_roundtrip_and_key_file_permissions():
    from app.llm import crypto

    token = crypto.encrypt("sk-secret-123456")
    assert "sk-secret" not in token and crypto.decrypt(token) == "sk-secret-123456"
    if not os.getenv("PCRAWLER_SECRET_KEY"):
        assert oct(os.stat(crypto.SECRET_KEY_FILE).st_mode & 0o777) == "0o600"
    assert crypto.mask("sk-ant-api03-abcdef1234") == "sk-…1234"


# --------------------------------------------------------- connections API


def test_connection_api_never_returns_key(client):
    body = {"name": "Claude", "provider": "anthropic", "api_key": "sk-ant-SECRET-9999",
            "default_model": "claude-opus-5-5"}
    created = client.post("/llm/connections", json=body).json()
    assert created["has_api_key"] and created["is_default"]  # first one becomes default
    assert created["reports_cost"] is False and "prices" not in created
    assert "SECRET" not in str(created) and created["api_key_hint"] == "sk-…9999"
    assert "SECRET" not in client.get("/llm/connections").text

    from app.database.models import LlmConnection, SessionLocal
    from app.llm.service import resolve_connection

    with SessionLocal() as db:
        raw = db.get(LlmConnection, created["id"]).api_key_encrypted
    assert "SECRET" not in raw
    assert resolve_connection(created["id"], None).api_key == "sk-ant-SECRET-9999"

    # update without api_key keeps it; "" removes it
    upd = {**body, "api_key": None, "name": "Claude 2"}
    assert client.put(f"/llm/connections/{created['id']}", json=upd).json()["has_api_key"]
    second = client.post("/llm/connections", json={"name": "Grok", "provider": "xai", "api_key": "xai-1",
                                                   "is_default": True}).json()
    conns = {c["id"]: c for c in client.get("/llm/connections").json()}
    assert conns[second["id"]]["is_default"] and not conns[created["id"]]["is_default"]
    cleared = client.put(f"/llm/connections/{second['id']}", json={"name": "Grok", "provider": "xai", "api_key": ""})
    assert cleared.json()["has_api_key"] is False

    assert client.post("/llm/connections", json={"name": "x", "provider": "nope"}).status_code == 422
    providers = {p["key"] for p in client.get("/llm/providers").json()}
    assert {"openai", "anthropic", "xai", "ollama", "gemini", "groq"} <= providers


def test_test_endpoint_reports_errors(client, monkeypatch):
    import app.api.routers.llm as llm_router

    class Ok:
        async def list_models(self):
            return ["m1", "m2"]

    class Bad:
        async def list_models(self):
            raise PermissionError("401 invalid key")

    monkeypatch.setattr(llm_router, "build_client", lambda resolved: Ok())
    assert client.post("/llm/test", json={"provider": "ollama"}).json() == {"ok": True, "models": ["m1", "m2"], "error": None}
    monkeypatch.setattr(llm_router, "build_client", lambda resolved: Bad())
    r = client.post("/llm/test", json={"provider": "openai", "api_key": "k"}).json()
    assert r["ok"] is False and "invalid key" in r["error"]


# ------------------------------------------------------------- cost/usage


def test_cost_only_when_provider_reports_it():
    from app.llm.openai_compatible import reported_cost
    from app.llm.service import ResolvedConnection, UsageTracker

    assert reported_cost(SimpleNamespace(cost=0.0012)) == 0.0012  # OpenRouter (USD)
    assert reported_cost(SimpleNamespace(cost_in_usd_ticks=158500)) == 158500 / 1e10  # xAI
    assert reported_cost(SimpleNamespace(prompt_tokens=1)) is None  # OpenAI, Groq...

    resolved = ResolvedConnection(1, "openrouter", None, None, "m")
    tracker = UsageTracker()
    tracker.record(resolved, "m", TokenUsage(10, 5), 0.001)
    tracker.record(resolved, "m", TokenUsage(10, 5), 0.002)
    assert tracker.summary()[0]["cost_usd"] == 0.003
    tracker.record(resolved, "m", TokenUsage(10, 5), None)  # one call without cost
    assert tracker.summary()[0]["cost_usd"] is None  # never a partial/estimated total


def test_engine_tracks_usage_and_report(client):
    from app.flow.engine import FlowEngine
    from app.flow.schema import FlowDefinition
    from app.llm.base import LlmResult
    from app.llm.service import ResolvedConnection, UsageTracker, save_usage
    from tests.test_flow_engine import FakeFetcher

    class FakeLlm:
        provider = "test"

        async def complete_json(self, system, user, spec, options):
            assert spec.fields == ["company"] and options.max_output_tokens == 16000
            return LlmResult({"company": "ACME"}, TokenUsage(1000, 200), "served-model")

    flow = FlowDefinition.model_validate({
        "nodes": [
            {"id": "s", "type": "start", "config": {"urls": ["https://s.test/1", "https://s.test/2"]}},
            {"id": "f", "type": "fetch", "config": {}},
            {"id": "l", "type": "llm_extract", "config": {"fields": [{"name": "company"}]}},
        ],
        "edges": [{"source": "s", "target": "f"}, {"source": "f", "target": "l"}],
    })
    pages = {"https://s.test/1": "<p>a</p>", "https://s.test/2": "<p>b</p>"}
    result = asyncio.run(FlowEngine(flow, FakeFetcher(pages), llm=FakeLlm()).run())
    assert result.llm_usage == [{
        "connection_id": None, "provider": "test", "model": "served-model", "calls": 2, "errors": 0,
        "input_tokens": 2000, "output_tokens": 400, "cache_read_tokens": 0, "cache_write_tokens": 0,
        "cost_usd": None,
    }]

    tracker = UsageTracker()
    tracker.record(ResolvedConnection(7, "xai", None, None, "grok-4"), "grok-4", TokenUsage(500_000, 100_000), 1.25)
    tracker.record(ResolvedConnection(8, "anthropic", None, None, "claude-opus-5-5"), "claude-opus-5-5",
                   TokenUsage(1000, 10))
    save_usage("run", tracker.summary(), flow_id=42, execution_id="exec-42")
    report = client.get("/llm/usage", params={"flow_id": 42}).json()
    assert report["totals"]["cost_usd"] == 1.25 and report["totals"]["input_tokens"] == 501_000
    assert report["totals"]["rows_without_cost"] == 1
    assert {m["model"] for m in report["by_model"]} == {"grok-4", "claude-opus-5-5"}


# ---------------------------------------------------------------- adapters


def test_json_helpers():
    assert parse_json_text('```json\n{"a": 1}\n```') == {"a": 1}
    assert parse_json_text('Sure! {"a": 2} hope this helps') == {"a": 2}
    schema = json_schema_for(OutputSpec(["a", "b"], multiple=True))
    item = schema["properties"]["items"]["items"]
    assert item["required"] == ["a", "b"] and item["additionalProperties"] is False


def _anthropic_response(text, stop="end_turn"):
    usage = SimpleNamespace(input_tokens=10, output_tokens=5, cache_read_input_tokens=3,
                            cache_creation_input_tokens=0)
    return SimpleNamespace(stop_reason=stop, stop_details=None, model="claude-opus-5-5",
                           content=[SimpleNamespace(type="thinking"), SimpleNamespace(type="text", text=text)],
                           usage=usage)


def test_anthropic_adapter_request_shape():
    from app.llm.anthropic_client import AnthropicClient

    calls = {}

    async def beta_create(**kw):
        calls["beta"] = kw
        return _anthropic_response('{"company": "ACME"}')

    async def create(**kw):
        calls["plain"] = kw
        return _anthropic_response('{"company": "X"}')

    c = AnthropicClient("sk-test", None, "claude-opus-5-5")
    c._client = SimpleNamespace(beta=SimpleNamespace(messages=SimpleNamespace(create=beta_create)),
                                messages=SimpleNamespace(create=create))
    out = asyncio.run(c.complete_json("sys", "user", OutputSpec(["company"]),
                                      GenerationOptions(temperature=0.3, effort="low")))
    kw = calls["beta"]
    assert kw["fallbacks"] == "default" and kw["betas"] == ["server-side-fallback-2026-07-01"]
    assert kw["output_config"]["format"]["type"] == "json_schema" and kw["output_config"]["effort"] == "low"
    assert "temperature" not in kw  # rejected by current Claude models
    assert out.data == {"company": "ACME"} and out.usage.cache_read_tokens == 3

    c.model = "claude-haiku-4-5"  # not a fallback-capable model -> plain endpoint
    asyncio.run(c.complete_json("s", "u", OutputSpec(["company"]), GenerationOptions()))
    assert "fallbacks" not in calls["plain"]

    async def refused(**kw):
        return _anthropic_response("", stop="refusal")

    c._client.messages.create = refused
    with pytest.raises(Exception, match="declined"):
        asyncio.run(c.complete_json("s", "u", OutputSpec(["company"]), GenerationOptions()))


def test_openai_compatible_falls_back_when_json_mode_unsupported():
    import httpx
    from openai import BadRequestError

    from app.llm.openai_compatible import OpenAICompatibleClient

    seen = []

    async def create(**kw):
        seen.append(kw)
        if "response_format" in kw:
            req = httpx.Request("POST", "http://x")
            raise BadRequestError("response_format not supported", response=httpx.Response(400, request=req), body=None)
        msg = SimpleNamespace(content='```json\n{"company": "Grok Inc"}\n```')
        return SimpleNamespace(choices=[SimpleNamespace(message=msg)], model="grok-4",
                               usage=SimpleNamespace(prompt_tokens=7, completion_tokens=3, prompt_tokens_details=None,
                                                     cost_in_usd_ticks=70_000_000))

    c = OpenAICompatibleClient("xai", "k", "https://api.x.ai/v1", "grok-4")
    c._client = SimpleNamespace(chat=SimpleNamespace(completions=SimpleNamespace(create=create)))
    out = asyncio.run(c.complete_json("s", "u", OutputSpec(["company"]), GenerationOptions(temperature=0)))
    assert out.data == {"company": "Grok Inc"} and out.usage.input_tokens == 7
    assert out.cost_usd == 0.007
    assert "response_format" in seen[0] and "response_format" not in seen[1] and seen[1]["temperature"] == 0

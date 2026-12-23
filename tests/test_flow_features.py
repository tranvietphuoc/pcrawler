"""Session/secrets, LLM node, notifications, SSRF-safe redirects."""

import asyncio
import os
import tempfile

os.environ.setdefault("DATABASE_URL", f"sqlite:///{tempfile.mkdtemp()}/f.db")

from unittest.mock import patch  # noqa: E402

import httpx  # noqa: E402
import pytest  # noqa: E402

from app.flow import fetcher as fetcher_mod  # noqa: E402
from app.flow.engine import FlowEngine  # noqa: E402
from app.flow.fetcher import EngineFetcher, SessionState  # noqa: E402
from app.flow.llm import normalize_llm_output  # noqa: E402
from app.flow.notify import events_for  # noqa: E402
from app.flow.schema import FetchConfig, FlowDefinition, LlmExtractConfig, SessionConfig  # noqa: E402
from app.flow.secrets import MissingSecretError, available_secret_names, resolve_secrets  # noqa: E402
from tests.test_flow_engine import FakeFetcher  # noqa: E402


# ------------------------------------------------------------------ secrets


def test_secret_placeholders(monkeypatch):
    monkeypatch.setenv("FLOW_SECRET_SHOP_PASS", "s3cret")
    assert resolve_secrets("pw={{secret:SHOP_PASS}}") == "pw=s3cret"
    assert "SHOP_PASS" in available_secret_names()
    with pytest.raises(MissingSecretError):
        resolve_secrets("{{ secret:NOPE }}")


def test_cookie_header_domain_and_path_matching():
    state = SessionState(cookies=[
        {"name": "a", "value": "1", "domain": ".shop.vn", "path": "/"},
        {"name": "b", "value": "2", "domain": "api.shop.vn", "path": "/v1"},
        {"name": "c", "value": "3", "domain": "other.vn", "path": "/"},
    ])
    assert state.cookie_header("https://www.shop.vn/x") == "a=1"
    assert state.cookie_header("https://api.shop.vn/v1/items") == "a=1; b=2"
    assert state.cookie_header("https://evilshop.vn/") is None


def test_session_requires_login_url_for_actions():
    with pytest.raises(ValueError):
        SessionConfig(actions=[{"type": "click", "selector": "#go"}])


# ------------------------------------------------- static fetch: cookies + SSRF


def _mock_client(handler):
    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))

    async def _get():
        return client

    return patch("app.engine.crawl._get_httpx_client", _get)


async def _public(url):
    if "internal" in url:
        raise fetcher_mod.BlockedURLError(f"blocked {url}")


def test_static_fetch_sends_session_and_blocks_redirect_to_internal(monkeypatch):
    monkeypatch.setattr(fetcher_mod, "ensure_public_url", _public)
    seen = []

    def handler(request: httpx.Request):
        seen.append((str(request.url), request.headers.get("cookie"), request.headers.get("x-token")))
        if request.url.path == "/start":
            return httpx.Response(302, headers={"location": "/next"})
        if request.url.path == "/next":
            return httpx.Response(302, headers={"location": "http://internal.local/admin"})
        return httpx.Response(200, text="<html>ok</html>")

    f = EngineFetcher(polite=False, session=SessionState(
        cookies=[{"name": "sid", "value": "xyz", "domain": "site.test", "path": "/"}],
        headers={"X-Token": "t"},
    ))
    cfg = FetchConfig(render="static", respect_robots=False)
    with _mock_client(handler):
        with pytest.raises(fetcher_mod.BlockedURLError):
            asyncio.run(f.fetch("https://site.test/start", cfg))
    # internal hop was never requested; session sent on public hops
    assert [u for u, _, _ in seen] == ["https://site.test/start", "https://site.test/next"]
    assert all(c == "sid=xyz" and t == "t" for _, c, t in seen)


def test_static_fetch_follows_public_redirects(monkeypatch):
    monkeypatch.setattr(fetcher_mod, "ensure_public_url", _public)

    def handler(request):
        if request.url.path == "/a":
            return httpx.Response(301, headers={"location": "/b"})
        return httpx.Response(200, text="<p>final</p>")

    with _mock_client(handler):
        result = asyncio.run(EngineFetcher(polite=False).fetch(
            "https://site.test/a", FetchConfig(render="static", respect_robots=False)))
    assert result.final_url == "https://site.test/b" and "final" in result.html


def test_engine_calls_prepare_session_before_fetching():
    calls = []

    class SessionFetcher(FakeFetcher):
        async def prepare_session(self, config):
            calls.append("login")

        async def fetch(self, url, config):
            calls.append("fetch")
            return await super().fetch(url, config)

    flow = FlowDefinition.model_validate({
        "settings": {"session": {"headers": {"Authorization": "Bearer {{secret:X}}"}}},
        "nodes": [
            {"id": "s", "type": "start", "config": {"urls": ["https://s.test/p/1"]}},
            {"id": "f", "type": "fetch", "config": {}},
        ],
        "edges": [{"source": "s", "target": "f"}],
    })
    asyncio.run(FlowEngine(flow, SessionFetcher({"https://s.test/p/1": "<p/>"})).run())
    assert calls == ["login", "fetch"]


# ---------------------------------------------------------------------- LLM


class FakeLlm:
    provider = "test"

    def __init__(self, reply, usage=(100, 20)):
        self.reply = reply
        self.usage = usage
        self.prompts = []

    async def complete_json(self, system, user, spec, options):
        from app.llm.base import LlmResult, TokenUsage

        self.prompts.append(user)
        return LlmResult(self.reply, TokenUsage(*self.usage), "fake-model")


def _llm_flow(multiple: bool):
    return FlowDefinition.model_validate({
        "nodes": [
            {"id": "s", "type": "start", "config": {"urls": ["https://s.test/p/1"]}},
            {"id": "f", "type": "fetch", "config": {}},
            {"id": "l", "type": "llm_extract", "config": {
                "instructions": "Extract the company contact.",
                "fields": [{"name": "company", "description": "company name"},
                           {"name": "email", "description": "contact email"}],
                "multiple": multiple,
            }},
            {"id": "v", "type": "save", "config": {"table_name": "llm_t"}},
        ],
        "edges": [{"source": "s", "target": "f"}, {"source": "f", "target": "l"},
                  {"source": "l", "target": "v"}],
    })


def test_llm_extract_single_and_prompt_has_clean_text():
    html = "<html><script>var x=1</script><body><h1>ACME</h1> mail: a@acme.vn</body></html>"
    llm = FakeLlm({"company": "ACME", "email": "a@acme.vn", "extra": "dropped"})
    result = asyncio.run(FlowEngine(
        _llm_flow(False), FakeFetcher({"https://s.test/p/1": html}), llm=llm, collect_records=True,
    ).run())
    assert result.records == [{"company": "ACME", "email": "a@acme.vn", "source_url": "https://s.test/p/1"}]
    assert "var x" not in llm.prompts[0] and "ACME" in llm.prompts[0]


def test_llm_extract_multiple_and_normalization():
    cfg = LlmExtractConfig(fields=[{"name": "n"}, {"name": "tags"}], multiple=True)
    rows = normalize_llm_output(cfg, {"items": [{"n": "a", "tags": ["x"]}, {"n": None, "tags": None}, "junk"]})
    assert rows == [{"n": "a", "tags": '["x"]'}]
    assert normalize_llm_output(cfg, {"items": "not a list"}) == []


def test_llm_error_isolated_per_page():
    class BrokenLlm:
        provider = "test"

        async def complete_json(self, system, user, spec, options):
            raise TimeoutError("model timeout")

    result = asyncio.run(FlowEngine(
        _llm_flow(False), FakeFetcher({"https://s.test/p/1": "<p>x</p>"}), llm=BrokenLlm(),
    ).run())
    assert result.node_stats["l"]["errors"] == 1 and "model timeout" in result.errors[0]["error"]


# ------------------------------------------------------------------- notify


@pytest.mark.parametrize("status, saved, expected", [
    ("failed", 0, {"failed"}),
    ("completed", 5, {"completed"}),
    ("completed_with_errors", 0, {"completed", "no_records"}),
])
def test_notify_events(status, saved, expected):
    assert events_for(status, saved) == expected


def test_notify_test_endpoint_blocks_internal_webhook():
    from fastapi.testclient import TestClient

    from app.api.main import app

    r = TestClient(app).post("/flows/notify-test", json={"webhook_url": "http://127.0.0.1:9/x"})
    assert r.status_code == 200 and r.json()["ok"] is False and "non-public" in r.json()["error"]


@pytest.mark.parametrize("status, saved, errors, icon, phrase", [
    ("completed", 3, 0, "✅", "completed: 3 records"),
    ("completed", 0, 0, "⚠️", "NO records"),
    ("completed_with_errors", 0, 2, "⚠️", "NO records"),
    ("completed_with_errors", 5, 1, "⚠️", "completed with errors"),
    ("failed", 0, 1, "❌", "failed"),
])
def test_notify_payload_text(status, saved, errors, icon, phrase):
    from app.flow.notify import build_payload

    p = build_payload("f", 1, "e", status, saved, errors)
    assert p["text"].startswith(icon) and phrase in p["text"]
    assert p["no_records"] == (status != "failed" and saved == 0)


def test_notify_config_channels():
    from pydantic import ValidationError

    from app.flow.schema import NotifyConfig

    assert NotifyConfig(email_to=["ops@x.vn"]).webhook_url is None
    assert NotifyConfig(webhook_url="", email_to=["a@b.co"]).webhook_url is None
    with pytest.raises(ValidationError, match="webhook_url and/or"):
        NotifyConfig(webhook_url=None, email_to=[])
    with pytest.raises(ValidationError, match="invalid email"):
        NotifyConfig(email_to=["not-an-email"])


def test_send_email_uses_smtp_settings(monkeypatch):
    import smtplib

    from app.flow import notify

    sent = {}

    class FakeSMTP:
        def __init__(self, host, port, timeout):
            sent["server"] = (host, port)

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def starttls(self, context):
            sent["tls"] = True

        def login(self, user, password):
            sent["login"] = (user, password)

        def send_message(self, msg):
            sent["msg"] = msg

    monkeypatch.setattr(smtplib, "SMTP", FakeSMTP)
    for k, v in {"SMTP_HOST": "smtp.x", "SMTP_PORT": "2525", "SMTP_USER": "u", "SMTP_PASSWORD": "p",
                 "SMTP_FROM": "bot@x.vn", "SMTP_SECURITY": "starttls"}.items():
        monkeypatch.setenv(k, v)

    payload = notify.build_payload("Shop", 1, "ex-1", "failed", 0, 3)
    ok, err = asyncio.run(notify.send_email(["a@x.vn", "b@x.vn"], payload))
    assert ok and err is None
    assert sent["server"] == ("smtp.x", 2525) and sent["tls"] and sent["login"] == ("u", "p")
    assert sent["msg"]["To"] == "a@x.vn, b@x.vn" and sent["msg"]["Subject"].startswith("❌")
    assert "execution_id: ex-1" in sent["msg"].get_content()

    monkeypatch.delenv("SMTP_HOST")
    ok, err = asyncio.run(notify.send_email(["a@x.vn"], payload))
    assert not ok and "not configured" in err

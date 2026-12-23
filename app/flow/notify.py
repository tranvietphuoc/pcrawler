"""Webhook notifications for flow runs (Slack/Discord-compatible `text` field)."""

import logging
from typing import Optional, Tuple

import httpx

from app.flow.fetcher import ensure_public_url

logger = logging.getLogger(__name__)

NOTIFY_TIMEOUT_S = 10


def events_for(status: str, saved: int) -> set:
    events = set()
    if status == "failed":
        events.add("failed")
    else:
        events.add("completed")
        if saved == 0:
            events.add("no_records")
    return events


async def send_webhook(url: str, payload: dict) -> Tuple[bool, Optional[int], Optional[str]]:
    try:
        await ensure_public_url(url)
        async with httpx.AsyncClient(timeout=NOTIFY_TIMEOUT_S, follow_redirects=False) as client:
            response = await client.post(url, json=payload)
        ok = 200 <= response.status_code < 300
        return ok, response.status_code, None if ok else response.text[:200]
    except Exception as e:  # notification failures must never fail the run
        logger.warning(f"[Notify] webhook failed: {e}")
        return False, None, str(e)


def build_payload(flow_name: str, flow_id, execution_id: str, status: str, saved: int, errors: int) -> dict:
    no_records = status != "failed" and saved == 0
    if status == "failed":
        icon, summary = "❌", f"failed: {errors} errors"
    elif no_records:
        # A "successful" run that found nothing usually means broken selectors
        icon, summary = "⚠️", f"finished with NO records ({errors} errors)"
    elif status == "completed_with_errors":
        icon, summary = "⚠️", f"completed with errors: {saved} records, {errors} errors"
    else:
        icon, summary = "✅", f"completed: {saved} records"
    return {
        "text": f"{icon} PCrawler flow '{flow_name}' {summary} (execution {execution_id})",
        "flow_id": flow_id,
        "flow_name": flow_name,
        "execution_id": execution_id,
        "status": status,
        "saved": saved,
        "errors": errors,
        "no_records": no_records,
    }


# ---------------------------------------------------------------------- email
# SMTP comes from the server environment; flows only choose recipients.


def smtp_settings() -> dict:
    import os

    return {
        "host": os.getenv("SMTP_HOST", ""),
        "port": int(os.getenv("SMTP_PORT", "587")),
        "user": os.getenv("SMTP_USER", ""),
        "password": os.getenv("SMTP_PASSWORD", ""),
        "sender": os.getenv("SMTP_FROM", "") or os.getenv("SMTP_USER", ""),
        # starttls (587), ssl (465) or none (local relays / test servers)
        "security": os.getenv("SMTP_SECURITY", "starttls").lower(),
    }


def email_enabled() -> bool:
    cfg = smtp_settings()
    return bool(cfg["host"] and cfg["sender"])


def _send_email_sync(recipients: list, subject: str, body: str) -> None:
    import smtplib
    import ssl
    from email.message import EmailMessage

    cfg = smtp_settings()
    msg = EmailMessage()
    msg["From"] = cfg["sender"]
    msg["To"] = ", ".join(recipients)
    msg["Subject"] = subject
    msg.set_content(body)

    context = ssl.create_default_context()
    if cfg["security"] == "ssl":
        server = smtplib.SMTP_SSL(cfg["host"], cfg["port"], timeout=NOTIFY_TIMEOUT_S, context=context)
    else:
        server = smtplib.SMTP(cfg["host"], cfg["port"], timeout=NOTIFY_TIMEOUT_S)
    with server:
        if cfg["security"] == "starttls":
            server.starttls(context=context)
        if cfg["user"]:
            server.login(cfg["user"], cfg["password"])
        server.send_message(msg)


async def send_email(recipients: list, payload: dict) -> Tuple[bool, Optional[str]]:
    import asyncio

    if not email_enabled():
        return False, "SMTP is not configured on the server (SMTP_HOST, SMTP_FROM)"
    subject = payload["text"].split(" (execution")[0]
    lines = [payload["text"], ""]
    lines += [f"{k}: {payload[k]}" for k in ("flow_name", "status", "saved", "errors", "execution_id")]
    try:
        await asyncio.to_thread(_send_email_sync, recipients, subject, "\n".join(lines))
        return True, None
    except Exception as e:  # notification failures must never fail the run
        logger.warning(f"[Notify] email failed: {e}")
        return False, str(e)

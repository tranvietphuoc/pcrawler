"""Naive-UTC timestamps (what the database columns store), without deprecated utcnow()."""

from datetime import datetime, timezone


def utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)

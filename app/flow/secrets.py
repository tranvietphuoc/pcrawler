"""
{{secret:NAME}} placeholders in flow definitions, resolved from env FLOW_SECRET_NAME
at run time, so credentials live in the deployment environment, not the database.
"""

import os
import re
from typing import Dict, List

SECRET_ENV_PREFIX = "FLOW_SECRET_"
_PLACEHOLDER_RE = re.compile(r"\{\{\s*secret:([A-Za-z0-9_]+)\s*\}\}")


class MissingSecretError(KeyError):
    pass


def resolve_secrets(value: str) -> str:
    def _sub(match: re.Match) -> str:
        name = match.group(1)
        env_name = f"{SECRET_ENV_PREFIX}{name}"
        if env_name not in os.environ:
            raise MissingSecretError(f"Secret {name!r} is not configured (set env {env_name})")
        return os.environ[env_name]

    return _PLACEHOLDER_RE.sub(_sub, value or "")


def resolve_mapping(values: Dict[str, str]) -> Dict[str, str]:
    return {k: resolve_secrets(v) for k, v in values.items()}


def available_secret_names() -> List[str]:
    return sorted(k[len(SECRET_ENV_PREFIX):] for k in os.environ if k.startswith(SECRET_ENV_PREFIX))

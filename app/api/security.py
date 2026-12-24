import logging
import os
import secrets
from typing import Optional

from fastapi import HTTPException, Security
from fastapi.security import APIKeyHeader

logger = logging.getLogger(__name__)

API_KEY = os.getenv("PCRAWLER_API_KEY", "")
_api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)

if not API_KEY:
    logger.warning(
        "PCRAWLER_API_KEY is not set: API authentication is DISABLED. "
        "Set it before exposing the API outside localhost."
    )


async def require_api_key(api_key: Optional[str] = Security(_api_key_header)) -> None:
    if not API_KEY:
        return
    if not api_key or not secrets.compare_digest(api_key, API_KEY):
        raise HTTPException(status_code=401, detail="Invalid or missing API key")

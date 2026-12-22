"""
Encryption for stored provider API keys (Fernet: AES-128-CBC + HMAC).

Master key: env PCRAWLER_SECRET_KEY (any string, stretched with SHA-256), else a
random key generated once into data/.secret_key (0600). Back that file up:
losing it makes stored API keys unreadable (they must be re-entered).
"""

import base64
import hashlib
import os
from functools import lru_cache

from cryptography.fernet import Fernet, InvalidToken

SECRET_KEY_FILE = os.getenv("PCRAWLER_SECRET_KEY_FILE", os.path.join("data", ".secret_key"))


class SecretKeyError(RuntimeError):
    pass


def _load_or_create_key_file() -> bytes:
    if os.path.exists(SECRET_KEY_FILE):
        with open(SECRET_KEY_FILE, "rb") as f:
            return f.read().strip()
    os.makedirs(os.path.dirname(SECRET_KEY_FILE) or ".", exist_ok=True)
    key = Fernet.generate_key()
    # O_EXCL: if another process created it meanwhile, use theirs
    try:
        fd = os.open(SECRET_KEY_FILE, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        with open(SECRET_KEY_FILE, "rb") as f:
            return f.read().strip()
    with os.fdopen(fd, "wb") as f:
        f.write(key)
    return key


@lru_cache(maxsize=1)
def _fernet() -> Fernet:
    passphrase = os.getenv("PCRAWLER_SECRET_KEY")
    if passphrase:
        key = base64.urlsafe_b64encode(hashlib.sha256(passphrase.encode()).digest())
    else:
        key = _load_or_create_key_file()
    return Fernet(key)


def encrypt(plaintext: str) -> str:
    return _fernet().encrypt(plaintext.encode()).decode()


def decrypt(token: str) -> str:
    try:
        return _fernet().decrypt(token.encode()).decode()
    except InvalidToken as e:
        raise SecretKeyError(
            "Cannot decrypt stored API key: the master key changed "
            "(PCRAWLER_SECRET_KEY / data/.secret_key). Re-enter the key."
        ) from e


def mask(secret: str) -> str:
    if not secret:
        return ""
    return f"{secret[:3]}…{secret[-4:]}" if len(secret) > 10 else "…" + secret[-2:]

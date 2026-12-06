"""API key generation and hashing.

Keys look like `rk_<8-char prefix>_<43-char secret>`. Only a SHA-256 hash is stored.
A fast hash is safe here because the secret is 32 random bytes (256 bits of entropy),
so brute-forcing a leaked hash is infeasible. Passwords would need bcrypt or argon2.
"""

import hashlib
import hmac
import secrets

KEY_PREFIX = "rk"


def generate_api_key() -> tuple[str, str]:
    """Return (full_key, display_prefix). The full key is shown to the user once."""
    prefix = secrets.token_hex(4)
    secret = secrets.token_urlsafe(32)
    return f"{KEY_PREFIX}_{prefix}_{secret}", prefix


def hash_api_key(key: str) -> bytes:
    return hashlib.sha256(key.encode()).digest()


def constant_time_equals(a: str, b: str) -> bool:
    return hmac.compare_digest(a.encode(), b.encode())

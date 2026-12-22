"""Web Push building blocks: keys, payloads and endpoint checks.

Create the server's key pair with `python -m app.push`.
"""

import base64
import json
import time
from urllib.parse import urlsplit

import http_ece
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat
from py_vapid import Vapid02

# Push services accept about 4 KB after encryption. This leaves room for the overhead.
MAX_PAYLOAD_BYTES = 3500
TOKEN_LIFETIME_SECONDS = 12 * 3600


def b64url_encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def b64url_decode(text: str) -> bytes:
    return base64.b64decode(text + "=" * (-len(text) % 4), altchars=b"-_", validate=True)


def build_payload(notification_id: str, title: str | None, body: str) -> bytes:
    data = {"id": notification_id, "title": title, "body": body}
    return json.dumps(data, ensure_ascii=False).encode()


def is_allowed_endpoint(url: str, allowed_hosts: list[str]) -> bool:
    """Clients choose this URL and Relay calls it, so accept only known push services.

    Without this check a client could make Relay send requests to internal servers (SSRF).
    """
    try:
        parts = urlsplit(url)
        host, port = parts.hostname or "", parts.port
    except ValueError:
        return False
    return (
        parts.scheme == "https"
        and port in (None, 443)
        and "@" not in parts.netloc
        and any(host == h or host.endswith(f".{h}") for h in allowed_hosts)
    )


def check_device_keys(p256dh: bytes, auth: bytes) -> None:
    """Raises ValueError unless these can be used to encrypt for a device."""
    if len(auth) != 16:
        raise ValueError("auth must be 16 bytes")
    if len(p256dh) != 65:
        raise ValueError("p256dh must be an uncompressed P-256 public key")
    ec.EllipticCurvePublicKey.from_encoded_point(ec.SECP256R1(), p256dh)


def encrypt(payload: bytes, p256dh: bytes, auth: bytes) -> bytes:
    """Encrypt for one device (RFC 8291). The push service cannot read the content."""
    one_time_key = ec.generate_private_key(ec.SECP256R1())
    return http_ece.encrypt(
        payload, private_key=one_time_key, dh=p256dh, auth_secret=auth, version="aes128gcm"
    )


class VapidSigner:
    """Proves to push services that a message comes from this server (RFC 8292)."""

    def __init__(self, private_key: str, subject: str) -> None:
        self._vapid = Vapid02.from_string(private_key)
        self._subject = subject

    @property
    def public_key(self) -> str:
        """The `applicationServerKey` that browsers need in order to subscribe."""
        point = self._vapid.public_key.public_bytes(Encoding.X962, PublicFormat.UncompressedPoint)
        return b64url_encode(point)

    def authorization(self, endpoint: str) -> str:
        parts = urlsplit(endpoint)
        claims = {
            "aud": f"{parts.scheme}://{parts.netloc}",
            "sub": self._subject,
            "exp": int(time.time()) + TOKEN_LIFETIME_SECONDS,
        }
        return self._vapid.sign(claims)["Authorization"]


def generate_private_key() -> str:
    key = ec.generate_private_key(ec.SECP256R1())
    return b64url_encode(key.private_numbers().private_value.to_bytes(32, "big"))


if __name__ == "__main__":
    print(f"VAPID_PRIVATE_KEY={generate_private_key()}")

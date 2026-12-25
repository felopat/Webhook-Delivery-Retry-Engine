import hashlib
import hmac
import json
import time
from typing import Any
from uuid import UUID


def serialize_payload(payload: dict[str, Any]) -> bytes:
    return json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")


def compute_signature(signing_secret: str, timestamp: int, raw_body_bytes: bytes) -> str:
    signed_payload = f"{timestamp}.{raw_body_bytes.decode('utf-8')}"
    return hmac.new(
        signing_secret.encode("utf-8"),
        signed_payload.encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()


def build_webhook_headers(
    delivery_id: UUID,
    event_type: str,
    signing_secret: str,
    raw_body_bytes: bytes,
    timestamp: int | None = None,
) -> dict[str, str]:
    unix_timestamp = int(time.time()) if timestamp is None else int(timestamp)
    hex_signature = compute_signature(signing_secret, unix_timestamp, raw_body_bytes)
    return {
        "Content-Type": "application/json",
        "X-Webhook-Id": str(delivery_id),
        "X-Webhook-Event": event_type,
        "X-Webhook-Timestamp": str(unix_timestamp),
        "X-Webhook-Signature": f"v1={hex_signature}",
    }

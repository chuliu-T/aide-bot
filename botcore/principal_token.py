"""
principal 域的签名令牌（方案 §7）

为什么必须签名、而不是把 principal 当参数传
────────────────────────────────────────────
MCP 网关是单租户的：默认所有调用都代 owner 执行。如果只传一个明文
principal，模型（或提示注入者）想看谁的提醒就把参数改成谁。HMAC 签名
让「这次调用代表谁」由 gate 说了算 —— 模型给的令牌一律丢弃重签。

令牌格式：
    v1.<base64url(payload)>.<base64url(HMAC-SHA256(secret, "v1."+payload)>
payload = {"ch": "qq", "pid": "<openid>", "exp": <unix 秒>, "jti": "<8位随机>"}

secret 来源：PRINCIPAL_HMAC_SECRET（openssl rand -hex 32），写在机器人的
.env 里；reminders-mcp 侧用**同一个值**校验。缺 secret 时 gate 对
principal 域直接拒绝 —— fail-closed，绝不「没签名就当 owner」。
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import secrets
import time

__all__ = ["sign", "verify", "SECRET_ENV"]

SECRET_ENV = "PRINCIPAL_HMAC_SECRET"
DEFAULT_TTL_SECONDS = 300


def _b64u(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _b64u_decode(text: str) -> bytes:
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


def sign(channel: str, principal: str, secret: str, ttl_seconds: float = DEFAULT_TTL_SECONDS) -> str:
    if not secret:
        raise ValueError("缺少 PRINCIPAL_HMAC_SECRET")
    payload = json.dumps(
        {"ch": channel, "pid": principal, "exp": int(time.time() + ttl_seconds),
         "jti": "".join(secrets.choice("0123456789abcdef") for _ in range(8))},
        ensure_ascii=False, separators=(",", ":"), sort_keys=True,
    )
    body = "v1." + _b64u(payload.encode("utf-8"))
    sig = hmac.new(secret.encode("utf-8"), body.encode("utf-8"), hashlib.sha256).digest()
    return body + "." + _b64u(sig)


def verify(token: str, secret: str, channel: str) -> dict | None:
    """校验签名 / 过期 / 渠道。任何一点不对都返回 None（调用方按拒绝处理）。"""
    if not token or not secret:
        return None
    try:
        prefix, payload_b64, sig_b64 = token.split(".")
        if prefix != "v1":
            return None
        body = f"v1.{payload_b64}"
        expect = hmac.new(secret.encode("utf-8"), body.encode("utf-8"), hashlib.sha256).digest()
        if not hmac.compare_digest(expect, _b64u_decode(sig_b64)):
            return None
        payload = json.loads(_b64u_decode(payload_b64).decode("utf-8"))
        if not isinstance(payload, dict):
            return None
        if payload.get("ch") != channel:
            return None
        if float(payload.get("exp") or 0) <= time.time():
            return None
        if not payload.get("pid"):
            return None
        return payload
    except (ValueError, TypeError, json.JSONDecodeError, UnicodeDecodeError):
        return None

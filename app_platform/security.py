"""账号安全：密码哈希、JWT、输入校验、限流。

只依赖标准库 + PyJWT，不 import astrbot，方便独立测试。
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import re
import secrets
import time
from collections import defaultdict, deque

import jwt

PBKDF2_ROUNDS = 390_000
USERNAME_RE = re.compile(r"^[A-Za-z0-9_\-\u4e00-\u9fa5]{3,24}$")
PHONE_RE = re.compile(r"^1[3-9]\d{9}$")
USERNAME_HINT = "用户名需 3-24 位，只允许中英文、数字、下划线和短横线"


class ValidationError(ValueError):
    """用户输入不合法。"""


def _b64(raw: bytes) -> str:
    return base64.b64encode(raw).decode("ascii")


def hash_password(password: str) -> str:
    salt = secrets.token_bytes(16)
    digest = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, PBKDF2_ROUNDS)
    return f"pbkdf2_sha256${PBKDF2_ROUNDS}${_b64(salt)}${_b64(digest)}"


def verify_password(stored: str, password: str) -> bool:
    try:
        algorithm, rounds, salt_b64, digest_b64 = stored.split("$")
        if algorithm != "pbkdf2_sha256":
            return False
        salt = base64.b64decode(salt_b64)
        expected = base64.b64decode(digest_b64)
        actual = hashlib.pbkdf2_hmac(
            "sha256", password.encode("utf-8"), salt, int(rounds)
        )
        return hmac.compare_digest(actual, expected)
    except (ValueError, TypeError):
        return False


def normalize_username(username: object) -> str:
    if not isinstance(username, str):
        raise ValidationError(USERNAME_HINT)
    name = username.strip()
    if not USERNAME_RE.match(name):
        raise ValidationError(USERNAME_HINT)
    return name


def validate_password(password: object) -> str:
    if not isinstance(password, str) or not 8 <= len(password) <= 128:
        raise ValidationError("密码需 8-128 位")
    return password


def normalize_phone(value: object) -> str:
    if not isinstance(value, str):
        raise ValidationError("手机号格式不正确")
    phone = value.strip().replace(" ", "").replace("-", "")
    if phone.startswith("+86"):
        phone = phone[3:]
    if not PHONE_RE.match(phone):
        raise ValidationError("手机号格式不正确")
    return phone


def mask_phone(phone: str) -> str:
    return f"{phone[:3]}****{phone[-4:]}" if len(phone) == 11 else phone


def hash_sms_code(secret: str, phone: str, code: str) -> str:
    return hmac.new(
        secret.encode("utf-8"),
        f"{phone}:{code}".encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()


def create_token(secret: str, user_id: str, username: str, ttl_seconds: int) -> str:
    now = int(time.time())
    payload = {
        "sub": user_id,
        "username": username,
        "iat": now,
        "exp": now + int(ttl_seconds),
        "jti": secrets.token_hex(8),
    }
    return jwt.encode(payload, secret, algorithm="HS256")


def decode_token(secret: str, token: str) -> dict | None:
    try:
        payload = jwt.decode(token, secret, algorithms=["HS256"])
    except jwt.PyJWTError:
        return None
    if not isinstance(payload.get("sub"), str):
        return None
    return payload


def decode_bot_token(secret: str, token: str, audience: str) -> dict | None:
    """校验云签发的 bot token：audience 必须是这台 Bot。"""
    try:
        payload = jwt.decode(
            token, secret, algorithms=["HS256"], audience=audience
        )
    except jwt.PyJWTError:
        return None
    if payload.get("typ") != "bot" or not isinstance(payload.get("sub"), str):
        return None
    return payload


class RateLimiter:
    """进程内滑动窗口限流。单机够用；多实例部署要换 Redis。"""

    def __init__(self) -> None:
        self._hits: dict[str, deque[float]] = defaultdict(deque)

    def allow(self, key: str, limit: int, window_seconds: float) -> bool:
        now = time.time()
        bucket = self._hits[key]
        while bucket and now - bucket[0] > window_seconds:
            bucket.popleft()
        if len(bucket) >= limit:
            return False
        bucket.append(now)
        return True

"""App 的 HTTP + WebSocket 服务。

这一层不 import astrbot：
  - 入站消息通过 on_user_message 回调交给平台适配器；
  - 出站消息由适配器调用 deliver_bot() 写入并推送。
这样它可以脱离 AstrBot 单独跑测试。
"""

from __future__ import annotations

import asyncio
import json
import mimetypes
import secrets
import shutil
import smtplib
import time
import uuid
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from email.message import EmailMessage
from pathlib import Path
from zoneinfo import ZoneInfo

from aiohttp import WSMsgType, web

from .health import (
    alert_text,
    build_summary,
    compare,
    compute_fatigue,
    monday_of,
    parse_date,
)
from .security import (
    RateLimiter,
    ValidationError,
    create_token,
    decode_bot_token,
    decode_token,
    hash_password,
    hash_sms_code,
    mask_phone,
    normalize_phone,
    normalize_username,
    validate_password,
    verify_password,
)
from .store import Store, public_user, today

MEDIA_KINDS = {"image", "record", "file", "video"}
PUBLIC_PATHS = {
    "/app/v1/health",
    "/app/v1/auth/register",
    "/app/v1/auth/login",
    "/app/v1/auth/sms/send",
    "/app/v1/auth/sms/login",
    "/app/v1/guest/join",
    "/app/v1/ws",
}
MAX_PARTS = 10
MAX_SETTINGS_BYTES = 16 * 1024

DEFAULT_ALARM_TYPES = [
    {"id": "medical", "label": "医疗求助", "severity": "high"},
    {"id": "fire", "label": "火灾", "severity": "high"},
    {"id": "danger", "label": "人身危险", "severity": "high"},
    {"id": "trapped", "label": "受困", "severity": "high"},
]

from astrbot.api import logger


def _int(value, default: int, minimum: int, maximum: int) -> int:
    try:
        number = int(value)
    except (TypeError, ValueError):
        return default
    return max(minimum, min(maximum, number))


class AppServer:
    def __init__(
        self,
        config: dict,
        data_dir: str | Path,
        on_user_message=None,
        on_group_message=None,
        report_writer=None,
        mailer=None,
    ) -> None:
        self.config = config or {}
        self.data_dir = Path(data_dir)
        self.media_dir = self.data_dir / "media"
        self.media_dir.mkdir(parents=True, exist_ok=True)

        self.host = str(self.config.get("host") or "0.0.0.0")
        self.port = _int(self.config.get("port"), 6200, 0, 65535)
        self.register_mode = str(self.config.get("register_mode") or "invite").lower()
        self.invite_code = str(self.config.get("invite_code") or "").strip()
        self.max_per_day = _int(self.config.get("max_messages_per_day"), 300, 1, 100000)
        self.max_chars = _int(self.config.get("message_max_chars"), 4000, 1, 20000)
        self.max_media_bytes = (
            _int(self.config.get("max_media_mb"), 15, 1, 100) * 1024 * 1024
        )
        self.token_ttl = _int(self.config.get("token_ttl_days"), 30, 1, 365) * 86400
        self.jwt_secret = self._load_secret()
        self.auth_mode = str(self.config.get("auth_mode") or "local").lower()
        self.cloud_jwt_secret = str(self.config.get("cloud_jwt_secret") or "")
        self.bot_id = str(self.config.get("bot_id") or self.config.get("id") or "app")
        self.platform_admin_secret = str(
            self.config.get("platform_admin_secret") or "platform-admin-secret"
        )

        self.sms_mode = str(self.config.get("sms_mode") or "dev").lower()
        self.dev_sms_code = str(self.config.get("dev_sms_code") or "123456")
        self.sms_ttl = _int(self.config.get("sms_ttl_seconds"), 300, 60, 900)

        self.report_enabled = bool(self.config.get("report_enabled", True))
        self.report_weekday = _int(self.config.get("report_weekday"), 0, 0, 6)
        self.report_hour = _int(self.config.get("report_hour"), 8, 0, 23)
        self.report_timezone = str(
            self.config.get("report_timezone") or "Asia/Shanghai"
        )
        self.report_min_days = _int(self.config.get("report_min_days"), 3, 1, 7)
        self.report_persona = str(self.config.get("report_persona") or "")
        self.alert_dedup_seconds = (
            _int(self.config.get("alert_dedup_minutes"), 30, 1, 1440) * 60
        )

        self.smtp_host = str(self.config.get("smtp_host") or "").strip()
        self.smtp_port = _int(self.config.get("smtp_port"), 465, 1, 65535)
        self.smtp_user = str(self.config.get("smtp_user") or "").strip()
        self.smtp_password = str(self.config.get("smtp_password") or "")
        self.smtp_from = str(self.config.get("smtp_from") or self.smtp_user).strip()
        self.smtp_security = str(self.config.get("smtp_security") or "ssl").lower()

        self.store = Store(self.data_dir / "app.db")
        self.on_user_message = on_user_message
        self.on_group_message = on_group_message
        self.report_writer = report_writer
        self.mailer = mailer or self._smtp_send
        self.limiter = RateLimiter()
        self._connections: dict[str, set[web.WebSocketResponse]] = defaultdict(set)
        self._runner: web.AppRunner | None = None
        self._site: web.TCPSite | None = None
        self._weekly_task: asyncio.Task | None = None
        self._stopping = False
        self.started_at = 0.0

        self.personas = self._split_list(self.config.get("personas"))
        self.voices = self._split_list(self.config.get("voices"))
        self.settings_schema = self._build_schema()

    # ---------- 配置 ----------
    @staticmethod
    def _split_list(value) -> list[str]:
        if isinstance(value, list):
            return [str(item) for item in value]
        if isinstance(value, str):
            return [item.strip() for item in value.split(",") if item.strip()]
        return []

    def _load_secret(self) -> str:
        configured = str(self.config.get("jwt_secret") or "").strip()
        if configured:
            return configured
        secret_file = self.data_dir / "jwt_secret.txt"
        if secret_file.exists():
            secret = secret_file.read_text(encoding="utf-8").strip()
            if secret:
                return secret
        secret = secrets.token_urlsafe(48)
        secret_file.write_text(secret, encoding="utf-8")
        return secret

    def _build_schema(self) -> list[dict]:
        return [
            {
                "section": "profile",
                "title": "资料与声音",
                "fields": [
                    {"key": "nickname", "type": "text", "label": "昵称", "max": 24},
                    {
                        "key": "persona_id",
                        "type": "select",
                        "label": "人格",
                        "options_from": "personas",
                    },
                    {
                        "key": "voice_id",
                        "type": "select",
                        "label": "声线",
                        "options_from": "voices",
                    },
                    {
                        "key": "proactive_enable",
                        "type": "switch",
                        "label": "允许她主动找我",
                        "default": True,
                    },
                    {
                        "key": "quiet_hours",
                        "type": "time_range",
                        "label": "免打扰时段",
                        "default": ["23:30", "07:30"],
                    },
                ],
            }
        ]

    # ---------- 响应工具 ----------
    @staticmethod
    def _ok(data: dict | None = None, **extra) -> web.Response:
        payload = {"ok": True}
        if data:
            payload.update(data)
        payload.update(extra)
        return web.json_response(payload)

    @staticmethod
    def _err(message: str, status: int = 400) -> web.Response:
        return web.json_response({"ok": False, "error": message}, status=status)

    @staticmethod
    def _cors(response: web.StreamResponse) -> web.StreamResponse:
        response.headers.setdefault("Access-Control-Allow-Origin", "*")
        response.headers.setdefault(
            "Access-Control-Allow-Headers", "Authorization, Content-Type"
        )
        response.headers.setdefault(
            "Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS"
        )
        response.headers.setdefault("Access-Control-Max-Age", "86400")
        return response

    async def _json(self, request: web.Request) -> dict:
        try:
            data = await request.json()
        except (json.JSONDecodeError, UnicodeDecodeError):
            raise web.HTTPBadRequest(text="invalid json") from None
        if not isinstance(data, dict):
            raise web.HTTPBadRequest(text="invalid json")
        return data

    # ---------- 生命周期 ----------
    async def start(self) -> None:
        await self.store.connect()
        app = self._build_app()
        self._runner = web.AppRunner(app, access_log=None)
        await self._runner.setup()
        self._site = web.TCPSite(self._runner, self.host, self.port)
        await self._site.start()
        self.started_at = time.time()
        self._stopping = False
        if self.report_enabled:
            self._weekly_task = asyncio.create_task(
                self._weekly_loop(), name="app-platform-weekly"
            )

    async def stop(self) -> None:
        self._stopping = True
        if self._weekly_task is not None:
            self._weekly_task.cancel()
            await asyncio.gather(self._weekly_task, return_exceptions=True)
            self._weekly_task = None
        for connections in list(self._connections.values()):
            for ws in list(connections):
                try:
                    await ws.close()
                except Exception:
                    pass
        self._connections.clear()
        if self._runner is not None:
            await self._runner.cleanup()
            self._runner = None
        await self.store.close()

    def bound_port(self) -> int:
        if self._site and self._site._server and self._site._server.sockets:
            return int(self._site._server.sockets[0].getsockname()[1])
        return self.port

    # ---------- 路由 ----------
    def _build_app(self) -> web.Application:
        app = web.Application(
            middlewares=[self._middleware],
            client_max_size=self.max_media_bytes + 2 * 1024 * 1024,
        )
        r = app.router
        r.add_get("/app/v1/health", self._health)
        r.add_post("/app/v1/auth/register", self._register)
        r.add_post("/app/v1/auth/login", self._login)
        r.add_post("/app/v1/auth/sms/send", self._sms_send)
        r.add_post("/app/v1/auth/sms/login", self._sms_login)
        r.add_get("/app/v1/me", self._me)
        r.add_put("/app/v1/me", self._put_me)
        r.add_post("/app/v1/account/merge-guest", self._post_merge_guest)
        r.add_get("/app/v1/users/{user_id}/avatar", self._get_user_avatar)
        r.add_get("/app/v1/messages", self._get_messages)
        r.add_post("/app/v1/messages", self._post_message)
        r.add_post("/app/v1/messages/{message_id}/recall", self._recall_message)
        r.add_get("/app/v1/settings", self._get_settings)
        r.add_put("/app/v1/settings", self._put_settings)
        r.add_get("/app/v1/options", self._options)
        r.add_post("/app/v1/media", self._upload_media)
        r.add_get("/app/v1/media/{media_id}", self._get_media)
        r.add_get("/app/v1/ws", self._ws)

        # 健康数据 / 周报 / 分组 / 警报
        r.add_post("/app/v1/health/days", self._post_health_days)
        r.add_get("/app/v1/health/days", self._get_health_days)
        r.add_get("/app/v1/health/summary", self._health_summary)
        r.add_get("/app/v1/health/days", self._get_health_days)
        r.add_put("/app/v1/health/days/{day}", self._put_health_day)
        r.add_post("/app/v1/health/events", self._post_health_event)
        r.add_get("/app/v1/health/events", self._get_health_events)
        r.add_post("/app/v1/diet", self._post_diet)
        r.add_get("/app/v1/diet", self._get_diet)
        r.add_delete("/app/v1/diet/{log_id}", self._delete_diet)
        r.add_get("/app/v1/fatigue/status", self._get_fatigue)
        r.add_get("/app/v1/groups", self._get_groups)
        r.add_post("/app/v1/groups", self._post_group)
        r.add_post("/app/v1/groups/join", self._post_group_join)
        r.add_post("/app/v1/guest/join", self._post_guest_join)
        r.add_post("/app/v1/groups/{group_id}/invite", self._post_group_invite)
        r.add_get("/app/v1/groups/{group_id}/messages", self._get_group_messages)
        r.add_post("/app/v1/groups/{group_id}/messages", self._post_group_message)
        r.add_post(
            "/app/v1/groups/{group_id}/messages/{message_id}/recall",
            self._recall_group_message,
        )
        r.add_put(
            "/app/v1/groups/{group_id}/announcement",
            self._put_group_announcement,
        )
        r.add_post(
            "/app/v1/groups/{group_id}/members/{user_id}/mute",
            self._post_group_mute,
        )
        r.add_put(
            "/app/v1/groups/{group_id}/members/{user_id}/relation",
            self._put_group_member_relation,
        )
        r.add_put(
            "/app/v1/groups/{group_id}/bot-relation",
            self._put_group_bot_relation,
        )
        r.add_delete(
            "/app/v1/groups/{group_id}/members/{user_id}",
            self._delete_group_member_user,
        )
        r.add_delete("/app/v1/groups/{group_id}", self._delete_group)
        r.add_post("/app/v1/groups/{group_id}/members", self._post_group_member)
        r.add_delete("/app/v1/members/{member_id}", self._delete_member)
        r.add_get("/app/v1/reports", self._get_reports)
        r.add_post("/app/v1/reports/generate", self._post_generate_report)
        r.add_get("/app/v1/alert-rules", self._get_alert_rules)
        r.add_post("/app/v1/alert-rules", self._post_alert_rule)
        r.add_put("/app/v1/alert-rules/{rule_id}", self._put_alert_rule)
        r.add_delete("/app/v1/alert-rules/{rule_id}", self._delete_alert_rule)
        r.add_get("/app/v1/alerts", self._get_alerts)

        # 组织 / 安全部 / 一键警报
        r.add_post("/app/v1/orgs", self._post_org)
        r.add_get("/app/v1/orgs", self._get_orgs)
        r.add_post("/app/v1/orgs/join", self._post_org_join)
        r.add_put("/app/v1/orgs/{org_id}/license", self._put_org_license)
        r.add_post("/app/v1/orgs/{org_id}/review", self._review_org)
        r.add_post("/app/v1/orgs/{org_id}/group", self._post_org_group)
        r.add_put("/app/v1/orgs/{org_id}/members/{user_id}", self._put_org_member)
        r.add_post("/app/v1/location", self._post_location)
        r.add_get("/app/v1/location", self._get_location)
        r.add_get("/app/v1/alarm-types", self._get_alarm_types)
        r.add_put("/app/v1/alarm-types", self._put_alarm_types)
        r.add_post("/app/v1/alarms", self._post_alarm)
        r.add_get("/app/v1/alarms", self._get_my_alarms)
        r.add_get("/app/v1/safety/alarms", self._safety_alarms)
        r.add_post("/app/v1/safety/alarms/{alert_id}/ack", self._safety_ack)
        r.add_post("/app/v1/safety/alarms/{alert_id}/resolve", self._safety_resolve)
        r.add_get("/app/v1/safety/workers", self._safety_workers)
        return app

    @web.middleware
    async def _middleware(self, request: web.Request, handler):
        if request.method == "OPTIONS":
            return self._cors(web.Response(status=204))
        try:
            path = request.path
            is_platform_review = (
                request.method == "POST"
                and path.startswith("/app/v1/orgs/")
                and path.endswith("/review")
            )
            if (
                path.startswith("/app/v1/")
                and path not in PUBLIC_PATHS
                and not is_platform_review
            ):
                header = request.headers.get("Authorization", "")
                token = header[7:].strip() if header.startswith("Bearer ") else ""
                user = await self._user_from_token(token)
                if not user or user["disabled"]:
                    return self._cors(self._err("未授权", 401))
                request["user"] = user
            response = await handler(request)
            return self._cors(response)
        except web.HTTPException as exc:
            return self._cors(
                web.json_response({"ok": False, "error": exc.reason}, status=exc.status)
            )
        except ValidationError as exc:
            return self._cors(self._err(str(exc), 400))
        except Exception:
            logger.exception("app platform request failed: %s %s", request.method, request.path)
            return self._cors(self._err("服务器内部错误", 500))

    async def _user_from_token(self, token: str):
        if not token:
            return None
        if self.auth_mode == "cloud":
            if not self.cloud_jwt_secret:
                return None
            payload = decode_bot_token(
                self.cloud_jwt_secret, token, self.bot_id
            )
            if not payload:
                # 家人模式：云账号换来的本地访客 token
                payload = decode_token(self.jwt_secret, token)
                if not payload:
                    return None
                return await self.store.get_user_by_id(payload["sub"])
            user = await self.store.get_or_create_shadow_user(payload["sub"])
            legacy_member_id = str(payload.get("member_id") or "").strip()
            if legacy_member_id and legacy_member_id != user["id"]:
                if await self.store.merge_users(legacy_member_id, user["id"]):
                    user = await self.store.get_user_by_id(user["id"]) or user
            return user
        payload = decode_token(self.jwt_secret, token)
        if not payload:
            return None
        return await self.store.get_user_by_id(payload["sub"])

    # ---------- 基础 ----------
    async def _health(self, request: web.Request) -> web.Response:
        return self._cors(
            self._ok(
                {
                    "service": "shimeng-app-platform",
                    "version": "0.1.0",
                    "uptime": int(time.time() - self.started_at)
                    if self.started_at
                    else 0,
                }
            )
        )

    # ---------- 账号 ----------
    async def _register(self, request: web.Request) -> web.Response:
        if self.auth_mode == "cloud":
            return self._err("请通过云账号登录", 403)
        body = await self._json(request)
        username = normalize_username(body.get("username"))
        password = validate_password(body.get("password"))

        if self.register_mode == "closed":
            return self._err("当前未开放注册", 403)
        if self.register_mode == "invite":
            if not self.invite_code or str(body.get("invite") or "").strip() != self.invite_code:
                return self._err("邀请码不正确", 403)

        ip = request.remote or "unknown"
        if not self.limiter.allow(f"register:{ip}", 5, 3600):
            return self._err("注册太频繁，请稍后再试", 429)

        nickname = body.get("nickname")
        nickname = str(nickname).strip()[:24] if nickname else username
        password_hash = await asyncio.to_thread(hash_password, password)
        user = await self.store.create_user(username, password_hash, nickname)
        if user is None:
            return self._err("用户名已被占用", 409)
        token = create_token(self.jwt_secret, user["id"], username, self.token_ttl)
        return self._ok({"token": token, "user": user})

    async def _login(self, request: web.Request) -> web.Response:
        if self.auth_mode == "cloud":
            return self._err("请通过云账号登录", 403)
        body = await self._json(request)
        username = str(body.get("username") or "").strip()
        password = str(body.get("password") or "")
        if not username or not password:
            return self._err("请输入用户名和密码", 400)

        ip = request.remote or "unknown"
        if not self.limiter.allow(f"login:{ip}:{username.lower()}", 10, 600):
            return self._err("尝试太频繁，请 10 分钟后再试", 429)

        row = await self.store.get_user_by_username(username)
        if row is None:
            return self._err("用户名或密码错误", 401)
        if row["disabled"]:
            return self._err("账号已被停用", 403)
        matched = await asyncio.to_thread(
            verify_password, row["password_hash"], password
        )
        if not matched:
            return self._err("用户名或密码错误", 401)

        await self.store.touch_login(row["id"])
        token = create_token(self.jwt_secret, row["id"], row["username"], self.token_ttl)
        return self._ok({"token": token, "user": public_user(row)})

    async def _sms_send(self, request: web.Request) -> web.Response:
        if self.auth_mode == "cloud":
            return self._err("请通过云账号登录", 403)
        body = await self._json(request)
        phone = normalize_phone(body.get("phone"))
        ip = request.remote or "unknown"
        if not self.limiter.allow(f"sms:phone:{phone}", 1, 60):
            return self._err("验证码发送太频繁，请 60 秒后再试", 429)
        if not self.limiter.allow(f"sms:ip:{ip}", 10, 3600):
            return self._err("请求太频繁，请稍后再试", 429)

        code = (
            self.dev_sms_code
            if self.sms_mode == "dev"
            else f"{secrets.randbelow(1000000):06d}"
        )
        expires = (
            datetime.now(timezone.utc) + timedelta(seconds=self.sms_ttl)
        ).isoformat(timespec="seconds")
        await self.store.save_sms_code(
            phone, hash_sms_code(self.jwt_secret, phone, code), expires
        )

        if self.sms_mode == "dev":
            logger.info("开发模式短信验证码 phone=%s code=%s", mask_phone(phone), code)
            return self._ok({"dev_code": code, "expires_in": self.sms_ttl})
        logger.warning(
            "短信服务未配置（sms_mode=%s），phone=%s",
            self.sms_mode,
            mask_phone(phone),
        )
        return self._err("短信服务未配置，请联系管理员", 503)

    async def _sms_login(self, request: web.Request) -> web.Response:
        if self.auth_mode == "cloud":
            return self._err("请通过云账号登录", 403)
        body = await self._json(request)
        phone = normalize_phone(body.get("phone"))
        code = str(body.get("code") or "").strip()
        if len(code) != 6 or not code.isdigit():
            return self._err("验证码应为 6 位数字", 400)

        if not self.limiter.allow(f"smslogin:{phone}", 10, 600):
            return self._err("尝试太频繁，请 10 分钟后再试", 429)

        row = await self.store.get_sms_code(phone)
        if row is None:
            return self._err("验证码已过期，请重新获取", 401)
        if int(row["attempts"]) >= 5:
            await self.store.delete_sms_code(phone)
            return self._err("错误次数过多，请重新获取验证码", 429)
        now = datetime.now(timezone.utc).isoformat(timespec="seconds")
        if row["expires_at"] < now:
            await self.store.delete_sms_code(phone)
            return self._err("验证码已过期，请重新获取", 401)
        if not secrets.compare_digest(
            row["code_hash"], hash_sms_code(self.jwt_secret, phone, code)
        ):
            await self.store.bump_sms_attempts(phone)
            return self._err("验证码不正确", 401)

        await self.store.delete_sms_code(phone)
        user_row = await self.store.get_user_by_username(phone)
        is_new = False
        if user_row is None:
            user = await self.store.create_user(phone, "", mask_phone(phone))
            if user is None:
                return self._err("账号创建失败，请重试", 500)
            is_new = True
        else:
            if user_row["disabled"]:
                return self._err("账号已被停用", 403)
            user = public_user(user_row)

        await self.store.touch_login(user["id"])
        token = create_token(self.jwt_secret, user["id"], phone, self.token_ttl)
        return self._ok({"token": token, "user": user, "is_new": is_new})

    async def _me(self, request: web.Request) -> web.Response:
        return self._ok({"user": public_user(request["user"])})

    async def _put_me(self, request: web.Request) -> web.Response:
        user = request["user"]
        body = await self._json(request)
        nickname = None
        if "nickname" in body:
            nickname = str(body.get("nickname") or "").strip()
            if not nickname or len(nickname) > 20:
                return self._err("昵称需为 1-20 个字", 400)
        avatar_media_id = None
        if "avatar_media_id" in body:
            avatar_media_id = str(body.get("avatar_media_id") or "").strip()
            if avatar_media_id:
                media = await self.store.get_media(avatar_media_id)
                if media is None or media["user_id"] != user["id"]:
                    return self._err("头像文件不存在", 404)
                if media["kind"] != "image":
                    return self._err("头像需要图片", 400)
        await self.store.update_user_profile(
            user["id"], nickname=nickname, avatar_media_id=avatar_media_id
        )
        updated = await self.store.get_user_by_id(user["id"])
        return self._ok({"user": public_user(updated)})

    async def _post_merge_guest(self, request: web.Request) -> web.Response:
        user = request["user"]
        if self.auth_mode != "cloud" or not self.cloud_jwt_secret:
            return self._err("只有云账号模式支持合并", 400)
        body = await self._json(request)
        cloud_token = str(body.get("cloud_token") or "").strip()
        if not cloud_token:
            return self._err("缺少云账号凭证", 400)
        payload = decode_token(self.cloud_jwt_secret, cloud_token)
        if not payload or not payload.get("sub"):
            return self._err("云账号凭证无效", 401)
        merged = await self.store.merge_users(payload["sub"], user["id"])
        return self._ok({"merged": merged})

    async def _get_user_avatar(self, request: web.Request) -> web.Response:
        target = await self.store.get_user_by_id(request.match_info["user_id"])
        if target is None or not target["avatar_media_id"]:
            return self._err("没有头像", 404)
        media = await self.store.get_media(target["avatar_media_id"])
        if media is None:
            return self._err("头像不存在", 404)
        path = Path(media["path"])
        if not path.is_file():
            return self._err("头像文件丢失", 404)
        return web.FileResponse(
            path,
            headers={"Content-Type": media["mime"] or "image/jpeg"},
        )    # ---------- 消息 ----------
    async def _get_messages(self, request: web.Request) -> web.Response:
        user = request["user"]
        try:
            limit = _int(request.query.get("limit"), 50, 1, 100)
            before_raw = request.query.get("before")
            before = int(before_raw) if before_raw else None
        except ValueError:
            return self._err("分页参数不合法", 400)
        messages = await self.store.list_messages(user["id"], limit, before)
        return self._ok({"messages": messages})

    async def _post_message(self, request: web.Request) -> web.Response:
        user = request["user"]
        body = await self._json(request)
        parts = self._validate_parts(body.get("parts"))
        client_id = str(body.get("client_id") or "")[:64] or None

        used = await self.store.get_usage(user["id"], today())
        if used >= self.max_per_day:
            return self._err("今天的消息额度用完了，明天再来吧", 429)
        if not self.limiter.allow(f"message:{user['id']}", 30, 60):
            return self._err("发得太快了，缓一缓", 429)
        if self.on_user_message is None:
            return self._err("聊天服务未启动", 503)

        for part in parts:
            if part["type"] in MEDIA_KINDS:
                row = await self.store.get_media(part["media"])
                if row is None or row["user_id"] != user["id"]:
                    return self._err("媒体文件不存在", 403)

        reply_to = None
        raw_reply = body.get("reply_to")
        if raw_reply not in (None, "", 0, "0"):
            try:
                reply_to = int(raw_reply)
            except (TypeError, ValueError):
                return self._err("reply_to 不合法", 400)
            target = await self.store.get_message(reply_to)
            if (
                target is None
                or target.get("user_id") != user["id"]
                or target.get("recalled_at")
            ):
                return self._err("引用的消息不存在", 400)

        message = await self.store.add_message(
            user["id"], "user", parts, client_id, reply_to
        )
        await self.store.incr_usage(user["id"], today())
        await self.broadcast(user["id"], {"type": "message", "message": message})
        await self.set_typing(user["id"], True)

        try:
            await self.on_user_message(user, parts, client_id or message["id"])
        except Exception:
            logger.exception("App 消息处理失败 user=%s", user["id"])
            await self.set_typing(user["id"], False)
            return self._err("消息处理失败", 500)
        return self._ok({"message": message})

    async def _recall_message(self, request: web.Request) -> web.Response:
        user = request["user"]
        try:
            message_id = int(request.match_info["message_id"])
        except (TypeError, ValueError):
            return self._err("消息 id 不合法", 400)
        message = await self.store.get_message(message_id)
        if (
            message is None
            or message.get("user_id") != user["id"]
            or message.get("role") != "user"
        ):
            return self._err("消息不存在", 404)
        if message.get("recalled_at"):
            return self._ok({"message": message})
        try:
            created = datetime.fromisoformat(message["created_at"])
        except (TypeError, ValueError):
            created = datetime.now(timezone.utc)
        if (datetime.now(timezone.utc) - created).total_seconds() > 120:
            return self._err("超过 2 分钟，不能撤回", 400)
        await self.store.recall_message(message_id, user["id"])
        await self.broadcast(
            user["id"], {"type": "message_recalled", "id": message_id}
        )
        updated = await self.store.get_message(message_id)
        return self._ok({"message": updated})

    def _validate_parts(self, raw) -> list[dict]:
        if not isinstance(raw, list) or not raw:
            raise ValidationError("消息不能为空")
        parts: list[dict] = []
        total_chars = 0
        for item in raw[:MAX_PARTS]:
            if not isinstance(item, dict):
                continue
            kind = item.get("type")
            if kind == "plain":
                text = str(item.get("text") or "")
                if text.strip():
                    total_chars += len(text)
                    parts.append({"type": "plain", "text": text})
            elif kind in MEDIA_KINDS:
                media = str(item.get("media") or "").strip()
                if not media:
                    raise ValidationError("媒体消息缺少 media")
                parts.append(
                    {
                        "type": kind,
                        "media": media,
                        "filename": str(item.get("filename") or "")[:120],
                    }
                )
            else:
                raise ValidationError(f"不支持的消息类型: {kind}")
        if not parts:
            raise ValidationError("消息不能为空")
        if total_chars > self.max_chars:
            raise ValidationError(f"消息过长（上限 {self.max_chars} 字）")
        return parts

    # ---------- 设置 ----------
    async def _get_settings(self, request: web.Request) -> web.Response:
        user = request["user"]
        settings = await self.store.get_settings(user["id"])
        return self._ok({"settings": settings, "schema": self.settings_schema})

    async def _put_settings(self, request: web.Request) -> web.Response:
        user = request["user"]
        body = await self._json(request)
        settings = body.get("settings")
        if not isinstance(settings, dict):
            return self._err("settings 必须是对象", 400)
        encoded = json.dumps(settings, ensure_ascii=False)
        if len(encoded.encode("utf-8")) > MAX_SETTINGS_BYTES:
            return self._err("设置太大", 413)
        await self.store.save_settings(user["id"], settings)
        return self._ok({"settings": settings})

    async def _options(self, request: web.Request) -> web.Response:
        return self._ok(
            {
                "personas": self.personas,
                "voices": self.voices,
                "register_mode": self.register_mode,
            }
        )

    # ---------- 媒体 ----------
    async def _upload_media(self, request: web.Request) -> web.Response:
        user = request["user"]
        if not request.content_type.startswith("multipart/"):
            return self._err("需要 multipart/form-data", 415)
        reader = await request.multipart()
        while True:
            part = await reader.next()
            if part is None:
                break
            if part.name != "file":
                await part.release()
                continue

            filename = str(part.filename or "upload.bin")
            mime = part.headers.get("Content-Type", "application/octet-stream")
            kind = self._kind_from_mime(mime)
            suffix = self._safe_suffix(filename)
            media_id = uuid.uuid4().hex
            dest = self.media_dir / f"{media_id}{suffix}"
            size = 0
            try:
                with dest.open("wb") as handle:
                    while True:
                        chunk = await part.read_chunk(64 * 1024)
                        if not chunk:
                            break
                        size += len(chunk)
                        if size > self.max_media_bytes:
                            raise ValidationError("文件太大")
                        handle.write(chunk)
            except Exception:
                dest.unlink(missing_ok=True)
                raise

            row = await self.store.add_media(
                user_id=user["id"],
                kind=kind,
                path=str(dest),
                filename=filename[:120],
                mime=mime,
                size=size,
            )
            return self._ok(
                {
                    "media": {
                        "id": row["id"],
                        "kind": kind,
                        "filename": filename,
                        "size": size,
                    }
                }
            )
        return self._err("缺少文件字段 file", 400)

    async def _get_media(self, request: web.Request) -> web.Response:
        user = request["user"]
        row = await self.store.get_media(request.match_info["media_id"])
        if row is None:
            return self._err("文件不存在", 404)
        if row["user_id"] != user["id"] and not user["is_admin"]:
            return self._err("无权访问", 403)
        path = Path(row["path"])
        if not path.is_file():
            return self._err("文件已丢失", 404)
        response = web.FileResponse(path)
        response.headers["Content-Type"] = row["mime"] or "application/octet-stream"
        return response

    @staticmethod
    def _kind_from_mime(mime: str) -> str:
        if mime.startswith("image/"):
            return "image"
        if mime.startswith("audio/"):
            return "record"
        if mime.startswith("video/"):
            return "video"
        return "file"

    @staticmethod
    def _safe_suffix(filename: str) -> str:
        suffix = Path(filename).suffix.lower()
        if 1 < len(suffix) <= 10 and suffix[1:].isalnum():
            return suffix
        return ""

    # ---------- WebSocket ----------
    async def _ws(self, request: web.Request) -> web.StreamResponse:
        token = request.query.get("token", "")
        user = await self._user_from_token(token)

        ws = web.WebSocketResponse(heartbeat=30, max_msg_size=64 * 1024)
        await ws.prepare(request)
        if not user or user["disabled"]:
            await ws.close(code=1008, message=b"unauthorized")
            return ws

        uid = user["id"]
        self._connections[uid].add(ws)
        try:
            await ws.send_json({"type": "ready", "user": public_user(user)})
            async for msg in ws:
                if msg.type == WSMsgType.TEXT and msg.data == "ping":
                    await ws.send_json({"type": "pong"})
        finally:
            self._connections[uid].discard(ws)
            if not self._connections[uid]:
                self._connections.pop(uid, None)
        return ws

    # ---------- 推送 ----------
    async def broadcast(self, user_id: str, payload: dict) -> None:
        for ws in list(self._connections.get(user_id, ())):
            if ws.closed:
                self._connections[user_id].discard(ws)
                continue
            try:
                await ws.send_json(payload)
            except Exception:
                self._connections[user_id].discard(ws)

    async def set_typing(self, user_id: str, value: bool) -> None:
        await self.broadcast(user_id, {"type": "typing", "value": bool(value)})

    async def deliver_bot(self, user_id: str, parts: list[dict]) -> dict | None:
        if not parts:
            return None
        message = await self.store.add_message(user_id, "bot", parts)
        await self.broadcast(user_id, {"type": "message", "message": message})
        await self.set_typing(user_id, False)
        return message

    # ---------- 媒体（给平台适配器用） ----------
    async def import_media(
        self, user_id: str, source_path: str | Path, kind: str, filename: str = ""
    ) -> dict | None:
        source = Path(source_path)
        if not source.is_file():
            return None
        suffix = self._safe_suffix(filename or source.name)
        media_id = uuid.uuid4().hex
        dest = self.media_dir / f"{media_id}{suffix}"
        await asyncio.to_thread(shutil.copy2, source, dest)
        mime = mimetypes.guess_type(dest.name)[0] or "application/octet-stream"
        row = await self.store.add_media(
            user_id=user_id,
            kind=kind,
            path=str(dest),
            filename=(filename or source.name)[:120],
            mime=mime,
            size=dest.stat().st_size,
        )
        return {"type": kind, "media": row["id"], "filename": row["filename"]}

    async def resolve_media(self, media_id: str, user_id: str) -> Path | None:
        row = await self.store.get_media(media_id)
        if row is None or row["user_id"] != user_id:
            return None
        path = Path(row["path"])
        return path if path.is_file() else None

    # ---------- 健康数据 ----------
    @staticmethod
    def _validate_health_day(item) -> dict:
        if not isinstance(item, dict):
            raise ValidationError("day 必须是对象")
        raw_date = str(item.get("date") or "")
        try:
            parsed = parse_date(raw_date)
        except ValueError:
            raise ValidationError(f"日期格式应为 YYYY-MM-DD: {raw_date}") from None

        def number(key: str, low: float, high: float, cast=int):
            value = item.get(key)
            if value is None:
                return None
            try:
                result = cast(value)
            except (TypeError, ValueError):
                raise ValidationError(f"{key} 不是数字") from None
            if not low <= result <= high:
                raise ValidationError(f"{key} 超出范围")
            return result

        return {
            "date": parsed.isoformat(),
            "sleep_min": number("sleep_min", 0, 1440),
            "deep_min": number("deep_min", 0, 1440),
            "rem_min": number("rem_min", 0, 1440),
            "hr_rest": number("hr_rest", 20, 260),
            "hr_max": number("hr_max", 20, 260),
            "hrv": number("hrv", 0, 500, float),
            "spo2_min": number("spo2_min", 50, 100),
            "steps": number("steps", 0, 200000),
            "active_min": number("active_min", 0, 1440),
            "workout_min": number("workout_min", 0, 1440),
            "source": (str(item.get("source") or "")[:40] or None),
        }

    async def _post_health_days(self, request: web.Request) -> web.Response:
        user = request["user"]
        body = await self._json(request)
        raw_days = body.get("days")
        if not isinstance(raw_days, list) or not raw_days:
            return self._err("days 不能为空", 400)
        if len(raw_days) > 31:
            return self._err("一次最多上传 31 天", 400)
        days = [self._validate_health_day(item) for item in raw_days]
        await self.store.upsert_health_days(user["id"], days)

        alerts = []
        for day in days:
            alerts.extend(await self._evaluate_day(public_user(user), day))
        return self._ok({"saved": len(days), "alerts": alerts})

    async def _get_health_days(self, request: web.Request) -> web.Response:
        user = request["user"]
        days = _int(request.query.get("days"), 7, 1, 31)
        start = (date.today() - timedelta(days=days - 1)).isoformat()
        rows = await self.store.list_health_days(user["id"], start=start, limit=days)
        return self._ok({"days": rows})

    async def _health_summary(self, request: web.Request) -> web.Response:
        user = request["user"]
        days = _int(request.query.get("days"), 7, 1, 31)
        start = (date.today() - timedelta(days=days - 1)).isoformat()
        rows = await self.store.list_health_days(user["id"], start=start, limit=days)
        return self._ok({"summary": build_summary(rows), "days": rows})

    async def _get_health_days(self, request: web.Request) -> web.Response:
        user = request["user"]
        start = str(request.query.get("start") or "").strip()
        end = str(request.query.get("end") or "").strip()
        if not start or not end:
            tz = ZoneInfo(self.report_timezone)
            today = datetime.now(tz).date()
            monday = monday_of(today)
            start = monday.isoformat()
            end = (monday + timedelta(days=6)).isoformat()
        try:
            start_day = date.fromisoformat(start)
            end_day = date.fromisoformat(end)
        except ValueError:
            return self._err("日期格式应为 YYYY-MM-DD", 400)
        if end_day < start_day or (end_day - start_day).days > 62:
            return self._err("日期范围不合法", 400)
        rows = await self.store.list_health_days(
            user["id"], start=start, end=end, limit=63
        )
        return self._ok({"days": rows})

    async def _put_health_day(self, request: web.Request) -> web.Response:
        user = request["user"]
        try:
            day = date.fromisoformat(request.match_info["day"])
        except ValueError:
            return self._err("日期格式应为 YYYY-MM-DD", 400)
        tz = ZoneInfo(self.report_timezone)
        today = datetime.now(tz).date()
        if day > today:
            return self._err("不能修改未来日期", 400)
        if (today - day).days > 31:
            return self._err("只能修改最近 31 天的记录", 400)
        body = await self._json(request)
        rows = await self.store.list_health_days(
            user["id"], start=day.isoformat(), end=day.isoformat(), limit=1
        )
        merged = dict(rows[0]) if rows else {"date": day.isoformat()}
        changed = False
        try:
            if "sleep_hours" in body and body["sleep_hours"] not in (None, ""):
                hours = float(body["sleep_hours"])
                if not 0 <= hours <= 24:
                    raise ValidationError("睡眠时长应在 0-24 小时")
                merged["sleep_min"] = int(round(hours * 60))
                changed = True
            elif "sleep_min" in body and body["sleep_min"] not in (None, ""):
                minutes = int(body["sleep_min"])
                if not 0 <= minutes <= 1440:
                    raise ValidationError("睡眠分钟数应在 0-1440")
                merged["sleep_min"] = minutes
                changed = True
            if "hr_rest" in body and body["hr_rest"] not in (None, ""):
                value = int(body["hr_rest"])
                if not 30 <= value <= 220:
                    raise ValidationError("静息心率应在 30-220")
                merged["hr_rest"] = value
                changed = True
            if "steps" in body and body["steps"] not in (None, ""):
                value = int(body["steps"])
                if not 0 <= value <= 200000:
                    raise ValidationError("步数应在 0-200000")
                merged["steps"] = value
                changed = True
            if "spo2_min" in body and body["spo2_min"] not in (None, ""):
                value = int(body["spo2_min"])
                if not 50 <= value <= 100:
                    raise ValidationError("血氧应在 50-100")
                merged["spo2_min"] = value
                changed = True
            if "note" in body:
                merged["note"] = str(body.get("note") or "").strip()[:200]
                changed = True
        except (TypeError, ValueError, ValidationError) as exc:
            return self._err(str(exc) or "数值格式不正确", 400)
        if not changed:
            return self._err("至少填写一项健康记录", 400)
        merged["date"] = day.isoformat()
        merged["source"] = (
            "phone"
            if str(body.get("source") or "").strip().lower() == "phone"
            else "manual"
        )
        await self.store.upsert_health_days(user["id"], [merged])
        rows = await self.store.list_health_days(
            user["id"], start=day.isoformat(), end=day.isoformat(), limit=1
        )
        return self._ok({"day": rows[0] if rows else merged})

    async def _post_health_event(self, request: web.Request) -> web.Response:
        user = request["user"]
        body = await self._json(request)
        kind = str(body.get("kind") or "").strip()
        if kind not in {"sos", "fall", "hr_high", "spo2_low", "manual"}:
            return self._err("不支持的事件类型", 400)
        value = body.get("value")
        if value is not None:
            try:
                value = float(value)
            except (TypeError, ValueError):
                return self._err("value 不是数字", 400)
        payload = body.get("payload") if isinstance(body.get("payload"), dict) else {}
        occurred = str(body.get("occurred_at") or "").strip() or None
        event = await self.store.add_health_event(
            user["id"], kind, value, "high", payload, occurred
        )

        owner = public_user(user)
        alerts = []
        if kind in ("sos", "fall"):
            alert = await self._raise_alert(owner, kind, value or 0.0)
            if alert:
                alerts.append(alert)
        else:
            metric = {"hr_high": "hr_max", "spo2_low": "spo2_min"}.get(kind)
            if metric and value is not None:
                for rule in await self.store.rules_for_metric(user["id"], metric):
                    if compare(rule["op"], value, float(rule["threshold"])):
                        alert = await self._raise_alert(owner, metric, value, rule=rule)
                        if alert:
                            alerts.append(alert)
        return self._ok({"event": event, "alerts": alerts})

    async def _get_health_events(self, request: web.Request) -> web.Response:
        user = request["user"]
        events = await self.store.list_health_events(user["id"], 50)
        return self._ok({"events": events})

    # ---------- 饮食（人工填写） ----------
    async def _post_diet(self, request: web.Request) -> web.Response:
        user = request["user"]
        body = await self._json(request)
        meal = str(body.get("meal") or "").strip()
        if meal not in ("breakfast", "lunch", "dinner", "snack"):
            return self._err("meal 只能是 breakfast/lunch/dinner/snack", 400)
        content = str(body.get("content") or "").strip()
        if not content or len(content) > 300:
            return self._err("内容需 1-300 字", 400)
        raw_date = str(body.get("date") or "").strip()
        if raw_date:
            try:
                day = parse_date(raw_date)
            except ValueError:
                return self._err("日期格式应为 YYYY-MM-DD", 400)
        else:
            day = datetime.now(ZoneInfo(self.report_timezone)).date()
        log = await self.store.add_diet_log(
            user["id"], day.isoformat(), meal, content
        )
        return self._ok({"log": log})

    async def _get_diet(self, request: web.Request) -> web.Response:
        user = request["user"]
        raw_date = str(request.query.get("date") or "").strip()
        if raw_date:
            try:
                day = parse_date(raw_date)
            except ValueError:
                return self._err("日期格式应为 YYYY-MM-DD", 400)
            start = end = day.isoformat()
        else:
            days = _int(request.query.get("days"), 7, 1, 31)
            end_day = datetime.now(ZoneInfo(self.report_timezone)).date()
            start = (end_day - timedelta(days=days - 1)).isoformat()
            end = end_day.isoformat()
        logs = await self.store.list_diet_logs(user["id"], start, end, 200)
        return self._ok({"logs": logs, "summary": self._diet_summary(logs)})

    async def _delete_diet(self, request: web.Request) -> web.Response:
        user = request["user"]
        ok = await self.store.delete_diet_log(
            request.match_info["log_id"], user["id"]
        )
        return self._ok() if ok else self._err("记录不存在", 404)

    @staticmethod
    def _diet_summary(logs: list[dict]) -> dict:
        labels = {
            "breakfast": "早餐",
            "lunch": "午餐",
            "dinner": "晚餐",
            "snack": "加餐",
        }
        by_day: dict[str, list[str]] = {}
        for log in logs:
            by_day.setdefault(log["date"], []).append(
                f"{labels.get(log['meal'], log['meal'])}：{log['content']}"
            )
        return {"meals": len(logs), "days_logged": len(by_day), "by_day": by_day}

    @staticmethod
    def _report_diet_summary(
        logs: list[dict], start_iso: str, end_iso: str
    ) -> dict:
        """周报饮食：没有记录的餐默认按“没吃”提供，避免写成未记录。"""
        labels = {
            "breakfast": "早餐",
            "lunch": "午餐",
            "dinner": "晚餐",
            "snack": "加餐",
        }
        base = AppServer._diet_summary(logs)
        meal_days: dict[str, dict[str, list[str]]] = {}
        for log in logs:
            day = log["date"]
            meal = log["meal"]
            meal_days.setdefault(day, {}).setdefault(meal, []).append(
                str(log.get("content") or "")
            )
        status: dict[str, dict[str, list[str]]] = {}
        current = date.fromisoformat(start_iso)
        end = date.fromisoformat(end_iso)
        while current <= end:
            day_iso = current.isoformat()
            day_logs = meal_days.get(day_iso, {})
            status[day_iso] = {
                label: (day_logs.get(key) or ["没吃"])
                for key, label in labels.items()
            }
            current += timedelta(days=1)
        base["meal_status"] = status
        return base

    # ---------- 疲劳 ----------
    async def _get_fatigue(self, request: web.Request) -> web.Response:
        user = request["user"]
        days = _int(request.query.get("days"), 3, 1, 14)
        end_day = datetime.now(ZoneInfo(self.report_timezone)).date()
        start = (end_day - timedelta(days=days - 1)).isoformat()
        rows = await self.store.list_health_days(
            user["id"], start=start, end=end_day.isoformat(), limit=days
        )
        return self._ok({"fatigue": compute_fatigue(rows)})

    async def _evaluate_day(self, user: dict, day: dict) -> list[dict]:
        raised = []
        for metric in ("hr_rest", "hr_max", "spo2_min"):
            value = day.get(metric)
            if value is None:
                continue
            for rule in await self.store.rules_for_metric(user["id"], metric):
                if compare(rule["op"], float(value), float(rule["threshold"])):
                    alert = await self._raise_alert(
                        user, metric, float(value), rule=rule
                    )
                    if alert:
                        raised.append(alert)
        return raised

    # ---------- 分组 ----------
    async def _get_groups(self, request: web.Request) -> web.Response:
        user = request["user"]
        groups = await self.store.list_visible_groups(user["id"])
        for group in groups:
            group["members"] = await self.store.list_group_members(group["id"])
            group["is_owner"] = group["owner_id"] == user["id"]
        return self._ok({"groups": groups})

    async def _post_group(self, request: web.Request) -> web.Response:
        user = request["user"]
        body = await self._json(request)
        kind = str(body.get("kind") or "").strip()
        if kind not in ("family", "company"):
            return self._err("kind 只能是 family 或 company", 400)
        name = str(body.get("name") or "").strip()[:40]
        if not name:
            name = "家庭" if kind == "family" else "公司"
        if len(await self.store.list_groups(user["id"])) >= 10:
            return self._err("分组数量已达上限", 400)
        group = await self.store.create_group(user["id"], kind, name)
        group["members"] = []
        group["is_owner"] = True
        expires = (
            datetime.now(timezone.utc) + timedelta(days=7)
        ).isoformat(timespec="seconds")
        invite = await self.store.create_group_invite(
            group["id"], user["id"], expires, 20
        )
        return self._ok({"group": group, "invite": invite})

    async def _post_group_invite(self, request: web.Request) -> web.Response:
        user = request["user"]
        group_id = request.match_info["group_id"]
        group = await self.store.get_group(group_id)
        if group is None or group["owner_id"] != user["id"]:
            return self._err("分组不存在", 404)
        expires = (
            datetime.now(timezone.utc) + timedelta(days=7)
        ).isoformat(timespec="seconds")
        invite = await self.store.create_group_invite(
            group_id, user["id"], expires, 20
        )
        if invite is None:
            return self._err("生成邀请码失败，请重试", 500)
        return self._ok({"invite": invite})

    async def _post_group_join(self, request: web.Request) -> web.Response:
        user = request["user"]
        body = await self._json(request)
        code = str(body.get("code") or "").strip().upper()
        if len(code) != 6:
            return self._err("邀请码应为 6 位", 400)
        invite = await self.store.get_group_invite(code)
        if invite is None:
            return self._err("邀请码无效", 404)
        group_row = await self.store.get_group(invite["group_id"])
        if group_row is None:
            return self._err("分组不存在", 404)
        group = dict(group_row)
        if group["owner_id"] == user["id"] or await self.store.is_group_member(
            group["id"], user["id"]
        ):
            group["members"] = await self.store.list_group_members(group["id"])
            group["is_owner"] = group["owner_id"] == user["id"]
            return self._ok({"group": group, "joined": False})
        if not await self.store.consume_group_invite(code):
            return self._err("邀请码已过期或已用完", 400)
        await self.store.add_group_member(
            group["id"], "app", user["id"], user["nickname"] or user["username"]
        )
        group["members"] = await self.store.list_group_members(group["id"])
        group["is_owner"] = False
        return self._ok({"group": group, "joined": True})

    async def _post_guest_join(self, request: web.Request) -> web.Response:
        """家人模式：云账号登录后，用群邀请码进入，不需要自己的 Bot。"""
        header = request.headers.get("Authorization", "")
        cloud_token = header[7:].strip() if header.startswith("Bearer ") else ""
        if not cloud_token or not self.cloud_jwt_secret:
            return self._err("请先登录云账号", 401)
        payload = decode_token(self.cloud_jwt_secret, cloud_token)
        if not payload or not payload.get("sub"):
            return self._err("云登录已过期，请重新登录", 401)
        body = await self._json(request)
        code = str(body.get("code") or "").strip().upper()
        nickname = str(body.get("nickname") or "").strip()[:20]
        if len(code) != 6:
            return self._err("邀请码应为 6 位", 400)
        invite = await self.store.get_group_invite(code)
        if invite is None:
            return self._err("邀请码无效", 404)
        group_row = await self.store.get_group(invite["group_id"])
        if group_row is None:
            return self._err("群不存在", 404)
        group = dict(group_row)
        user = await self.store.get_or_create_shadow_user(payload["sub"])
        if nickname:
            await self.store.update_user_profile(user["id"], nickname=nickname)
            user = await self.store.get_user_by_id(user["id"])
        member = await self.store.get_group_member(group["id"], user["id"])
        joined = False
        if member is None:
            if not await self.store.consume_group_invite(code):
                return self._err("邀请码已过期或已用完", 400)
            await self.store.add_group_member(
                group["id"],
                "app",
                user["id"],
                (user["nickname"] or user["username"]),
            )
            joined = True
        token = create_token(
            self.jwt_secret, user["id"], user["username"], self.token_ttl
        )
        group["members"] = await self.store.list_group_members(group["id"])
        group["is_owner"] = group["owner_id"] == user["id"]
        return self._ok(
            {
                "guest": True,
                "token": token,
                "user": public_user(user),
                "group": group,
                "joined": joined,
            }
        )

    async def _group_access(self, user: dict, group_id: str) -> dict | None:
        group = await self.store.get_group(group_id)
        if group is None:
            return None
        if group["owner_id"] == user["id"]:
            return group
        if await self.store.is_group_member(group_id, user["id"]):
            return group
        return None

    @staticmethod
    def _group_mute_until(member) -> str | None:
        if member is None:
            return None
        until = member["muted_until"] if "muted_until" in member.keys() else None
        if until:
            try:
                deadline = datetime.fromisoformat(until)
                if deadline.tzinfo is None:
                    deadline = deadline.replace(tzinfo=timezone.utc)
            except (TypeError, ValueError):
                return "forever"
            if deadline > datetime.now(timezone.utc):
                return until
            return None
        return "forever" if member["muted"] else None

    async def _get_group_messages(self, request: web.Request) -> web.Response:
        user = request["user"]
        group_id = request.match_info["group_id"]
        group = await self._group_access(user, group_id)
        if group is None:
            return self._err("分组不存在或无权查看", 404)
        limit = _int(request.query.get("limit"), 50, 1, 200)
        messages = await self.store.list_group_messages(group_id, limit)
        return self._ok({"messages": messages})

    async def _post_group_message(self, request: web.Request) -> web.Response:
        user = request["user"]
        group_id = request.match_info["group_id"]
        group = await self._group_access(user, group_id)
        if group is None:
            return self._err("分组不存在或无权发言", 404)
        member = await self.store.get_group_member(group_id, user["id"])
        mute_until = self._group_mute_until(member)
        if mute_until:
            if mute_until == "forever":
                return self._err("你已被永久禁言", 403)
            return self._err(f"你已被禁言至 {mute_until}", 403)
        body = await self._json(request)
        text = str(body.get("text") or "").strip()
        if not text or len(text) > 2000:
            return self._err("消息长度应为 1-2000 字", 400)
        reply_to = str(body.get("reply_to") or "").strip() or None
        if reply_to:
            target = await self.store.get_group_message(group_id, reply_to)
            if target is None or target.get("recalled_at"):
                return self._err("引用的消息不存在", 400)
        parts = [{"type": "plain", "text": text}]
        message = await self.store.add_group_message(
            group_id,
            user["id"],
            user["nickname"] or user["username"],
            parts,
            reply_to,
        )
        recipients = {group["owner_id"]}
        for member in await self.store.list_group_members(group_id):
            if member["channel"] == "app":
                recipients.add(member["address"])
        recipients.discard(user["id"])
        for recipient in recipients:
            await self.broadcast(
                recipient,
                {"type": "group_message", "group_id": group_id, "message": message},
            )
        if self.on_group_message is not None:
            try:
                await self.on_group_message(group, user, text)
            except Exception:
                logger.exception("App 群消息处理失败 group=%s", group_id)
        return self._ok({"message": message})

    async def _recall_group_message(self, request: web.Request) -> web.Response:
        user = request["user"]
        group_id = request.match_info["group_id"]
        group = await self._group_access(user, group_id)
        if group is None:
            return self._err("分组不存在或无权操作", 404)
        message = await self.store.get_group_message(
            group_id, request.match_info["message_id"]
        )
        if message is None:
            return self._err("消息不存在", 404)
        is_owner = group["owner_id"] == user["id"]
        if message["sender_id"] != user["id"] and not is_owner:
            return self._err("只能撤回自己的消息", 403)
        if message.get("recalled_at"):
            return self._ok({"message": message})
        if not is_owner:
            try:
                created = datetime.fromisoformat(message["created_at"])
            except (TypeError, ValueError):
                created = datetime.now(timezone.utc)
            if (datetime.now(timezone.utc) - created).total_seconds() > 120:
                return self._err("超过 2 分钟，不能撤回", 400)
        await self.store.recall_group_message(group_id, message["id"])
        recipients = {group["owner_id"]}
        for member in await self.store.list_group_members(group_id):
            if member["channel"] == "app":
                recipients.add(member["address"])
        for recipient in recipients:
            await self.broadcast(
                recipient,
                {
                    "type": "group_message_recalled",
                    "group_id": group_id,
                    "id": message["id"],
                },
            )
        updated = await self.store.get_group_message(group_id, message["id"])
        return self._ok({"message": updated})

    async def _put_group_announcement(self, request: web.Request) -> web.Response:
        user = request["user"]
        group_id = request.match_info["group_id"]
        group = await self.store.get_group(group_id)
        if group is None or group["owner_id"] != user["id"]:
            return self._err("只有管理员能改群公告", 403)
        body = await self._json(request)
        text = str(body.get("text") or "").strip()
        if len(text) > 500:
            return self._err("群公告最多 500 字", 400)
        await self.store.set_group_announcement(group_id, text)
        recipients = {group["owner_id"]}
        for member in await self.store.list_group_members(group_id):
            if member["channel"] == "app":
                recipients.add(member["address"])
        for recipient in recipients:
            await self.broadcast(
                recipient,
                {
                    "type": "group_announcement",
                    "group_id": group_id,
                    "text": text,
                },
            )
        return self._ok({"announcement": text})

    async def _post_group_mute(self, request: web.Request) -> web.Response:
        user = request["user"]
        group_id = request.match_info["group_id"]
        group = await self.store.get_group(group_id)
        if group is None or group["owner_id"] != user["id"]:
            return self._err("只有管理员能禁言", 403)
        target_id = request.match_info["user_id"]
        if target_id == group["owner_id"]:
            return self._err("不能禁言群主", 400)
        member = await self.store.get_group_member(group_id, target_id)
        if member is None:
            return self._err("成员不存在", 404)
        body = await self._json(request)
        muted = bool(body.get("muted"))
        muted_until = None
        if muted:
            raw_until = str(body.get("until") or "").strip()
            if raw_until:
                try:
                    deadline = datetime.fromisoformat(raw_until)
                    if deadline.tzinfo is None:
                        deadline = deadline.replace(tzinfo=timezone.utc)
                except (TypeError, ValueError):
                    return self._err("until 时间格式不正确", 400)
                if deadline <= datetime.now(timezone.utc):
                    return self._err("until 必须晚于当前时间", 400)
                muted_until = deadline.isoformat(timespec="seconds")
            else:
                try:
                    minutes = int(body.get("duration_minutes") or 0)
                except (TypeError, ValueError):
                    return self._err("duration_minutes 不合法", 400)
                if minutes < 0 or minutes > 525_600:
                    return self._err("禁言时长需在 1 分钟到 1 年之间", 400)
                if minutes > 0:
                    muted_until = (
                        datetime.now(timezone.utc) + timedelta(minutes=minutes)
                    ).isoformat(timespec="seconds")
        await self.store.set_group_member_muted(
            group_id, target_id, muted, muted_until
        )
        await self.broadcast(
            target_id,
            {
                "type": "group_member_updated",
                "group_id": group_id,
                "muted": muted,
                "muted_until": muted_until,
            },
        )
        return self._ok({"muted": muted, "muted_until": muted_until})

    async def _put_group_member_relation(self, request: web.Request) -> web.Response:
        user = request["user"]
        group_id = request.match_info["group_id"]
        group = await self.store.get_group(group_id)
        if group is None or group["owner_id"] != user["id"]:
            return self._err("只有群主能设置身份关系", 403)
        target_id = request.match_info["user_id"]
        if target_id == group["owner_id"]:
            return self._err("不能设置群主的关系", 400)
        body = await self._json(request)
        relation = str(body.get("relation") or "").strip()[:20]
        ok = await self.store.set_group_member_relation(
            group_id, target_id, relation
        )
        if not ok:
            return self._err("成员不存在", 404)
        await self.broadcast(
            target_id,
            {
                "type": "group_member_updated",
                "group_id": group_id,
                "relation": relation,
            },
        )
        return self._ok({"relation": relation})

    async def _put_group_bot_relation(self, request: web.Request) -> web.Response:
        user = request["user"]
        group_id = request.match_info["group_id"]
        group = await self.store.get_group(group_id)
        if group is None or group["owner_id"] != user["id"]:
            return self._err("只有群主能设置 Bot 关系", 403)
        body = await self._json(request)
        relation = str(body.get("relation") or "").strip()[:20]
        await self.store.set_group_bot_relation(group_id, relation)
        return self._ok({"bot_relation": relation})

    async def _delete_group_member_user(self, request: web.Request) -> web.Response:
        user = request["user"]
        group_id = request.match_info["group_id"]
        group = await self.store.get_group(group_id)
        if group is None or group["owner_id"] != user["id"]:
            return self._err("只有管理员能移除成员", 403)
        target_id = request.match_info["user_id"]
        if target_id == group["owner_id"]:
            return self._err("不能移除群主", 400)
        removed = await self.store.remove_group_member(group_id, target_id)
        if not removed:
            return self._err("成员不存在", 404)
        await self.broadcast(
            target_id,
            {"type": "group_member_removed", "group_id": group_id},
        )
        return self._ok()

    async def _delete_group(self, request: web.Request) -> web.Response:
        user = request["user"]
        group_id = request.match_info["group_id"]
        group = await self.store.get_group(group_id)
        if group is None or group["owner_id"] != user["id"]:
            return self._err("分组不存在", 404)
        await self.store.delete_group(group_id, user["id"])
        return self._ok()

    async def _post_group_member(self, request: web.Request) -> web.Response:
        user = request["user"]
        group_id = request.match_info["group_id"]
        group = await self.store.get_group(group_id)
        if group is None or group["owner_id"] != user["id"]:
            return self._err("分组不存在", 404)
        body = await self._json(request)
        channel = str(body.get("channel") or "app").lower()
        address = str(body.get("address") or "").strip()
        if channel not in ("app", "email"):
            return self._err("channel 目前支持 app / email", 400)
        if not address:
            return self._err("address 不能为空", 400)
        if channel == "app":
            target = await self._resolve_app_user(address)
            if target is None:
                return self._err("找不到这个 App 用户", 400)
        elif "@" not in address or len(address) > 120:
            return self._err("邮箱格式不正确", 400)
        member = await self.store.add_group_member(
            group_id, channel, address, str(body.get("name") or "")[:40] or None
        )
        return self._ok({"member": member})

    async def _delete_member(self, request: web.Request) -> web.Response:
        user = request["user"]
        ok = await self.store.delete_group_member(
            request.match_info["member_id"], user["id"]
        )
        return self._ok() if ok else self._err("成员不存在", 404)

    async def _resolve_app_user(self, address: str) -> dict | None:
        row = await self.store.get_user_by_id(address)
        if row is None:
            row = await self.store.get_user_by_username(address)
        return dict(row) if row else None

    async def _find_group(self, user_id: str, kind: str) -> dict | None:
        for group in await self.store.list_groups(user_id):
            if group["kind"] == kind:
                return group
        return None

    # ---------- 周报 ----------
    async def _get_reports(self, request: web.Request) -> web.Response:
        user = request["user"]
        reports = await self.store.list_reports(user["id"], 12)
        return self._ok({"reports": reports})

    async def _post_generate_report(self, request: web.Request) -> web.Response:
        user = request["user"]
        body = await self._json(request)
        raw_week = str(body.get("week_start") or "").strip()
        if raw_week:
            try:
                week_start = monday_of(parse_date(raw_week))
            except ValueError:
                return self._err("week_start 格式应为 YYYY-MM-DD", 400)
        else:
            tz = ZoneInfo(self.report_timezone)
            week_start = monday_of(
                datetime.now(tz).date() - timedelta(days=7)
            )
        result = await self.generate_weekly_report(
            public_user(user), week_start, force=bool(body.get("force"))
        )
        if result is None:
            return self._err("没有健康数据，无法生成周报", 400)
        return self._ok(result)

    async def generate_weekly_report(
        self, user: dict, week_start: date, force: bool = False
    ) -> dict | None:
        user_id = user["id"]
        start = week_start.isoformat()
        end = (week_start + timedelta(days=6)).isoformat()
        existing = await self.store.get_report(user_id, start)
        if existing and not force:
            return {"report": dict(existing), "delivery": None, "existing": True}

        days = await self.store.list_health_days(
            user_id, start=start, end=end, limit=7
        )
        if not days:
            return None
        summary = build_summary(days)
        diet_logs = await self.store.list_diet_logs(user_id, start, end, 200)
        summary["diet"] = self._report_diet_summary(diet_logs, start, end)
        summary["daily"] = [
            {
                "date": day["date"],
                "sleep_hours": (
                    round(day["sleep_min"] / 60, 1)
                    if day.get("sleep_min") is not None
                    else None
                ),
                "hr_rest": day.get("hr_rest"),
                "steps": day.get("steps"),
                "spo2_min": day.get("spo2_min"),
                "note": day.get("note") or "",
            }
            for day in sorted(days, key=lambda item: item["date"])
        ]

        private_content = ""
        group_content = ""
        if self.report_writer is not None:
            try:
                private_content = (
                    await self.report_writer(user, summary, audience="private")
                ) or ""
            except TypeError:
                # 兼容只接收两个参数的旧版 report_writer。
                try:
                    private_content = (await self.report_writer(user, summary)) or ""
                except Exception:
                    logger.exception("私聊人格周报生成失败 user=%s", user_id)
            except Exception:
                logger.exception("私聊人格周报生成失败 user=%s", user_id)
            try:
                group_content = (
                    await self.report_writer(user, summary, audience="group")
                ) or ""
            except TypeError:
                try:
                    group_content = (await self.report_writer(user, summary)) or ""
                except Exception:
                    logger.exception("群聊人格周报生成失败 user=%s", user_id)
            except Exception:
                logger.exception("群聊人格周报生成失败 user=%s", user_id)
        if not private_content.strip():
            private_content = self._fallback_report(user, summary, audience="private")
        if not group_content.strip():
            group_content = self._fallback_report(user, summary, audience="group")

        report = await self.store.upsert_report(
            user_id, start, private_content.strip(), force=force
        )
        group = await self._find_group(user_id, "family")
        delivery = None
        if group is not None:
            await self.deliver_group_bot(
                group["id"],
                [
                    {
                        "type": "plain",
                        "text": (
                            f"【本周健康周报】\n{start} 周一 - {end} 周日\n"
                            f"{group_content.strip()}"
                        ),
                    }
                ],
            )
            delivery = await self._deliver_to_group(
                group,
                "本周健康周报",
                group_content.strip(),
                skip_owner=True,
            )
        # 私聊周报单独发给用户，不和家庭群版本混用。
        await self.deliver_bot(
            user_id,
            [
                {
                    "type": "plain",
                    "text": f"【只给你的本周周报】\n{private_content.strip()}",
                }
            ],
        )
        return {
            "report": report,
            "delivery": delivery,
            "incomplete": len(days) < self.report_min_days,
        }

    @staticmethod
    def _fallback_report(
        user: dict, summary: dict, audience: str = "private"
    ) -> str:
        name = user.get("nickname") or user.get("username") or "主人"
        heading = (
            f"{name}上周（{summary.get('week_start')} 周一 至 "
            f"{summary.get('week_end')} 周日）的健康小结："
            if audience == "group"
            else f"给你（{name}）上周（{summary.get('week_start')} 周一 至 "
            f"{summary.get('week_end')} 周日）的健康小结："
        )
        lines = [heading]
        for item in summary.get("daily") or []:
            bits = []
            if item.get("sleep_hours") is not None:
                bits.append(f"睡眠 {item['sleep_hours']} 小时")
            if item.get("hr_rest") is not None:
                bits.append(f"静息心率 {item['hr_rest']}")
            if item.get("steps") is not None:
                bits.append(f"走了 {item['steps']} 步")
            if item.get("spo2_min") is not None:
                bits.append(f"血氧最低 {item['spo2_min']}%")
            if bits:
                lines.append(f"{item['date']}：" + "，".join(bits) + "。")
        if summary.get("sleep_avg_min") is not None:
            hours = summary["sleep_avg_min"] / 60
            lines.append(f"平均睡眠 {hours:.1f} 小时。")
        if summary.get("hr_rest_avg") is not None:
            lines.append(f"静息心率平均 {summary['hr_rest_avg']:.0f}。")
        if summary.get("steps_total") is not None:
            lines.append(f"一周走了 {summary['steps_total']} 步。")
        if summary.get("spo2_min") is not None:
            lines.append(f"血氧最低 {summary['spo2_min']}%。")
        diet = summary.get("diet") or {}
        if diet.get("meals"):
            lines.append(
                f"这周记录了 {diet['meals']} 餐，覆盖 {diet['days_logged']} 天。"
            )
        else:
            lines.append("这周没有饮食记录，按没吃处理。")
        lines.append("数据仅供健康参考，不舒服要及时就医。")
        return "\n".join(lines)

    async def deliver_group_bot(
        self, group_id: str, parts: list[dict]
    ) -> dict | None:
        """把 Bot 的回复写进 App 群聊，而不是只发 1:1。"""
        group = await self.store.get_group(group_id)
        if group is None:
            return None
        text = "\n".join(
            str(part.get("text") or "")
            for part in parts
            if part.get("type") == "plain"
        ).strip()
        if not text:
            return None
        message = await self.store.add_group_message(
            group_id,
            "bot",
            str(self.config.get("bot_name") or "诗梦"),
            [{"type": "plain", "text": text}],
        )
        recipients = {group["owner_id"]}
        for member in await self.store.list_group_members(group_id):
            if member["channel"] == "app":
                recipients.add(member["address"])
        for recipient in recipients:
            await self.broadcast(
                recipient,
                {
                    "type": "group_message",
                    "group_id": group_id,
                    "message": message,
                },
            )
        return message

    async def _deliver_to_group(
        self,
        group: dict,
        subject: str,
        text: str,
        skip_owner: bool = False,
    ) -> dict:
        members = await self.store.list_group_members(group["id"])
        results = []
        for member in members:
            channel = member["channel"]
            address = member["address"]
            if skip_owner and channel == "app" and str(address) == str(group.get("owner_id")):
                results.append(
                    {
                        "channel": channel,
                        "address": address,
                        "ok": True,
                        "skipped": "owner receives private report",
                    }
                )
                continue
            if channel == "app":
                target = await self._resolve_app_user(address)
                if target is None:
                    results.append(
                        {"channel": channel, "address": address, "ok": False,
                         "error": "user not found"}
                    )
                    continue
                await self.deliver_bot(
                    target["id"], [{"type": "plain", "text": f"{subject}：\n{text}"}]
                )
                results.append({"channel": channel, "address": address, "ok": True})
            elif channel == "email":
                ok = await self.mailer(address, subject, text)
                results.append({"channel": channel, "address": address, "ok": bool(ok)})
            else:
                results.append(
                    {"channel": channel, "address": address, "ok": False,
                     "error": "unsupported channel"}
                )
        return {"group": group["name"], "members": len(members), "results": results}

    async def _smtp_send(self, to: str, subject: str, body: str) -> bool:
        if not self.smtp_host or not self.smtp_from:
            logger.info("SMTP 未配置，跳过邮件投递: %s", to)
            return False

        def _send() -> None:
            message = EmailMessage()
            message["Subject"] = subject
            message["From"] = self.smtp_from
            message["To"] = to
            message.set_content(body)
            if self.smtp_security == "ssl":
                with smtplib.SMTP_SSL(
                    self.smtp_host, self.smtp_port, timeout=20
                ) as server:
                    if self.smtp_user:
                        server.login(self.smtp_user, self.smtp_password)
                    server.send_message(message)
            else:
                with smtplib.SMTP(
                    self.smtp_host, self.smtp_port, timeout=20
                ) as server:
                    if self.smtp_security == "starttls":
                        server.starttls()
                    if self.smtp_user:
                        server.login(self.smtp_user, self.smtp_password)
                    server.send_message(message)

        try:
            await asyncio.to_thread(_send)
            return True
        except Exception as exc:
            logger.warning("邮件发送失败 %s: %s", to, exc)
            return False

    # ---------- 周报定时 ----------
    async def _weekly_loop(self) -> None:
        while not self._stopping:
            delay = self._seconds_until_report()
            try:
                await asyncio.sleep(max(5.0, delay))
            except asyncio.CancelledError:
                return
            if self._stopping:
                return
            try:
                await self.run_weekly_reports()
            except Exception:
                logger.exception("周报定时任务失败")
            await asyncio.sleep(60)

    def _seconds_until_report(self) -> float:
        tz = ZoneInfo(self.report_timezone)
        now = datetime.now(tz)
        target = now.replace(
            hour=self.report_hour, minute=0, second=0, microsecond=0
        )
        target += timedelta(days=(self.report_weekday - now.weekday()) % 7)
        if target <= now:
            target += timedelta(days=7)
        return (target - now).total_seconds()

    async def run_weekly_reports(self, now_date: date | None = None) -> list[dict]:
        tz = ZoneInfo(self.report_timezone)
        base_day = now_date or datetime.now(tz).date()
        # 周日晚发的是刚结束的这一周（周一到周日）；补跑/其他日子发上一周。
        if base_day.weekday() == 6:
            week_start = monday_of(base_day)
        else:
            week_start = monday_of(base_day - timedelta(days=7))
        results = []
        for user_id in await self.store.list_user_ids():
            row = await self.store.get_user_by_id(user_id)
            if row is None:
                continue
            settings = await self.store.get_settings(user_id)
            features = settings.get("features") if isinstance(settings, dict) else {}
            if isinstance(features, dict) and features.get("weekly_report") is False:
                continue
            try:
                result = await self.generate_weekly_report(
                    dict(row), week_start, force=True
                )
                if result:
                    results.append(
                        {"user_id": user_id, "report_id": result["report"]["id"]}
                    )
            except Exception:
                logger.exception("周报生成失败 user=%s", user_id)
        return results

    # ---------- 警报 ----------
    async def _raise_alert(
        self,
        user: dict,
        metric: str,
        value: float,
        rule: dict | None = None,
        message: str | None = None,
    ) -> dict | None:
        user_id = user["id"]
        rule_id = rule["id"] if rule else None
        if rule_id is not None:
            if await self.store.recent_alert_exists(
                rule_id, self.alert_dedup_seconds
            ):
                return None
        elif await self.store.recent_metric_alert(
            user_id, metric, self.alert_dedup_seconds
        ) is not None:
            return None

        org = await self._primary_org(user_id)
        org_id = org["id"] if org else None

        group = None
        group_id = (rule or {}).get("group_id")
        if group_id:
            row = await self.store.get_group(group_id)
            if row is not None and row["owner_id"] == user_id:
                group = dict(row)

        threshold = float(rule["threshold"]) if rule else None
        text = message or alert_text(metric, float(value or 0), threshold)

        delivery = None
        if org_id:
            delivery = await self._dispatch_safety(org_id, self._with_worker(user, text))
        if not delivery or not delivery.get("results"):
            if group is None:
                group = await self._find_group(user_id, "company")
            if group is not None:
                delivery = await self._deliver_to_group(group, "健康警报", text)

        alert = await self.store.add_alert(
            user_id,
            rule_id,
            metric,
            value,
            text,
            delivery,
            org_id=org_id,
            kind="rule",
            alarm_type=metric,
        )
        await self.deliver_bot(user_id, [{"type": "plain", "text": text}])
        return alert

    async def _primary_org(self, user_id: str) -> dict | None:
        orgs = await self.store.list_orgs_for_user(user_id)
        return orgs[0] if orgs else None

    async def _org_role(self, user_id: str, org_id: str) -> str | None:
        member = await self.store.get_org_member(org_id, user_id)
        return member["role"] if member else None

    @staticmethod
    def _with_worker(user: dict, text: str) -> str:
        name = user.get("nickname") or user.get("username") or "工人"
        return f"【{name}】\n{text}"

    async def _dispatch_safety(self, org_id: str, text: str) -> dict:
        members = await self.store.list_org_members(org_id)
        results = []
        for member in members:
            if member["role"] not in ("safety", "admin"):
                continue
            await self.deliver_bot(
                member["user_id"], [{"type": "plain", "text": text}]
            )
            results.append(
                {
                    "channel": "app",
                    "address": member["user_id"],
                    "role": member["role"],
                    "ok": True,
                }
            )
        return {
            "group": "safety",
            "org_id": org_id,
            "members": len(results),
            "results": results,
        }

    async def _get_alert_rules(self, request: web.Request) -> web.Response:
        user = request["user"]
        return self._ok({"rules": await self.store.list_alert_rules(user["id"])})

    @staticmethod
    def _validate_rule_fields(body: dict, partial: bool = False) -> dict:
        fields: dict = {}
        if "metric" in body or not partial:
            metric = str(body.get("metric") or "").strip()
            if metric not in {"hr_rest", "hr_max", "spo2_min", "sos", "fall"}:
                raise ValidationError("不支持的指标")
            fields["metric"] = metric
        if "op" in body or not partial:
            op = str(body.get("op") or "").strip()
            if op not in {"gt", "lt"}:
                raise ValidationError("op 只能是 gt 或 lt")
            fields["op"] = op
        if "threshold" in body or not partial:
            try:
                fields["threshold"] = float(body.get("threshold"))
            except (TypeError, ValueError):
                raise ValidationError("threshold 不是数字") from None
        if "severity" in body:
            severity = str(body.get("severity") or "warning")
            if severity not in {"info", "warning", "high"}:
                raise ValidationError("severity 只能是 info/warning/high")
            fields["severity"] = severity
        if "group_id" in body:
            fields["group_id"] = str(body.get("group_id") or "") or None
        if "enabled" in body:
            fields["enabled"] = 1 if body.get("enabled") else 0
        return fields

    async def _post_alert_rule(self, request: web.Request) -> web.Response:
        user = request["user"]
        body = await self._json(request)
        fields = self._validate_rule_fields(body)
        group_id = fields.get("group_id")
        if group_id:
            group = await self.store.get_group(group_id)
            if group is None or group["owner_id"] != user["id"]:
                return self._err("分组不存在", 400)
        rule = await self.store.add_alert_rule(
            user["id"],
            fields["metric"],
            fields["op"],
            fields["threshold"],
            fields.get("severity", "warning"),
            group_id,
        )
        return self._ok({"rule": rule})

    async def _put_alert_rule(self, request: web.Request) -> web.Response:
        user = request["user"]
        body = await self._json(request)
        fields = self._validate_rule_fields(body, partial=True)
        if not fields:
            return self._err("没有要更新的字段", 400)
        if fields.get("group_id"):
            group = await self.store.get_group(fields["group_id"])
            if group is None or group["owner_id"] != user["id"]:
                return self._err("分组不存在", 400)
        rule = await self.store.update_alert_rule(
            request.match_info["rule_id"], user["id"], fields
        )
        return self._ok({"rule": rule}) if rule else self._err("规则不存在", 404)

    async def _delete_alert_rule(self, request: web.Request) -> web.Response:
        user = request["user"]
        ok = await self.store.delete_alert_rule(
            request.match_info["rule_id"], user["id"]
        )
        return self._ok() if ok else self._err("规则不存在", 404)

    async def _get_alerts(self, request: web.Request) -> web.Response:
        user = request["user"]
        return self._ok({"alerts": await self.store.list_alerts(user["id"], 50)})

    # ---------- 组织 / 安全部 ----------
    async def _post_org(self, request: web.Request) -> web.Response:
        user = request["user"]
        body = await self._json(request)
        name = str(body.get("name") or "").strip()[:40]
        if not name:
            return self._err("公司名称不能为空", 400)
        code = ""
        alphabet = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
        for _ in range(6):
            candidate = "".join(secrets.choice(alphabet) for _ in range(6))
            if await self.store.get_org_by_code(candidate) is None:
                code = candidate
                break
        if not code:
            return self._err("生成邀请码失败，请重试", 500)
        org = await self.store.create_org(name, code, user["id"])
        await self.store.add_org_member(org["id"], user["id"], "admin")
        return self._ok({"org": {**org, "role": "admin"}})

    async def _get_orgs(self, request: web.Request) -> web.Response:
        user = request["user"]
        orgs = await self.store.list_orgs_for_user(user["id"])
        for org in orgs:
            org["members"] = (
                await self.store.list_org_members(org["id"])
                if org["role"] in ("admin", "safety")
                else []
            )
        return self._ok({"orgs": orgs})

    async def _post_org_join(self, request: web.Request) -> web.Response:
        user = request["user"]
        body = await self._json(request)
        code = str(body.get("code") or "").strip().upper()
        if not code:
            return self._err("请输入公司邀请码", 400)
        org = await self.store.get_org_by_code(code)
        if org is None:
            return self._err("邀请码无效", 404)
        existing = await self.store.get_org_member(org["id"], user["id"])
        if existing is None:
            member = await self.store.add_org_member(org["id"], user["id"], "worker")
            if member is None:
                return self._err("加入失败", 409)
            role = "worker"
        else:
            role = existing["role"]
        return self._ok(
            {
                "org": {
                    "id": org["id"],
                    "name": org["name"],
                    "code": org["code"],
                    "role": role,
                }
            }
        )

    async def _put_org_license(self, request: web.Request) -> web.Response:
        user = request["user"]
        org_id = request.match_info["org_id"]
        if await self._org_role(user["id"], org_id) not in ("admin", "safety"):
            return self._err("只有公司管理员能提交执照", 403)
        body = await self._json(request)
        media_id = str(body.get("media_id") or "").strip()
        if not media_id:
            return self._err("请先上传营业执照图片", 400)
        media = await self.store.get_media(media_id)
        if media is None or media["user_id"] != user["id"]:
            return self._err("文件不存在", 404)
        if media["kind"] not in ("image", "file"):
            return self._err("执照需为图片或 PDF", 400)
        await self.store.set_org_license(org_id, media_id)
        return self._ok({"verify_status": "pending"})

    async def _review_org(self, request: web.Request) -> web.Response:
        if request.headers.get("X-Platform-Secret") != self.platform_admin_secret:
            return self._err("无权审核", 403)
        org_id = request.match_info["org_id"]
        org = await self.store.get_org(org_id)
        if org is None:
            return self._err("公司不存在", 404)
        body = await self._json(request)
        status = str(body.get("status") or "").strip().lower()
        if status not in ("approved", "rejected"):
            return self._err("status 只能是 approved / rejected", 400)
        if status == "approved" and not org["license_media_id"]:
            return self._err("还没有上传营业执照", 400)
        await self.store.review_org(org_id, status)
        return self._ok({"verify_status": status})

    async def _post_org_group(self, request: web.Request) -> web.Response:
        user = request["user"]
        org_id = request.match_info["org_id"]
        org = await self.store.get_org(org_id)
        if org is None:
            return self._err("公司不存在", 404)
        role = await self._org_role(user["id"], org_id)
        if role not in ("admin", "safety"):
            return self._err("只有公司管理员能建公司群", 403)
        if org["verify_status"] != "approved":
            return self._err("公司未通过安全审核，暂不能建公司群", 403)
        existing = await self._find_group(user["id"], "company")
        if existing is not None:
            return self._ok({"group": existing, "existing": True})
        group = await self.store.create_group(user["id"], "company", org["name"])
        group["members"] = []
        group["is_owner"] = True
        expires = (
            datetime.now(timezone.utc) + timedelta(days=7)
        ).isoformat(timespec="seconds")
        invite = await self.store.create_group_invite(
            group["id"], user["id"], expires, 50
        )
        return self._ok({"group": group, "invite": invite})

    async def _put_org_member(self, request: web.Request) -> web.Response:
        user = request["user"]
        org_id = request.match_info["org_id"]
        target_id = request.match_info["user_id"]
        if await self._org_role(user["id"], org_id) != "admin":
            return self._err("只有管理员能改角色", 403)
        body = await self._json(request)
        role = str(body.get("role") or "").strip()
        if role not in ("worker", "safety", "admin"):
            return self._err("角色只能是 worker / safety / admin", 400)
        ok = await self.store.update_org_member_role(org_id, target_id, role)
        return self._ok() if ok else self._err("成员不存在", 404)

    # ---------- 位置 ----------
    @staticmethod
    def _validate_location(raw) -> dict:
        if not isinstance(raw, dict):
            raise ValidationError("location 必须是对象")
        try:
            lat = float(raw.get("lat"))
            lng = float(raw.get("lng"))
        except (TypeError, ValueError):
            raise ValidationError("经纬度不合法") from None
        if not -90 <= lat <= 90 or not -180 <= lng <= 180:
            raise ValidationError("经纬度超出范围")
        accuracy = raw.get("accuracy")
        if accuracy is not None:
            try:
                accuracy = float(accuracy)
            except (TypeError, ValueError):
                raise ValidationError("accuracy 不合法") from None
        return {
            "lat": round(lat, 6),
            "lng": round(lng, 6),
            "accuracy": accuracy,
            "source": str(raw.get("source") or "phone")[:16],
        }

    async def _post_location(self, request: web.Request) -> web.Response:
        user = request["user"]
        body = await self._json(request)
        location = self._validate_location(body)
        saved = await self.store.upsert_location(
            user["id"],
            location["lat"],
            location["lng"],
            location["accuracy"],
            location["source"],
        )
        return self._ok({"location": saved})

    async def _get_location(self, request: web.Request) -> web.Response:
        user = request["user"]
        return self._ok({"location": await self.store.get_location(user["id"])})

    # ---------- 一键警报 ----------
    async def _alarm_types(self, user_id: str) -> list[dict]:
        settings = await self.store.get_settings(user_id)
        types = settings.get("alarm_types")
        if isinstance(types, list) and types:
            return types
        return DEFAULT_ALARM_TYPES

    async def _get_alarm_types(self, request: web.Request) -> web.Response:
        return self._ok({"types": await self._alarm_types(request["user"]["id"])})

    async def _put_alarm_types(self, request: web.Request) -> web.Response:
        user = request["user"]
        body = await self._json(request)
        raw = body.get("types")
        if not isinstance(raw, list) or not 1 <= len(raw) <= 8:
            return self._err("types 需要 1-8 项", 400)
        types = []
        for item in raw:
            if not isinstance(item, dict):
                continue
            type_id = str(item.get("id") or "").strip()[:20]
            label = str(item.get("label") or "").strip()[:20]
            if not type_id or not label:
                continue
            types.append(
                {
                    "id": type_id,
                    "label": label,
                    "severity": str(item.get("severity") or "high")[:10],
                }
            )
        if not types:
            return self._err("至少保留一个有效类型", 400)
        settings = await self.store.get_settings(user["id"])
        settings["alarm_types"] = types
        await self.store.save_settings(user["id"], settings)
        return self._ok({"types": types})

    def _sos_text(
        self,
        user: dict,
        label: str,
        location: dict | None,
        note: str,
        mode: str = "work",
        extra_lines: list[str] | None = None,
    ) -> str:
        tz = ZoneInfo(self.report_timezone)
        when = datetime.now(tz).strftime("%m-%d %H:%M:%S")
        title = "🚨 工作模式警报" if mode == "work" else "🚨 日常紧急求助"
        role = "员工" if mode == "work" else "用户"
        lines = [
            title,
            f"{role}：{user.get('nickname') or user.get('username')}（{user.get('username')}）",
            f"类型：{label}",
            f"时间：{when}",
        ]
        if extra_lines:
            lines.extend(extra_lines)
        if location:
            accuracy = location.get("accuracy")
            accuracy_text = (
                f" ±{accuracy:.0f}m" if isinstance(accuracy, (int, float)) else ""
            )
            lines.append(
                f"位置：{location['lat']:.5f}, {location['lng']:.5f}"
                f"{accuracy_text}（{location.get('source') or 'phone'}）"
            )
            lines.append(
                "地图：https://uri.amap.com/marker?position="
                f"{location['lng']:.6f},{location['lat']:.6f}"
            )
        else:
            lines.append("位置：未上报")
        if note:
            lines.append(f"备注：{note}")
        return "\n".join(lines)

    async def _post_alarm(self, request: web.Request) -> web.Response:
        user = request["user"]
        owner = public_user(user)
        body = await self._json(request)
        types = await self._alarm_types(user["id"])
        type_id = str(body.get("type") or "").strip()
        label = ""
        for item in types:
            if type_id and type_id in (item.get("id"), item.get("label")):
                label = str(item.get("label") or type_id)
                break
        if not label:
            label = str(body.get("label") or type_id or "一键警报")[:20]
        note = str(body.get("note") or "").strip()[:200]

        raw_location = body.get("location")
        if raw_location is not None:
            location = self._validate_location(raw_location)
        else:
            location = await self.store.get_location(user["id"])
        if location:
            await self.store.upsert_location(
                user["id"],
                location["lat"],
                location["lng"],
                location.get("accuracy"),
                location.get("source"),
            )

        settings = await self.store.get_settings(user["id"])
        org = await self._primary_org(user["id"])
        mode = str(
            settings.get("safety_mode") or ("work" if org else "daily")
        ).lower()
        if mode not in ("work", "daily"):
            mode = "daily"

        recent = await self.store.recent_metric_alert(
            user["id"], "sos", 30, kind="sos"
        )
        if recent is not None:
            return self._ok({"alert": recent, "deduped": True, "mode": mode})

        if mode == "daily":
            groups = await self.store.list_visible_groups(user["id"])
            family = [group for group in groups if group["kind"] == "family"]
            if not family:
                return self._err("日常模式请先建立一个家庭群", 400)
            group = family[0]
            contacts = settings.get("emergency_contacts") or []
            contact_lines = []
            if isinstance(contacts, list):
                names = [
                    f"{item.get('name') or '联系人'} {item.get('phone') or ''}".strip()
                    for item in contacts
                    if isinstance(item, dict)
                ]
                if names:
                    contact_lines.append(f"紧急联系人：{'、'.join(names)}")
            text = self._sos_text(
                owner,
                label,
                location,
                note,
                mode="daily",
                extra_lines=contact_lines,
            )
            delivery = await self._deliver_to_group(group, "日常紧急求助", text)
            notified = sum(
                1
                for item in (delivery.get("results") or [])
                if item.get("ok")
            )
            warning = ""
            if notified == 0:
                warning = (
                    f"警报已记录，但家庭群「{group['name']}」还没有其他成员，"
                    "未通知到人。请直接联系家人，或把家人邀请进群。"
                )
            alert = await self.store.add_alert(
                user["id"],
                None,
                "sos",
                1.0,
                text,
                delivery,
                org_id=None,
                kind="sos",
                alarm_type=label,
                location=location,
            )
            self_text = (
                f"已把求助和定位发到家庭群：{group['name']}（{notified} 人）"
                if notified
                else warning
            )
            await self.deliver_bot(
                user["id"], [{"type": "plain", "text": self_text}]
            )
            return self._ok(
                {
                    "alert": alert,
                    "mode": "daily",
                    "delivery": delivery,
                    "notified": notified,
                    "warning": warning,
                }
            )

        if org is None:
            return self._err("工作模式需要先加入公司", 400)
        employee_no = str(settings.get("employee_no") or "").strip()
        extra = [f"工号：{employee_no}"] if employee_no else []
        text = self._sos_text(
            owner, label, location, note, mode="work", extra_lines=extra
        )
        delivery = await self._dispatch_safety(org["id"], text)
        notified = sum(
            1 for item in (delivery.get("results") or []) if item.get("ok")
        )
        warning = ""
        if notified == 0:
            warning = (
                "警报已记录，但公司还没有在线的安全员/管理员，"
                "未通知到人。请直接打电话给公司安全部。"
            )
        alert = await self.store.add_alert(
            user["id"],
            None,
            "sos",
            1.0,
            text,
            delivery,
            org_id=org["id"],
            kind="sos",
            alarm_type=label,
            location=location,
        )
        self_text = (
            f"已上报安全部：{label}（{notified} 人）"
            if notified
            else warning
        )
        await self.deliver_bot(
            user["id"], [{"type": "plain", "text": self_text}]
        )
        return self._ok(
            {
                "alert": alert,
                "mode": "work",
                "delivery": delivery,
                "notified": notified,
                "warning": warning,
            }
        )

    async def _post_generate_report(self, request: web.Request) -> web.Response:
        user = request["user"]
        body = await self._json(request)
        raw_week = str(body.get("week_start") or "").strip()
        if raw_week:
            try:
                week_start = date.fromisoformat(raw_week)
            except ValueError:
                return self._err("week_start 应为 YYYY-MM-DD", 400)
            if week_start.weekday() != 0:
                return self._err("week_start 必须是周一", 400)
        else:
            tz = ZoneInfo(self.report_timezone)
            week_start = monday_of(datetime.now(tz).date())
        result = await self.generate_weekly_report(
            dict(user),
            week_start,
            force=bool(body.get("force", False)),
        )
        if not result:
            return self._err("没有健康数据，无法生成周报", 400)
        return self._ok(result)

    async def _get_my_alarms(self, request: web.Request) -> web.Response:
        user = request["user"]
        return self._ok({"alarms": await self.store.list_alerts(user["id"], 50)})

    # ---------- 安全部后台 ----------
    async def _safety_org_ids(self, user_id: str) -> list[str]:
        orgs = await self.store.list_orgs_for_user(user_id)
        return [
            org["id"] for org in orgs if org.get("role") in ("safety", "admin")
        ]

    async def _safety_alarms(self, request: web.Request) -> web.Response:
        user = request["user"]
        org_ids = await self._safety_org_ids(user["id"])
        if not org_ids:
            return self._err("只有安全部成员可以查看", 403)
        status = str(request.query.get("status") or "active")
        if status not in ("active", "ack", "resolved", "all"):
            return self._err("status 不合法", 400)
        limit = _int(request.query.get("limit"), 100, 1, 200)
        alarms = await self.store.list_org_alerts(org_ids, status, limit)
        for alarm in alarms:
            row = await self.store.get_user_by_id(alarm["user_id"])
            alarm["worker"] = public_user(row) if row else None
            alarm["last_location"] = await self.store.get_location(alarm["user_id"])
        return self._ok({"alarms": alarms})

    async def _safety_alarm_for(self, request: web.Request):
        user = request["user"]
        alert = await self.store.get_alert(request.match_info["alert_id"])
        if alert is None:
            return None, self._err("警报不存在", 404)
        role = await self._org_role(user["id"], alert.get("org_id") or "")
        if role not in ("safety", "admin"):
            return None, self._err("无权处理该警报", 403)
        return alert, None

    async def _safety_ack(self, request: web.Request) -> web.Response:
        alert, error = await self._safety_alarm_for(request)
        if error is not None:
            return error
        body = await self._json(request)
        note = str(body.get("note") or "").strip()[:200] or None
        updated = await self.store.ack_alert(
            alert["id"], request["user"]["id"], note
        )
        return self._ok({"alert": updated})

    async def _safety_resolve(self, request: web.Request) -> web.Response:
        alert, error = await self._safety_alarm_for(request)
        if error is not None:
            return error
        body = await self._json(request)
        note = str(body.get("note") or "").strip()[:200] or None
        updated = await self.store.resolve_alert(
            alert["id"], request["user"]["id"], note
        )
        return self._ok({"alert": updated})

    async def _safety_workers(self, request: web.Request) -> web.Response:
        user = request["user"]
        org_ids = await self._safety_org_ids(user["id"])
        if not org_ids:
            return self._err("只有安全部成员可以查看", 403)
        workers = []
        for org_id in org_ids:
            org = await self.store.get_org(org_id)
            for worker in await self.store.list_org_workers(org_id):
                worker["org_id"] = org_id
                worker["org_name"] = org["name"] if org else ""
                workers.append(worker)
        return self._ok({"workers": workers})

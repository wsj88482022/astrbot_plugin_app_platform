"""诗梦 App 平台适配器。

把「手机 App」变成 AstrBot 的一个消息平台：
  - App 通过 HTTP/WS 连到这里；
  - 每个账号对应一个 UMO：app:FriendMessage:app!<uid>；
  - 其它插件用 context.send_message(umo, chain) 就能主动找用户。
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import secrets
import socket
import sys
import time
from datetime import date, datetime, time as dt_time
from pathlib import Path
from zoneinfo import ZoneInfo

import aiohttp

from astrbot.api import logger
from astrbot.api.event import AstrMessageEvent, MessageChain, filter
from astrbot.api.provider import ProviderRequest
from astrbot.core import sp
from astrbot.core.message.components import File, Image, Plain, Record, Video
from astrbot.core.agent.message import TextPart
from astrbot.core.platform import (
    AstrBotMessage,
    Group,
    MessageMember,
    MessageType,
    Platform,
    PlatformMetadata,
)
from astrbot.core.platform.message_session import MessageSesion
from astrbot.core.platform.register import register_platform_adapter
from astrbot.core.star import Star
from astrbot.core.star.star_tools import StarTools
from astrbot.core.utils.astrbot_path import get_astrbot_data_path

try:  # 插件按包加载
    from .app_platform.health import group_relation_prompt, report_prompt
    from .app_platform.server import AppServer
except ImportError:  # 兜底：单文件方式加载
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    from app_platform.health import group_relation_prompt, report_prompt
    from app_platform.server import AppServer

DEFAULT_CONFIG = {
    "id": "app",
    "type": "app",
    "enable": False,
    "host": "0.0.0.0",
    "port": 6200,
    "register_mode": "invite",
    "invite_code": "",
    "jwt_secret": "",
    "max_messages_per_day": 300,
    "message_max_chars": 4000,
    "max_media_mb": 15,
    "token_ttl_days": 30,
    "personas": "",
    "voices": "",
    "report_enabled": True,
    "report_weekday": 6,
    "report_hour": 21,
    "report_timezone": "Asia/Shanghai",
    "report_min_days": 3,
    "report_persona": "",
    "alert_dedup_minutes": 30,
    "smtp_host": "",
    "smtp_port": 465,
    "smtp_user": "",
    "smtp_password": "",
    "smtp_from": "",
    "smtp_security": "ssl",
    "cloud_url": "",
    "public_url": "",
    "auth_mode": "local",
    "cloud_jwt_secret": "",
    "bot_name": "我的伴联 Bot",
    "auto_pair": True,
    "quiet_hours": "",
    "reply_style_prompt": "",
    "life_state_path": "/AstrBot/data/plugin_data/astrbot_plugin_private_companion/companions.json",
    "tts_voice_language": "ja",
}


@register_platform_adapter(
    "app",
    "诗梦 App：给手机客户端用的 HTTP + WebSocket 平台",
    default_config_tmpl=DEFAULT_CONFIG.copy(),
    support_streaming_message=False,
)
class AppPlatform(Platform):
    def __init__(self, platform_config: dict, platform_settings: dict, event_queue) -> None:
        super().__init__(platform_config, event_queue)
        self.settings = platform_settings
        self.data_dir = Path(get_astrbot_data_path()) / "plugin_data" / "astrbot_plugin_app_platform"
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.config = dict(platform_config)
        globals()["_APP_CONFIG"] = self.config
        globals()["_APP_PLATFORM"] = self
        self.bot_id = str(self.config.get("bot_id") or "").strip()
        if not self.bot_id:
            self.bot_id = self._load_or_create_bot_id()
        self.config["bot_id"] = self.bot_id
        self._pairing_task: asyncio.Task | None = None
        self._voice_requests: dict[str, bool] = {}
        self._life_cache: str = ""
        self._life_mtime: float = 0.0

        self.metadata = PlatformMetadata(
            name="app",
            description="诗梦 App 手机客户端",
            id=str(platform_config.get("id") or "app"),
            support_proactive_message=True,
            support_streaming_message=False,
        )
        self.server = AppServer(
            self.config,
            self.data_dir,
            on_user_message=self._on_user_message,
            on_group_message=self._on_group_message,
            report_writer=self._write_report,
        )
        self._stop = asyncio.Event()

    def meta(self) -> PlatformMetadata:
        return self.metadata

    def _load_or_create_bot_id(self) -> str:
        path = self.data_dir / "bot_id.txt"
        try:
            existing = path.read_text(encoding="utf-8").strip()
        except OSError:
            existing = ""
        if existing:
            return existing
        bot_id = f"bot_{secrets.token_hex(8)}"
        path.write_text(bot_id, encoding="utf-8")
        return bot_id

    @staticmethod
    def _local_ip() -> str:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            sock.connect(("8.8.8.8", 80))
            return str(sock.getsockname()[0])
        except OSError:
            return "127.0.0.1"
        finally:
            sock.close()

    async def _self_register(self) -> None:
        """向云登记本次安装，打印一次性配对码；不需要云管理员介入。"""
        if not self.config.get("auto_pair", True):
            return
        cloud_url = str(self.config.get("cloud_url") or "").strip().rstrip("/")
        if not cloud_url:
            logger.warning(
                "未配置 cloud_url，无法生成 Bot 配对码；请在 app 平台配置里填写云地址"
            )
            return
        public_url = str(self.config.get("public_url") or "").strip().rstrip("/")
        if not public_url:
            public_url = f"http://{self._local_ip()}:{self.server.bound_port()}"
        payload = {
            "bot_id": self.bot_id,
            "name": str(self.config.get("bot_name") or "我的伴联 Bot")[:40],
            "server_url": public_url,
        }
        try:
            timeout = aiohttp.ClientTimeout(total=15)
            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.post(
                    f"{cloud_url}/cloud/v1/bots/self-register", json=payload
                ) as resp:
                    data = await resp.json(content_type=None)
                    if resp.status != 200:
                        logger.warning(
                            "自助配对失败（%s）：%s", resp.status, data.get("error")
                        )
                        return
            code = str(data.get("code") or "")
            logger.warning("=" * 52)
            logger.warning("伴联 Bot 配对码：%s", code)
            logger.warning("10 分钟内有效，一次性。")
            logger.warning("在伴联 App 登录后输入这个码即可接入。")
            logger.warning("Bot 地址：%s", public_url)
            logger.warning("=" * 52)
        except Exception as exc:
            logger.warning("自助配对请求失败：%s", exc)

    def _refresh_persona_options(self) -> None:
        """把 AstrBot 当前可用人格同步给 App 设置页，避免人格下拉为空。"""
        try:
            context = getattr(self, "context", None) or StarTools._context
            if context is None:
                return
            names: list[str] = []
            for item in getattr(context.persona_manager, "personas_v3", []) or []:
                name = (
                    item.get("name")
                    if isinstance(item, dict)
                    else getattr(item, "name", None)
                )
                if name and str(name) not in names:
                    names.append(str(name))
            if names:
                self.server.personas = names
                logger.info("App 设置页可用人格: %s", "、".join(names))
            voice_ids: list[str] = []
            for provider in getattr(context, "get_all_tts_providers", lambda: [])() or []:
                meta = provider.meta() if hasattr(provider, "meta") else None
                provider_id = getattr(meta, "id", None)
                if provider_id and str(provider_id) not in voice_ids:
                    voice_ids.append(str(provider_id))
            if voice_ids:
                self.server.voices = voice_ids
                logger.info("App 设置页可用声线: %s", "、".join(voice_ids))
        except Exception as exc:
            logger.warning("同步 App 人格列表失败: %s", exc)

    def run(self):
        async def _run() -> None:
            await self.server.start()
            self._refresh_persona_options()
            logger.info(
                "App 平台已启动: http://%s:%s (platform=%s)",
                self.server.host,
                self.server.bound_port(),
                self.metadata.id,
            )
            if not str(self.config.get("public_url") or "").strip():
                logger.warning(
                    "未配置 public_url，手机可能只能通过局域网地址访问；"
                    "请在 app 平台配置里填写手机能访问到的地址"
                )
            if self.server.auth_mode == "cloud" and not self.server.cloud_jwt_secret:
                logger.warning(
                    "当前 auth_mode=cloud，但未配置 cloud_jwt_secret；"
                    "App 云账号 Token 校验会失败"
                )
            self._pairing_task = asyncio.create_task(self._self_register())
            try:
                await self._stop.wait()
            finally:
                if self._pairing_task:
                    self._pairing_task.cancel()
                await self.server.stop()

        return _run()

    async def terminate(self) -> None:
        self._stop.set()

    # ---------- 入站：App -> AstrBot ----------
    def _life_context_text(self) -> str:
        path = Path(
            str(
                self.config.get("life_state_path")
                or "/AstrBot/data/plugin_data/astrbot_plugin_private_companion/companions.json"
            )
        )
        try:
            mtime = path.stat().st_mtime
        except OSError:
            return ""
        if mtime == self._life_mtime and self._life_cache:
            return self._life_cache
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return ""
        today = date.today().isoformat()
        lines: list[str] = []

        state = data.get("daily_state") if isinstance(data.get("daily_state"), dict) else {}
        if str(state.get("date") or "") == today:
            bits = [
                f"睡眠：{state.get('sleep')}" if state.get("sleep") else "",
                f"心情：{state.get('mood_bias')}" if state.get("mood_bias") else "",
                f"体力：{state.get('energy')}" if state.get("energy") is not None else "",
                f"饥饿：{state.get('hunger')}" if state.get("hunger") else "",
                f"备注：{state.get('note')}" if state.get("note") else "",
            ]
            bits = [bit for bit in bits if bit]
            if bits:
                lines.append("当前状态：" + "；".join(bits))

        plan = data.get("daily_plan") if isinstance(data.get("daily_plan"), dict) else {}
        if str(plan.get("date") or "") == today:
            items = plan.get("items") if isinstance(plan.get("items"), list) else []
            plan_lines = []
            for item in items[:8]:
                if not isinstance(item, dict):
                    continue
                start = str(item.get("time") or "").strip()
                end = str(item.get("end") or "").strip()
                activity = str(item.get("activity") or item.get("title") or "").strip()
                if not activity:
                    continue
                when = f"{start}-{end}" if start and end else start
                plan_lines.append(f"- {when} {activity}"[:240])
            if plan_lines:
                lines.append("今天的计划：\n" + "\n".join(plan_lines))

        activities = data.get("observed_activities")
        if isinstance(activities, list):
            recent = []
            for item in reversed(activities):
                if not isinstance(item, dict):
                    continue
                started = str(item.get("start_at") or "")
                if started and not started.startswith(today):
                    continue
                summary = str(item.get("summary") or item.get("title") or "").strip()
                if summary:
                    recent.append("- " + summary[:220])
                if len(recent) >= 4:
                    break
            if recent:
                lines.append("今天已经发生的事：\n" + "\n".join(recent))

        diaries = data.get("bot_diaries")
        if isinstance(diaries, list) and diaries:
            latest = diaries[-1] if isinstance(diaries[-1], dict) else {}
            body = str(latest.get("body") or latest.get("summary") or "").strip()
            if body:
                lines.append(
                    f"最近一篇日记（{latest.get('date') or '日期不明'}）：{body[:420]}"
                )

        story = data.get("daily_story_plan")
        if isinstance(story, dict) and str(story.get("date") or "") == today:
            summary = str(story.get("summary") or "").strip()
            if summary:
                lines.append("今天的生活主线：" + summary[:300])

        text = ""
        if lines:
            text = (
                "【你今天的生活记录】\n"
                + "\n".join(lines)
                + "\n这些是你自己的作息、日志和活动。聊天时自然地带出来，"
                "不要把它说成系统数据、日志或迁移内容；不要编造记录里没有的事。"
            )
        self._life_cache = text
        self._life_mtime = mtime
        return text

    def _in_quiet_hours(self) -> bool:
        raw = str(self.config.get("quiet_hours") or "").strip()
        if not raw:
            return False
        try:
            tz = ZoneInfo(str(self.config.get("report_timezone") or "Asia/Shanghai"))
            now = datetime.now(tz).time()
            for part in raw.split(","):
                part = part.strip()
                if "-" not in part:
                    continue
                start_text, end_text = (piece.strip() for piece in part.split("-", 1))
                start = dt_time.fromisoformat(start_text)
                end = dt_time.fromisoformat(end_text)
                if start <= end:
                    if start <= now < end:
                        return True
                elif now >= start or now < end:
                    return True
        except (ValueError, TypeError):
            return False
        return False

    async def _apply_persona_override(self, uid: str) -> None:
        """让 App 设置里的人格选择真正作用于这个用户之后的聊天。"""
        try:
            settings = await self.server.store.get_settings(uid)
            if not isinstance(settings, dict):
                settings = dict(settings) if settings else {}
            persona_id = str(settings.get("persona_id") or "").strip()
            if not persona_id:
                return
            context = getattr(self, "context", None) or StarTools._context
            if context is not None:
                persona = context.persona_manager.get_persona_v3_by_id(persona_id)
                if persona is None:
                    logger.warning("App 用户 %s 选择的人格不存在: %s", uid, persona_id)
                    return
            umo = f"{self.metadata.id}:FriendMessage:app!{uid}"
            config = (
                await sp.get_async(
                    scope="umo",
                    scope_id=umo,
                    key="session_service_config",
                    default={},
                )
                or {}
            )
            if config.get("persona_id") == persona_id:
                return
            config["persona_id"] = persona_id
            await sp.put_async(
                scope="umo",
                scope_id=umo,
                key="session_service_config",
                value=config,
            )
            logger.info("App 用户 %s 已应用人格: %s", uid, persona_id)
        except Exception as exc:
            logger.warning("App 用户人格应用失败: %s", exc)

    async def _on_user_message(self, user: dict, parts: list[dict], client_id: str) -> None:
        if self._in_quiet_hours():
            logger.info(
                "App 用户 %s 的消息处于免打扰时段，本次不触发回复",
                user.get("id", ""),
            )
            return
        user = dict(user)
        await self._apply_persona_override(str(user.get("id") or ""))
        abm = AstrBotMessage()
        abm.self_id = "app"
        abm.sender = MessageMember(
            user_id=user["id"], nickname=user.get("nickname") or user["username"]
        )
        abm.type = MessageType.FRIEND_MESSAGE
        abm.session_id = f"app!{user['id']}"
        abm.message_id = str(client_id)
        abm.timestamp = int(time.time())
        abm.raw_message = {"parts": parts, "client_id": client_id}

        components = []
        texts: list[str] = []
        for part in parts:
            kind = part.get("type")
            if kind == "plain":
                components.append(Plain(text=part["text"]))
                texts.append(part["text"])
                continue
            path = await self.server.resolve_media(part["media"], user["id"])
            if path is None:
                logger.warning("App 消息引用了不存在的媒体: %s", part.get("media"))
                continue
            if kind == "image":
                components.append(Image(file=str(path)))
            elif kind == "record":
                components.append(Record(file=str(path)))
            elif kind == "video":
                components.append(Video(file=str(path)))
            else:
                components.append(
                    File(name=part.get("filename") or path.name, file=str(path))
                )

        abm.message = components
        abm.message_str = "\n".join(texts)

        event = self.create_event(abm)
        event.role = "admin" if user.get("is_admin") else "member"
        voice_request = any(
            keyword in "\n".join(texts)
            for keyword in ("语音", "用声音", "说晚安", "念一下", "读一下")
        )
        event.set_extra("app_voice_request", voice_request)
        if voice_request:
            self._voice_requests[user["id"]] = True
        settings = await self.server.store.get_settings(user["id"])
        event.set_extra("app_settings", settings)
        self.commit_event(event)

    async def _on_group_message(self, group: dict, user: dict, text: str) -> None:
        group = dict(group)
        user = dict(user)
        abm = AstrBotMessage()
        abm.self_id = "app"
        abm.sender = MessageMember(
            user_id=user["id"], nickname=user.get("nickname") or user["username"]
        )
        abm.type = MessageType.GROUP_MESSAGE
        abm.group = Group(
            group_id=group["id"], group_name=group.get("name") or "家庭群"
        )
        abm.session_id = f"app_group!{group['id']}"
        abm.message_id = f"g{int(time.time() * 1000)}"
        abm.timestamp = int(time.time())
        abm.message = [Plain(text=text)]
        abm.message_str = text
        abm.raw_message = {"group_id": group["id"], "text": text}

        members = await self.server.store.list_group_members(group["id"])
        sender_member = next(
            (item for item in members if item["address"] == user["id"]), None
        )
        owner = await self.server.store.get_user_by_id(group["owner_id"])
        meta = {
            "group_name": group.get("name") or "家庭群",
            "owner_name": (
                (owner["nickname"] or owner["username"]) if owner else "群主"
            ),
            "sender_name": user.get("nickname") or user["username"],
            "sender_relation": sender_member["relation"] if sender_member else "",
            "bot_relation": group.get("bot_relation") or "",
            "members": [
                {"name": item["name"], "relation": item["relation"]}
                for item in members
                if item["channel"] == "app"
            ],
        }

        event = self.create_event(abm)
        event.role = "member"
        event.is_wake = True
        event.is_at_or_wake_command = True
        event.set_extra("app_group", group)
        event.set_extra("app_group_context", meta)
        self.commit_event(event)

    # ---------- 周报：用当前人格把数据写成给家人的话 ----------
    async def _write_report(
        self, user: dict, summary: dict, audience: str = "private"
    ) -> str | None:
        try:
            umo = f"{self.metadata.id}:FriendMessage:app!{user['id']}"
            context = getattr(self, "context", None) or StarTools._context
            if context is None:
                logger.warning("周报生成失败：AstrBot context 尚未初始化")
                return None
            provider = await context.get_using_provider_async(umo=umo)
            if provider is None:
                logger.warning("周报生成失败：当前没有可用的聊天 Provider")
                return None
            settings = await self.server.store.get_settings(user["id"])
            persona_id = settings.get("persona_id") or self.server.report_persona
            persona = None
            try:
                if persona_id:
                    persona = context.persona_manager.get_persona_v3_by_id(
                        str(persona_id)
                    )
                if persona is None:
                    persona = await context.persona_manager.get_default_persona_v3(
                        umo
                    )
            except Exception as exc:
                logger.warning("读取人格失败，使用默认提示词: %s", exc)
            system_prompt = ""
            if isinstance(persona, dict):
                system_prompt = str(persona.get("prompt") or "")
            prompt = report_prompt(
                summary,
                display_name=user.get("nickname") or "主人",
                audience=audience,
            )
            response = await provider.text_chat(
                prompt=prompt,
                system_prompt=system_prompt,
                contexts=[],
            )
            text = (getattr(response, "completion_text", "") or "").strip()
            return text or None
        except Exception as exc:
            logger.warning("周报生成失败: %s", exc)
            return None

    # ---------- 出站：AstrBot -> App ----------
    async def send_by_session(
        self, session: MessageSesion, message_chain: MessageChain
    ) -> None:
        if session.session_id.startswith("app_group!"):
            group_id = session.session_id.split("!", 1)[1]
            try:
                parts = await self._chain_to_parts(group_id, message_chain)
                if parts:
                    await self.server.deliver_group_bot(group_id, parts)
            except Exception as exc:
                logger.warning("App 群消息发送失败: %s", exc)
            await super().send_by_session(session, message_chain)
            return
        uid = self._uid_of(session.session_id)
        if uid and self._voice_requests.pop(uid, False):
            text = "".join(
                component.text
                for component in message_chain.chain
                if isinstance(component, Plain) and component.text
            ).strip()
            text = self._clean_chat_text(text)
            if text:
                try:
                    if str(self.config.get("tts_voice_language") or "ja") == "ja":
                        text = self._japanese_tts_text(text)
                    context = getattr(self, "context", None) or StarTools._context
                    if context is None:
                        raise RuntimeError("AstrBot context 尚未初始化")
                    provider = None
                    try:
                        settings = await self.server.store.get_settings(uid)
                        if not isinstance(settings, dict):
                            settings = dict(settings) if settings else {}
                        voice_id = str(settings.get("voice_id") or "").strip()
                        if voice_id:
                            for candidate in context.get_all_tts_providers() or []:
                                meta = candidate.meta() if hasattr(candidate, "meta") else None
                                if str(getattr(meta, "id", "")) == voice_id:
                                    provider = candidate
                                    break
                    except Exception as exc:
                        logger.warning("读取 App 声线设置失败: %s", exc)
                    if provider is None:
                        provider = await context.get_using_tts_provider_async(
                            session.session_id
                        )
                    if provider is not None:
                        audio_path = await provider.get_audio(text)
                        if audio_path and Path(audio_path).is_file():
                            message_chain.chain = [Record(file=audio_path)]
                except Exception as exc:
                    logger.warning("App 语音合成失败，回退文字: %s", exc)
        if uid:
            try:
                parts = await self._chain_to_parts(uid, message_chain)
                if parts:
                    await self.server.deliver_bot(uid, parts)
            except Exception as exc:
                # 主动消息失败不应该影响其它平台/插件
                logger.warning("App 平台发送失败: %s", exc)
        await super().send_by_session(session, message_chain)

    @staticmethod
    def _clean_chat_text(text: str) -> str:
        """聊天文本统一清理：去掉误报语音失败和句末句号。"""
        text = str(text or "").strip()
        if not text:
            return ""
        text = re.sub(
            r"(?:这边)?(?:语音发不出去|语音发送失败|发不了语音|语音没发出去)"
            r"[^。！？!?…\n]*[。！？!?…]?",
            "",
            text,
        )
        text = re.sub(r"先用这句顶着[。！？!?…]?", "", text)
        text = text.strip()
        text = re.sub(r"[。．.]+$", "", text).strip()
        return text

    @staticmethod
    def _japanese_tts_text(text: str) -> str:
        """混合中日文时，只取日语部分给日语声线，避免日语种子去读中文。"""
        if not any("\u3040" <= ch <= "\u30ff" for ch in text):
            return text
        chinese_hints = set(
            "这那的就啊吧呢吗我你他她的是在有和了不们说着过还么呀嘛哦"
        )
        first = next((i for i, ch in enumerate(text) if ch in chinese_hints), -1)
        if first > 0:
            prefix = text[:first].strip(" \t\n，,。.、")
            if any("\u3040" <= ch <= "\u30ff" for ch in prefix):
                return prefix
        return text

    @staticmethod
    def _uid_of(session_id: str) -> str:
        if session_id.startswith("app!"):
            return session_id[4:]
        return session_id if session_id else ""

    async def _chain_to_parts(self, uid: str, message_chain: MessageChain) -> list[dict]:
        parts: list[dict] = []
        for component in message_chain.chain:
            if isinstance(component, Plain):
                if component.text:
                    text = self._clean_chat_text(component.text)
                    if text:
                        parts.append({"type": "plain", "text": text})
                continue
            if not isinstance(component, (Image, Record, Video, File)):
                continue
            try:
                if isinstance(component, File):
                    path = await component.get_file()
                else:
                    path = await component.convert_to_file_path()
            except Exception as exc:
                logger.warning("App 平台转换媒体失败: %s", exc)
                continue
            if isinstance(component, Image):
                kind = "image"
            elif isinstance(component, Record):
                kind = "record"
            elif isinstance(component, Video):
                kind = "video"
            else:
                kind = "file"
            filename = Path(str(path)).name
            part = await self.server.import_media(uid, path, kind, filename)
            if part:
                parts.append(part)
        return parts

    def create_event(self, message: AstrBotMessage) -> "AppMessageEvent":
        return AppMessageEvent(self, message)


class AppMessageEvent(AstrMessageEvent):
    def __init__(self, platform: AppPlatform, message: AstrBotMessage) -> None:
        super().__init__(
            message_str=message.message_str,
            message_obj=message,
            platform_meta=platform.meta(),
            session_id=message.session_id,
        )
        self.platform = platform

    async def send(self, message: MessageChain) -> None:
        if message is None or not message.chain:
            return
        await super().send(message)
        await self.platform.send_by_session(self.session, message)

    async def send_streaming(self, generator, use_fallback: bool = False) -> None:
        # 当前不做逐字流式：消费生成器，发最后一条完整消息
        last = None
        async for chain in generator:
            last = chain
        self._has_send_oper = True
        if last is not None:
            await self.send(last)


def _allow_app_sessions() -> None:
    """App 平台使用自己的 JWT 登录，不应被 QQ 会话白名单拦掉。

    AstrBot 的 WhitelistCheckStage 只豁免 webchat，这里给 app 平台补一个
    同样的豁免；QQ/其他平台的原有白名单逻辑不受影响。
    """
    try:
        from astrbot.core.pipeline.whitelist_check.stage import WhitelistCheckStage

        if getattr(WhitelistCheckStage.process, "_app_platform_bypass", False):
            return
        original = WhitelistCheckStage.process

        async def process(self, event):
            if event.get_platform_name() == "app":
                return None
            return await original(self, event)

        process._app_platform_bypass = True
        WhitelistCheckStage.process = process
        logger.info("App 平台已加入会话白名单豁免")
    except Exception as exc:
        logger.warning("App 平台白名单豁免挂载失败: %s", exc)


class AppPlatformPlugin(Star):
    """诗梦 App 平台。平台适配器在 import 时注册；这个类只负责挂载到插件体系。"""

    async def initialize(self) -> None:
        _allow_app_sessions()
        # 平台适配器本身不是 Star，AstrBot 不会注入 context；复用全局 context。
        if getattr(self, "context", None) is None:
            self.context = StarTools._context
        logger.info("astrbot_plugin_app_platform 已加载")

    @filter.on_llm_request(priority=60)
    async def on_llm_request(
        self, event: AstrMessageEvent, request: ProviderRequest
    ) -> None:
        meta = event.get_extra("app_group_context")
        if isinstance(meta, dict):
            prompt = group_relation_prompt(meta)
            if prompt:
                request.extra_user_content_parts.append(
                    TextPart(text=prompt).mark_as_temp()
                )
        if event.get_extra("app_voice_request"):
            language = str(_APP_CONFIG.get("tts_voice_language") or "ja").lower()
            if language == "ja":
                voice_rule = (
                    "本轮语音回复必须整段使用日语，不要混入中文或英文，"
                    "方便日语声线自然朗读。除非用户明确要求中文语音。"
                    "平台已经支持语音发送；不要声称语音发不出去、发不了语音，"
                    "也不要用文字顶着来代替语音。"
                )
            else:
                voice_rule = (
                    "请使用用户当前使用的语言或用户明确要求的语言回复，"
                    "让 TTS 声线自然朗读。"
                )
            request.extra_user_content_parts.append(
                TextPart(
                    text=(
                        "【App 语音请求】用户希望收到语音。"
                        "语音由 App 平台自动合成，你只需要正常回复；"
                        f"{voice_rule}"
                        "不要调用 shell、TTS 或任何工具去生成语音。"
                    )
                ).mark_as_temp()
            )

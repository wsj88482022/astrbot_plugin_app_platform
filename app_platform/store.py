"""SQLite 存储：用户、设置、消息、媒体、每日用量。

用 aiosqlite，单连接 + WAL；不 import astrbot，方便独立测试。
"""

from __future__ import annotations

import json
import secrets
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import aiosqlite

SCHEMA = """
CREATE TABLE IF NOT EXISTS users (
    id            TEXT PRIMARY KEY,
    username      TEXT NOT NULL UNIQUE,
    password_hash TEXT NOT NULL,
    nickname      TEXT,
    avatar_media_id TEXT,
    created_at    TEXT NOT NULL,
    last_login_at TEXT,
    disabled      INTEGER NOT NULL DEFAULT 0,
    is_admin      INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS settings (
    user_id    TEXT PRIMARY KEY,
    data       TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS messages (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id    TEXT NOT NULL,
    role       TEXT NOT NULL,
    parts      TEXT NOT NULL,
    client_id  TEXT,
    reply_to   INTEGER,
    recalled_at TEXT,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_messages_user_id ON messages(user_id, id);

CREATE TABLE IF NOT EXISTS usage (
    user_id TEXT NOT NULL,
    day     TEXT NOT NULL,
    count   INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (user_id, day)
);

CREATE TABLE IF NOT EXISTS media (
    id         TEXT PRIMARY KEY,
    user_id    TEXT NOT NULL,
    kind       TEXT NOT NULL,
    filename   TEXT,
    mime       TEXT,
    path       TEXT NOT NULL,
    size       INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS health_days (
    user_id     TEXT NOT NULL,
    date        TEXT NOT NULL,
    sleep_min   INTEGER,
    deep_min    INTEGER,
    rem_min     INTEGER,
    hr_rest     INTEGER,
    hr_max      INTEGER,
    hrv         REAL,
    spo2_min    INTEGER,
    steps       INTEGER,
    active_min  INTEGER,
    workout_min INTEGER,
    source      TEXT,
    note        TEXT,
    updated_at  TEXT NOT NULL,
    PRIMARY KEY (user_id, date)
);

CREATE TABLE IF NOT EXISTS health_events (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id     TEXT NOT NULL,
    kind        TEXT NOT NULL,
    value       REAL,
    severity    TEXT,
    payload     TEXT,
    occurred_at TEXT NOT NULL,
    created_at  TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_health_events_user ON health_events(user_id, id);

CREATE TABLE IF NOT EXISTS groups (
    id         TEXT PRIMARY KEY,
    owner_id   TEXT NOT NULL,
    kind       TEXT NOT NULL,
    name       TEXT NOT NULL,
    announcement TEXT,
    bot_relation TEXT,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_groups_owner ON groups(owner_id);

CREATE TABLE IF NOT EXISTS group_members (
    id         TEXT PRIMARY KEY,
    group_id   TEXT NOT NULL,
    channel    TEXT NOT NULL,
    address    TEXT NOT NULL,
    name       TEXT,
    muted      INTEGER NOT NULL DEFAULT 0,
    muted_until TEXT,
    relation   TEXT,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_group_members_group ON group_members(group_id);

CREATE TABLE IF NOT EXISTS group_invites (
    code       TEXT PRIMARY KEY,
    group_id   TEXT NOT NULL,
    created_by TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    max_uses   INTEGER NOT NULL DEFAULT 1,
    used_count INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS group_messages (
    id         TEXT PRIMARY KEY,
    group_id   TEXT NOT NULL,
    sender_id  TEXT NOT NULL,
    sender_name TEXT,
    parts      TEXT NOT NULL,
    reply_to   TEXT,
    recalled_at TEXT,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_group_messages_group ON group_messages(group_id, created_at);

CREATE TABLE IF NOT EXISTS reports (
    id         TEXT PRIMARY KEY,
    user_id    TEXT NOT NULL,
    week_start TEXT NOT NULL,
    content    TEXT NOT NULL,
    status     TEXT NOT NULL DEFAULT 'generated',
    created_at TEXT NOT NULL,
    UNIQUE(user_id, week_start)
);

CREATE TABLE IF NOT EXISTS alert_rules (
    id         TEXT PRIMARY KEY,
    user_id    TEXT NOT NULL,
    metric     TEXT NOT NULL,
    op         TEXT NOT NULL,
    threshold  REAL NOT NULL,
    severity   TEXT NOT NULL DEFAULT 'warning',
    group_id   TEXT,
    enabled    INTEGER NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_alert_rules_user ON alert_rules(user_id);

CREATE TABLE IF NOT EXISTS alerts (
    id          TEXT PRIMARY KEY,
    user_id     TEXT NOT NULL,
    org_id      TEXT,
    rule_id     TEXT,
    kind        TEXT NOT NULL DEFAULT 'rule',
    alarm_type  TEXT,
    metric      TEXT NOT NULL,
    value       REAL,
    message     TEXT NOT NULL,
    location    TEXT,
    status      TEXT NOT NULL DEFAULT 'active',
    ack_by      TEXT,
    ack_at      TEXT,
    resolve_by  TEXT,
    resolve_at  TEXT,
    note        TEXT,
    delivery    TEXT,
    created_at  TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_alerts_user ON alerts(user_id, id);
CREATE INDEX IF NOT EXISTS idx_alerts_org ON alerts(org_id, status, id);

CREATE TABLE IF NOT EXISTS orgs (
    id         TEXT PRIMARY KEY,
    name       TEXT NOT NULL,
    code       TEXT NOT NULL UNIQUE,
    created_by TEXT,
    verify_status TEXT NOT NULL DEFAULT 'pending',
    license_media_id TEXT,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS org_members (
    id         TEXT PRIMARY KEY,
    org_id     TEXT NOT NULL,
    user_id    TEXT NOT NULL,
    role       TEXT NOT NULL DEFAULT 'worker',
    created_at TEXT NOT NULL,
    UNIQUE(org_id, user_id)
);
CREATE INDEX IF NOT EXISTS idx_org_members_user ON org_members(user_id);

CREATE TABLE IF NOT EXISTS worker_locations (
    user_id    TEXT PRIMARY KEY,
    lat        REAL,
    lng        REAL,
    accuracy   REAL,
    source     TEXT,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS diet_logs (
    id         TEXT PRIMARY KEY,
    user_id    TEXT NOT NULL,
    date       TEXT NOT NULL,
    meal       TEXT NOT NULL,
    content    TEXT NOT NULL,
    media_id   TEXT,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_diet_user_date ON diet_logs(user_id, date);

CREATE TABLE IF NOT EXISTS sms_codes (
    phone      TEXT PRIMARY KEY,
    code_hash  TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    attempts   INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL
);
"""


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def today() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def public_user(row) -> dict:
    return {
        "id": row["id"],
        "username": row["username"],
        "nickname": row["nickname"] or row["username"],
        "avatar_media_id": (
            row["avatar_media_id"] if "avatar_media_id" in row.keys() else None
        ),
        "created_at": row["created_at"],
        "is_admin": bool(row["is_admin"]),
    }


class Store:
    def __init__(self, path: str | Path) -> None:
        self.path = str(path)
        self._db: aiosqlite.Connection | None = None

    async def connect(self) -> None:
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self._db = await aiosqlite.connect(self.path)
        self._db.row_factory = aiosqlite.Row
        await self._db.execute("PRAGMA journal_mode=WAL")
        await self._db.execute("PRAGMA foreign_keys=ON")
        await self._db.executescript(SCHEMA)
        await self._migrate()
        await self._db.commit()

    async def _ensure_columns(self, table: str, additions: dict[str, str]) -> None:
        cur = await self.db.execute(f"PRAGMA table_info({table})")
        try:
            columns = {row["name"] for row in await cur.fetchall()}
        finally:
            await cur.close()
        for name, ddl in additions.items():
            if name not in columns:
                await self.db.execute(f"ALTER TABLE {table} ADD COLUMN {name} {ddl}")
        await self.db.commit()

    async def _migrate(self) -> None:
        """给早于 org/safety 的库补列，避免升级时炸掉。"""
        await self._ensure_columns(
            "alerts",
            {
                "org_id": "TEXT",
                "kind": "TEXT",
                "alarm_type": "TEXT",
                "location": "TEXT",
                "status": "TEXT",
                "ack_by": "TEXT",
                "ack_at": "TEXT",
                "resolve_by": "TEXT",
                "resolve_at": "TEXT",
                "note": "TEXT",
            },
        )
        await self._ensure_columns(
            "orgs",
            {
                "verify_status": "TEXT NOT NULL DEFAULT 'approved'",
                "license_media_id": "TEXT",
            },
        )
        await self._ensure_columns(
            "users",
            {"avatar_media_id": "TEXT"},
        )
        await self._ensure_columns(
            "messages",
            {"reply_to": "INTEGER", "recalled_at": "TEXT"},
        )
        await self._ensure_columns(
            "health_days",
            {"note": "TEXT"},
        )
        await self._ensure_columns(
            "groups",
            {"announcement": "TEXT", "bot_relation": "TEXT"},
        )
        await self._ensure_columns(
            "group_members",
            {
                "muted": "INTEGER NOT NULL DEFAULT 0",
                "muted_until": "TEXT",
                "relation": "TEXT",
            },
        )
        await self._ensure_columns(
            "group_messages",
            {"reply_to": "TEXT", "recalled_at": "TEXT"},
        )

    async def close(self) -> None:
        if self._db is not None:
            await self._db.close()
            self._db = None

    @property
    def db(self) -> aiosqlite.Connection:
        if self._db is None:
            raise RuntimeError("Store is not connected")
        return self._db

    # ---------- 用户 ----------
    async def create_user(
        self,
        username: str,
        password_hash: str,
        nickname: str | None = None,
    ) -> dict | None:
        user_id = uuid.uuid4().hex
        try:
            await self.db.execute(
                "INSERT INTO users(id, username, password_hash, nickname, created_at)"
                " VALUES(?,?,?,?,?)",
                (user_id, username, password_hash, nickname, utcnow()),
            )
            await self.db.commit()
        except aiosqlite.IntegrityError:
            return None
        row = await self.get_user_by_id(user_id)
        return public_user(row) if row else None

    async def get_user_by_username(self, username: str):
        cur = await self.db.execute(
            "SELECT * FROM users WHERE username = ?", (username,)
        )
        try:
            return await cur.fetchone()
        finally:
            await cur.close()

    async def get_user_by_id(self, user_id: str):
        cur = await self.db.execute("SELECT * FROM users WHERE id = ?", (user_id,))
        try:
            return await cur.fetchone()
        finally:
            await cur.close()

    async def update_user_profile(
        self,
        user_id: str,
        nickname: str | None = None,
        avatar_media_id: str | None = None,
    ) -> None:
        fields = []
        params = []
        if nickname is not None:
            fields.append("nickname = ?")
            params.append(nickname)
        if avatar_media_id is not None:
            fields.append("avatar_media_id = ?")
            params.append(avatar_media_id or None)
        if not fields:
            return
        params.append(user_id)
        await self.db.execute(
            f"UPDATE users SET {', '.join(fields)} WHERE id = ?", params
        )
        await self.db.commit()

    async def merge_users(self, source_id: str, target_id: str) -> bool:
        """把家人模式访客数据并入已绑定 Bot 的账号。"""
        if not source_id or not target_id or source_id == target_id:
            return False
        source = await self.get_user_by_id(source_id)
        target = await self.get_user_by_id(target_id)
        if source is None or target is None:
            return False
        db = self.db

        await db.execute(
            "UPDATE groups SET owner_id = ? WHERE owner_id = ?",
            (target_id, source_id),
        )
        await db.execute(
            "UPDATE group_messages SET sender_id = ? WHERE sender_id = ?",
            (target_id, source_id),
        )
        await db.execute(
            "UPDATE messages SET user_id = ? WHERE user_id = ?",
            (target_id, source_id),
        )
        await db.execute(
            "UPDATE diet_logs SET user_id = ? WHERE user_id = ?",
            (target_id, source_id),
        )
        await db.execute(
            "UPDATE health_events SET user_id = ? WHERE user_id = ?",
            (target_id, source_id),
        )
        await db.execute(
            "UPDATE alerts SET user_id = ? WHERE user_id = ?",
            (target_id, source_id),
        )
        await db.execute(
            "UPDATE alert_rules SET user_id = ? WHERE user_id = ?",
            (target_id, source_id),
        )
        await db.execute(
            "UPDATE media SET user_id = ? WHERE user_id = ?",
            (target_id, source_id),
        )
        await db.execute(
            "UPDATE group_invites SET created_by = ? WHERE created_by = ?",
            (target_id, source_id),
        )

        # 群成员：目标账号已在同一群时，保留目标，删除来源重复行。
        cur = await db.execute(
            "SELECT * FROM group_members WHERE channel = 'app' AND address = ?",
            (source_id,),
        )
        member_rows = await cur.fetchall()
        await cur.close()
        for row in member_rows:
            existing = await db.execute(
                "SELECT id FROM group_members WHERE group_id = ?"
                " AND channel = 'app' AND address = ?",
                (row["group_id"], target_id),
            )
            duplicate = await existing.fetchone()
            await existing.close()
            if duplicate:
                await db.execute("DELETE FROM group_members WHERE id = ?", (row["id"],))
            else:
                await db.execute(
                    "UPDATE group_members SET address = ?, name = COALESCE(name, ?)"
                    " WHERE id = ?",
                    (target_id, target["nickname"] or target["username"], row["id"]),
                )

        # 设置：目标已有设置时以目标为准。
        cur = await db.execute(
            "SELECT user_id FROM settings WHERE user_id = ?", (target_id,)
        )
        target_settings = await cur.fetchone()
        await cur.close()
        if target_settings:
            await db.execute("DELETE FROM settings WHERE user_id = ?", (source_id,))
        else:
            await db.execute(
                "UPDATE settings SET user_id = ? WHERE user_id = ?",
                (target_id, source_id),
            )

        # 健康日：同一天冲突时保留目标。
        cur = await db.execute(
            "SELECT date FROM health_days WHERE user_id = ?", (source_id,)
        )
        health_dates = [row["date"] for row in await cur.fetchall()]
        await cur.close()
        for day in health_dates:
            existing = await db.execute(
                "SELECT date FROM health_days WHERE user_id = ? AND date = ?",
                (target_id, day),
            )
            duplicate = await existing.fetchone()
            await existing.close()
            if duplicate:
                await db.execute(
                    "DELETE FROM health_days WHERE user_id = ? AND date = ?",
                    (source_id, day),
                )
            else:
                await db.execute(
                    "UPDATE health_days SET user_id = ? WHERE user_id = ? AND date = ?",
                    (target_id, source_id, day),
                )

        # 周报：同一周冲突时保留目标。
        cur = await db.execute(
            "SELECT week_start FROM reports WHERE user_id = ?", (source_id,)
        )
        weeks = [row["week_start"] for row in await cur.fetchall()]
        await cur.close()
        for week in weeks:
            existing = await db.execute(
                "SELECT id FROM reports WHERE user_id = ? AND week_start = ?",
                (target_id, week),
            )
            duplicate = await existing.fetchone()
            await existing.close()
            if duplicate:
                await db.execute(
                    "DELETE FROM reports WHERE user_id = ? AND week_start = ?",
                    (source_id, week),
                )
            else:
                await db.execute(
                    "UPDATE reports SET user_id = ? WHERE user_id = ? AND week_start = ?",
                    (target_id, source_id, week),
                )

        # 组织成员：同一组织冲突时保留目标。
        cur = await db.execute(
            "SELECT org_id FROM org_members WHERE user_id = ?", (source_id,)
        )
        org_ids = [row["org_id"] for row in await cur.fetchall()]
        await cur.close()
        for org_id in org_ids:
            existing = await db.execute(
                "SELECT id FROM org_members WHERE org_id = ? AND user_id = ?",
                (org_id, target_id),
            )
            duplicate = await existing.fetchone()
            await existing.close()
            if duplicate:
                await db.execute(
                    "DELETE FROM org_members WHERE org_id = ? AND user_id = ?",
                    (org_id, source_id),
                )
            else:
                await db.execute(
                    "UPDATE org_members SET user_id = ? WHERE org_id = ? AND user_id = ?",
                    (target_id, org_id, source_id),
                )

        # 定位：目标已有位置时保留目标。
        cur = await db.execute(
            "SELECT user_id FROM worker_locations WHERE user_id = ?", (target_id,)
        )
        target_location = await cur.fetchone()
        await cur.close()
        if target_location:
            await db.execute(
                "DELETE FROM worker_locations WHERE user_id = ?", (source_id,)
            )
        else:
            await db.execute(
                "UPDATE worker_locations SET user_id = ? WHERE user_id = ?",
                (target_id, source_id),
            )

        # 用量合并计数。
        cur = await db.execute(
            "SELECT day, count FROM usage WHERE user_id = ?", (source_id,)
        )
        usage_rows = await cur.fetchall()
        await cur.close()
        for row in usage_rows:
            await db.execute(
                "INSERT INTO usage(user_id, day, count) VALUES(?,?,?)"
                " ON CONFLICT(user_id, day) DO UPDATE SET count = count + excluded.count",
                (target_id, row["day"], row["count"]),
            )
        await db.execute("DELETE FROM usage WHERE user_id = ?", (source_id,))

        await db.execute("DELETE FROM users WHERE id = ?", (source_id,))
        await db.commit()
        return True

    async def touch_login(self, user_id: str) -> None:
        await self.db.execute(
            "UPDATE users SET last_login_at = ? WHERE id = ?", (utcnow(), user_id)
        )
        await self.db.commit()

    async def get_or_create_shadow_user(self, user_id: str):
        """云模式下用 member_id 建本地影子用户，不存手机号。"""
        row = await self.get_user_by_id(user_id)
        if row is not None:
            return row
        await self.db.execute(
            "INSERT OR IGNORE INTO users(id, username, password_hash, nickname, created_at)"
            " VALUES(?,?,?,?,?)",
            (user_id, f"member_{user_id[:12]}", "", f"用户{user_id[:4]}", utcnow()),
        )
        await self.db.commit()
        row = await self.get_user_by_id(user_id)
        if row is not None:
            return row
        await self.db.execute(
            "INSERT OR IGNORE INTO users(id, username, password_hash, nickname, created_at)"
            " VALUES(?,?,?,?,?)",
            (
                user_id,
                f"member_{user_id[:12]}_{uuid.uuid4().hex[:4]}",
                "",
                f"用户{user_id[:4]}",
                utcnow(),
            ),
        )
        await self.db.commit()
        return await self.get_user_by_id(user_id)

    async def count_users(self) -> int:
        cur = await self.db.execute("SELECT COUNT(*) AS n FROM users")
        try:
            row = await cur.fetchone()
            return int(row["n"]) if row else 0
        finally:
            await cur.close()

    # ---------- 短信验证码 ----------
    async def save_sms_code(self, phone: str, code_hash: str, expires_at: str) -> None:
        await self.db.execute(
            "INSERT INTO sms_codes(phone, code_hash, expires_at, attempts, created_at)"
            " VALUES(?,?,?,0,?) ON CONFLICT(phone) DO UPDATE SET"
            " code_hash=excluded.code_hash, expires_at=excluded.expires_at,"
            " attempts=0, created_at=excluded.created_at",
            (phone, code_hash, expires_at, utcnow()),
        )
        await self.db.commit()

    async def get_sms_code(self, phone: str):
        cur = await self.db.execute(
            "SELECT * FROM sms_codes WHERE phone = ?", (phone,)
        )
        try:
            return await cur.fetchone()
        finally:
            await cur.close()

    async def bump_sms_attempts(self, phone: str) -> None:
        await self.db.execute(
            "UPDATE sms_codes SET attempts = attempts + 1 WHERE phone = ?", (phone,)
        )
        await self.db.commit()

    async def delete_sms_code(self, phone: str) -> None:
        await self.db.execute("DELETE FROM sms_codes WHERE phone = ?", (phone,))
        await self.db.commit()

    # ---------- 设置 ----------
    async def get_settings(self, user_id: str) -> dict:
        cur = await self.db.execute(
            "SELECT data FROM settings WHERE user_id = ?", (user_id,)
        )
        try:
            row = await cur.fetchone()
        finally:
            await cur.close()
        if not row:
            return {}
        try:
            data = json.loads(row["data"])
            return data if isinstance(data, dict) else {}
        except (TypeError, ValueError):
            return {}

    async def save_settings(self, user_id: str, data: dict) -> None:
        await self.db.execute(
            "INSERT INTO settings(user_id, data, updated_at) VALUES(?,?,?)"
            " ON CONFLICT(user_id) DO UPDATE SET data=excluded.data,"
            " updated_at=excluded.updated_at",
            (user_id, json.dumps(data, ensure_ascii=False), utcnow()),
        )
        await self.db.commit()

    # ---------- 消息 ----------
    async def add_message(
        self,
        user_id: str,
        role: str,
        parts: list[dict],
        client_id: str | None = None,
        reply_to: int | None = None,
    ) -> dict:
        created = utcnow()
        cur = await self.db.execute(
            "INSERT INTO messages(user_id, role, parts, client_id, reply_to, created_at)"
            " VALUES(?,?,?,?,?,?)",
            (
                user_id,
                role,
                json.dumps(parts, ensure_ascii=False),
                client_id,
                reply_to,
                created,
            ),
        )
        await self.db.commit()
        return {
            "id": int(cur.lastrowid),
            "role": role,
            "parts": parts,
            "created_at": created,
            "client_id": client_id,
            "reply_to": reply_to,
            "recalled_at": None,
        }

    async def list_messages(
        self,
        user_id: str,
        limit: int = 50,
        before: int | None = None,
    ) -> list[dict]:
        if before is not None:
            cur = await self.db.execute(
                "SELECT * FROM messages WHERE user_id = ? AND id < ?"
                " ORDER BY id DESC LIMIT ?",
                (user_id, before, limit),
            )
        else:
            cur = await self.db.execute(
                "SELECT * FROM messages WHERE user_id = ? ORDER BY id DESC LIMIT ?",
                (user_id, limit),
            )
        try:
            rows = await cur.fetchall()
        finally:
            await cur.close()
        result = [self._message_row(row) for row in rows]
        result.reverse()
        return result

    @staticmethod
    def _message_row(row) -> dict:
        try:
            parts = json.loads(row["parts"])
        except (TypeError, ValueError):
            parts = []
        return {
            "id": int(row["id"]),
            "user_id": row["user_id"],
            "role": row["role"],
            "parts": parts if isinstance(parts, list) else [],
            "created_at": row["created_at"],
            "client_id": row["client_id"],
            "reply_to": row["reply_to"] if "reply_to" in row.keys() else None,
            "recalled_at": row["recalled_at"] if "recalled_at" in row.keys() else None,
        }

    async def get_message(self, message_id: int):
        cur = await self.db.execute("SELECT * FROM messages WHERE id = ?", (message_id,))
        try:
            row = await cur.fetchone()
        finally:
            await cur.close()
        return self._message_row(row) if row else None

    async def recall_message(self, message_id: int, user_id: str) -> bool:
        cur = await self.db.execute(
            "UPDATE messages SET recalled_at = ? WHERE id = ? AND user_id = ?"
            " AND role = 'user' AND recalled_at IS NULL",
            (utcnow(), message_id, user_id),
        )
        await self.db.commit()
        return cur.rowcount > 0

    async def count_messages(self, user_id: str) -> int:
        cur = await self.db.execute(
            "SELECT COUNT(*) AS n FROM messages WHERE user_id = ?", (user_id,)
        )
        try:
            row = await cur.fetchone()
            return int(row["n"]) if row else 0
        finally:
            await cur.close()

    # ---------- 每日用量 ----------
    async def get_usage(self, user_id: str, day: str | None = None) -> int:
        day = day or today()
        cur = await self.db.execute(
            "SELECT count FROM usage WHERE user_id = ? AND day = ?", (user_id, day)
        )
        try:
            row = await cur.fetchone()
            return int(row["count"]) if row else 0
        finally:
            await cur.close()

    async def incr_usage(self, user_id: str, day: str | None = None) -> int:
        day = day or today()
        await self.db.execute(
            "INSERT INTO usage(user_id, day, count) VALUES(?,?,1)"
            " ON CONFLICT(user_id, day) DO UPDATE SET count = count + 1",
            (user_id, day),
        )
        await self.db.commit()
        return await self.get_usage(user_id, day)

    # ---------- 媒体 ----------
    async def add_media(
        self,
        user_id: str,
        kind: str,
        path: str,
        filename: str | None = None,
        mime: str | None = None,
        size: int = 0,
    ) -> dict:
        media_id = uuid.uuid4().hex
        created = utcnow()
        await self.db.execute(
            "INSERT INTO media(id, user_id, kind, filename, mime, path, size, created_at)"
            " VALUES(?,?,?,?,?,?,?,?)",
            (media_id, user_id, kind, filename, mime, path, size, created),
        )
        await self.db.commit()
        return {
            "id": media_id,
            "kind": kind,
            "filename": filename,
            "mime": mime,
            "path": path,
            "size": size,
            "created_at": created,
        }

    async def get_media(self, media_id: str):
        cur = await self.db.execute("SELECT * FROM media WHERE id = ?", (media_id,))
        try:
            return await cur.fetchone()
        finally:
            await cur.close()

    # ---------- 健康日汇总 ----------
    async def upsert_health_days(self, user_id: str, days: list[dict]) -> int:
        now = utcnow()
        for day in days:
            await self.db.execute(
                "INSERT INTO health_days(user_id, date, sleep_min, deep_min, rem_min,"
                " hr_rest, hr_max, hrv, spo2_min, steps, active_min, workout_min,"
                " source, note, updated_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"
                " ON CONFLICT(user_id, date) DO UPDATE SET"
                " sleep_min=excluded.sleep_min, deep_min=excluded.deep_min,"
                " rem_min=excluded.rem_min, hr_rest=excluded.hr_rest,"
                " hr_max=excluded.hr_max, hrv=excluded.hrv,"
                " spo2_min=excluded.spo2_min, steps=CASE"
                " WHEN excluded.source='phone'"
                " THEN MAX(COALESCE(health_days.steps, 0), COALESCE(excluded.steps, 0))"
                " ELSE excluded.steps END,"
                " active_min=excluded.active_min, workout_min=excluded.workout_min,"
                " source=excluded.source, note=excluded.note,"
                " updated_at=excluded.updated_at",
                (
                    user_id,
                    day["date"],
                    day.get("sleep_min"),
                    day.get("deep_min"),
                    day.get("rem_min"),
                    day.get("hr_rest"),
                    day.get("hr_max"),
                    day.get("hrv"),
                    day.get("spo2_min"),
                    day.get("steps"),
                    day.get("active_min"),
                    day.get("workout_min"),
                    day.get("source"),
                    day.get("note"),
                    now,
                ),
            )
        await self.db.commit()
        return len(days)

    async def list_health_days(
        self,
        user_id: str,
        start: str | None = None,
        end: str | None = None,
        limit: int = 60,
    ) -> list[dict]:
        sql = "SELECT * FROM health_days WHERE user_id = ?"
        params: list = [user_id]
        if start:
            sql += " AND date >= ?"
            params.append(start)
        if end:
            sql += " AND date <= ?"
            params.append(end)
        sql += " ORDER BY date ASC LIMIT ?"
        params.append(limit)
        cur = await self.db.execute(sql, params)
        try:
            rows = await cur.fetchall()
        finally:
            await cur.close()
        return [dict(row) for row in rows]

    # ---------- 健康事件 ----------
    async def add_health_event(
        self,
        user_id: str,
        kind: str,
        value: float | None = None,
        severity: str = "warning",
        payload: dict | None = None,
        occurred_at: str | None = None,
    ) -> dict:
        occurred = occurred_at or utcnow()
        created = utcnow()
        cur = await self.db.execute(
            "INSERT INTO health_events(user_id, kind, value, severity, payload,"
            " occurred_at, created_at) VALUES(?,?,?,?,?,?,?)",
            (
                user_id,
                kind,
                value,
                severity,
                json.dumps(payload or {}, ensure_ascii=False),
                occurred,
                created,
            ),
        )
        await self.db.commit()
        return {
            "id": int(cur.lastrowid),
            "kind": kind,
            "value": value,
            "severity": severity,
            "payload": payload or {},
            "occurred_at": occurred,
            "created_at": created,
        }

    async def list_health_events(self, user_id: str, limit: int = 50) -> list[dict]:
        cur = await self.db.execute(
            "SELECT * FROM health_events WHERE user_id = ? ORDER BY id DESC LIMIT ?",
            (user_id, limit),
        )
        try:
            rows = await cur.fetchall()
        finally:
            await cur.close()
        result = []
        for row in rows:
            item = dict(row)
            try:
                item["payload"] = json.loads(item.get("payload") or "{}")
            except (TypeError, ValueError):
                item["payload"] = {}
            result.append(item)
        return result

    # ---------- 分组 ----------
    async def create_group(self, owner_id: str, kind: str, name: str) -> dict:
        group_id = uuid.uuid4().hex
        created = utcnow()
        await self.db.execute(
            "INSERT INTO groups(id, owner_id, kind, name, created_at)"
            " VALUES(?,?,?,?,?)",
            (group_id, owner_id, kind, name, created),
        )
        await self.db.commit()
        return {
            "id": group_id,
            "owner_id": owner_id,
            "kind": kind,
            "name": name,
            "created_at": created,
        }

    async def list_groups(self, owner_id: str) -> list[dict]:
        cur = await self.db.execute(
            "SELECT * FROM groups WHERE owner_id = ? ORDER BY created_at ASC",
            (owner_id,),
        )
        try:
            rows = await cur.fetchall()
        finally:
            await cur.close()
        return [dict(row) for row in rows]

    async def get_group(self, group_id: str):
        cur = await self.db.execute("SELECT * FROM groups WHERE id = ?", (group_id,))
        try:
            return await cur.fetchone()
        finally:
            await cur.close()

    async def delete_group(self, group_id: str, owner_id: str) -> bool:
        cur = await self.db.execute(
            "DELETE FROM groups WHERE id = ? AND owner_id = ?", (group_id, owner_id)
        )
        deleted = cur.rowcount > 0
        await self.db.execute("DELETE FROM group_members WHERE group_id = ?", (group_id,))
        await self.db.commit()
        return deleted

    async def add_group_member(
        self,
        group_id: str,
        channel: str,
        address: str,
        name: str | None = None,
    ) -> dict:
        member_id = uuid.uuid4().hex
        created = utcnow()
        await self.db.execute(
            "INSERT INTO group_members(id, group_id, channel, address, name, created_at)"
            " VALUES(?,?,?,?,?,?)",
            (member_id, group_id, channel, address, name, created),
        )
        await self.db.commit()
        return {
            "id": member_id,
            "group_id": group_id,
            "channel": channel,
            "address": address,
            "name": name,
            "created_at": created,
        }

    async def list_group_members(self, group_id: str) -> list[dict]:
        cur = await self.db.execute(
            "SELECT * FROM group_members WHERE group_id = ? ORDER BY created_at ASC",
            (group_id,),
        )
        try:
            rows = await cur.fetchall()
        finally:
            await cur.close()
        return [dict(row) for row in rows]

    async def delete_group_member(self, member_id: str, owner_id: str) -> bool:
        cur = await self.db.execute(
            "DELETE FROM group_members WHERE id = ? AND group_id IN"
            " (SELECT id FROM groups WHERE owner_id = ?)",
            (member_id, owner_id),
        )
        await self.db.commit()
        return cur.rowcount > 0

    async def list_visible_groups(self, user_id: str) -> list[dict]:
        cur = await self.db.execute(
            "SELECT g.*,"
            " (SELECT COUNT(*) FROM group_members m2 WHERE m2.group_id = g.id) AS member_count"
            " FROM groups g WHERE g.owner_id = ? OR EXISTS"
            " (SELECT 1 FROM group_members m WHERE m.group_id = g.id"
            "  AND m.channel = 'app' AND m.address = ?)"
            " ORDER BY g.created_at ASC",
            (user_id, user_id),
        )
        try:
            return [dict(row) for row in await cur.fetchall()]
        finally:
            await cur.close()

    async def is_group_member(self, group_id: str, user_id: str) -> bool:
        cur = await self.db.execute(
            "SELECT 1 FROM group_members WHERE group_id = ? AND channel = 'app'"
            " AND address = ? LIMIT 1",
            (group_id, user_id),
        )
        try:
            return await cur.fetchone() is not None
        finally:
            await cur.close()

    async def create_group_invite(
        self, group_id: str, created_by: str, expires_at: str, max_uses: int = 20
    ) -> dict | None:
        alphabet = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
        for _ in range(6):
            code = "".join(secrets.choice(alphabet) for _ in range(6))
            cur = await self.db.execute(
                "INSERT OR IGNORE INTO group_invites"
                " (code, group_id, created_by, expires_at, max_uses, used_count, created_at)"
                " VALUES(?,?,?,?,?,0,?)",
                (code, group_id, created_by, expires_at, max_uses, utcnow()),
            )
            if cur.rowcount:
                await self.db.commit()
                return {
                    "code": code,
                    "group_id": group_id,
                    "expires_at": expires_at,
                    "max_uses": max_uses,
                }
        return None

    async def get_group_invite(self, code: str):
        cur = await self.db.execute(
            "SELECT * FROM group_invites WHERE code = ?", (code.upper(),)
        )
        try:
            return await cur.fetchone()
        finally:
            await cur.close()

    async def consume_group_invite(self, code: str) -> bool:
        cur = await self.db.execute(
            "UPDATE group_invites SET used_count = used_count + 1"
            " WHERE code = ? AND used_count < max_uses AND expires_at > ?",
            (code.upper(), utcnow()),
        )
        await self.db.commit()
        return cur.rowcount > 0

    async def add_group_message(
        self,
        group_id: str,
        sender_id: str,
        sender_name: str,
        parts: list[dict],
        reply_to: str | None = None,
    ) -> dict:
        message_id = uuid.uuid4().hex
        created = utcnow()
        await self.db.execute(
            "INSERT INTO group_messages"
            " (id, group_id, sender_id, sender_name, parts, reply_to, created_at)"
            " VALUES(?,?,?,?,?,?,?)",
            (
                message_id,
                group_id,
                sender_id,
                sender_name,
                json.dumps(parts, ensure_ascii=False),
                reply_to,
                created,
            ),
        )
        await self.db.commit()
        return {
            "id": message_id,
            "group_id": group_id,
            "sender_id": sender_id,
            "sender_name": sender_name,
            "parts": parts,
            "reply_to": reply_to,
            "recalled_at": None,
            "created_at": created,
        }

    async def get_group_message(self, group_id: str, message_id: str):
        cur = await self.db.execute(
            "SELECT * FROM group_messages WHERE group_id = ? AND id = ?",
            (group_id, message_id),
        )
        try:
            row = await cur.fetchone()
        finally:
            await cur.close()
        if row is None:
            return None
        item = dict(row)
        try:
            item["parts"] = json.loads(item.get("parts") or "[]")
        except (TypeError, ValueError):
            item["parts"] = []
        return item

    async def recall_group_message(self, group_id: str, message_id: str) -> bool:
        cur = await self.db.execute(
            "UPDATE group_messages SET recalled_at = ?"
            " WHERE group_id = ? AND id = ? AND recalled_at IS NULL",
            (utcnow(), group_id, message_id),
        )
        await self.db.commit()
        return cur.rowcount > 0

    async def set_group_announcement(self, group_id: str, text: str) -> None:
        await self.db.execute(
            "UPDATE groups SET announcement = ? WHERE id = ?", (text, group_id)
        )
        await self.db.commit()

    async def get_group_member(self, group_id: str, user_id: str):
        cur = await self.db.execute(
            "SELECT * FROM group_members WHERE group_id = ? AND channel = 'app'"
            " AND address = ? LIMIT 1",
            (group_id, user_id),
        )
        try:
            return await cur.fetchone()
        finally:
            await cur.close()

    async def set_group_member_muted(
        self,
        group_id: str,
        user_id: str,
        muted: bool,
        muted_until: str | None = None,
    ) -> bool:
        cur = await self.db.execute(
            "UPDATE group_members SET muted = ?, muted_until = ? WHERE group_id = ?"
            " AND channel = 'app' AND address = ?",
            (1 if muted else 0, muted_until if muted else None, group_id, user_id),
        )
        await self.db.commit()
        return cur.rowcount > 0

    async def remove_group_member(self, group_id: str, user_id: str) -> bool:
        cur = await self.db.execute(
            "DELETE FROM group_members WHERE group_id = ? AND channel = 'app'"
            " AND address = ?",
            (group_id, user_id),
        )
        await self.db.commit()
        return cur.rowcount > 0

    async def set_group_member_relation(
        self, group_id: str, user_id: str, relation: str
    ) -> bool:
        cur = await self.db.execute(
            "UPDATE group_members SET relation = ? WHERE group_id = ?"
            " AND channel = 'app' AND address = ?",
            (relation, group_id, user_id),
        )
        await self.db.commit()
        return cur.rowcount > 0

    async def set_group_bot_relation(self, group_id: str, relation: str) -> None:
        await self.db.execute(
            "UPDATE groups SET bot_relation = ? WHERE id = ?", (relation, group_id)
        )
        await self.db.commit()

    async def list_group_messages(self, group_id: str, limit: int = 50) -> list[dict]:
        cur = await self.db.execute(
            "SELECT * FROM group_messages WHERE group_id = ?"
            " ORDER BY created_at DESC, rowid DESC LIMIT ?",
            (group_id, limit),
        )
        try:
            rows = await cur.fetchall()
        finally:
            await cur.close()
        result = []
        for row in reversed(rows):
            item = dict(row)
            try:
                item["parts"] = json.loads(item.get("parts") or "[]")
            except (TypeError, ValueError):
                item["parts"] = []
            result.append(item)
        return result

    # ---------- 周报 ----------
    async def upsert_report(
        self,
        user_id: str,
        week_start: str,
        content: str,
        status: str = "generated",
        force: bool = False,
    ) -> dict:
        report_id = uuid.uuid4().hex
        created = utcnow()
        if force:
            await self.db.execute(
                "INSERT INTO reports(id, user_id, week_start, content, status, created_at)"
                " VALUES(?,?,?,?,?,?) ON CONFLICT(user_id, week_start) DO UPDATE SET"
                " content=excluded.content, status=excluded.status,"
                " created_at=excluded.created_at",
                (report_id, user_id, week_start, content, status, created),
            )
        else:
            await self.db.execute(
                "INSERT OR IGNORE INTO reports(id, user_id, week_start, content, status,"
                " created_at) VALUES(?,?,?,?,?,?)",
                (report_id, user_id, week_start, content, status, created),
            )
        await self.db.commit()
        row = await self.get_report(user_id, week_start)
        return dict(row) if row else {}

    async def get_report(self, user_id: str, week_start: str):
        cur = await self.db.execute(
            "SELECT * FROM reports WHERE user_id = ? AND week_start = ?",
            (user_id, week_start),
        )
        try:
            return await cur.fetchone()
        finally:
            await cur.close()

    async def list_reports(self, user_id: str, limit: int = 12) -> list[dict]:
        cur = await self.db.execute(
            "SELECT * FROM reports WHERE user_id = ? ORDER BY week_start DESC LIMIT ?",
            (user_id, limit),
        )
        try:
            rows = await cur.fetchall()
        finally:
            await cur.close()
        return [dict(row) for row in rows]

    # ---------- 警报规则 ----------
    async def add_alert_rule(
        self,
        user_id: str,
        metric: str,
        op: str,
        threshold: float,
        severity: str = "warning",
        group_id: str | None = None,
    ) -> dict:
        rule_id = uuid.uuid4().hex
        created = utcnow()
        await self.db.execute(
            "INSERT INTO alert_rules(id, user_id, metric, op, threshold, severity,"
            " group_id, enabled, created_at) VALUES(?,?,?,?,?,?,?,1,?)",
            (rule_id, user_id, metric, op, threshold, severity, group_id, created),
        )
        await self.db.commit()
        return {
            "id": rule_id,
            "user_id": user_id,
            "metric": metric,
            "op": op,
            "threshold": threshold,
            "severity": severity,
            "group_id": group_id,
            "enabled": 1,
            "created_at": created,
        }

    async def list_alert_rules(self, user_id: str) -> list[dict]:
        cur = await self.db.execute(
            "SELECT * FROM alert_rules WHERE user_id = ? ORDER BY created_at ASC",
            (user_id,),
        )
        try:
            rows = await cur.fetchall()
        finally:
            await cur.close()
        return [dict(row) for row in rows]

    async def get_alert_rule(self, rule_id: str, user_id: str):
        cur = await self.db.execute(
            "SELECT * FROM alert_rules WHERE id = ? AND user_id = ?", (rule_id, user_id)
        )
        try:
            return await cur.fetchone()
        finally:
            await cur.close()

    async def update_alert_rule(
        self, rule_id: str, user_id: str, fields: dict
    ) -> dict | None:
        allowed = {"metric", "op", "threshold", "severity", "group_id", "enabled"}
        updates = {key: value for key, value in fields.items() if key in allowed}
        if not updates:
            return dict(await self.get_alert_rule(rule_id, user_id) or {}) or None
        assignments = ", ".join(f"{key} = ?" for key in updates)
        params = list(updates.values()) + [rule_id, user_id]
        await self.db.execute(
            f"UPDATE alert_rules SET {assignments} WHERE id = ? AND user_id = ?",
            params,
        )
        await self.db.commit()
        row = await self.get_alert_rule(rule_id, user_id)
        return dict(row) if row else None

    async def delete_alert_rule(self, rule_id: str, user_id: str) -> bool:
        cur = await self.db.execute(
            "DELETE FROM alert_rules WHERE id = ? AND user_id = ?", (rule_id, user_id)
        )
        await self.db.commit()
        return cur.rowcount > 0

    async def rules_for_metric(self, user_id: str, metric: str) -> list[dict]:
        cur = await self.db.execute(
            "SELECT * FROM alert_rules WHERE user_id = ? AND metric = ? AND enabled = 1",
            (user_id, metric),
        )
        try:
            rows = await cur.fetchall()
        finally:
            await cur.close()
        return [dict(row) for row in rows]

    # ---------- 警报记录 ----------
    async def add_alert(
        self,
        user_id: str,
        rule_id: str | None,
        metric: str,
        value: float | None,
        message: str,
        delivery: dict | None = None,
        *,
        org_id: str | None = None,
        kind: str = "rule",
        alarm_type: str | None = None,
        location: dict | None = None,
        status: str = "active",
    ) -> dict:
        alert_id = uuid.uuid4().hex
        created = utcnow()
        await self.db.execute(
            "INSERT INTO alerts(id, user_id, org_id, rule_id, kind, alarm_type,"
            " metric, value, message, location, status, delivery, created_at)"
            " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                alert_id,
                user_id,
                org_id,
                rule_id,
                kind,
                alarm_type,
                metric,
                value,
                message,
                json.dumps(location or {}, ensure_ascii=False),
                status,
                json.dumps(delivery or {}, ensure_ascii=False),
                created,
            ),
        )
        await self.db.commit()
        return {
            "id": alert_id,
            "user_id": user_id,
            "org_id": org_id,
            "rule_id": rule_id,
            "kind": kind,
            "alarm_type": alarm_type,
            "metric": metric,
            "value": value,
            "message": message,
            "location": location or {},
            "status": status,
            "delivery": delivery or {},
            "created_at": created,
        }

    async def recent_metric_alert(
        self, user_id: str, metric: str, seconds: int, kind: str | None = None
    ) -> dict | None:
        cutoff = (
            datetime.now(timezone.utc) - timedelta(seconds=seconds)
        ).isoformat(timespec="seconds")
        sql = (
            "SELECT * FROM alerts WHERE user_id = ? AND metric = ?"
            " AND created_at >= ? AND status != 'resolved'"
        )
        params: list = [user_id, metric, cutoff]
        if kind:
            sql += " AND kind = ?"
            params.append(kind)
        sql += " ORDER BY id DESC LIMIT 1"
        cur = await self.db.execute(sql, params)
        try:
            row = await cur.fetchone()
        finally:
            await cur.close()
        return self._alert_dict(row) if row else None

    async def recent_alert_exists(self, rule_id: str, seconds: int) -> bool:
        cutoff = (
            datetime.now(timezone.utc) - timedelta(seconds=seconds)
        ).isoformat(timespec="seconds")
        cur = await self.db.execute(
            "SELECT 1 FROM alerts WHERE rule_id = ? AND created_at >= ? LIMIT 1",
            (rule_id, cutoff),
        )
        try:
            return (await cur.fetchone()) is not None
        finally:
            await cur.close()

    @staticmethod
    def _alert_dict(row) -> dict:
        item = dict(row)
        for key in ("location", "delivery"):
            try:
                value = json.loads(item.get(key) or "{}")
            except (TypeError, ValueError):
                value = {}
            item[key] = value
        item.setdefault("kind", "rule")
        item["status"] = item.get("status") or "active"
        return item

    async def get_alert(self, alert_id: str) -> dict | None:
        cur = await self.db.execute("SELECT * FROM alerts WHERE id = ?", (alert_id,))
        try:
            row = await cur.fetchone()
        finally:
            await cur.close()
        return self._alert_dict(row) if row else None

    async def list_org_alerts(
        self, org_ids: list[str], status: str | None = None, limit: int = 100
    ) -> list[dict]:
        if not org_ids:
            return []
        placeholders = ",".join("?" for _ in org_ids)
        sql = f"SELECT * FROM alerts WHERE org_id IN ({placeholders})"
        params: list = list(org_ids)
        if status and status != "all":
            sql += " AND status = ?"
            params.append(status)
        sql += " ORDER BY id DESC LIMIT ?"
        params.append(limit)
        cur = await self.db.execute(sql, params)
        try:
            rows = await cur.fetchall()
        finally:
            await cur.close()
        return [self._alert_dict(row) for row in rows]

    async def ack_alert(
        self, alert_id: str, by_user: str, note: str | None = None
    ) -> dict | None:
        await self.db.execute(
            "UPDATE alerts SET status = 'ack', ack_by = ?, ack_at = ?,"
            " note = COALESCE(?, note) WHERE id = ? AND status = 'active'",
            (by_user, utcnow(), note, alert_id),
        )
        await self.db.commit()
        return await self.get_alert(alert_id)

    async def resolve_alert(
        self, alert_id: str, by_user: str, note: str | None = None
    ) -> dict | None:
        await self.db.execute(
            "UPDATE alerts SET status = 'resolved', resolve_by = ?, resolve_at = ?,"
            " note = COALESCE(?, note) WHERE id = ?",
            (by_user, utcnow(), note, alert_id),
        )
        await self.db.commit()
        return await self.get_alert(alert_id)

    async def list_alerts(self, user_id: str, limit: int = 50) -> list[dict]:
        cur = await self.db.execute(
            "SELECT * FROM alerts WHERE user_id = ? ORDER BY id DESC LIMIT ?",
            (user_id, limit),
        )
        try:
            rows = await cur.fetchall()
        finally:
            await cur.close()
        return [self._alert_dict(row) for row in rows]

    async def list_user_ids(self) -> list[str]:
        cur = await self.db.execute("SELECT id FROM users ORDER BY created_at ASC")
        try:
            rows = await cur.fetchall()
        finally:
            await cur.close()
        return [row["id"] for row in rows]

    # ---------- 组织 / 角色 ----------
    async def create_org(self, name: str, code: str, created_by: str) -> dict:
        org_id = uuid.uuid4().hex
        created = utcnow()
        await self.db.execute(
            "INSERT INTO orgs(id, name, code, created_by, verify_status, created_at)"
            " VALUES(?,?,?,?,'pending',?)",
            (org_id, name, code, created_by, created),
        )
        await self.db.commit()
        return {
            "id": org_id,
            "name": name,
            "code": code,
            "created_by": created_by,
            "verify_status": "pending",
            "license_media_id": None,
            "created_at": created,
        }

    async def set_org_license(self, org_id: str, media_id: str) -> None:
        await self.db.execute(
            "UPDATE orgs SET license_media_id = ?, verify_status = 'pending'"
            " WHERE id = ?",
            (media_id, org_id),
        )
        await self.db.commit()

    async def review_org(self, org_id: str, status: str) -> None:
        await self.db.execute(
            "UPDATE orgs SET verify_status = ? WHERE id = ?", (status, org_id)
        )
        await self.db.commit()

    async def get_org(self, org_id: str):
        cur = await self.db.execute("SELECT * FROM orgs WHERE id = ?", (org_id,))
        try:
            return await cur.fetchone()
        finally:
            await cur.close()

    async def get_org_by_code(self, code: str):
        cur = await self.db.execute(
            "SELECT * FROM orgs WHERE code = ?", (code.upper(),)
        )
        try:
            return await cur.fetchone()
        finally:
            await cur.close()

    async def add_org_member(
        self, org_id: str, user_id: str, role: str = "worker"
    ) -> dict | None:
        member_id = uuid.uuid4().hex
        created = utcnow()
        try:
            await self.db.execute(
                "INSERT INTO org_members(id, org_id, user_id, role, created_at)"
                " VALUES(?,?,?,?,?)",
                (member_id, org_id, user_id, role, created),
            )
            await self.db.commit()
        except aiosqlite.IntegrityError:
            return None
        return {
            "id": member_id,
            "org_id": org_id,
            "user_id": user_id,
            "role": role,
            "created_at": created,
        }

    async def get_org_member(self, org_id: str, user_id: str):
        cur = await self.db.execute(
            "SELECT * FROM org_members WHERE org_id = ? AND user_id = ?",
            (org_id, user_id),
        )
        try:
            return await cur.fetchone()
        finally:
            await cur.close()

    async def list_org_members(self, org_id: str) -> list[dict]:
        cur = await self.db.execute(
            "SELECT m.*, u.username, u.nickname FROM org_members m"
            " JOIN users u ON u.id = m.user_id"
            " WHERE m.org_id = ? ORDER BY m.created_at ASC",
            (org_id,),
        )
        try:
            rows = await cur.fetchall()
        finally:
            await cur.close()
        return [dict(row) for row in rows]

    async def update_org_member_role(
        self, org_id: str, user_id: str, role: str
    ) -> bool:
        cur = await self.db.execute(
            "UPDATE org_members SET role = ? WHERE org_id = ? AND user_id = ?",
            (role, org_id, user_id),
        )
        await self.db.commit()
        return cur.rowcount > 0

    async def list_orgs_for_user(self, user_id: str) -> list[dict]:
        cur = await self.db.execute(
            "SELECT o.id, o.name, o.code, o.verify_status, o.license_media_id,"
            " o.created_at, m.role, m.created_at AS joined_at"
            " FROM org_members m JOIN orgs o ON o.id = m.org_id"
            " WHERE m.user_id = ? ORDER BY m.created_at ASC",
            (user_id,),
        )
        try:
            rows = await cur.fetchall()
        finally:
            await cur.close()
        return [dict(row) for row in rows]

    async def list_org_workers(self, org_id: str) -> list[dict]:
        cur = await self.db.execute(
            "SELECT u.id, u.username, u.nickname, m.role,"
            " l.lat, l.lng, l.accuracy, l.source, l.updated_at"
            " FROM org_members m JOIN users u ON u.id = m.user_id"
            " LEFT JOIN worker_locations l ON l.user_id = u.id"
            " WHERE m.org_id = ? AND m.role = 'worker'"
            " ORDER BY u.username ASC",
            (org_id,),
        )
        try:
            rows = await cur.fetchall()
        finally:
            await cur.close()
        return [dict(row) for row in rows]

    # ---------- 位置 ----------
    async def upsert_location(
        self,
        user_id: str,
        lat: float,
        lng: float,
        accuracy: float | None = None,
        source: str | None = None,
    ) -> dict:
        updated = utcnow()
        await self.db.execute(
            "INSERT INTO worker_locations(user_id, lat, lng, accuracy, source, updated_at)"
            " VALUES(?,?,?,?,?,?) ON CONFLICT(user_id) DO UPDATE SET"
            " lat=excluded.lat, lng=excluded.lng, accuracy=excluded.accuracy,"
            " source=excluded.source, updated_at=excluded.updated_at",
            (user_id, lat, lng, accuracy, source, updated),
        )
        await self.db.commit()
        return {
            "lat": lat,
            "lng": lng,
            "accuracy": accuracy,
            "source": source,
            "updated_at": updated,
        }

    async def get_location(self, user_id: str) -> dict | None:
        cur = await self.db.execute(
            "SELECT * FROM worker_locations WHERE user_id = ?", (user_id,)
        )
        try:
            row = await cur.fetchone()
        finally:
            await cur.close()
        return dict(row) if row else None

    # ---------- 饮食 ----------
    async def add_diet_log(
        self,
        user_id: str,
        date: str,
        meal: str,
        content: str,
        media_id: str | None = None,
    ) -> dict:
        log_id = uuid.uuid4().hex
        created = utcnow()
        await self.db.execute(
            "INSERT INTO diet_logs(id, user_id, date, meal, content, media_id,"
            " created_at) VALUES(?,?,?,?,?,?,?)",
            (log_id, user_id, date, meal, content, media_id, created),
        )
        await self.db.commit()
        return {
            "id": log_id,
            "date": date,
            "meal": meal,
            "content": content,
            "media_id": media_id,
            "created_at": created,
        }

    async def list_diet_logs(
        self,
        user_id: str,
        start: str | None = None,
        end: str | None = None,
        limit: int = 100,
    ) -> list[dict]:
        sql = "SELECT * FROM diet_logs WHERE user_id = ?"
        params: list = [user_id]
        if start:
            sql += " AND date >= ?"
            params.append(start)
        if end:
            sql += " AND date <= ?"
            params.append(end)
        sql += " ORDER BY date ASC, created_at ASC LIMIT ?"
        params.append(limit)
        cur = await self.db.execute(sql, params)
        try:
            rows = await cur.fetchall()
        finally:
            await cur.close()
        return [dict(row) for row in rows]

    async def delete_diet_log(self, log_id: str, user_id: str) -> bool:
        cur = await self.db.execute(
            "DELETE FROM diet_logs WHERE id = ? AND user_id = ?", (log_id, user_id)
        )
        await self.db.commit()
        return cur.rowcount > 0

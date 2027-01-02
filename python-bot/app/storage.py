"""SQLite storage and quota accounting for a Telegram archive bot.

The module intentionally uses only the Python standard library.  ``Storage``
opens short-lived SQLite connections (one per operation), enables WAL for file
databases, and serializes writes with both a per-user in-process lock and
``BEGIN IMMEDIATE``.  SQLite remains the cross-thread/process authority.

All sizes and quota limits are integer bytes.  Quota periods are keyed by
Beijing local date: daily buckets use ``YYYY-MM-DD``; weekly buckets use the
date of the next Sunday 23:59 reset.  A reservation records the keys it used,
so settling/refunding an old task can never change a newer period's balance.
"""

from __future__ import annotations

import hashlib
import json
import os
import secrets
import sqlite3
import threading
import uuid
from contextlib import contextmanager
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator, Mapping
from zoneinfo import ZoneInfo


GIB = 1024**3
BEIJING = ZoneInfo("Asia/Shanghai")
DEFAULT_CONFIG: dict[str, int] = {
    "free_daily_limit_bytes": 10 * GIB,
    "free_weekly_limit_bytes": 50 * GIB,
    "free_queue_limit": 2,
    "premium_daily_limit_bytes": 20 * GIB,
    "premium_weekly_limit_bytes": 100 * GIB,
    "premium_queue_limit": 5,
    "global_workers": 2,
    # No check-in award is assumed unless configured or supplied to checkin().
    "checkin_reward_bytes": 0,
}
_CONFIG_KEYS = frozenset(DEFAULT_CONFIG)
_USER_MODES = frozenset({"free", "premium", "admin"})
_TERMINAL_TASK_STATES = frozenset(
    {
        "completed",
        "complete",
        "done",
        "succeeded",
        "success",
        "failed",
        "error",
        "cancelled",
        "canceled",
        "refunded",
        "aborted",
        "expired",
    }
)
_TASK_META_FIELDS = frozenset(
    {
        "state",
        "filename",
        "file_id",
        "chat_id",
        "archive_path",
        "archive_size",
        "original_name",
        "password_mode",
        "password_value",
        "password_deadline",
        "prompt_message_id",
        "source_message_id",
        "local_archive",
        "progress_message_id",
        "downloaded_bytes",
        "output_bytes",
        "completed_at",
        "error",
        "progress",
    }
)


class StorageError(Exception):
    """Base class for storage-layer errors."""


class UserNotFoundError(StorageError):
    """Raised when an operation requires a user that has not been created."""


class QueueLimitError(StorageError):
    """Raised when a user's active task count already meets its queue limit."""


class InsufficientQuotaError(StorageError):
    """Raised when a task cannot reserve enough bytes from its quota buckets."""

    def __init__(self, requested_bytes: int, available_bytes: int):
        super().__init__("您的流量不足。")
        self.requested_bytes = requested_bytes
        self.available_bytes = available_bytes


class DuplicateTaskError(StorageError):
    """Raised when a task id is already present."""


class StateConflictError(StorageError):
    """Raised for an unsupported or stale task state transition."""


class Storage:
    """SQLite data access and atomic archive-task quota reservations.

    Args:
        path: SQLite file path. ``":memory:"`` is supported using a shared
            in-memory database kept alive by an internal anchor connection.
        busy_timeout: SQLite lock wait time in milliseconds.

    Key public methods:
        * ``ensure_user`` / ``user_snapshot`` and ``set_user_mode`` /
          ``set_user_limits``
        * ``reserve_task`` / ``get_task`` / ``list_tasks`` / ``update_task`` /
          ``transition_task``
        * ``settle_task`` / ``refund_task`` / ``cancel_task``
        * ``checkin``, ``get_config`` / ``update_config``, CDK helpers, and
          user/group preference helpers.
    """

    SCHEMA_VERSION = 4

    def __init__(self, path: str | os.PathLike[str], busy_timeout: int = 5000):
        if busy_timeout < 0:
            raise ValueError("busy_timeout must be >= 0")
        self.busy_timeout = int(busy_timeout)
        self._lock_guard = threading.Lock()
        self._user_locks: dict[int, threading.RLock] = {}
        self._anchor: sqlite3.Connection | None = None

        raw_path = os.fspath(path)
        self.path = raw_path
        if raw_path == ":memory:":
            self._db_target = f"file:telegram-archive-{uuid.uuid4().hex}?mode=memory&cache=shared"
            self._uri = True
            self._anchor = self._open_connection()
        else:
            self._db_target = raw_path
            self._uri = raw_path.startswith("file:")
            if not self._uri:
                Path(raw_path).expanduser().resolve().parent.mkdir(parents=True, exist_ok=True)

        self._initialize()

    def close(self) -> None:
        """Close the in-memory anchor connection, if one is used."""
        if self._anchor is not None:
            self._anchor.close()
            self._anchor = None

    def __enter__(self) -> "Storage":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def _open_connection(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self._db_target,
            timeout=self.busy_timeout / 1000,
            isolation_level=None,
            uri=self._uri,
        )
        conn.row_factory = sqlite3.Row
        conn.execute(f"PRAGMA busy_timeout={self.busy_timeout}")
        conn.execute("PRAGMA foreign_keys=ON")
        return conn

    @contextmanager
    def _connection(self) -> Iterator[sqlite3.Connection]:
        conn = self._open_connection()
        try:
            yield conn
        finally:
            conn.close()

    @contextmanager
    def _write(self) -> Iterator[sqlite3.Connection]:
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                yield conn
                conn.commit()
            except BaseException:
                conn.rollback()
                raise

    @contextmanager
    def _user_lock(self, user_id: int) -> Iterator[None]:
        user_id = int(user_id)
        with self._lock_guard:
            lock = self._user_locks.setdefault(user_id, threading.RLock())
        with lock:
            yield

    def _initialize(self) -> None:
        # WAL is persistent for file databases. In-memory SQLite reports
        # journal_mode=memory, which is the expected behavior for that mode.
        with self._connection() as conn:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
        with self._write() as conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS schema_migrations ("
                "version INTEGER PRIMARY KEY, applied_at INTEGER NOT NULL)"
            )
            row = conn.execute("SELECT COALESCE(MAX(version), 0) AS version FROM schema_migrations").fetchone()
            current = int(row["version"])
            if current > self.SCHEMA_VERSION:
                raise StorageError(
                    f"database schema version {current} is newer than supported {self.SCHEMA_VERSION}"
                )
            if current < 1:
                self._migration_1(conn)
                conn.execute(
                    "INSERT INTO schema_migrations(version, applied_at) VALUES(1, ?)",
                    (int(datetime.now(timezone.utc).timestamp()),),
                )
                current = 1
            if current < 2:
                self._migration_2(conn)
                conn.execute(
                    "INSERT INTO schema_migrations(version, applied_at) VALUES(2, ?)",
                    (int(datetime.now(timezone.utc).timestamp()),),
                )
                current = 2
            if current < 3:
                self._migration_3(conn)
                conn.execute(
                    "INSERT INTO schema_migrations(version, applied_at) VALUES(3, ?)",
                    (int(datetime.now(timezone.utc).timestamp()),),
                )
                current = 3
            if current < 4:
                self._migration_4(conn)
                conn.execute(
                    "INSERT INTO schema_migrations(version, applied_at) VALUES(4, ?)",
                    (int(datetime.now(timezone.utc).timestamp()),),
                )

    @staticmethod
    def _migration_1(conn: sqlite3.Connection) -> None:
        conn.executescript(
            """
            BEGIN IMMEDIATE;
            CREATE TABLE users (
                user_id INTEGER PRIMARY KEY,
                username TEXT,
                display_name TEXT,
                mode TEXT NOT NULL DEFAULT 'free' CHECK(mode IN ('free','premium','admin')),
                premium_until INTEGER,
                daily_limit_override INTEGER CHECK(daily_limit_override IS NULL OR daily_limit_override >= 0),
                weekly_limit_override INTEGER CHECK(weekly_limit_override IS NULL OR weekly_limit_override >= 0),
                queue_limit_override INTEGER CHECK(queue_limit_override IS NULL OR queue_limit_override >= 0),
                created_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL
            );
            CREATE TABLE groups (
                group_id INTEGER PRIMARY KEY,
                title TEXT,
                daily_limit_override INTEGER CHECK(daily_limit_override IS NULL OR daily_limit_override >= 0),
                weekly_limit_override INTEGER CHECK(weekly_limit_override IS NULL OR weekly_limit_override >= 0),
                queue_limit_override INTEGER CHECK(queue_limit_override IS NULL OR queue_limit_override >= 0),
                created_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL
            );
            CREATE TABLE preferences (
                scope TEXT NOT NULL CHECK(scope IN ('user','group')),
                owner_id INTEGER NOT NULL,
                pref_key TEXT NOT NULL,
                value_json TEXT NOT NULL,
                updated_at INTEGER NOT NULL,
                PRIMARY KEY(scope, owner_id, pref_key)
            );
            CREATE TABLE config (
                config_key TEXT PRIMARY KEY,
                value_json TEXT NOT NULL,
                updated_at INTEGER NOT NULL
            );
            CREATE TABLE cdks (
                code_hash TEXT PRIMARY KEY,
                mode TEXT NOT NULL CHECK(mode IN ('free','premium')),
                max_uses INTEGER NOT NULL CHECK(max_uses > 0),
                uses INTEGER NOT NULL DEFAULT 0 CHECK(uses >= 0),
                expires_at INTEGER,
                premium_days INTEGER,
                created_by INTEGER,
                created_at INTEGER NOT NULL
            );
            CREATE TABLE cdk_redemptions (
                code_hash TEXT NOT NULL REFERENCES cdks(code_hash),
                user_id INTEGER NOT NULL REFERENCES users(user_id),
                redeemed_at INTEGER NOT NULL,
                PRIMARY KEY(code_hash, user_id)
            );
            CREATE TABLE checkins (
                user_id INTEGER NOT NULL REFERENCES users(user_id),
                period_key TEXT NOT NULL,
                weekly_key TEXT NOT NULL,
                reward_bytes INTEGER NOT NULL CHECK(reward_bytes >= 0),
                checked_in_at INTEGER NOT NULL,
                PRIMARY KEY(user_id, period_key)
            );
            CREATE TABLE quota_usage (
                user_id INTEGER NOT NULL REFERENCES users(user_id),
                bucket TEXT NOT NULL CHECK(bucket IN ('checkin','daily','weekly')),
                period_key TEXT NOT NULL,
                used_bytes INTEGER NOT NULL DEFAULT 0 CHECK(used_bytes >= 0),
                reserved_bytes INTEGER NOT NULL DEFAULT 0 CHECK(reserved_bytes >= 0),
                PRIMARY KEY(user_id, bucket, period_key)
            );
            CREATE TABLE tasks (
                task_id TEXT PRIMARY KEY,
                user_id INTEGER NOT NULL REFERENCES users(user_id),
                filename TEXT NOT NULL,
                archive_path TEXT NOT NULL,
                archive_size INTEGER NOT NULL CHECK(archive_size >= 0),
                state TEXT NOT NULL DEFAULT 'queued',
                file_id TEXT,
                chat_id INTEGER,
                original_name TEXT,
                password_mode TEXT,
                password_value TEXT,
                password_deadline INTEGER,
                prompt_message_id INTEGER,
                source_message_id INTEGER,
                local_archive TEXT,
                progress_message_id INTEGER,
                downloaded_bytes INTEGER NOT NULL DEFAULT 0 CHECK(downloaded_bytes >= 0),
                output_bytes INTEGER NOT NULL DEFAULT 0 CHECK(output_bytes >= 0),
                completed_at INTEGER,
                status TEXT NOT NULL CHECK(status IN ('locked','settled','refunded')),
                final_status TEXT,
                reserved_bytes INTEGER NOT NULL CHECK(reserved_bytes >= 0),
                actual_bytes INTEGER,
                allocation_json TEXT NOT NULL,
                progress REAL NOT NULL DEFAULT 0,
                error TEXT,
                created_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL
            );
            CREATE INDEX tasks_user_created_idx ON tasks(user_id, created_at DESC);
            CREATE INDEX tasks_status_idx ON tasks(status);
            CREATE INDEX quota_usage_period_idx ON quota_usage(user_id, bucket, period_key);
            CREATE INDEX cdk_redemptions_user_idx ON cdk_redemptions(user_id, redeemed_at DESC);
            """
        )

    @staticmethod
    def _migration_2(conn: sqlite3.Connection) -> None:
        """Add workflow metadata columns for databases created by schema v1."""
        group_columns = {row["name"] for row in conn.execute("PRAGMA table_info(groups)")}
        for name in ("daily_limit_override", "weekly_limit_override", "queue_limit_override"):
            if name not in group_columns:
                conn.execute(f"ALTER TABLE groups ADD COLUMN {name} INTEGER")
        task_columns = {row["name"] for row in conn.execute("PRAGMA table_info(tasks)")}
        additions = {
        "state": "TEXT NOT NULL DEFAULT 'queued'",
            "file_id": "TEXT",
            "chat_id": "INTEGER",
            "original_name": "TEXT",
            "password_mode": "TEXT",
            "password_value": "TEXT",
            "password_deadline": "INTEGER",
            "prompt_message_id": "INTEGER",
            "source_message_id": "INTEGER",
            "local_archive": "TEXT",
            "progress_message_id": "INTEGER",
            "downloaded_bytes": "INTEGER NOT NULL DEFAULT 0",
            "output_bytes": "INTEGER NOT NULL DEFAULT 0",
            "completed_at": "INTEGER",
        }
        for name, sql_type in additions.items():
            if name not in task_columns:
                conn.execute(f"ALTER TABLE tasks ADD COLUMN {name} {sql_type}")
        conn.execute(
            "UPDATE tasks SET state=CASE "
            "WHEN status='refunded' THEN 'refunded' "
            "WHEN status='settled' THEN COALESCE(NULLIF(final_status,''),'completed') "
            "ELSE 'queued' END"
        )

    @classmethod
    def _migration_3(cls, conn: sqlite3.Connection) -> None:
        """Give check-ins a weekly reset key while retaining daily check-in keys."""
        columns = {row["name"] for row in conn.execute("PRAGMA table_info(checkins)")}
        if "weekly_key" not in columns:
            conn.execute("ALTER TABLE checkins ADD COLUMN weekly_key TEXT")
        rows = conn.execute("SELECT user_id,period_key FROM checkins WHERE weekly_key IS NULL").fetchall()
        for row in rows:
            try:
                day = date.fromisoformat(row["period_key"])
            except (TypeError, ValueError):
                day = cls._local().date()
            # Noon prevents a date-only key from being confused with the
            # Sunday 23:59 boundary that closes the same week's bucket.
            weekly_key = cls.period_keys(datetime.combine(day, time(12, 0), BEIJING))["weekly"]
            conn.execute(
                "UPDATE checkins SET weekly_key=? WHERE user_id=? AND period_key=?",
                (weekly_key, int(row["user_id"]), str(row["period_key"])),
            )
        conn.execute("CREATE INDEX IF NOT EXISTS checkins_user_week_idx ON checkins(user_id,weekly_key)")

    @staticmethod
    def _migration_4(conn: sqlite3.Connection) -> None:
        """Add optional premium term expiry to users and CDK grants."""
        user_columns = {row["name"] for row in conn.execute("PRAGMA table_info(users)")}
        if "premium_until" not in user_columns:
            conn.execute("ALTER TABLE users ADD COLUMN premium_until INTEGER")
        cdk_columns = {row["name"] for row in conn.execute("PRAGMA table_info(cdks)")}
        if "premium_days" not in cdk_columns:
            conn.execute("ALTER TABLE cdks ADD COLUMN premium_days INTEGER")

    @staticmethod
    def _now_ts(now: datetime | None = None) -> int:
        if now is None:
            now = datetime.now(timezone.utc)
        elif now.tzinfo is None:
            now = now.replace(tzinfo=BEIJING)
        return int(now.timestamp())

    @staticmethod
    def _local(now: datetime | None = None) -> datetime:
        if now is None:
            now = datetime.now(timezone.utc)
        elif now.tzinfo is None:
            now = now.replace(tzinfo=BEIJING)
        return now.astimezone(BEIJING)

    @classmethod
    def period_keys(cls, now: datetime | None = None) -> dict[str, str]:
        """Return current Beijing daily and weekly quota keys.

        Weekly keys identify the next reset timestamp. The key advances at
        Sunday 23:59 Beijing time (minute precision).
        """
        local = cls._local(now)
        daily = local.date().isoformat()
        days_to_sunday = (6 - local.weekday()) % 7
        reset_date = local.date() + timedelta(days=days_to_sunday)
        if days_to_sunday == 0 and local.time().replace(tzinfo=None) >= time(23, 59):
            reset_date += timedelta(days=7)
        return {"daily": daily, "weekly": reset_date.isoformat()}

    @staticmethod
    def _validate_nonnegative_int(name: str, value: Any) -> int:
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise ValueError(f"{name} must be a non-negative integer")
        return value

    def _ensure_user(
        self,
        conn: sqlite3.Connection,
        user_id: int,
        username: str | None = None,
        display_name: str | None = None,
        mode: str | None = None,
        now: datetime | None = None,
    ) -> None:
        user_id = int(user_id)
        if mode is not None and mode not in _USER_MODES:
            raise ValueError("mode must be 'free', 'premium', or 'admin'")
        ts = self._now_ts(now)
        conn.execute(
            "INSERT INTO users(user_id, username, display_name, mode, created_at, updated_at) "
            "VALUES(?, ?, ?, ?, ?, ?) ON CONFLICT(user_id) DO UPDATE SET "
            "username=COALESCE(excluded.username, users.username), "
            "display_name=COALESCE(excluded.display_name, users.display_name), "
            "mode=CASE WHEN ? IS NULL THEN users.mode ELSE excluded.mode END, updated_at=excluded.updated_at",
            (user_id, username, display_name, mode or "free", ts, ts, mode),
        )

    def ensure_user(
        self,
        user_id: int,
        username: str | None = None,
        display_name: str | None = None,
        mode: str | None = None,
        is_admin: bool = False,
    ) -> dict[str, Any]:
        """Create/update a user; ``is_admin=True`` promotes to unlimited mode.

        ``is_admin=False`` is non-destructive: it does not demote a user whose
        mode was already set through ``set_user_mode`` or a CDK redemption.
        """
        if is_admin:
            if mode not in (None, "admin"):
                raise ValueError("is_admin=True conflicts with a non-admin mode")
            mode = "admin"
        with self._user_lock(user_id), self._write() as conn:
            self._ensure_user(conn, user_id, username, display_name, mode)
        return self.user_snapshot(user_id)

    def is_admin(self, user_id: int) -> bool:
        """Return whether the persisted plan grants unlimited admin quota."""
        with self._connection() as conn:
            row = conn.execute("SELECT mode FROM users WHERE user_id=?", (int(user_id),)).fetchone()
            return bool(row and row["mode"] == "admin")

    def get_queue_limit(self, user_id: int) -> int | None:
        """Return effective queue limit, or ``None`` for unlimited admins."""
        with self._connection() as conn:
            user = conn.execute("SELECT * FROM users WHERE user_id=?", (int(user_id),)).fetchone()
            if user is None:
                raise UserNotFoundError(f"user {user_id} does not exist")
            return self._plan_limits(conn, user)["queue_limit"]

    def count_tasks(
        self,
        user_id: int | None = None,
        *,
        active_only: bool = False,
        state: str | None = None,
        status: str | None = None,
    ) -> int:
        """Count tasks, optionally by user, workflow state, or billing state.

        ``active_only`` counts workflow states not in the terminal set, rather
        than billing ``status='locked'``; this lets a workflow finish and free
        queue capacity even if a separate billing cleanup is delayed.
        """
        clauses: list[str] = []
        params: list[Any] = []
        if user_id is not None:
            clauses.append("user_id=?")
            params.append(int(user_id))
        if state is not None:
            clauses.append("state=?")
            params.append(str(state))
        if status is not None:
            if status not in {"locked", "settled", "refunded"}:
                raise ValueError("status must be locked, settled, or refunded")
            clauses.append("status=?")
            params.append(status)
        if active_only:
            placeholders = ",".join("?" for _ in _TERMINAL_TASK_STATES)
            clauses.append(f"lower(state) NOT IN ({placeholders})")
            params.extend(sorted(_TERMINAL_TASK_STATES))
        where = " WHERE " + " AND ".join(clauses) if clauses else ""
        with self._connection() as conn:
            return int(conn.execute(f"SELECT COUNT(*) FROM tasks{where}", params).fetchone()[0])

    def ensure_group(self, group_id: int, title: str | None = None) -> dict[str, Any]:
        """Create or update a Telegram group record."""
        ts = self._now_ts()
        with self._write() as conn:
            conn.execute(
                "INSERT INTO groups(group_id,title,created_at,updated_at) VALUES(?,?,?,?) "
                "ON CONFLICT(group_id) DO UPDATE SET title=COALESCE(excluded.title,groups.title), "
                "updated_at=excluded.updated_at",
                (int(group_id), title, ts, ts),
            )
            row = conn.execute("SELECT * FROM groups WHERE group_id=?", (int(group_id),)).fetchone()
        return dict(row)

    def set_group_limits(
        self,
        group_id: int,
        daily_limit_bytes: int | None = None,
        weekly_limit_bytes: int | None = None,
        queue_limit: int | None = None,
        title: str | None = None,
    ) -> dict[str, Any]:
        """Set optional per-group byte and queue limits (``None`` clears)."""
        for name, value in (
            ("daily_limit_bytes", daily_limit_bytes),
            ("weekly_limit_bytes", weekly_limit_bytes),
            ("queue_limit", queue_limit),
        ):
            if value is not None:
                self._validate_nonnegative_int(name, value)
        ts = self._now_ts()
        with self._write() as conn:
            conn.execute(
                "INSERT INTO groups(group_id,title,daily_limit_override,weekly_limit_override,queue_limit_override,created_at,updated_at) "
                "VALUES(?,?,?,?,?,?,?) ON CONFLICT(group_id) DO UPDATE SET "
                "title=COALESCE(excluded.title,groups.title),daily_limit_override=excluded.daily_limit_override,"
                "weekly_limit_override=excluded.weekly_limit_override,queue_limit_override=excluded.queue_limit_override,"
                "updated_at=excluded.updated_at",
                (int(group_id), title, daily_limit_bytes, weekly_limit_bytes, queue_limit, ts, ts),
            )
            row = conn.execute("SELECT * FROM groups WHERE group_id=?", (int(group_id),)).fetchone()
            return dict(row)

    def get_group(self, group_id: int) -> dict[str, Any] | None:
        with self._connection() as conn:
            row = conn.execute("SELECT * FROM groups WHERE group_id=?", (int(group_id),)).fetchone()
            return dict(row) if row else None

    def _config_value(self, conn: sqlite3.Connection, key: str) -> Any:
        row = conn.execute("SELECT value_json FROM config WHERE config_key=?", (key,)).fetchone()
        if row is None:
            return DEFAULT_CONFIG.get(key)
        return json.loads(row["value_json"])

    def get_config(self, key: str | None = None, default: Any = None) -> Any:
        """Read one setting, or a merged dictionary of defaults and overrides."""
        with self._connection() as conn:
            if key is not None:
                value = self._config_value(conn, key)
                return default if value is None and key not in DEFAULT_CONFIG else value
            values = dict(DEFAULT_CONFIG)
            for row in conn.execute("SELECT config_key,value_json FROM config"):
                values[row["config_key"]] = json.loads(row["value_json"])
            return values

    def update_config(self, values: Mapping[str, Any] | None = None, **kwargs: Any) -> dict[str, Any]:
        """Atomically update configuration values and return the merged config.

        Known quota keys accept non-negative integer bytes/counts. Unknown
        keys are rejected to avoid silently misspelling a quota setting.
        """
        updates = dict(values or {})
        updates.update(kwargs)
        for key, value in updates.items():
            if key not in _CONFIG_KEYS:
                raise KeyError(f"unknown config key: {key}")
            self._validate_nonnegative_int(key, value)
        ts = self._now_ts()
        with self._write() as conn:
            conn.executemany(
                "INSERT INTO config(config_key,value_json,updated_at) VALUES(?,?,?) "
                "ON CONFLICT(config_key) DO UPDATE SET value_json=excluded.value_json, updated_at=excluded.updated_at",
                [(key, json.dumps(value, separators=(",", ":")), ts) for key, value in updates.items()],
            )
        return self.get_config()

    def set_config(self, key: str, value: Any) -> Any:
        """Set one config key and return its persisted value."""
        self.update_config({key: value})
        return self.get_config(key)

    def set_user_mode(
        self,
        user_id: int,
        mode: str,
        premium_days: int | None = None,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        """Set plan; optional premium duration stores a Unix expiry timestamp."""
        if mode not in _USER_MODES:
            raise ValueError("mode must be 'free', 'premium', or 'admin'")
        if premium_days is not None and (isinstance(premium_days, bool) or not isinstance(premium_days, int) or premium_days < 0):
            raise ValueError("premium_days must be a non-negative integer or None")
        ts = self._now_ts(now)
        premium_until = ts + premium_days * 86400 if mode == "premium" and premium_days is not None else None
        with self._user_lock(user_id), self._write() as conn:
            self._ensure_user(conn, user_id, now=now)
            conn.execute(
                "UPDATE users SET mode=?,premium_until=?,updated_at=? WHERE user_id=?",
                (mode, premium_until, ts, int(user_id)),
            )
        return self.user_snapshot(user_id, now)

    def set_user_limits(
        self,
        user_id: int,
        daily_limit_bytes: int | None = None,
        weekly_limit_bytes: int | None = None,
        queue_limit: int | None = None,
    ) -> dict[str, Any]:
        """Set per-user overrides; ``None`` removes an override and inherits plan defaults."""
        for name, value in (
            ("daily_limit_bytes", daily_limit_bytes),
            ("weekly_limit_bytes", weekly_limit_bytes),
            ("queue_limit", queue_limit),
        ):
            if value is not None:
                self._validate_nonnegative_int(name, value)
        with self._user_lock(user_id), self._write() as conn:
            self._ensure_user(conn, user_id)
            conn.execute(
                "UPDATE users SET daily_limit_override=?, weekly_limit_override=?, queue_limit_override=?, updated_at=? "
                "WHERE user_id=?",
                (daily_limit_bytes, weekly_limit_bytes, queue_limit, self._now_ts(), int(user_id)),
            )
        return self.user_snapshot(user_id)

    def set_preference(self, owner_id: int, key: str, value: Any, scope: str = "user") -> None:
        """Set a JSON-serializable user or group preference."""
        if scope not in {"user", "group"}:
            raise ValueError("scope must be 'user' or 'group'")
        if not key:
            raise ValueError("key must not be empty")
        encoded = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
        with self._write() as conn:
            if scope == "user":
                self._ensure_user(conn, owner_id)
            else:
                ts = self._now_ts()
                conn.execute(
                    "INSERT INTO groups(group_id,created_at,updated_at) VALUES(?,?,?) "
                    "ON CONFLICT(group_id) DO NOTHING",
                    (int(owner_id), ts, ts),
                )
            conn.execute(
                "INSERT INTO preferences(scope,owner_id,pref_key,value_json,updated_at) VALUES(?,?,?,?,?) "
                "ON CONFLICT(scope,owner_id,pref_key) DO UPDATE SET value_json=excluded.value_json,updated_at=excluded.updated_at",
                (scope, int(owner_id), key, encoded, self._now_ts()),
            )

    def get_preference(self, owner_id: int, key: str, default: Any = None, scope: str = "user") -> Any:
        """Return one user/group preference, or ``default`` when absent."""
        if scope not in {"user", "group"}:
            raise ValueError("scope must be 'user' or 'group'")
        with self._connection() as conn:
            row = conn.execute(
                "SELECT value_json FROM preferences WHERE scope=? AND owner_id=? AND pref_key=?",
                (scope, int(owner_id), key),
            ).fetchone()
            return json.loads(row["value_json"]) if row else default

    def _plan_limits(
        self, conn: sqlite3.Connection, user: sqlite3.Row, now: datetime | None = None
    ) -> dict[str, int | None]:
        mode = user["mode"]
        if mode == "premium" and user["premium_until"] is not None and int(user["premium_until"]) <= self._now_ts(now):
            mode = "free"
        if mode == "admin":
            daily: int | None = None
            weekly: int | None = None
            queue: int | None = None
        else:
            prefix = "premium" if mode == "premium" else "free"
            daily = int(self._config_value(conn, f"{prefix}_daily_limit_bytes"))
            weekly = int(self._config_value(conn, f"{prefix}_weekly_limit_bytes"))
            queue = int(self._config_value(conn, f"{prefix}_queue_limit"))
        return {
            "daily_limit_bytes": user["daily_limit_override"] if user["daily_limit_override"] is not None else daily,
            "weekly_limit_bytes": user["weekly_limit_override"] if user["weekly_limit_override"] is not None else weekly,
            "queue_limit": user["queue_limit_override"] if user["queue_limit_override"] is not None else queue,
        }

    def _usage(self, conn: sqlite3.Connection, user_id: int, bucket: str, key: str) -> tuple[int, int]:
        row = conn.execute(
            "SELECT used_bytes,reserved_bytes FROM quota_usage WHERE user_id=? AND bucket=? AND period_key=?",
            (int(user_id), bucket, key),
        ).fetchone()
        return (int(row["used_bytes"]), int(row["reserved_bytes"])) if row else (0, 0)

    @staticmethod
    def _usage_add(conn: sqlite3.Connection, user_id: int, bucket: str, key: str, used: int = 0, reserved: int = 0) -> None:
        existing = conn.execute(
            "SELECT 1 FROM quota_usage WHERE user_id=? AND bucket=? AND period_key=?",
            (int(user_id), bucket, key),
        ).fetchone()
        if existing is None:
            if used < 0 or reserved < 0:
                raise StorageError("cannot subtract from a missing quota bucket")
            conn.execute(
                "INSERT INTO quota_usage(user_id,bucket,period_key,used_bytes,reserved_bytes) VALUES(?,?,?,?,?)",
                (int(user_id), bucket, key, used, reserved),
            )
            return
        cursor = conn.execute(
            "UPDATE quota_usage SET used_bytes=used_bytes+?,reserved_bytes=reserved_bytes+? "
            "WHERE user_id=? AND bucket=? AND period_key=? "
            "AND used_bytes+?>=0 AND reserved_bytes+?>=0",
            (used, reserved, int(user_id), bucket, key, used, reserved),
        )
        if cursor.rowcount != 1:
            raise StorageError("quota usage counter underflow")

    def _current_quota(
        self, conn: sqlite3.Connection, user: sqlite3.Row, user_id: int, now: datetime | None = None
    ) -> dict[str, Any]:
        keys = self.period_keys(now)
        limits = self._plan_limits(conn, user, now)
        checkin_row = conn.execute(
            "SELECT COALESCE(SUM(reward_bytes),0) AS reward_bytes FROM checkins WHERE user_id=? AND weekly_key=?",
            (int(user_id), keys["weekly"]),
        ).fetchone()
        checkin_limit = int(checkin_row["reward_bytes"]) if checkin_row else 0
        result: dict[str, Any] = {"period_keys": keys, **limits}
        total_available = 0
        for bucket, key, limit_key in (
            ("checkin", keys["weekly"], "checkin_limit_bytes"),
            ("daily", keys["daily"], "daily_limit_bytes"),
            ("weekly", keys["weekly"], "weekly_limit_bytes"),
        ):
            used, reserved = self._usage(conn, user_id, bucket, key)
            limit: int | None = checkin_limit if bucket == "checkin" else limits[limit_key]
            remaining = None if limit is None else max(0, int(limit) - used - reserved)
            result[f"{bucket}_used_bytes"] = used
            result[f"{bucket}_reserved_bytes"] = reserved
            result[f"{bucket}_remaining_bytes"] = remaining
            if remaining is None:
                total_available = -1
            elif total_available >= 0:
                total_available += remaining
        result["checkin_limit_bytes"] = checkin_limit
        result["quota_available_bytes"] = None if total_available < 0 else total_available
        result["active_tasks"] = int(
            conn.execute(
                "SELECT COUNT(*) FROM tasks WHERE user_id=? AND lower(state) NOT IN ("
                + ",".join("?" for _ in _TERMINAL_TASK_STATES)
                + ")",
                (int(user_id), *sorted(_TERMINAL_TASK_STATES)),
            ).fetchone()[0]
        )
        return result

    def user_snapshot(self, user_id: int, now: datetime | None = None) -> dict[str, Any]:
        """Return profile, effective limits, current-period usage and queue count."""
        with self._connection() as conn:
            user = conn.execute("SELECT * FROM users WHERE user_id=?", (int(user_id),)).fetchone()
            if user is None:
                raise UserNotFoundError(f"user {user_id} does not exist")
            snapshot = dict(user)
            snapshot.update(self._current_quota(conn, user, int(user_id), now))
            snapshot["effective_mode"] = (
                "free"
                if user["mode"] == "premium"
                and user["premium_until"] is not None
                and int(user["premium_until"]) <= self._now_ts(now)
                else user["mode"]
            )
            return snapshot

    def checkin(self, user_id: int, reward_bytes: int | None = None, now: datetime | None = None) -> dict[str, Any]:
        """Record at most one Beijing-day check-in and its weekly-pool reward.

        If ``reward_bytes`` is omitted, the ``checkin_reward_bytes`` config is
        used (default zero). Each day's reward accumulates in a check-in quota
        account that is reset by the Sunday 23:59 Beijing weekly key. A repeated
        same-day check-in is idempotent and never overwrites its reward. Returns
        a dictionary with ``checked_in``, ``reward_bytes``, ``weekly_key`` and
        current ``remaining_bytes``; it does not return a bare byte count.
        """
        if reward_bytes is not None:
            self._validate_nonnegative_int("reward_bytes", reward_bytes)
        local = self._local(now)
        period_key = local.date().isoformat()
        weekly_key = self.period_keys(now)["weekly"]
        ts = self._now_ts(now)
        with self._user_lock(user_id), self._write() as conn:
            self._ensure_user(conn, user_id, now=now)
            existing = conn.execute(
                "SELECT reward_bytes,checked_in_at,weekly_key FROM checkins WHERE user_id=? AND period_key=?",
                (int(user_id), period_key),
            ).fetchone()
            created = existing is None
            if created:
                reward = reward_bytes if reward_bytes is not None else int(self._config_value(conn, "checkin_reward_bytes"))
                conn.execute(
                    "INSERT INTO checkins(user_id,period_key,weekly_key,reward_bytes,checked_in_at) VALUES(?,?,?,?,?)",
                    (int(user_id), period_key, weekly_key, reward, ts),
                )
            else:
                reward = int(existing["reward_bytes"])
            user = conn.execute("SELECT * FROM users WHERE user_id=?", (int(user_id),)).fetchone()
            quota = self._current_quota(conn, user, int(user_id), now)
        return {
            "user_id": int(user_id),
            "period_key": period_key,
            "weekly_key": weekly_key if created else str(existing["weekly_key"]),
            "checked_in": created,
            "reward_bytes": reward,
            "remaining_bytes": quota["checkin_remaining_bytes"],
            "checked_in_at": ts if created else int(existing["checked_in_at"]),
        }

    def _bucket_periods(self, now: datetime | None) -> dict[str, str]:
        keys = self.period_keys(now)
        return {"checkin": keys["weekly"], "daily": keys["daily"], "weekly": keys["weekly"]}

    def _limit_for_bucket(
        self,
        conn: sqlite3.Connection,
        user: sqlite3.Row,
        user_id: int,
        bucket: str,
        period_key: str,
    ) -> int | None:
        if user["mode"] == "admin":
            # Admins have an unlimited daily bucket; don't burn check-in credit.
            return None if bucket == "daily" else 0
        if bucket == "checkin":
            row = conn.execute(
                "SELECT COALESCE(SUM(reward_bytes),0) AS reward_bytes FROM checkins WHERE user_id=? AND weekly_key=?",
                (int(user_id), period_key),
            ).fetchone()
            return int(row["reward_bytes"]) if row else 0
        limits = self._plan_limits(conn, user)
        return limits["daily_limit_bytes" if bucket == "daily" else "weekly_limit_bytes"]

    def _available_for_bucket(
        self,
        conn: sqlite3.Connection,
        user: sqlite3.Row,
        user_id: int,
        bucket: str,
        period_key: str,
    ) -> int | None:
        limit = self._limit_for_bucket(conn, user, user_id, bucket, period_key)
        if limit is None:
            return None
        used, reserved = self._usage(conn, user_id, bucket, period_key)
        return max(0, int(limit) - used - reserved)

    def reserve_task(
        self,
        user_id: int,
        task_id: str | int,
        filename: str,
        archive_path: str,
        archive_size: int,
        queue_limit: int | None = None,
        now: datetime | None = None,
        **metadata: Any,
    ) -> dict[str, Any]:
        """Atomically create a locked task and reserve its archive bytes.

        Reservation order is ``checkin`` → ``daily`` → ``weekly``. Queue and
        quota validation happen inside a per-user lock and a SQLite immediate
        transaction, including the duplicate task-id check.
        """
        size = self._validate_nonnegative_int("archive_size", archive_size)
        if queue_limit is not None:
            queue_limit = self._validate_nonnegative_int("queue_limit", queue_limit)
        unknown = set(metadata) - _TASK_META_FIELDS
        if unknown:
            raise ValueError(f"unsupported task metadata: {', '.join(sorted(unknown))}")
        if "archive_size" in metadata:
            raise ValueError("archive_size is reserved by the reserve_task argument")
        if "progress" in metadata and not (0 <= float(metadata["progress"]) <= 1):
            raise ValueError("progress must be in [0, 1]")
        for name in ("downloaded_bytes", "output_bytes"):
            if name in metadata:
                self._validate_nonnegative_int(name, metadata[name])
        task_id = str(task_id)
        if not task_id:
            raise ValueError("task_id must not be empty")
        ts = self._now_ts(now)
        with self._user_lock(user_id), self._write() as conn:
            self._ensure_user(conn, user_id, now=now)
            user = conn.execute("SELECT * FROM users WHERE user_id=?", (int(user_id),)).fetchone()
            if conn.execute("SELECT 1 FROM tasks WHERE task_id=?", (task_id,)).fetchone():
                raise DuplicateTaskError(f"task {task_id} already exists")
            limits = self._plan_limits(conn, user, now)
            effective_queue = queue_limit if queue_limit is not None else limits["queue_limit"]
            placeholders = ",".join("?" for _ in _TERMINAL_TASK_STATES)
            active = int(
                conn.execute(
                    f"SELECT COUNT(*) FROM tasks WHERE user_id=? AND lower(state) NOT IN ({placeholders})",
                    (int(user_id), *sorted(_TERMINAL_TASK_STATES)),
                ).fetchone()[0]
            )
            if effective_queue is not None and active >= int(effective_queue):
                raise QueueLimitError(f"queue limit reached ({active}/{effective_queue})")

            periods = self._bucket_periods(now)
            available: dict[str, int | None] = {
                bucket: self._available_for_bucket(conn, user, int(user_id), bucket, periods[bucket])
                for bucket in ("checkin", "daily", "weekly")
            }
            total_available: int | None = 0
            for amount in available.values():
                if amount is None:
                    total_available = None
                    break
                total_available += amount
            if total_available is not None and size > total_available:
                raise InsufficientQuotaError(size, total_available)

            remaining = size
            allocations: list[dict[str, Any]] = []
            for bucket in ("checkin", "daily", "weekly"):
                capacity = available[bucket]
                take = remaining if capacity is None else min(remaining, capacity)
                allocations.append({"bucket": bucket, "period_key": periods[bucket], "bytes": take})
                remaining -= take
                if take:
                    self._usage_add(conn, int(user_id), bucket, periods[bucket], reserved=take)
                if remaining == 0:
                    # Keep zero-valued remaining entries too: they preserve all
                    # period keys needed if final bytes exceed the estimate.
                    for later in ("daily", "weekly"):
                        if later == bucket:
                            continue
                        if not any(item["bucket"] == later for item in allocations):
                            allocations.append({"bucket": later, "period_key": periods[later], "bytes": 0})
                    break
            if remaining:
                # Defensive: total availability was checked above in the same
                # write transaction, so reaching this means internal mismatch.
                raise StorageError("quota allocation invariant failed")
            allocation_json = json.dumps(allocations, separators=(",", ":"))
            conn.execute(
                "INSERT INTO tasks(task_id,user_id,filename,archive_path,archive_size,status,final_status,"
                "reserved_bytes,actual_bytes,allocation_json,created_at,updated_at) "
                "VALUES(?,?,?,?,?,'locked',NULL,?,NULL,?,?,?)",
                (task_id, int(user_id), str(filename), str(archive_path), size, size, allocation_json, ts, ts),
            )
            if metadata:
                assignments = ",".join(f"{key}=?" for key in metadata)
                values = [float(value) if key == "progress" else value for key, value in metadata.items()]
                conn.execute(f"UPDATE tasks SET {assignments} WHERE task_id=?", (*values, task_id))
            row = conn.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
            return self._task_dict(row)

    def load_pending_tasks(self, limit: int = 1000) -> list[dict[str, Any]]:
        """Return workflow tasks eligible for restart recovery in FIFO order.

        Pending means queued, password-interactive, deferred, downloading,
        extracting, or sending. Callers can inspect ``state``, ``file_id``,
        ``local_archive``, and all workflow metadata to decide whether the
        worker can safely resume or should refund the quota.
        """
        if isinstance(limit, bool) or limit < 1:
            raise ValueError("limit must be >= 1")
        states = (
            "queued",
            "awaiting_password_choice",
            "awaiting_password",
            "deferred",
            "downloading",
            "extracting",
            "sending",
        )
        placeholders = ",".join("?" for _ in states)
        with self._connection() as conn:
            rows = conn.execute(
                f"SELECT * FROM tasks WHERE lower(state) IN ({placeholders}) "
                "ORDER BY created_at ASC,task_id ASC LIMIT ?",
                (*states, min(int(limit), 5000)),
            ).fetchall()
            return [self._task_dict(row) for row in rows]

    @staticmethod
    def _task_dict(row: sqlite3.Row) -> dict[str, Any]:
        result = dict(row)
        result["allocation"] = json.loads(result.pop("allocation_json"))
        return result

    def get_task(self, task_id: str | int) -> dict[str, Any] | None:
        """Return a task by id, or ``None`` if missing."""
        with self._connection() as conn:
            row = conn.execute("SELECT * FROM tasks WHERE task_id=?", (str(task_id),)).fetchone()
            return self._task_dict(row) if row else None

    def list_tasks(self, user_id: int | None = None, offset: int = 0, limit: int = 10) -> list[dict[str, Any]]:
        """List tasks newest-first, optionally filtered by Telegram user id."""
        if isinstance(offset, bool) or offset < 0:
            raise ValueError("offset must be >= 0")
        if isinstance(limit, bool) or limit < 1:
            raise ValueError("limit must be >= 1")
        limit = min(int(limit), 1000)
        with self._connection() as conn:
            if user_id is None:
                rows = conn.execute(
                    "SELECT * FROM tasks ORDER BY created_at DESC, task_id DESC LIMIT ? OFFSET ?",
                    (limit, int(offset)),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM tasks WHERE user_id=? ORDER BY created_at DESC, task_id DESC LIMIT ? OFFSET ?",
                    (int(user_id), limit, int(offset)),
                ).fetchall()
            return [self._task_dict(row) for row in rows]

    def list_active_tasks(self, user_id: int | None = None, limit: int = 1000) -> list[dict[str, Any]]:
        """Return nonterminal workflow tasks, independent of billing status."""
        if isinstance(limit, bool) or limit < 1:
            raise ValueError("limit must be >= 1")
        states = sorted(_TERMINAL_TASK_STATES)
        placeholders = ",".join("?" for _ in states)
        user_clause = " AND user_id=?" if user_id is not None else ""
        params: list[Any] = list(states)
        if user_id is not None:
            params.append(int(user_id))
        params.append(min(int(limit), 5000))
        with self._connection() as conn:
            rows = conn.execute(
                f"SELECT * FROM tasks WHERE lower(state) NOT IN ({placeholders}){user_clause} "
                "ORDER BY created_at ASC,task_id ASC LIMIT ?",
                params,
            ).fetchall()
            return [self._task_dict(row) for row in rows]

    def update_task(self, task_id: str | int, **fields: Any) -> bool:
        """Update task display/worker metadata without changing quota state.

        Supports worker workflow state and Telegram/archive/password metadata,
        including ``state``, ``file_id``, ``chat_id``, ``password_deadline``,
        ``downloaded_bytes``, ``output_bytes`` and ``completed_at``. Billing
        state remains in ``status`` and must use settle/refund helpers.
        """
        unknown = set(fields) - _TASK_META_FIELDS
        if unknown:
            raise ValueError(f"unsupported task fields: {', '.join(sorted(unknown))}")
        if "progress" in fields and not (0 <= float(fields["progress"]) <= 1):
            raise ValueError("progress must be in [0, 1]")
        for name in ("archive_size", "downloaded_bytes", "output_bytes"):
            if name in fields:
                self._validate_nonnegative_int(name, fields[name])
        if not fields:
            return self.get_task(task_id) is not None
        assignments = ",".join(f"{key}=?" for key in fields)
        values = [float(value) if key == "progress" else value for key, value in fields.items()]
        with self._write() as conn:
            cursor = conn.execute(
                f"UPDATE tasks SET {assignments},updated_at=? WHERE task_id=?",
                (*values, self._now_ts(), str(task_id)),
            )
            return cursor.rowcount == 1

    def _settle_locked(
        self,
        conn: sqlite3.Connection,
        row: sqlite3.Row,
        actual_bytes: int,
        final_status: str,
        now: datetime | None,
    ) -> bool:
        if row["status"] != "locked":
            return False
        user_id = int(row["user_id"])
        user = conn.execute("SELECT * FROM users WHERE user_id=?", (user_id,)).fetchone()
        allocations = json.loads(row["allocation_json"])
        by_bucket = {entry["bucket"]: dict(entry) for entry in allocations}
        for bucket in ("checkin", "daily", "weekly"):
            if bucket not in by_bucket:
                # Compatibility for a future/non-current allocation shape.
                by_bucket[bucket] = {
                    "bucket": bucket,
                    "period_key": self._bucket_periods(now)[bucket],
                    "bytes": 0,
                }

        reserved = sum(int(entry["bytes"]) for entry in by_bucket.values())
        if actual_bytes <= reserved:
            remaining = actual_bytes
            charged: dict[str, int] = {}
            for bucket in ("checkin", "daily", "weekly"):
                use = min(remaining, int(by_bucket[bucket]["bytes"]))
                charged[bucket] = use
                remaining -= use
        else:
            charged = {bucket: int(by_bucket[bucket]["bytes"]) for bucket in by_bucket}
            remaining = actual_bytes - reserved
            for bucket in ("checkin", "daily", "weekly"):
                entry = by_bucket[bucket]
                period_key = str(entry["period_key"])
                capacity = self._available_for_bucket(conn, user, user_id, bucket, period_key)
                extra = remaining if capacity is None else min(remaining, capacity)
                charged[bucket] += extra
                remaining -= extra
                if remaining == 0:
                    break
            if remaining:
                available = actual_bytes - remaining
                raise InsufficientQuotaError(actual_bytes, available)

        for bucket in ("checkin", "daily", "weekly"):
            entry = by_bucket[bucket]
            period_key = str(entry["period_key"])
            reserved_from_bucket = int(entry["bytes"])
            charged_to_bucket = int(charged[bucket])
            self._usage_add(
                conn,
                user_id,
                bucket,
                period_key,
                used=charged_to_bucket,
                reserved=-reserved_from_bucket,
            )
        cursor = conn.execute(
            "UPDATE tasks SET status='settled',state=?,final_status=?,actual_bytes=?,completed_at=?,updated_at=? "
            "WHERE task_id=? AND status='locked'",
            (
                str(final_status),
                str(final_status),
                actual_bytes,
                self._now_ts(now) if str(final_status).lower() in _TERMINAL_TASK_STATES else row["completed_at"],
                self._now_ts(now),
                row["task_id"],
            ),
        )
        return cursor.rowcount == 1

    def increase_reservation(
        self,
        task_id: str | int,
        additional_bytes: int,
        now: datetime | None = None,
    ) -> bool:
        """Atomically reserve additional output bytes on the task's original periods.

        This is used after archive inspection reveals the expanded output size
        but before any output is sent. Existing reservation buckets are reused
        in check-in → daily → weekly priority order; no later period receives an
        old task's lock. Returns False once billing has already settled.
        """
        additional = self._validate_nonnegative_int("additional_bytes", additional_bytes)
        if additional == 0:
            return True
        with self._user_lock_for_task(task_id), self._write() as conn:
            row = conn.execute("SELECT * FROM tasks WHERE task_id=?", (str(task_id),)).fetchone()
            if row is None:
                raise KeyError(f"task {task_id} does not exist")
            if row["status"] != "locked":
                return False
            user_id = int(row["user_id"])
            user = conn.execute("SELECT * FROM users WHERE user_id=?", (user_id,)).fetchone()
            allocations = json.loads(row["allocation_json"])
            by_bucket = {entry["bucket"]: dict(entry) for entry in allocations}
            for bucket in ("checkin", "daily", "weekly"):
                if bucket not in by_bucket:
                    # A reservation created before a schema/period change still
                    # uses the periods from its original lock when possible.
                    keys = self._bucket_periods(now)
                    by_bucket[bucket] = {"bucket": bucket, "period_key": keys[bucket], "bytes": 0}
            remaining = additional
            for bucket in ("checkin", "daily", "weekly"):
                entry = by_bucket[bucket]
                period_key = str(entry["period_key"])
                capacity = self._available_for_bucket(conn, user, user_id, bucket, period_key)
                take = remaining if capacity is None else min(remaining, capacity)
                if take:
                    self._usage_add(conn, user_id, bucket, period_key, reserved=take)
                    entry["bytes"] = int(entry["bytes"]) + take
                    remaining -= take
                if remaining == 0:
                    break
            if remaining:
                # Throwing rolls back every bucket update in this transaction.
                raise InsufficientQuotaError(additional, additional - remaining)
            new_allocations = [by_bucket[bucket] for bucket in ("checkin", "daily", "weekly")]
            cursor = conn.execute(
                "UPDATE tasks SET reserved_bytes=reserved_bytes+?,allocation_json=?,updated_at=? "
                "WHERE task_id=? AND status='locked'",
                (additional, json.dumps(new_allocations, separators=(",", ":")), self._now_ts(now), str(task_id)),
            )
            return cursor.rowcount == 1

    def settle_task(
        self,
        task_id: str | int,
        actual_bytes: int,
        final_status: str = "completed",
        now: datetime | None = None,
    ) -> bool:
        """CAS ``locked`` → ``settled`` and convert reserved bytes to usage.

        Returns ``False`` if the task already left ``locked``. If actual bytes
        exceed reserved bytes, additional capacity must exist in the original
        reservation period keys or ``InsufficientQuotaError`` is raised without
        changing the task.
        """
        actual = self._validate_nonnegative_int("actual_bytes", actual_bytes)
        if not final_status:
            raise ValueError("final_status must not be empty")
        with self._user_lock_for_task(task_id), self._write() as conn:
            row = conn.execute("SELECT * FROM tasks WHERE task_id=?", (str(task_id),)).fetchone()
            if row is None:
                raise KeyError(f"task {task_id} does not exist")
            return self._settle_locked(conn, row, actual, str(final_status), now)

    def _user_lock_for_task(self, task_id: str | int) -> Any:
        """Return a context manager for the task owner's process-local lock."""
        with self._connection() as conn:
            row = conn.execute("SELECT user_id FROM tasks WHERE task_id=?", (str(task_id),)).fetchone()
        if row is None:
            # Missing-task behavior is checked in the transaction; this lock
            # still serializes callers for an identical missing task id.
            return self._user_lock(hash(str(task_id)))
        return self._user_lock(int(row["user_id"]))

    def refund_task(
        self,
        task_id: str | int,
        final_status: str = "failed",
        now: datetime | None = None,
    ) -> bool:
        """CAS ``locked`` → ``refunded`` and release only its recorded buckets.

        Period keys are immutable on the task. A refund never gives bytes to a
        later daily/weekly period; it only removes this task's reservation from
        the exact keys it originally reserved.
        """
        if not final_status:
            raise ValueError("final_status must not be empty")
        with self._user_lock_for_task(task_id), self._write() as conn:
            row = conn.execute("SELECT * FROM tasks WHERE task_id=?", (str(task_id),)).fetchone()
            if row is None:
                raise KeyError(f"task {task_id} does not exist")
            if row["status"] != "locked":
                return False
            allocations = json.loads(row["allocation_json"])
            for entry in allocations:
                amount = int(entry["bytes"])
                if amount:
                    self._usage_add(
                        conn,
                        int(row["user_id"]),
                        str(entry["bucket"]),
                        str(entry["period_key"]),
                        reserved=-amount,
                    )
            cursor = conn.execute(
                "UPDATE tasks SET status='refunded',state=?,final_status=?,completed_at=?,updated_at=? "
                "WHERE task_id=? AND status='locked'",
                (str(final_status), str(final_status), self._now_ts(now), self._now_ts(now), str(task_id)),
            )
            return cursor.rowcount == 1

    def cancel_task(self, task_id: str | int, final_status: str = "cancelled", now: datetime | None = None) -> bool:
        """Refund a locked task with a cancellation final status."""
        return self.refund_task(task_id, final_status=final_status, now=now)

    def transition_task(
        self,
        task_id: str | int,
        expected_state: str,
        new_state: str,
        *,
        actual_bytes: int | None = None,
        final_status: str | None = None,
        now: datetime | None = None,
    ) -> bool:
        """Perform the supported task state CAS.

        Supported transitions are ``locked`` → ``settled`` (requires
        ``actual_bytes``) and ``locked`` → ``refunded``. The underlying helper
        also checks that the current persisted state is still ``locked``.
        """
        if expected_state != "locked":
            return False
        if new_state == "settled":
            if actual_bytes is None:
                raise ValueError("actual_bytes is required for settlement")
            return self.settle_task(
                task_id,
                actual_bytes=actual_bytes,
                final_status=final_status or "completed",
                now=now,
            )
        if new_state == "refunded":
            return self.refund_task(task_id, final_status=final_status or "failed", now=now)
        raise ValueError("supported new_state values are 'settled' and 'refunded'")

    @staticmethod
    def _cdk_hash(code: str) -> str:
        normalized = str(code).strip()
        if not normalized:
            raise ValueError("CDK code must not be empty")
        return hashlib.sha256(normalized.encode("utf-8")).hexdigest()

    def create_cdk(
        self,
        code: str | int | None = None,
        mode: str = "premium",
        max_uses: int = 1,
        expires_at: int | datetime | None = None,
        created_by: int | None = None,
        *,
        days: int | None = None,
    ) -> dict[str, Any]:
        """Create a free/premium CDK; only a SHA-256 digest is stored.

        ``days`` grants a premium term after redemption, not the activation
        deadline (use ``expires_at`` for that). Missing ``code`` is generated
        securely. For backward compatibility, ``create_cdk(N, ID)`` means
        generated premium code valid for a N-day premium grant, created by ID.
        """
        if isinstance(code, int) and not isinstance(code, bool):
            # Friendly positional form: create_cdk(days, created_by).
            if isinstance(mode, int) and not isinstance(mode, bool) and created_by is None:
                created_by = mode
            if days is not None:
                raise ValueError("days was supplied twice")
            days = code
            code = None
            mode = "premium"
        if days is not None:
            if isinstance(days, bool) or not isinstance(days, int) or days < 0:
                raise ValueError("days must be a non-negative integer")
        if mode not in {"free", "premium"}:
            raise ValueError("CDK mode must be 'free' or 'premium'")
        if isinstance(max_uses, bool) or not isinstance(max_uses, int) or max_uses <= 0:
            raise ValueError("max_uses must be a positive integer")
        if code is None:
            code = secrets.token_urlsafe(12).replace("-", "A").replace("_", "B").upper()
            if days is None and mode == "premium":
                days = 30
        if isinstance(expires_at, datetime):
            expiry = self._now_ts(expires_at)
        else:
            expiry = expires_at
        if expiry is not None and (isinstance(expiry, bool) or not isinstance(expiry, int)):
            raise ValueError("expires_at must be Unix seconds, datetime, or None")
        now_ts = self._now_ts()
        code = str(code)
        code_hash = self._cdk_hash(code)
        with self._write() as conn:
            conn.execute(
                "INSERT INTO cdks(code_hash,mode,max_uses,uses,expires_at,premium_days,created_by,created_at) "
                "VALUES(?,?,?,0,?,?,?,?)",
                (code_hash, mode, max_uses, expiry, days, created_by, now_ts),
            )
        return {
            "code": code.strip(),
            "mode": mode,
            "max_uses": max_uses,
            "uses": 0,
            "expires_at": expiry,
            "premium_days": days,
        }

    def get_cdk(self, code: str) -> dict[str, Any] | None:
        """Return public CDK metadata (never the stored digest)."""
        with self._connection() as conn:
            row = conn.execute("SELECT mode,max_uses,uses,expires_at,premium_days,created_by,created_at FROM cdks WHERE code_hash=?", (self._cdk_hash(code),)).fetchone()
            return dict(row) if row else None

    def redeem_cdk(self, user_id: int, code: str, now: datetime | None = None) -> dict[str, Any]:
        """Redeem one CDK use and atomically apply the associated user mode."""
        code_hash = self._cdk_hash(code)
        ts = self._now_ts(now)
        with self._user_lock(user_id), self._write() as conn:
            self._ensure_user(conn, user_id, now=now)
            row = conn.execute("SELECT * FROM cdks WHERE code_hash=?", (code_hash,)).fetchone()
            if row is None:
                raise KeyError("CDK not found")
            if row["expires_at"] is not None and int(row["expires_at"]) <= ts:
                raise ValueError("CDK expired")
            if int(row["uses"]) >= int(row["max_uses"]):
                raise ValueError("CDK exhausted")
            if conn.execute("SELECT 1 FROM cdk_redemptions WHERE code_hash=? AND user_id=?", (code_hash, int(user_id))).fetchone():
                raise ValueError("CDK already redeemed by this user")
            conn.execute("INSERT INTO cdk_redemptions(code_hash,user_id,redeemed_at) VALUES(?,?,?)", (code_hash, int(user_id), ts))
            conn.execute("UPDATE cdks SET uses=uses+1 WHERE code_hash=?", (code_hash,))
            premium_until = None
            if row["mode"] == "premium":
                if row["premium_days"] is not None:
                    existing = conn.execute("SELECT premium_until FROM users WHERE user_id=?", (int(user_id),)).fetchone()
                    base = max(ts, int(existing["premium_until"] or ts))
                    premium_until = base + int(row["premium_days"]) * 86400
                conn.execute(
                    "UPDATE users SET mode='premium',premium_until=?,updated_at=? WHERE user_id=?",
                    (premium_until, ts, int(user_id)),
                )
            else:
                conn.execute("UPDATE users SET mode='free',premium_until=NULL,updated_at=? WHERE user_id=?", (ts, int(user_id)))
            return {
                "user_id": int(user_id),
                "mode": row["mode"],
                "premium_until": premium_until,
                "uses": int(row["uses"]) + 1,
                "max_uses": int(row["max_uses"]),
            }

    def list_cdks(self, offset: int = 0, limit: int = 100) -> list[dict[str, Any]]:
        """List CDK metadata without exposing code hashes."""
        if offset < 0 or limit < 1:
            raise ValueError("offset must be >= 0 and limit >= 1")
        with self._connection() as conn:
            return [
                dict(row)
                for row in conn.execute(
                    "SELECT mode,max_uses,uses,expires_at,premium_days,created_by,created_at FROM cdks ORDER BY created_at DESC LIMIT ? OFFSET ?",
                    (min(int(limit), 1000), int(offset)),
                )
            ]


__all__ = [
    "BEIJING",
    "DEFAULT_CONFIG",
    "GIB",
    "DuplicateTaskError",
    "InsufficientQuotaError",
    "QueueLimitError",
    "StateConflictError",
    "Storage",
    "StorageError",
    "UserNotFoundError",
]

"""Environment-backed configuration for the bot."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def _int(name: str, default: int, minimum: int = 0) -> int:
    try:
        value = int(os.getenv(name, str(default)))
    except ValueError:
        value = default
    return max(minimum, value)


def _size_bytes(name: str, default_bytes: int, *, bare_number_multiplier: int = 1) -> int:
    """Parse bytes with explicit B/MB/MiB/GB/GiB suffixes and legacy units."""
    import re

    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default_bytes
    match = re.fullmatch(r"\s*(\d+(?:\.\d+)?)\s*([A-Za-z]*)\s*", raw)
    if not match:
        return default_bytes
    unit = match.group(2).lower()
    units = {"": bare_number_multiplier, "b": 1, "byte": 1, "bytes": 1,
             "kb": 1000, "mb": 1000**2, "gb": 1000**3,
             "kib": 1024, "mib": 1024**2, "gib": 1024**3}
    multiplier = units.get(unit)
    if multiplier is None:
        return default_bytes
    return max(1, int(float(match.group(1)) * multiplier))


def _ids(name: str) -> frozenset[int]:
    values: set[int] = set()
    for item in os.getenv(name, "").split(","):
        item = item.strip()
        if item:
            try:
                values.add(int(item))
            except ValueError:
                continue
    return frozenset(values)


@dataclass(frozen=True, slots=True)
class Config:
    token: str
    api_base: str
    file_base: str
    db_path: Path
    work_dir: Path
    history_chat_id: str
    admin_ids: frozenset[int]
    global_workers: int
    reserve_bytes: int
    max_archive_bytes: int
    max_extract_bytes: int
    max_archive_entries: int
    max_upload_bytes: int
    poll_timeout: int
    log_level: str
    api_id: int = 0
    api_hash: str = ""

    @classmethod
    def from_env(cls) -> "Config":
        api_base = os.getenv("TELEGRAM_API_BASE", "https://api.telegram.org").rstrip("/")
        file_base = os.getenv("TELEGRAM_FILE_BASE", "").rstrip("/")
        if not file_base:
            # Local Bot API servers use a separate /file/bot<TOKEN>/ endpoint.
            file_base = api_base.replace("/bot", "/file/bot")
        return cls(
            token=os.getenv("TELEGRAM_BOT_TOKEN", "").strip(),
            api_base=api_base,
            file_base=file_base,
            db_path=Path(os.getenv("BOT_DB_PATH", "data/bot.sqlite3")),
            work_dir=Path(os.getenv("BOT_WORK_DIR", "data/work")),
            history_chat_id=os.getenv("HISTORY_CHAT_ID", "").strip(),
            admin_ids=_ids("ADMIN_IDS"),
            global_workers=_int("GLOBAL_WORKERS", 2, 1),
            reserve_bytes=_int("DISK_RESERVE_BYTES", 1024**3),
            # Independent archive-bomb/input safety cap; accept legacy plain
            # byte integers as well as suffixes such as 4GiB or 4096MB.
            max_archive_bytes=_size_bytes("MAX_ARCHIVE_BYTES", 4 * 1024**3),
            max_extract_bytes=_int("MAX_EXTRACT_BYTES", 100 * 1024**3, 1),
            max_archive_entries=_int("MAX_ARCHIVE_ENTRIES", 100_000, 1),
            # Retained for download safety checks only; this is not a preflight
            # rejection limit for Telegram-delivered documents.
            max_upload_bytes=_size_bytes("MAX_UPLOAD_BYTES", 4 * 1024**3, bare_number_multiplier=1024**2),
            poll_timeout=_int("POLL_TIMEOUT", 40, 1),
            log_level=os.getenv("LOG_LEVEL", "INFO").upper(),
            api_id=_int("TELEGRAM_API_ID", 0),
            api_hash=os.getenv("TELEGRAM_API_HASH", "").strip(),
        )


def validate_config(cfg: Config) -> None:
    if not cfg.token:
        raise ValueError("TELEGRAM_BOT_TOKEN is required")
    cfg.db_path.parent.mkdir(parents=True, exist_ok=True)
    cfg.work_dir.mkdir(parents=True, exist_ok=True)

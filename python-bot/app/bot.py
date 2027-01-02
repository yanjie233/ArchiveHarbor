"""Telegram interaction and lifecycle coordinator for archive jobs.

The bot uses the public Telegram Bot API directly through ``telegram_api``.
Task billing state is intentionally separate from workflow ``state``; every
worker outcome is committed through Storage's idempotent settlement methods.
"""

from __future__ import annotations

import logging
import secrets
import shutil
import tempfile
import threading
import time
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from .archive import (
    ArchiveError,
    PasswordRequiredError,
    extract_archive,
    probe_archive,
)
from .config import Config
from .engine import TaskCancelled, TaskState, TaskTimedOut
from .media import LOSSLESS_MODE, PREVIEW_MODE, MediaSender
from .telegram_api import LargeFileDownloadError, TelegramAPI, TelegramError
from .storage import InsufficientQuotaError, QueueLimitError, StorageError

log = logging.getLogger(__name__)
SHANGHAI = ZoneInfo("Asia/Shanghai")
GB = 1024**3
MB = 1024**2
ACTIVE_STATES = {
    "awaiting_password_choice", "awaiting_password", "queued", "deferred",
    "paused", "downloading", "extracting", "sending",
}
TERMINAL_STATES = {"completed", "cancelled", "failed", "password_timeout", "timed_out", "interrupted"}


def _keyboard(rows: list[list[tuple[str, str]]]) -> dict[str, Any]:
    return {"inline_keyboard": [[{"text": text, "callback_data": data} for text, data in row] for row in rows]}


def _safe_name(name: str) -> str:
    value = Path(name).name.replace("\x00", "")
    value = "".join(ch if ch >= " " and ch not in "\r\n" else "_" for ch in value)
    return value[:180] or "archive.bin"


class Bot:
    def __init__(self, cfg: Config, storage: Any, engine: Any):
        self.cfg, self.storage, self.engine = cfg, storage, engine
        self.api = TelegramAPI(cfg.token, cfg.api_base, cfg.file_base)
        self.api.max_download_bytes = cfg.max_upload_bytes
        self.stop_event = threading.Event()
        self._passwords: dict[str, str] = {}  # never persist passwords in SQLite
        self._pending_admin: dict[int, tuple[str, dict[str, Any]]] = {}
        self._cancel_timers: dict[str, threading.Timer] = {}
        self._lock = threading.RLock()
        self._global_task_views: set[int] = set()
        self._task_workflows: dict[str, str] = {}

        # The Engine façade intentionally allows late binding to avoid a Bot ↔
        # Engine construction cycle. No Engine-internal methods are required.
        self.engine.process_callback = self._process_task
        self.engine.notify_callback = self._engine_notify

    def run(self) -> None:
        log.info("Telegram archive bot is polling")
        offset: int | None = None
        while not self.stop_event.is_set():
            try:
                updates = self.api.get_updates(offset, min(self.cfg.poll_timeout, 20))
                for update in updates:
                    offset = int(update["update_id"]) + 1
                    try:
                        if "message" in update:
                            self._on_message(update["message"])
                        elif "callback_query" in update:
                            self._on_callback(update["callback_query"])
                    except Exception:
                        log.exception("Failed to process Telegram update %s", update.get("update_id"))
                self._expire_password_waits()
            except TelegramError as exc:
                if not self.stop_event.is_set():
                    log.warning("Telegram polling failed: %s", exc)
                    self.stop_event.wait(2)

    def _send(self, chat_id: int | str, text: str, keyboard: dict | None = None, **kwargs: Any) -> dict:
        if keyboard:
            kwargs["reply_markup"] = keyboard
        return self.api.send_message(chat_id, text, **kwargs)

    def _ensure_user(self, user_id: int, username: str = "") -> None:
        self.storage.ensure_user(user_id, username=username, is_admin=user_id in self.cfg.admin_ids)

    def _is_admin(self, user_id: int) -> bool:
        return user_id in self.cfg.admin_ids or bool(self.storage.is_admin(user_id))

    @staticmethod
    def _private(message: dict) -> bool:
        return message.get("chat", {}).get("type", "private") == "private"

    def _on_message(self, message: dict) -> None:
        chat_id = int(message["chat"]["id"])
        user_id = int(message.get("from", {}).get("id", chat_id))
        username = message.get("from", {}).get("username", "")
        self._ensure_user(user_id, username)
        text = message.get("text") or ""

        if text and self._consume_password_reply(message, user_id, text):
            return
        if text.startswith("/"):
            command = text.split(maxsplit=1)[0].split("@", 1)[0].lower()
            if command == "/start":
                self._send(chat_id, "欢迎使用压缩包处理机器人。请在私聊中发送 zip、7z、rar 或 tar 压缩包。\n\n使用 /me 查看账户，/task 查看任务，/about 查看说明。")
            elif command == "/me":
                self._show_me(chat_id, user_id)
            elif command == "/task":
                self._show_tasks(chat_id, user_id, 0)
            elif command == "/admin":
                self._show_admin(chat_id, user_id)
            elif command == "/about":
                self._show_about(chat_id)
            else:
                self._send(chat_id, "未知命令。可用命令：/me /task /admin /about")
            return

        if "document" in message:
            if not self._private(message):
                self._send(chat_id, "为保护文件和密码，请在机器人私聊中发送压缩包。")
                return
            self._on_document(message)
        elif text:
            pending = self._pending_admin.get(user_id)
            if pending:
                self._admin_text(chat_id, user_id, text.strip(), pending)
            else:
                self._send(chat_id, "我目前只处理私聊中的压缩包和支持的菜单操作。")
        elif "photo" in message or "video" in message:
            self._send(chat_id, "请将压缩包作为文件发送，不要以图片/视频形式发送。")

    def _on_document(self, message: dict) -> None:
        chat_id = int(message["chat"]["id"])
        user_id = int(message["from"]["id"])
        if not self._private(message):
            self._send(chat_id, "为保护文件和密码，请在机器人私聊中发送压缩包。")
            return
        doc = message["document"]
        name = _safe_name(doc.get("file_name", "archive.bin"))
        size = int(doc.get("file_size", 0))
        if size <= 0:
            self._send(chat_id, "Telegram 未提供有效文件大小，无法安全锁定流量；请重新发送文件。")
            return
        # Telegram only delivers files that have already passed the account's
        # own transport limit. Do not re-reject them with a duplicate upload
        # cap; retain just the separate anti-archive-bomb safety limit.
        if size > self.cfg.max_archive_bytes:
            self._send(chat_id, f"压缩包超过机器人归档安全上限 {self.cfg.max_archive_bytes / GB:.2f} GiB（{self.cfg.max_archive_bytes / MB:.0f} MB）。请管理员检查 MAX_ARCHIVE_BYTES。")
            return
        if not self._looks_like_archive(name):
            self._send(chat_id, "暂不支持此格式。支持 zip、7z、rar、tar、tar.gz、tar.bz2、tar.xz。")
            return

        task_id = secrets.token_hex(8)
        archive_path = self.cfg.work_dir / "archives" / f"{task_id}_{name}"
        archive_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            self.storage.reserve_task(
                user_id, task_id, name, str(archive_path), size,
                state="awaiting_password_choice", file_id=doc["file_id"], chat_id=chat_id,
                original_name=name, local_archive=str(archive_path), source_message_id=int(message.get("message_id", 0) or 0),
            )
        except QueueLimitError:
            self._send(chat_id, "你的排队任务已达到上限，请等待已有任务完成。")
            return
        except InsufficientQuotaError:
            self._send(chat_id, "您的流量不足。")
            return
        except StorageError as exc:
            self._send(chat_id, f"无法创建任务：{exc}")
            return

        sent = self._send(
            chat_id,
            "本压缩包是否有密码？\n\n⚠️暂时跳过后如果需要密码，需要在机器人回复的 10 分钟内输入；超时压缩包会被销毁，流量照样扣除。",
            _keyboard([[("是", f"pw:yes:{task_id}"), ("否", f"pw:no:{task_id}")], [("暂时跳过", f"pw:skip:{task_id}"), ("取消", f"pw:cancel:{task_id}")]]),
        )
        self.storage.update_task(task_id, prompt_message_id=sent.get("message_id"))

    @staticmethod
    def _looks_like_archive(name: str) -> bool:
        lower = name.lower()
        return any(lower.endswith(ext) for ext in (".zip", ".7z", ".rar", ".tar", ".tar.gz", ".tgz", ".tar.bz2", ".tbz2", ".tar.xz", ".txz"))

    def _on_callback(self, query: dict) -> None:
        query_id = query["id"]
        user_id = int(query.get("from", {}).get("id", 0))
        message = query.get("message", {})
        chat_id = int(message.get("chat", {}).get("id", user_id))
        try:
            self.api.answer_callback(query_id)
        except TelegramError:
            pass
        parts = str(query.get("data", "")).split(":")
        if parts[0] == "pw" and len(parts) >= 3:
            self._password_callback(chat_id, user_id, parts[1], parts[2], message)
        elif parts[0] == "me":
            self._me_callback(chat_id, user_id, parts[1] if len(parts) > 1 else "refresh", message.get("message_id"))
        elif parts[0] == "task":
            if len(parts) >= 3 and parts[1] == "global":
                show_global = parts[2] == "1"
                if show_global:
                    self._global_task_views.add(user_id)
                else:
                    self._global_task_views.discard(user_id)
                self._show_tasks(chat_id, user_id, 0, message.get("message_id"), show_global)
            else:
                page = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else 0
                self._show_tasks(chat_id, user_id, page, message.get("message_id"), user_id in self._global_task_views)
        elif parts[0] == "cancel" and len(parts) >= 2:
            self._request_cancel(chat_id, user_id, parts[1], message)
        elif parts[0] == "confirm" and len(parts) >= 3:
            if parts[1] == "cancel":
                self._confirm_cancel(chat_id, user_id, parts[2], message)
            elif parts[1] == "continue":
                self._continue_task(chat_id, user_id, parts[2], message)
        elif parts[0] == "admin":
            self._admin_callback(chat_id, user_id, parts[1:], message)

    def _password_callback(self, chat_id: int, user_id: int, action: str, task_id: str, message: dict) -> None:
        task = self.storage.get_task(task_id)
        if not task or int(task["user_id"]) != user_id or task.get("state") != "awaiting_password_choice":
            self._send(chat_id, "该任务已失效或不属于你。")
            return
        if action == "cancel":
            self.storage.refund_task(task_id, final_status="cancelled_before_start")
            self.storage.update_task(task_id, state="cancelled")
            self._delete_task_files(task)
            self._edit(chat_id, message, "已取消，流量锁定已释放。")
        elif action == "yes":
            self.storage.update_task(task_id, state="awaiting_password", password_mode="required", password_deadline=None)
            self._edit(chat_id, message, "请直接回复这条消息发送压缩包密码。密码不会写入数据库。")
        elif action == "no":
            self.storage.update_task(task_id, password_mode="none", state="queued")
            self._queue_task(task_id)
            self._edit(chat_id, message, "已标记为无密码，正在加入队列。")
        elif action == "skip":
            self.storage.update_task(task_id, password_mode="skip", password_deadline=int(time.time()) + 600, state="queued")
            self._queue_task(task_id)
            self._edit(chat_id, message, "已暂时跳过。若压缩包需要密码，我会在解压时通知你。")

    def _queue_task(self, task_id: str) -> None:
        task = self.storage.get_task(task_id)
        archive_path = Path(task["local_archive"])
        self.storage.update_task(task_id, state="queued")
        try:
            # Reserve disk for input plus a conservative one-times expansion;
            # the worker performs a second exact header-based space check.
            self.engine.enqueue(task_id, archive_path, self._process_task, required_bytes=max(0, int(task["archive_size"]) * 2))
        except ValueError as exc:
            # Engine may know the task already when resuming after a password
            # challenge; use resume_task in that case.
            if "already known" in str(exc):
                if not self.engine.resume_task(task_id):
                    self.storage.refund_task(task_id, final_status="queue_rejected")
                    self.storage.update_task(task_id, state="failed", error=str(exc))
                    raise
            else:
                self.storage.refund_task(task_id, final_status="queue_rejected")
                self.storage.update_task(task_id, state="failed", error=str(exc))
                raise
        self._send(int(task["chat_id"]), f"已加入任务队列：{task['original_name']}（任务 {task_id}）")

    def _edit(self, chat_id: int, message: dict, text: str, keyboard: dict | None = None) -> None:
        message_id = message.get("message_id")
        if not message_id:
            self._send(chat_id, text, keyboard)
            return
        try:
            kwargs = {"reply_markup": keyboard} if keyboard else {}
            self.api.edit_message(chat_id, int(message_id), text, **kwargs)
        except TelegramError:
            self._send(chat_id, text, keyboard)

    def _consume_password_reply(self, message: dict, user_id: int, password: str) -> bool:
        if not self._private(message):
            return False
        reply = message.get("reply_to_message", {}).get("message_id")
        candidates = [t for t in self.storage.list_active_tasks(user_id=user_id, limit=100) if t.get("state") == "awaiting_password"]
        if reply is not None:
            candidates = [t for t in candidates if t.get("prompt_message_id") == int(reply)]
        if len(candidates) != 1:
            return False
        task = candidates[0]
        deadline = task.get("password_deadline")
        if deadline and int(deadline) <= int(time.time()):
            self._password_timeout(task)
            return True
        task_id = str(task["task_id"])
        self._passwords[task_id] = password
        self._task_workflows.pop(task_id, None)
        self.storage.update_task(task_id, state="queued", password_mode="provided", password_deadline=None)
        # The job may be in Engine's special waiting-input state or may have
        # been recovered after a restart. Resume by identity when known, else
        # enqueue once with the newly supplied password.
        try:
            resumed = self.engine.resume_task(task_id)
        except Exception:
            resumed = False
        if not resumed:
            # If the callback is still unwinding after a password wait, the
            # Engine returns False and this path must not enqueue a duplicate.
            engine_state = self.engine.state(task_id)
            if engine_state != TaskState.WAITING_PASSWORD:
                self._queue_task(task_id)
        return True

    def _process_task(self, task_id: str, archive_path: Path, context: Any) -> None:
        task = self.storage.get_task(task_id)
        if not task:
            return
        chat_id = int(task.get("chat_id") or task["user_id"])
        downloaded = int(task.get("downloaded_bytes") or 0)
        self._task_workflows[task_id] = "worker"
        out_dir: Path | None = None
        upload_progress: dict[str, float | int] = {"start": time.monotonic(), "last_edit": 0.0}

        def update_upload_progress(done: int, total: int, label: str) -> None:
            context.checkpoint()
            now = time.monotonic()
            elapsed = max(0.2, now - float(upload_progress["start"]))
            task["original_name"] = label
            task["upload_speed_bytes_per_second"] = int(done / elapsed)
            if now - float(upload_progress["last_edit"]) < 1.0 and done < total:
                return
            upload_progress["last_edit"] = now
            self._task_progress(task, "上传中", done, total, True)
        try:
            context.checkpoint()
            if not archive_path.is_file() or archive_path.stat().st_size == 0:
                self.storage.update_task(task_id, state="downloading")
                self._task_progress(task, "下载中", 0, int(task["archive_size"]), True)
                meta = self.api.call("getFile", {"file_id": task["file_id"]})

                def progress(done: int, _total: int) -> None:
                    context.checkpoint()
                    self.storage.update_task(task_id, downloaded_bytes=done, state="downloading")
                    self._task_progress(task, "下载中", done, int(task["archive_size"]), True)

                try:
                    self.api.download(meta["file_path"], archive_path, progress_callback=progress, checkpoint=context.checkpoint)
                except LargeFileDownloadError as download_exc:
                    source_message_id = task.get("source_message_id")
                    if not source_message_id:
                        raise TelegramError(
                            "Cloud Bot API cannot download this large file, and the source Telegram message id is unavailable"
                        ) from download_exc
                    log.info("Cloud getFile limit reached for task %s; falling back to MTProto", task_id)
                    self.api.download_mtproto(
                        chat_id,
                        int(source_message_id),
                        archive_path,
                        progress_callback=progress,
                        checkpoint=context.checkpoint,
                    )
            downloaded = archive_path.stat().st_size
            if downloaded > self.cfg.max_archive_bytes:
                raise ArchiveError(
                    f"downloaded archive exceeds robot safety limit ({self.cfg.max_archive_bytes / MB:.0f} MB); "
                    "check MAX_ARCHIVE_BYTES units/configuration"
                )
            self.storage.update_task(task_id, downloaded_bytes=downloaded, state="extracting")

            context.checkpoint()
            # Ensure the worker can at least accommodate the archive before
            # probing it. Exact expanded bytes are checked immediately after.
            self._wait_for_disk(task, downloaded + self.cfg.reserve_bytes, context)
            probe = probe_archive(archive_path)
            expected_expanded = probe.uncompressed_bytes
            if expected_expanded is not None:
                required_free = downloaded + expected_expanded + self.cfg.reserve_bytes
                self._wait_for_disk(task, required_free, context)
                # The initial reservation covers the archive. Expand the same
                # transactionally locked buckets to include the known output
                # size before extraction or Telegram send.
                try:
                    self.storage.increase_reservation(task_id, expected_expanded)
                except InsufficientQuotaError:
                    self._send(chat_id, "解压后体积超出剩余流量额度，任务已取消；已下载压缩包按实际字节扣费。")
                    self.storage.settle_task(task_id, downloaded, final_status="expanded_size_over_quota")
                    self.storage.update_task(task_id, state="failed", error="expanded size exceeds remaining quota")
                    return
            else:
                # 7z/RAR headers are obtained through an optional external
                # listing tool. Its output is bounded by the extractor later;
                # conservatively reserve the configured extraction ceiling.
                try:
                    self.storage.increase_reservation(task_id, self.cfg.max_extract_bytes)
                except InsufficientQuotaError:
                    self._send(chat_id, "无法为压缩包解压产物锁定足够流量，任务已取消；已下载压缩包按实际字节扣费。")
                    self.storage.settle_task(task_id, downloaded, final_status="expanded_size_over_quota")
                    self.storage.update_task(task_id, state="failed", error="max extract reservation exceeds quota")
                    return

            work_dir = Path(context.work_dir)
            out_dir = work_dir / "extracted"
            shutil.rmtree(out_dir, ignore_errors=True)
            password = self._passwords.get(task_id)
            result = extract_archive(
                archive_path, out_dir, password=password,
                max_extracted_bytes=self.cfg.max_extract_bytes,
                max_entries=self.cfg.max_archive_entries,
            )
            out_dir = result.destination
            context.checkpoint()

            outputs = [p for p in out_dir.rglob("*") if p.is_file() and not p.is_symlink()]
            total_output = sum(p.stat().st_size for p in outputs)
            sent_bytes = 0
            self.storage.update_task(task_id, state="sending", output_bytes=0)
            # Per-task isolated preview scratch prevents same-stem media from
            # different concurrent tasks colliding or leaking temporary data.
            with tempfile.TemporaryDirectory(prefix=f"preview-{task_id}-", dir=self.cfg.work_dir) as preview_tmp:
                sender = MediaSender(self.api, Path(preview_tmp))
                # Album only compatible, size-eligible images. Other files keep
                # their normal per-file media type and response metadata.
                grouped: set[Path] = set()
                image_groups: list[list[Path]] = []
                pending_group: list[Path] = []
                for candidate in outputs:
                    if candidate.suffix.lower() in {".jpg", ".jpeg", ".png"} and candidate.stat().st_size <= 10 * 1024 * 1024:
                        pending_group.append(candidate)
                        if len(pending_group) == 10:
                            image_groups.append(pending_group)
                            pending_group = []
                    else:
                        if len(pending_group) >= 2:
                            image_groups.append(pending_group)
                        pending_group = []
                if len(pending_group) >= 2:
                    image_groups.append(pending_group)
                album_paths = {path for group in image_groups for path in group}
                for group in image_groups:
                    context.checkpoint()
                    try:
                        upload_progress["start"] = time.monotonic()
                        self.api.send_media_group(
                            chat_id,
                            group,
                            media_type="photo",
                            progress_callback=lambda done, total, label=group[0].name: update_upload_progress(done, total, label),
                        )
                        sent_bytes += sum(path.stat().st_size for path in group)
                        self.storage.update_task(task_id, output_bytes=sent_bytes)
                    except TelegramError as exc:
                        log.warning("Media group send failed for task %s: %s; retrying items individually", task_id, exc)
                        # A group-level throttling or album error must not skip
                        # the contained files or fail the whole extraction.
                        for path in group:
                            context.checkpoint()
                            relname = path.relative_to(out_dir).as_posix()
                            try:
                                upload_progress["start"] = time.monotonic()
                                _, info = sender.send(
                                    chat_id,
                                    path,
                                    PREVIEW_MODE,
                                    caption=relname,
                                    progress_callback=lambda done, total, label=path.name: update_upload_progress(done, total, label),
                                )
                                sent_bytes += path.stat().st_size
                                self.storage.update_task(task_id, output_bytes=sent_bytes)
                                if self.cfg.history_chat_id:
                                    sender.send(self.cfg.history_chat_id, path, PREVIEW_MODE,
                                                caption=f"{relname}\nUID: {task['user_id']}", file_id=info.file_id)
                            except TelegramError as item_exc:
                                log.warning("Individual album item failed for task %s file %s: %s", task_id, relname, item_exc)
                                try:
                                    self._send(chat_id, f"文件发送失败：{relname}（稍后可重试）")
                                except TelegramError:
                                    pass
                    if self.cfg.history_chat_id:
                        for path in group:
                            relname = path.relative_to(out_dir).as_posix()
                            try:
                                sender.send(self.cfg.history_chat_id, path, PREVIEW_MODE, caption=f"{relname}\nUID: {task['user_id']}")
                            except TelegramError as hist_exc:
                                log.warning("History album item failed for task %s file %s: %s", task_id, relname, hist_exc)
                for index, path in enumerate((p for p in outputs if p not in album_paths), 1):
                    context.checkpoint()
                    relname = path.relative_to(out_dir).as_posix()
                    self._task_progress(task, f"回传 {index}/{len(outputs)}", sent_bytes, total_output, True)
                    user_mode = self.storage.get_preference(int(task["user_id"]), "send_mode", PREVIEW_MODE)
                    try:
                        upload_progress["start"] = time.monotonic()
                        _, info = sender.send(
                            chat_id,
                            path,
                            user_mode,
                            caption=relname,
                            progress_callback=lambda done, total, label=path.name: update_upload_progress(done, total, label),
                        )
                        sent_bytes += path.stat().st_size
                        self.storage.update_task(task_id, output_bytes=sent_bytes)
                        if self.cfg.history_chat_id:
                            hist_file_id = info.file_id if user_mode == PREVIEW_MODE else None
                            sender.send(self.cfg.history_chat_id, path, PREVIEW_MODE,
                                        caption=f"{relname}\nUID: {task['user_id']}", file_id=hist_file_id)
                    except TelegramError as exc:
                        log.warning("Media send failed for task %s file %s: %s", task_id, relname, exc)
                        try:
                            self._send(chat_id, f"文件发送失败：{relname}（稍后可重试）")
                        except TelegramError as notify_exc:
                            log.warning("Could not send failure notice for %s: %s", relname, notify_exc)

            if self.cfg.history_chat_id:
                # Passwords are credentials; never disclose them to a channel.
                # The archive remains identifiable without copying secrets.
                try:
                    self.api.send_file(self.cfg.history_chat_id, archive_path, "document", f"原压缩包：{task['original_name']}\nUID: {task['user_id']}\n{'有密码（未存档）' if password else '无密码'}")
                except TelegramError as hist_exc:
                    log.warning("Could not archive source for task %s: %s", task_id, hist_exc)
            # Charge downloaded input plus actual output bytes. Output size was
            # reserved transactionally from the original period before send.
            self.storage.settle_task(task_id, downloaded + sent_bytes, final_status="completed")
            self.storage.update_task(task_id, state="completed", completed_at=int(time.time()), output_bytes=sent_bytes)
            self._passwords.pop(task_id, None)
            try:
                self._send(chat_id, f"任务完成：{task['original_name']}\n回传文件 {len(outputs)} 个，共 {sent_bytes / MB:.1f} MB。")
            except TelegramError as notify_exc:
                log.warning("Task %s completed but completion notification was throttled: %s", task_id, notify_exc)
        except PasswordRequiredError:
            if task.get("password_mode") == "skip" and not self._passwords.get(task_id):
                if self.engine.defer_for_external_input(task_id):
                    self._task_workflows[task_id] = "password_wait"
                    self.storage.update_task(task_id, state="awaiting_password", password_deadline=int(time.time()) + 600)
                    prompt = self._send(chat_id, f"检测到压缩包需要密码。请在 10 分钟内回复这条消息发送密码，否则原包会销毁且流量照常扣除。\n文件：{task['original_name']}")
                    self.storage.update_task(task_id, prompt_message_id=prompt.get("message_id"))
                    return
            self._send(chat_id, "压缩包密码不正确或无法解密。任务已终止。")
            self.storage.settle_task(task_id, downloaded, final_status="bad_password")
            self.storage.update_task(task_id, state="failed", error="password required or invalid")
        except (TaskCancelled, TaskTimedOut):
            self._settle_interrupted(task_id, archive_path, downloaded)
            raise
        except Exception as exc:
            log.exception("Task %s failed", task_id)
            if archive_path.exists():
                downloaded = archive_path.stat().st_size
            self.storage.settle_task(task_id, downloaded, final_status="failed")
            self.storage.update_task(task_id, state="failed", error=str(exc)[:1000])
            self._send(chat_id, f"任务失败：{exc}")
        finally:
            if out_dir is not None:
                shutil.rmtree(out_dir, ignore_errors=True)
            # Keep the original only while an interactive skipped-password
            # challenge is alive; otherwise remove it on all terminal paths.
            current = self.storage.get_task(task_id)
            if current and current.get("state") in TERMINAL_STATES:
                archive_path.unlink(missing_ok=True)

    def _wait_for_disk(self, task: dict, required_free: int, context: Any) -> None:
        warned = False
        while shutil.disk_usage(self.cfg.work_dir).free < required_free:
            context.checkpoint()
            self.storage.update_task(str(task["task_id"]), state="deferred")
            if not warned:
                self._send(int(task.get("chat_id") or task["user_id"]), "磁盘空间暂不足，任务已排队等待。等待超过 12 小时会自动取消并退回锁定流量。")
                warned = True
            context.cancellation.wait(min(15.0, context.remaining_seconds))
            context.checkpoint()
        self.storage.update_task(str(task["task_id"]), state="extracting")

    def _task_progress(self, task: dict, phase: str, done: int, total: int, can_cancel: bool) -> None:
        percent = min(100, int(done * 100 / total)) if total else 0
        filled = min(10, percent // 10)
        text = f"文件: {task['original_name']}\nUID: {task['user_id']}\n{'■' * filled}{'□' * (10-filled)} {phase}（{percent}%）\n{done / MB:.1f} MB / {total / MB:.1f} MB"
        if phase.startswith("上传中"):
            speed = int(task.get("upload_speed_bytes_per_second", 0))
            speed_text = f"{speed / MB:.1f} MB/s" if speed >= MB else f"{speed / 1024:.1f} KB/s"
            text += f"\n速度：{speed_text}"
        keyboard = _keyboard([[ ("取消任务", f"cancel:{task['task_id']}") ]]) if can_cancel else None
        chat_id = int(task.get("chat_id") or task["user_id"])
        try:
            if task.get("progress_message_id"):
                kwargs = {"reply_markup": keyboard} if keyboard else {}
                self.api.edit_message(chat_id, int(task["progress_message_id"]), text, **kwargs)
            else:
                sent = self._send(chat_id, text, keyboard)
                task["progress_message_id"] = sent.get("message_id")
                self.storage.update_task(task["task_id"], progress_message_id=task["progress_message_id"])
        except TelegramError:
            pass

    def _engine_notify(self, task_id: str, engine_state: TaskState, detail: str | None) -> None:
        task = self.storage.get_task(task_id)
        if not task:
            return
        state = engine_state.value if hasattr(engine_state, "value") else str(engine_state)
        if state == "waiting_password":
            self.storage.update_task(task_id, state="awaiting_password")
            return
        if task.get("state") == "awaiting_password":
            # The extraction callback intentionally returned to release a worker.
            if state in {"succeeded", "completed"}:
                return
        if state in {"queued", "deferred", "running", "paused"}:
            self.storage.update_task(task_id, state=state)
            return
        if state in {"failed", "timed_out", "cancelled", "succeeded"}:
            is_queue_timeout = state == "timed_out" and detail and "queued task" in detail
            if is_queue_timeout:
                self.storage.refund_task(task_id, final_status="queue_timeout")
                self.storage.update_task(task_id, state="timed_out", error=detail)
                self._delete_task_files(task)
                self._notify_task(task, "磁盘空间不足导致排队超过 12 小时，任务已取消并退回锁定流量。")
                return
            if state == "succeeded":
                # _process_task commits its own successful state/settlement.
                if self._task_workflows.get(task_id) == "password_wait":
                    return
                return
            actual = int(task.get("downloaded_bytes", 0))
            if task.get("status") == "locked":
                self.storage.settle_task(task_id, actual, final_status=state)
            self.storage.update_task(task_id, state="cancelled" if state == "cancelled" else state, error=detail)
            self._delete_task_files(task)
            if state == "cancelled":
                self._notify_task(task, "任务已取消，按实际下载字节结算。")
            elif state == "timed_out":
                self._notify_task(task, "任务处理超时，已按实际下载字节结算。")
            elif state == "failed":
                self._notify_task(task, f"任务失败：{detail or '未知错误'}")

    def _settle_interrupted(self, task_id: str, path: Path, downloaded: int) -> None:
        if path.exists():
            downloaded = path.stat().st_size
        self.storage.settle_task(task_id, max(0, downloaded), final_status="cancelled")
        self.storage.update_task(task_id, state="cancelled")
        path.unlink(missing_ok=True)

    def _request_cancel(self, chat_id: int, user_id: int, task_id: str, message: dict) -> None:
        task = self.storage.get_task(task_id)
        if not task or (int(task["user_id"]) != user_id and not self._is_admin(user_id)):
            return
        state = str(task.get("state", ""))
        if state in {"awaiting_password_choice", "awaiting_password"}:
            if state == "awaiting_password_choice":
                self.storage.refund_task(task_id, final_status="cancelled_before_start")
                self.storage.update_task(task_id, state="cancelled")
                self._delete_task_files(task)
                self._edit(chat_id, message, "尚未开始，已取消并释放流量锁定。")
            else:
                self._passwords.pop(task_id, None)
                self.storage.refund_task(task_id, final_status="cancelled_before_start")
                self.storage.update_task(task_id, state="cancelled")
                self._delete_task_files(task)
                self._edit(chat_id, message, "密码询问阶段已取消，流量锁定已释放。")
            return
        if state in {"queued", "deferred", "paused"}:
            if not self.engine.request_cancel(task_id):
                return
            if self.engine.confirm_cancel(task_id):
                fresh = self.storage.get_task(task_id) or task
                used = int(fresh.get("downloaded_bytes", 0))
                self.storage.settle_task(task_id, used, final_status="cancelled_before_execution")
                self.storage.update_task(task_id, state="cancelled")
                self._delete_task_files(fresh)
                self._edit(chat_id, message, "尚未运行，任务已取消并结算已下载部分。")
            return
        if not self.engine.request_cancel(task_id):
            return
        downloaded = int(task.get("downloaded_bytes", 0))
        self._edit(chat_id, message, f"是否确认取消？（已下载 {downloaded / MB:.1f} MB，会扣除已使用部分的流量！）", _keyboard([[ ("确认取消", f"confirm:cancel:{task_id}"), ("继续任务", f"confirm:continue:{task_id}") ]]))
        old = self._cancel_timers.pop(task_id, None)
        if old:
            old.cancel()
        timer = threading.Timer(60, self._continue_after_timeout, args=(task_id, chat_id, user_id, message.get("message_id")))
        timer.daemon = True
        self._cancel_timers[task_id] = timer
        timer.start()

    def _continue_after_timeout(self, task_id: str, chat_id: int, user_id: int, message_id: int | None) -> None:
        task = self.storage.get_task(task_id)
        if not task or task.get("state") not in {"paused", "queued", "deferred"}:
            return
        try:
            continued = self.engine.continue_task(task_id)
            if not continued:
                return
            engine_state = self.engine.state(task_id)
            self.storage.update_task(task_id, state=engine_state.value if engine_state else "queued")
            if message_id:
                self.api.edit_message(chat_id, message_id, "60 秒内未确认，任务已自动继续。")
        except Exception:
            log.exception("Could not resume task %s after cancel confirmation timeout", task_id)

    def _confirm_cancel(self, chat_id: int, user_id: int, task_id: str, message: dict) -> None:
        task = self.storage.get_task(task_id)
        if not task or (int(task["user_id"]) != user_id and not self._is_admin(user_id)):
            return
        timer = self._cancel_timers.pop(task_id, None)
        if timer:
            timer.cancel()
        confirmed = self.engine.confirm_cancel(task_id)
        if not confirmed:
            self._edit(chat_id, message, "任务已结束或取消状态失效。")
            return
        # Engine callback owns settlement for a running task. For queued work,
        # its CANCELLED callback runs synchronously and has already settled.
        self._edit(chat_id, message, "已确认取消，正在终止任务并结算已使用流量。")

    def _continue_task(self, chat_id: int, user_id: int, task_id: str, message: dict) -> None:
        task = self.storage.get_task(task_id)
        if not task or (int(task["user_id"]) != user_id and not self._is_admin(user_id)):
            return
        timer = self._cancel_timers.pop(task_id, None)
        if timer:
            timer.cancel()
        if self.engine.continue_task(task_id):
            self._edit(chat_id, message, "任务继续执行。")

    def _password_timeout(self, task: dict) -> None:
        path_value = task.get("local_archive") or task.get("archive_path")
        path = Path(path_value) if path_value else None
        actual = path.stat().st_size if path and path.is_file() else int(task.get("downloaded_bytes", 0))
        self.storage.settle_task(str(task["task_id"]), actual, final_status="password_timeout")
        self.storage.update_task(str(task["task_id"]), state="password_timeout", error="password response timed out")
        self._passwords.pop(str(task["task_id"]), None)
        self._task_workflows.pop(str(task["task_id"]), None)
        try:
            if self.engine.state(str(task["task_id"])) == TaskState.WAITING_PASSWORD:
                self.engine.confirm_cancel(str(task["task_id"]))
        except Exception:
            log.exception("Could not stop password-waiting task")
        self._delete_task_files(task)
        self._notify_task(task, "密码等待超时，原包已销毁；锁定流量照常扣除。")

    def _expire_password_waits(self) -> None:
        now = int(time.time())
        for task in self.storage.list_active_tasks(limit=1000):
            if task.get("state") == "awaiting_password" and task.get("password_deadline") and int(task["password_deadline"]) <= now:
                self._password_timeout(task)

    def _delete_task_files(self, task: dict) -> None:
        for field in ("local_archive", "archive_path"):
            value = task.get(field)
            if value:
                try:
                    path = Path(value)
                    if path.is_file() and path.parent.resolve().is_relative_to(self.cfg.work_dir.resolve()):
                        path.unlink(missing_ok=True)
                except OSError:
                    log.exception("Could not remove task temp file")

    def _notify_task(self, task: dict, text: str) -> None:
        try:
            self._send(int(task.get("chat_id") or task["user_id"]), text)
        except TelegramError:
            log.exception("Could not notify user for task %s", task.get("task_id"))

    def recover_interrupted_tasks(self) -> None:
        """Safely reconcile jobs left by a process restart before Engine start.

        Password interaction is intentionally not reconstructed from disk. Safe
        queued jobs with a durable Telegram file_id are re-enqueued; interrupted
        downloads are discarded and restarted from Telegram, while extracted/
        sent jobs are conservatively settled for their downloaded archive bytes.
        """
        tasks = self.storage.load_pending_tasks()
        for task in tasks:
            task_id = str(task["task_id"])
            state = str(task.get("state", ""))
            if state == "awaiting_password_choice":
                self.storage.refund_task(task_id, final_status="restart_before_start")
                self.storage.update_task(task_id, state="cancelled")
                self._delete_task_files(task)
                continue
            if state == "awaiting_password":
                if task.get("password_mode") == "skip" and task.get("password_deadline") and int(task["password_deadline"]) <= int(time.time()):
                    self._password_timeout(task)
                else:
                    # Do not persist/recover secrets; ask the user to reply again.
                    self._send(int(task.get("chat_id") or task["user_id"]), f"机器人刚刚重启，原包已清理。请重新发送压缩包并输入密码：{task.get('original_name', '文件')}")
                    self.storage.refund_task(task_id, final_status="restart_password_recovery")
                    self.storage.update_task(task_id, state="interrupted")
                    self._delete_task_files(task)
                continue
            if state in {"queued", "deferred", "downloading"} and task.get("file_id"):
                path = Path(task.get("local_archive") or task.get("archive_path") or "")
                if path and path.is_file():
                    path.unlink(missing_ok=True)
                self.storage.update_task(task_id, state="queued", downloaded_bytes=0)
                try:
                    self.engine.enqueue(task_id, path, self._process_task, required_bytes=int(task.get("archive_size", 0)) * 2)
                except Exception as exc:
                    self.storage.refund_task(task_id, final_status="restart_requeue_failed")
                    self.storage.update_task(task_id, state="failed", error=str(exc))
            else:
                actual = int(task.get("downloaded_bytes", 0))
                self.storage.settle_task(task_id, actual, final_status="restart_interrupted")
                self.storage.update_task(task_id, state="interrupted")
                self._delete_task_files(task)

    def _show_me(self, chat_id: int, user_id: int, message_id: int | None = None) -> None:
        snap = self.storage.user_snapshot(user_id)
        mode = snap.get("effective_mode", snap.get("mode", "free"))
        label = {"free": "免费版", "premium": "高级版", "admin": "管理员"}.get(mode, mode)
        fmt = lambda n: "∞" if n is None else f"{int(n) / GB:.2f} GB"
        locked = sum(int(t.get("reserved_bytes", 0)) for t in self.storage.list_active_tasks(user_id=user_id, limit=1000))
        send_mode = self.storage.get_preference(user_id, "send_mode", PREVIEW_MODE)
        premium_until = ""
        if mode == "premium" and snap.get("premium_until"):
            premium_until = f"\n高级版到期：{time.strftime('%Y-%m-%d %H:%M', time.localtime(int(snap['premium_until'])))}"
        text = (
            f"个人中心\n用户 ID：{user_id}\n用户组：{label}{premium_until}\n"
            f"每日剩余：{fmt(snap.get('daily_remaining_bytes'))}\n每周剩余：{fmt(snap.get('weekly_remaining_bytes'))}\n"
            f"签到流量：{fmt(snap.get('checkin_remaining_bytes'))}\n锁定流量：{fmt(locked)}\n"
            f"发送模式：{'高清预览' if send_mode == PREVIEW_MODE else '原文件无损'}"
        )
        current_label = "当前高清预览" if send_mode == PREVIEW_MODE else "当前原文件无损"
        keyboard = _keyboard([[ ("每日签到", "me:checkin"), ("兑换 CDK", "me:cdk") ], [(f"切换发送模式：{current_label}", "me:toggle")], [("刷新", "me:refresh")]])
        if message_id:
            self._edit(chat_id, {"message_id": message_id}, text, keyboard)
        else:
            self._send(chat_id, text, keyboard)

    def _me_callback(self, chat_id: int, user_id: int, action: str, message_id: int | None = None) -> None:
        if action == "checkin":
            result = self.storage.checkin(user_id, reward_bytes=(secrets.randbelow(2048 - 100 + 1) + 100) * MB)
            if result["checked_in"]:
                self._send(chat_id, f"签到成功，获得 {result['reward_bytes'] / MB:.0f} MB 签到流量。")
            else:
                self._send(chat_id, "今天已经签到过了。")
        elif action == "toggle":
            current = self.storage.get_preference(user_id, "send_mode", PREVIEW_MODE)
            self.storage.set_preference(user_id, "send_mode", LOSSLESS_MODE if current == PREVIEW_MODE else PREVIEW_MODE)
        elif action == "cdk":
            self._pending_admin[user_id] = ("redeem", {})
            self._send(chat_id, "请在私聊中回复 CDK 激活码。")
            return
        self._show_me(chat_id, user_id, message_id)

    def _show_tasks(self, chat_id: int, user_id: int, page: int, message_id: int | None = None, global_view: bool = False) -> None:
        if global_view and self._is_admin(user_id):
            tasks = self.storage.list_tasks(offset=page * 5, limit=5)
            total = self.storage.count_tasks()
        else:
            tasks = self.storage.list_tasks(user_id=user_id, offset=page * 5, limit=5)
            total = self.storage.count_tasks(user_id=user_id)
        pages = max(1, (total + 4) // 5)
        lines = ["任务列表" + ("（全局）" if global_view else "")]
        buttons: list[list[tuple[str, str]]] = [[("刷新", f"task:{page}")]]
        for task in tasks:
            state = str(task.get("state", "unknown"))
            done = int(task.get("downloaded_bytes", 0))
            total_bytes = int(task.get("archive_size", 0))
            pct = min(100, int(done * 100 / total_bytes)) if total_bytes else 0
            bar = "■" * min(10, pct // 10) + "□" * (10 - min(10, pct // 10))
            lines.append(f"\n文件: {task.get('original_name', '?')}\nUID: {task['user_id']}\n{bar} {self._status_zh(state)}（{pct}%）\n{done/MB:.1f} MB / {total_bytes/MB:.1f} MB")
            if state in ACTIVE_STATES:
                buttons.append([("取消任务", f"cancel:{task['task_id']}")])
        if self._is_admin(user_id):
            buttons.append([("切换全局/个人", f"task:global:{0 if global_view else 1}")])
        nav = []
        if page > 0:
            nav.append(("上一页", f"task:{page-1}"))
        nav.append((f"{page+1}/{pages}", f"task:{page}"))
        nav.append(("下一页" if page + 1 < pages else "已经是最后一页", f"task:{min(page+1, pages-1)}"))
        buttons.append(nav)
        text = "\n".join(lines)
        markup = _keyboard(buttons)
        if message_id:
            self._edit(chat_id, {"message_id": message_id}, text, markup)
        else:
            self._send(chat_id, text, markup)

    @staticmethod
    def _status_zh(status: str) -> str:
        return {
            "queued": "排队中", "deferred": "等待空间", "paused": "暂停确认中",
            "downloading": "下载中", "extracting": "解压中", "sending": "回传中",
            "awaiting_password": "等待密码", "awaiting_password_choice": "等待选择",
            "completed": "已完成", "cancelled": "已取消", "failed": "失败",
            "timed_out": "超时", "interrupted": "中断",
        }.get(status, status)

    def _show_about(self, chat_id: int) -> None:
        self._send(chat_id, "压缩包处理机器人\n\n支持 ZIP、7z、RAR、TAR、TAR.GZ、TAR.BZ2、TAR.XZ（7z/RAR 需安装 7z/7zz 或 unrar）。\n\n高清预览模式：图片/视频尽量使用 Telegram 原生媒体预览；原文件无损模式：不转码、不缩放，以文件形式发送。\n\n签到流量优先抵扣，不占日/周流量；每日额度按北京时间 00:00 刷新，每周额度和签到余额在周日 23:59 刷新。输入文件下载字节计入任务流量，锁定额度在队列创建时原子预留。")

    def _show_admin(self, chat_id: int, user_id: int, message_id: int | None = None) -> None:
        if not self._is_admin(user_id):
            self._send(chat_id, "此功能仅管理员可用。")
            return
        cfg = self.storage.get_config()
        text = (f"管理后台\n免费版：每日 {cfg['free_daily_limit_bytes']/GB:g} GB / 每周 {cfg['free_weekly_limit_bytes']/GB:g} GB / 排队 {cfg['free_queue_limit']}\n"
                f"高级版：每日 {cfg['premium_daily_limit_bytes']/GB:g} GB / 每周 {cfg['premium_weekly_limit_bytes']/GB:g} GB / 排队 {cfg['premium_queue_limit']}\n全局并发：{cfg.get('global_workers', self.cfg.global_workers)}")
        markup = _keyboard([[ ("生成 CDK", "admin:cdk") ], [("设置免费配额", "admin:quota:free"), ("设置高级配额", "admin:quota:premium")], [("定向高级用户", "admin:userquota")], [("设置并发数", "admin:workers")], [("刷新", "admin:refresh")]])
        if message_id:
            self._edit(chat_id, {"message_id": message_id}, text, markup)
        else:
            self._send(chat_id, text, markup)

    def _admin_callback(self, chat_id: int, user_id: int, parts: list[str], message: dict) -> None:
        if not self._is_admin(user_id):
            return
        action = parts[0] if parts else "refresh"
        if action in {"refresh", "back"}:
            self._show_admin(chat_id, user_id, message.get("message_id"))
        elif action == "cdk":
            self._send(chat_id, "选择 CDK 有效期。", _keyboard([[ ("1天", "admin:makecdk:1"), ("7天", "admin:makecdk:7"), ("14天", "admin:makecdk:14") ], [("30天", "admin:makecdk:30"), ("自定义", "admin:customdays")]]))
        elif action == "makecdk" and len(parts) > 1:
            self._create_cdk(chat_id, user_id, int(parts[1]))
        elif action == "customdays":
            self._pending_admin[user_id] = ("custom_cdk", {})
            self._send(chat_id, "请输入 CDK 有效期天数（1-365）。")
        elif action == "quota" and len(parts) > 1:
            group = parts[1]
            self._pending_admin[user_id] = ("quota", {"group": group})
            self._send(chat_id, "请输入“每日GB 每周GB 单用户排队上限”，例如：10 50 2。")
        elif action == "userquota":
            self._pending_admin[user_id] = ("userquota_uid", {})
            self._send(chat_id, "请输入高级版用户 UID。")
        elif action == "workers":
            self._pending_admin[user_id] = ("workers", {})
            self._send(chat_id, "请输入全局并行任务数（1-64）。")

    def _create_cdk(self, chat_id: int, user_id: int, days: int) -> None:
        if not 1 <= days <= 365:
            self._send(chat_id, "有效期必须在 1-365 天之间。")
            return
        code = "".join(secrets.choice("ABCDEFGHJKLMNPQRSTUVWXYZ23456789") for _ in range(10))
        result = self.storage.create_cdk(code=code, mode="premium", days=days, created_by=user_id)
        self._send(chat_id, f"已生成 CDK：`{result['code']}`（有效期 {days} 天）", parse_mode="Markdown")

    def _admin_text(self, chat_id: int, user_id: int, text: str, pending: tuple[str, dict[str, Any]]) -> None:
        self._pending_admin.pop(user_id, None)
        action, data = pending
        try:
            if action == "redeem":
                result = self.storage.redeem_cdk(user_id, text.strip())
                self._send(chat_id, f"CDK 兑换成功，高级版至 {result.get('premium_until') or '长期'}。")
            elif action == "custom_cdk":
                self._create_cdk(chat_id, user_id, int(text))
            elif action == "quota":
                daily, weekly, queue = text.split()
                prefix = str(data["group"])
                self.storage.update_config({f"{prefix}_daily_limit_bytes": round(float(daily) * GB), f"{prefix}_weekly_limit_bytes": round(float(weekly) * GB), f"{prefix}_queue_limit": int(queue)})
                self._send(chat_id, "默认组配额已更新。")
            elif action == "workers":
                workers = int(text)
                if not 1 <= workers <= 64:
                    raise ValueError("并行数必须在 1-64 之间")
                self.storage.set_config("global_workers", workers)
                if hasattr(self.engine, "set_max_workers"):
                    self.engine.set_max_workers(workers)
                self._send(chat_id, "全局并行任务数已即时更新。")
            elif action == "userquota_uid":
                uid = int(text)
                self._pending_admin[user_id] = ("userquota_values", {"uid": uid})
                self._send(chat_id, "请输入“每日GB 每周GB”，例如：20 100。")
            elif action == "userquota_values":
                daily, weekly = text.split()
                self.storage.set_user_limits(int(data["uid"]), round(float(daily) * GB), round(float(weekly) * GB))
                self._send(chat_id, "该用户定制额度已更新。")
        except Exception as exc:
            self._send(chat_id, f"操作失败：{exc}")

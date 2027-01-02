"""Small Telegram Bot API client based on Python's standard library.

Set TELEGRAM_API_BASE to a Local Bot API Server URL to use its larger upload
limits. No third-party SDK is required.
"""

from __future__ import annotations

import json
import email.utils
import http.client
import mimetypes
import secrets
import ssl
import time
import urllib.error
import urllib.parse
import urllib.request
import random
from pathlib import Path
from typing import Any


class TelegramError(RuntimeError):
    """Telegram Bot API failure with retry metadata when the server throttles."""

    def __init__(self, message: str, *, error_code: int | None = None, retry_after: float | None = None):
        super().__init__(message)
        self.error_code = error_code
        self.retry_after = retry_after

    @property
    def is_rate_limited(self) -> bool:
        return self.error_code == 429 or self.retry_after is not None


class LargeFileDownloadError(TelegramError):
    """Hosted Bot API getFile limit; caller may retry through MTProto."""


class TelegramRateLimiter:
    """Process-local conservative send limiter with server-directed cooldown."""

    def __init__(self, per_chat_interval: float = 1.05, global_interval: float = 0.04):
        import threading

        self.per_chat_interval = per_chat_interval
        self.global_interval = global_interval
        self._condition = threading.Condition()
        self._chat_next: dict[str, float] = {}
        self._global_next = 0.0
        self._cooldown_until = 0.0

    def wait(self, chat_id: int | str | None = None) -> None:
        import time

        key = str(chat_id) if chat_id is not None else "__global__"
        with self._condition:
            while True:
                now = time.monotonic()
                allowed = max(self._cooldown_until, self._global_next, self._chat_next.get(key, 0.0))
                if now >= allowed:
                    self._global_next = now + self.global_interval
                    self._chat_next[key] = now + self.per_chat_interval
                    return
                self._condition.wait(timeout=max(0.01, allowed - now))

    def cooldown(self, seconds: float) -> None:
        import time

        with self._condition:
            self._cooldown_until = max(self._cooldown_until, time.monotonic() + max(0.0, seconds))
            self._condition.notify_all()


class TelegramAPI:
    def __init__(self, token: str, base_url: str = "https://api.telegram.org", file_base: str | None = None, timeout: int = 90):
        self.token = token
        self.base_url = base_url.rstrip("/")
        self.file_base = (file_base or base_url).rstrip("/")
        self.timeout = timeout
        self.max_download_bytes: int | None = None
        self.rate_limiter = TelegramRateLimiter()
        self.max_429_retries = 8
        self.retry_after_cap_seconds = 300.0
        self.mtproto = None
        self._mtproto_lock = None

    def _get_mtproto(self):
        if self.mtproto is None:
            import os
            import threading
            from telethon import TelegramClient

            api_id = int(os.getenv("TELEGRAM_API_ID", "0"))
            api_hash = os.getenv("TELEGRAM_API_HASH", "").strip()
            if not api_id or not api_hash:
                raise TelegramError("Large-file download needs TELEGRAM_API_ID and TELEGRAM_API_HASH with MTProto enabled")
            session = os.getenv("TELEGRAM_MTPROTO_SESSION", "data/mtproto_bot")
            self._mtproto_lock = threading.RLock()
            # Use Telethon's native SQLite session store in a private location.
            session_path = Path(session)
            session_path.parent.mkdir(parents=True, exist_ok=True)
            self.mtproto = TelegramClient(session, api_id, api_hash)
            try:
                self.mtproto.start(bot_token=self.token)
            except Exception:
                self.mtproto = None
                raise
            if session_path.exists():
                session_path.chmod(0o600)
        return self.mtproto

    def download_mtproto(
        self,
        chat_id: int | str,
        message_id: int,
        destination: Path,
        *,
        progress_callback: Any = None,
        checkpoint: Any = None,
    ) -> Path:
        """Fallback via an independent Telethon bot session for cloud getFile caps."""
        destination.parent.mkdir(parents=True, exist_ok=True)
        client = self._get_mtproto()
        lock = self._mtproto_lock
        with lock:
            try:
                message = client.get_messages(int(chat_id), ids=int(message_id))
                if message is None or not getattr(message, "media", None):
                    raise TelegramError("MTProto could not find the original document message")

                def progress(current: int, total: int) -> None:
                    if checkpoint is not None:
                        checkpoint()
                    if progress_callback is not None:
                        progress_callback(int(current), int(total or 0))

                saved = client.download_media(message, file=str(destination), progress_callback=progress)
                if not saved or not destination.is_file():
                    raise TelegramError("MTProto media download returned no file")
                return destination
            except TelegramError:
                destination.unlink(missing_ok=True)
                raise
            except Exception as exc:
                destination.unlink(missing_ok=True)
                raise TelegramError(f"MTProto large-file download failed: {type(exc).__name__}: {exc}") from exc

    @property
    def _prefix(self) -> str:
        return f"{self.base_url}/bot{self.token}/"

    @property
    def _file_prefix(self) -> str:
        return f"{self.file_base}/file/bot{self.token}/"

    def call(self, method: str, payload: dict[str, Any] | None = None) -> Any:
        data = json.dumps(payload or {}, ensure_ascii=False).encode()
        body = {"Content-Type": "application/json"}
        chat_id = (payload or {}).get("chat_id")
        return self._retry_request(
            lambda: self._decode(urllib.request.Request(self._prefix + method, data=data, headers=body)),
            chat_id=chat_id,
        )

    def _retry_request(self, operation: Any, *, chat_id: int | str | None = None) -> Any:
        """Retry only explicit Telegram 429 responses; never replay ambiguous I/O failures."""
        attempts = 0
        while True:
            self.rate_limiter.wait(chat_id)
            try:
                return operation()
            except TelegramError as exc:
                if not exc.is_rate_limited or attempts >= self.max_429_retries:
                    raise
                retry_after = exc.retry_after
                if retry_after is None:
                    retry_after = min(2.0 ** attempts, self.retry_after_cap_seconds)
                retry_after = min(max(0.0, float(retry_after)), self.retry_after_cap_seconds)
                # Global cooldown coordinates concurrent worker sends as well.
                self.rate_limiter.cooldown(retry_after + random.uniform(0.1, 0.5))
                attempts += 1

    def _decode(self, req: urllib.request.Request) -> Any:
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as response:
                body = response.read()
        except urllib.error.HTTPError as exc:
            body = exc.read()
            detail = body[:800].decode(errors="replace")
            error_code, retry_after = self._rate_metadata(exc.code, body)
            description = ""
            try:
                description = str(json.loads(body).get("description", ""))
            except (json.JSONDecodeError, AttributeError):
                pass
            error_type = LargeFileDownloadError if ("file is too big" in description.lower() or "file too big" in description.lower()) else TelegramError
            raise error_type(
                f"Telegram HTTP {exc.code}: {detail}",
                error_code=error_code,
                retry_after=retry_after,
            ) from exc
        except (urllib.error.URLError, TimeoutError) as exc:
            raise TelegramError(f"Telegram API unavailable: {exc}") from exc
        try:
            result = json.loads(body)
        except json.JSONDecodeError as exc:
            raise TelegramError(f"Telegram returned invalid JSON: {body[:300]!r}") from exc
        if not result.get("ok"):
            parameters = result.get("parameters") or {}
            retry_after = parameters.get("retry_after")
            code = result.get("error_code")
            try:
                retry_after = float(retry_after) if retry_after is not None else None
            except (TypeError, ValueError):
                retry_after = None
            description = str(result.get("description", "Telegram API error"))
            error_type = LargeFileDownloadError if ("file is too big" in description.lower() or "file too big" in description.lower()) else TelegramError
            raise error_type(
                description,
                error_code=int(code) if code is not None else None,
                retry_after=retry_after,
            )
        return result.get("result")

    @staticmethod
    def _rate_metadata(http_code: int, body: bytes) -> tuple[int | None, float | None]:
        try:
            result = json.loads(body)
            code = result.get("error_code", http_code)
            retry_after = (result.get("parameters") or {}).get("retry_after")
            return (int(code) if code is not None else http_code,
                    float(retry_after) if retry_after is not None else None)
        except (ValueError, TypeError, json.JSONDecodeError):
            return (http_code, None)

    def _decode_bytes(self, body: bytes, *, http_status: int = 200) -> Any:
        try:
            result = json.loads(body)
        except json.JSONDecodeError as exc:
            raise TelegramError(f"Telegram returned invalid JSON: {body[:300]!r}") from exc
        if not result.get("ok"):
            parameters = result.get("parameters") or {}
            retry_after = parameters.get("retry_after")
            code = result.get("error_code", http_status)
            try:
                retry_after = float(retry_after) if retry_after is not None else None
            except (TypeError, ValueError):
                retry_after = None
            description = str(result.get("description", "Telegram API error"))
            error_type = LargeFileDownloadError if ("file is too big" in description.lower() or "file too big" in description.lower()) else TelegramError
            raise error_type(
                description,
                error_code=int(code) if code is not None else http_status,
                retry_after=retry_after,
            )
        return result.get("result")

    @staticmethod
    def _multipart(fields: dict[str, Any], files: dict[str, Path]) -> tuple[bytes, str]:
        boundary = "----BotBoundary" + secrets.token_hex(12)
        chunks: list[bytes] = []
        for key, value in fields.items():
            chunks.extend([f"--{boundary}\r\n".encode(), f'Content-Disposition: form-data; name="{key}"\r\n\r\n'.encode(), str(value).encode(), b"\r\n"])
        for key, path in files.items():
            mime = mimetypes.guess_type(path.name)[0] or "application/octet-stream"
            chunks.extend([
                f"--{boundary}\r\n".encode(),
                f'Content-Disposition: form-data; name="{key}"; filename="{path.name.replace(chr(34), "_")}"\r\n'.encode(),
                f"Content-Type: {mime}\r\n\r\n".encode(),
                path.read_bytes(), b"\r\n",
            ])
        chunks.append(f"--{boundary}--\r\n".encode())
        return b"".join(chunks), boundary

    def upload(
        self,
        method: str,
        fields: dict[str, Any],
        files: dict[str, Path],
        *,
        progress_callback: Any = None,
    ) -> Any:
        return self._retry_request(
            lambda: self._upload_once(method, fields, files, progress_callback=progress_callback),
            chat_id=fields.get("chat_id"),
        )

    def _upload_once(
        self,
        method: str,
        fields: dict[str, Any],
        files: dict[str, Path],
        *,
        progress_callback: Any = None,
    ) -> Any:
        # Stream file bodies instead of reading multi-gigabyte archives into RAM.
        boundary = "----BotBoundary" + secrets.token_hex(12)
        prefix: list[bytes] = []
        total = 0
        for key, value in fields.items():
            if any(ch in str(key) for ch in '\r\n"'):
                raise TelegramError("invalid multipart field name")
            if any(ch in str(value) for ch in "\r\n") and key not in {"caption", "description", "parse_mode"}:
                # Avoid header-like content in arbitrary scalar fields while
                # retaining normal caption newlines (which are body data).
                raise TelegramError("multipart form value contains line breaks")
            part = (f"--{boundary}\r\nContent-Disposition: form-data; name=\"{key}\"\r\n\r\n{value}\r\n").encode()
            prefix.append(part)
            total += len(part)
        file_headers: list[tuple[bytes, Path]] = []
        upload_total = sum(path.stat().st_size for path in files.values())
        for key, path in files.items():
            filename = "".join(ch if ch >= " " and ch not in '\r\n"\\' else "_" for ch in path.name)
            filename = filename[:180] or "file.bin"
            mime = mimetypes.guess_type(path.name)[0] or "application/octet-stream"
            header = (f"--{boundary}\r\nContent-Disposition: form-data; name=\"{key}\"; filename=\"{filename}\"\r\nContent-Type: {mime}\r\n\r\n").encode()
            file_headers.append((header, path))
            total += len(header) + path.stat().st_size + 2
        ending = f"--{boundary}--\r\n".encode()
        total += len(ending)
        parsed = urllib.parse.urlsplit(self._prefix + method)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname:
            raise TelegramError("Telegram API base URL must use http or https")
        connection_class = http.client.HTTPSConnection if parsed.scheme == "https" else http.client.HTTPConnection
        kwargs: dict[str, Any] = {"timeout": self.timeout}
        if parsed.scheme == "https":
            kwargs["context"] = ssl.create_default_context()
        conn = connection_class(parsed.hostname, parsed.port, **kwargs)
        request_path = urllib.parse.urlunsplit(("", "", parsed.path, parsed.query, ""))
        try:
            conn.putrequest("POST", request_path)
            conn.putheader("Content-Type", f"multipart/form-data; boundary={boundary}")
            conn.putheader("Content-Length", str(total))
            conn.endheaders()
            uploaded = 0
            last_progress = 0.0
            if progress_callback is not None:
                progress_callback(0, upload_total)
            for part in prefix:
                conn.send(part)
            for header, path in file_headers:
                conn.send(header)
                with path.open("rb") as stream:
                    while chunk := stream.read(1024 * 1024):
                        conn.send(chunk)
                        uploaded += len(chunk)
                        now = time.monotonic()
                        if progress_callback is not None and (now - last_progress >= 1.0 or uploaded >= upload_total):
                            progress_callback(uploaded, upload_total)
                            last_progress = now
                conn.send(b"\r\n")
            if progress_callback is not None:
                progress_callback(upload_total, upload_total)
            conn.send(ending)
            response = conn.getresponse()
            body = response.read()
            if response.status >= 400:
                error_code, retry_after = self._rate_metadata(response.status, body)
                raise TelegramError(
                    f"Telegram HTTP {response.status}: {body[:800].decode(errors='replace')}",
                    error_code=error_code,
                    retry_after=retry_after,
                )
        except (OSError, TimeoutError, http.client.HTTPException) as exc:
            raise TelegramError(f"Telegram upload failed: {exc}") from exc
        finally:
            conn.close()
        return self._decode_bytes(body, http_status=response.status)

    def get_updates(self, offset: int | None = None, timeout: int = 40) -> list[dict[str, Any]]:
        payload: dict[str, Any] = {"timeout": timeout, "allowed_updates": ["message", "callback_query"]}
        if offset is not None:
            payload["offset"] = offset
        return self.call("getUpdates", payload)

    def download(
        self,
        file_path: str,
        destination: Path,
        *,
        progress_callback: Any = None,
        checkpoint: Any = None,
    ) -> Path:
        # Telegram returns a relative file_path; quote each path component.
        relative = "/".join(urllib.parse.quote(part) for part in file_path.split("/"))
        req = urllib.request.Request(self._file_prefix + relative)
        destination.parent.mkdir(parents=True, exist_ok=True)
        maximum = getattr(self, "max_download_bytes", None)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as response, destination.open("wb") as out:
                total = int(response.headers.get("Content-Length", "0") or 0)
                if maximum is not None and total > maximum:
                    raise TelegramError(f"Telegram file exceeds configured byte limit ({total} > {maximum})")
                done = 0
                last_notify = 0.0
                while chunk := response.read(1024 * 1024):
                    if checkpoint is not None:
                        checkpoint()
                    out.write(chunk)
                    done += len(chunk)
                    if maximum is not None and done > maximum:
                        raise TelegramError(f"Telegram file exceeds configured byte limit ({done} > {maximum})")
                    now = time.monotonic()
                    if progress_callback is not None and (now - last_notify >= 1.0 or (total and done >= total)):
                        progress_callback(done, total)
                        last_notify = now
                if progress_callback is not None:
                    progress_callback(done, total)
        except TelegramError:
            destination.unlink(missing_ok=True)
            raise
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            destination.unlink(missing_ok=True)
            raise TelegramError(f"Telegram file download failed: {exc}") from exc
        return destination

    def send_message(self, chat_id: int | str, text: str, **kwargs: Any) -> dict[str, Any]:
        return self.call("sendMessage", {"chat_id": chat_id, "text": text, **kwargs})

    def edit_message(self, chat_id: int | str, message_id: int, text: str, **kwargs: Any) -> dict[str, Any]:
        return self.call("editMessageText", {"chat_id": chat_id, "message_id": message_id, "text": text, **kwargs})

    def answer_callback(self, callback_query_id: str, text: str = "", **kwargs: Any) -> Any:
        return self.call("answerCallbackQuery", {"callback_query_id": callback_query_id, "text": text, **kwargs})

    def send_file(
        self,
        chat_id: int | str,
        path: Path,
        kind: str = "document",
        caption: str = "",
        *,
        progress_callback: Any = None,
        **kwargs: Any,
    ) -> dict[str, Any]:
        fields: dict[str, Any] = {"chat_id": chat_id, **kwargs}
        if caption:
            fields["caption"] = caption
        if kind == "document":
            fields["document"] = "attach://file"
        elif kind == "photo":
            fields["photo"] = "attach://file"
        elif kind == "video":
            fields["video"] = "attach://file"
        elif kind == "audio":
            fields["audio"] = "attach://file"
        elif kind == "animation":
            fields["animation"] = "attach://file"
        else:
            raise ValueError(f"Unsupported Telegram media kind: {kind}")
        return self.upload("send" + kind.title(), fields, {"file": path}, progress_callback=progress_callback)

    def send_media_group(
        self,
        chat_id: int | str,
        paths: list[Path],
        *,
        media_type: str = "photo",
        caption: str = "",
        progress_callback: Any = None,
    ) -> list[dict[str, Any]]:
        if not 2 <= len(paths) <= 10:
            raise ValueError("Telegram media groups contain 2-10 items")
        if media_type not in {"photo", "video"}:
            raise ValueError("Telegram media groups support only photo or video here")
        media = [{"type": media_type, "media": f"attach://item{i}"} for i, _ in enumerate(paths)]
        if caption:
            media[0]["caption"] = caption
        fields = {"chat_id": chat_id, "media": json.dumps(media)}
        return self.upload(
            "sendMediaGroup",
            fields,
            {f"item{i}": p for i, p in enumerate(paths)},
            progress_callback=progress_callback,
        )

    def send_video_with_thumb(
        self,
        chat_id: int | str,
        path: Path,
        thumb: Path | None,
        caption: str = "",
        duration: int | None = None,
        width: int | None = None,
        height: int | None = None,
        *,
        progress_callback: Any = None,
    ) -> dict[str, Any]:
        fields: dict[str, Any] = {"chat_id": chat_id, "video": "attach://file", "supports_streaming": True}
        if caption:
            fields["caption"] = caption
        if duration is not None:
            fields["duration"] = duration
        if width is not None:
            fields["width"] = width
        if height is not None:
            fields["height"] = height
        files = {"file": path}
        if thumb and thumb.exists():
            fields["thumbnail"] = "attach://thumb"
            files["thumb"] = thumb
        return self.upload("sendVideo", fields, files, progress_callback=progress_callback)

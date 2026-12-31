"""Small Telegram Bot API client based on Python's standard library.

Set TELEGRAM_API_BASE to a Local Bot API Server URL to use its larger upload
limits. No third-party SDK is required.
"""

from __future__ import annotations

import json
import http.client
import mimetypes
import secrets
import ssl
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any


class TelegramError(RuntimeError):
    pass


class TelegramAPI:
    def __init__(self, token: str, base_url: str = "https://api.telegram.org", file_base: str | None = None, timeout: int = 90):
        self.token = token
        self.base_url = base_url.rstrip("/")
        self.file_base = (file_base or base_url).rstrip("/")
        self.timeout = timeout
        self.max_download_bytes: int | None = None

    @property
    def _prefix(self) -> str:
        return f"{self.base_url}/bot{self.token}/"

    @property
    def _file_prefix(self) -> str:
        return f"{self.file_base}/file/bot{self.token}/"

    def call(self, method: str, payload: dict[str, Any] | None = None) -> Any:
        data = json.dumps(payload or {}, ensure_ascii=False).encode()
        req = urllib.request.Request(self._prefix + method, data=data, headers={"Content-Type": "application/json"})
        return self._decode(req)

    def _decode(self, req: urllib.request.Request) -> Any:
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as response:
                body = response.read()
        except urllib.error.HTTPError as exc:
            body = exc.read()
            raise TelegramError(f"Telegram HTTP {exc.code}: {body[:800].decode(errors='replace')}") from exc
        except (urllib.error.URLError, TimeoutError) as exc:
            raise TelegramError(f"Telegram API unavailable: {exc}") from exc
        try:
            result = json.loads(body)
        except json.JSONDecodeError as exc:
            raise TelegramError(f"Telegram returned invalid JSON: {body[:300]!r}") from exc
        if not result.get("ok"):
            raise TelegramError(str(result.get("description", "Telegram API error")))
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

    def upload(self, method: str, fields: dict[str, Any], files: dict[str, Path]) -> Any:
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
            for part in prefix:
                conn.send(part)
            for header, path in file_headers:
                conn.send(header)
                with path.open("rb") as stream:
                    while chunk := stream.read(1024 * 1024):
                        conn.send(chunk)
                conn.send(b"\r\n")
            conn.send(ending)
            response = conn.getresponse()
            body = response.read()
            if response.status >= 400:
                raise TelegramError(f"Telegram HTTP {response.status}: {body[:800].decode(errors='replace')}")
        except (OSError, TimeoutError, http.client.HTTPException) as exc:
            raise TelegramError(f"Telegram upload failed: {exc}") from exc
        finally:
            conn.close()
        try:
            result = json.loads(body)
        except json.JSONDecodeError as exc:
            raise TelegramError(f"Telegram returned invalid JSON: {body[:300]!r}") from exc
        if not result.get("ok"):
            raise TelegramError(str(result.get("description", "Telegram API error")))
        return result.get("result")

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

    def send_file(self, chat_id: int | str, path: Path, kind: str = "document", caption: str = "", **kwargs: Any) -> dict[str, Any]:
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
        return self.upload("send" + kind.title(), fields, {"file": path})

    def send_media_group(
        self,
        chat_id: int | str,
        paths: list[Path],
        *,
        media_type: str = "photo",
        caption: str = "",
    ) -> list[dict[str, Any]]:
        if not 2 <= len(paths) <= 10:
            raise ValueError("Telegram media groups contain 2-10 items")
        if media_type not in {"photo", "video"}:
            raise ValueError("Telegram media groups support only photo or video here")
        media = [{"type": media_type, "media": f"attach://item{i}"} for i, _ in enumerate(paths)]
        if caption:
            media[0]["caption"] = caption
        fields = {"chat_id": chat_id, "media": json.dumps(media)}
        return self.upload("sendMediaGroup", fields, {f"item{i}": p for i, p in enumerate(paths)})

    def send_video_with_thumb(self, chat_id: int | str, path: Path, thumb: Path | None, caption: str = "", duration: int | None = None, width: int | None = None, height: int | None = None) -> dict[str, Any]:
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
        return self.upload("sendVideo", fields, files)

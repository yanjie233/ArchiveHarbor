"""Media inspection and Telegram send-mode policy.

Image/video tooling is optional at runtime. If Pillow or ffmpeg is missing,
the sender safely falls back to document mode rather than modifying originals.
"""

from __future__ import annotations

import json
import secrets
import shutil
import subprocess
import tempfile
from dataclasses import dataclass
from pathlib import Path

from .telegram_api import TelegramAPI

try:  # Optional, declared in requirements.txt for preview processing.
    from PIL import Image
except ImportError:  # pragma: no cover - environment dependent
    Image = None  # type: ignore[assignment,misc]


PREVIEW_MODE = "preview"
LOSSLESS_MODE = "lossless"
IMAGE_SUFFIXES = {".jpg", ".jpeg", ".png", ".webp", ".bmp", ".tif", ".tiff"}
VIDEO_SUFFIXES = {".mp4", ".mov", ".m4v", ".mkv", ".avi", ".webm"}
AUDIO_SUFFIXES = {".mp3", ".m4a", ".aac", ".ogg", ".opus", ".flac", ".wav"}


@dataclass(slots=True)
class MediaInfo:
    width: int | None = None
    height: int | None = None
    duration: int | None = None
    kind: str = "document"
    thumbnail: Path | None = None
    send_path: Path | None = None
    file_id: str | None = None


def _run(command: list[str], timeout: int = 30) -> subprocess.CompletedProcess[str] | None:
    try:
        return subprocess.run(command, capture_output=True, text=True, timeout=timeout, check=False)
    except (OSError, subprocess.TimeoutExpired):
        return None


def _image_dimensions(path: Path) -> tuple[int, int] | None:
    if Image is None:
        return None
    try:
        with Image.open(path) as im:
            return im.size
    except Exception:
        return None


def _preview_image(path: Path, temp_dir: Path, max_bytes: int = 10 * 1024 * 1024) -> Path | None:
    if Image is None:
        return None
    try:
        with Image.open(path) as source:
            source.thumbnail((2560, 2560), Image.Resampling.LANCZOS)
            rgb = source.convert("RGB")
            output = temp_dir / (path.stem[:60] + "_" + secrets.token_hex(6) + "_preview.jpg")
            for quality in (94, 92, 90, 88, 85, 80, 75):
                rgb.save(output, format="JPEG", quality=quality, optimize=True, progressive=True)
                if output.stat().st_size <= max_bytes:
                    return output
            output.unlink(missing_ok=True)
            return None
    except Exception:
        return None


def _video_metadata(path: Path) -> tuple[int | None, int | None, int | None]:
    ffprobe = shutil.which("ffprobe")
    if not ffprobe:
        return None, None, None
    result = _run([ffprobe, "-v", "error", "-show_entries", "format=duration:stream=width,height,codec_type", "-of", "json", str(path)], 25)
    if not result or result.returncode != 0:
        return None, None, None
    try:
        data = json.loads(result.stdout)
        stream = next((s for s in data.get("streams", []) if s.get("codec_type") == "video"), {})
        duration = round(float(data.get("format", {}).get("duration", 0))) or None
        return stream.get("width"), stream.get("height"), duration
    except (ValueError, TypeError, json.JSONDecodeError):
        return None, None, None


def _video_thumb(path: Path, temp_dir: Path) -> Path | None:
    ffmpeg = shutil.which("ffmpeg")
    if not ffmpeg:
        return None
    output = temp_dir / (path.stem[:60] + "_" + secrets.token_hex(6) + "_thumb.jpg")
    result = _run([ffmpeg, "-nostdin", "-v", "error", "-ss", "1", "-i", str(path), "-frames:v", "1", "-vf", r"scale=min(320\,iw):-2", "-q:v", "4", "-y", str(output)], 45)
    if result and result.returncode == 0 and output.exists() and output.stat().st_size <= 200 * 1024:
        return output
    output.unlink(missing_ok=True)
    return None


class MediaSender:
    def __init__(self, api: TelegramAPI, temp_dir: Path):
        self.api = api
        self.temp_dir = temp_dir
        self.temp_dir.mkdir(parents=True, exist_ok=True)

    def _scratch_path(self, path: Path, suffix: str) -> Path:
        return self.temp_dir / f"{path.stem[:60]}_{secrets.token_hex(6)}{suffix}"

    def classify(self, path: Path, mode: str) -> MediaInfo:
        info = MediaInfo(send_path=path)
        if mode == LOSSLESS_MODE:
            return info
        suffix = path.suffix.lower()
        if suffix == ".gif":
            info.kind = "animation"
            return info
        if suffix in IMAGE_SUFFIXES:
            dims = _image_dimensions(path)
            if dims:
                info.width, info.height = dims
                ratio = max(dims) / max(1, min(dims))
                can_photo = ratio <= 20 and (path.stat().st_size <= 10 * 1024 * 1024 and sum(dims) <= 10000)
                if can_photo:
                    info.kind = "photo"
                elif ratio <= 20:
                    preview = _preview_image(path, self.temp_dir)
                    if preview:
                        info.kind, info.send_path = "photo", preview
                return info
            # If a recognized image cannot be inspected, do not risk Telegram rejection.
            return info
        if suffix in VIDEO_SUFFIXES:
            info.width, info.height, info.duration = _video_metadata(path)
            thumb = _video_thumb(path, self.temp_dir)
            info.thumbnail = thumb
            if suffix in {".mkv", ".avi", ".webm"}:
                ffmpeg = shutil.which("ffmpeg")
                if ffmpeg:
                    converted = self._scratch_path(path, "_stream.mp4")
                    result = _run([ffmpeg, "-nostdin", "-v", "error", "-i", str(path), "-c", "copy", "-movflags", "+faststart", "-y", str(converted)], 180)
                    if result and result.returncode == 0 and converted.exists():
                        info.send_path = converted
                    else:
                        converted.unlink(missing_ok=True)
                        return info
            info.kind = "video"
            return info
        if suffix in AUDIO_SUFFIXES:
            info.kind = "audio"
        # Raw/PSD and all unsupported types remain documents.
        return info

    @staticmethod
    def _extract_file_id(result: dict) -> str | None:
        for key in ("photo", "video", "audio", "animation", "document"):
            items = result.get(key)
            if isinstance(items, list) and items:
                return items[-1].get("file_id")
            if isinstance(items, dict):
                return items.get("file_id")
        return None

    def send(
        self,
        chat_id: int | str,
        path: Path,
        mode: str,
        caption: str = "",
        *,
        file_id: str | None = None,
        progress_callback=None,
    ) -> tuple[dict, MediaInfo]:
        info = self.classify(path, mode)
        if file_id:
            # Caller must only pass IDs created through the same Bot API media type.
            media_key = {"photo": "photo", "video": "video", "audio": "audio", "animation": "animation"}.get(info.kind, "document")
            result = self.api.call("send" + media_key.title(), {"chat_id": chat_id, media_key: file_id, **({"caption": caption} if caption else {}), **({"supports_streaming": True} if media_key == "video" else {})})
        elif info.kind == "video" and info.send_path:
            result = self.api.send_video_with_thumb(
                chat_id,
                info.send_path,
                info.thumbnail,
                caption,
                info.duration,
                info.width,
                info.height,
                progress_callback=progress_callback,
            )
        else:
            result = self.api.send_file(
                chat_id,
                info.send_path or path,
                info.kind,
                caption,
                progress_callback=progress_callback,
                **({"supports_streaming": True} if info.kind == "video" else {}),
            )
        if isinstance(result, list):
            result = result[0]
        info.file_id = self._extract_file_id(result)
        return result, info

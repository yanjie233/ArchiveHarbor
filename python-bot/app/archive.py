"""Safe extraction for ZIP/tar archives and optionally installed 7z/RAR tools.

Only regular files and directories are extracted. Links and special files are
rejected rather than followed. Extraction is staged in a private sibling
directory and published only after every member has passed validation.
7z/RAR support is optional. Before invoking an external extractor, archive
member names and metadata are listed and validated; the private staging tree
is then walked with ``lstat`` before it is published. External extraction is
still best suited to a low-privilege worker account because subprocess tools
are not an OS sandbox.
"""

from __future__ import annotations

import os
import re
import shutil
import stat
import subprocess
import tarfile
import tempfile
import zipfile
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import BinaryIO, Iterable, Sequence


class ArchiveError(Exception):
    """Base class for archive inspection or extraction failures."""


class UnsupportedArchiveError(ArchiveError):
    """Raised when the archive format is not supported by this module."""


class UnsafeArchiveError(ArchiveError):
    """Raised when an archive contains an unsafe path or member type."""


class ArchiveLimitError(ArchiveError):
    """Raised when the configured member-count or expanded-size limit is hit."""


class PasswordRequiredError(ArchiveError):
    """Raised when an encrypted archive cannot be extracted without a password."""


@dataclass(frozen=True)
class ArchiveProbe:
    """Metadata available without extracting an archive.

    ``archive_bytes`` is the compressed/container file size. ``entry_count``
    and ``uncompressed_bytes`` are populated for ZIP and tar-family archives.
    """

    format: str
    archive_bytes: int
    entry_count: int | None = None
    uncompressed_bytes: int | None = None


@dataclass(frozen=True)
class ExtractionResult:
    """Summary of one successful extraction."""

    destination: Path
    format: str
    entry_count: int
    extracted_bytes: int


def probe_archive_size(archive: os.PathLike[str] | str) -> int:
    """Return the on-disk archive size in bytes (not its expanded size)."""

    return Path(archive).stat().st_size


def _zip_requires_external(archive: Path) -> bool:
    """Detect ZIP algorithms/encryption unsupported by stdlib zipfile."""
    unsupported_methods = {9, 20, 93, 94, 95, 96, 97, 98, 99}
    try:
        with zipfile.ZipFile(archive) as bundle:
            if any(info.compress_type in unsupported_methods or (info.flag_bits & 0x1) for info in bundle.infolist()):
                return True
        with archive.open("rb") as stream:
            header = stream.read(10)
        return len(header) >= 10 and header[:4] == b"PK\x03\x04" and (
            int.from_bytes(header[6:8], "little") & 0x1
            or int.from_bytes(header[8:10], "little") in unsupported_methods
        )
    except (zipfile.BadZipFile, OSError):
        return True


def probe_archive(archive: os.PathLike[str] | str) -> ArchiveProbe:
    """Identify a supported archive and report its size and known contents.

    ZIP and tar-family metadata are read with the standard library. 7z/RAR
    signatures are identified so callers can explain that extraction is not
    supported without accidentally treating the file as a tar archive.
    """

    path = Path(archive)
    size = path.stat().st_size
    if zipfile.is_zipfile(path) and not _zip_requires_external(path):
        with zipfile.ZipFile(path) as bundle:
            infos = bundle.infolist()
            return ArchiveProbe("zip", size, len(infos), sum(i.file_size for i in infos if not i.is_dir()))

    with path.open("rb") as stream:
        magic = stream.read(16)
    if magic.startswith(b"7z\xbc\xaf'\x1c"):
        return ArchiveProbe("7z", size)
    if magic.startswith(b"Rar!\x1a\x07\x00") or magic.startswith(b"Rar!\x1a\x07\x01\x00"):
        return ArchiveProbe("rar", size)
    if magic.startswith((b"PK\x03\x04", b"PK\x05\x06", b"PK\x07\x08")):
        return ArchiveProbe("zip-external", size)
    if magic.startswith(b"\x28\xb5\x2f\xfd"):
        return ArchiveProbe("zstd", size)
    if magic.startswith(b"MSCF"):
        return ArchiveProbe("cab", size)
    if magic.startswith(b"\x04\x22\x4d\x18"):
        return ArchiveProbe("lz4", size)

    try:
        with tarfile.open(path, mode="r:*") as bundle:
            members = bundle.getmembers()
            if magic.startswith(b"\x1f\x8b"):
                archive_format = "tar.gz"
            elif magic.startswith(b"BZh"):
                archive_format = "tar.bz2"
            elif magic.startswith(b"\xfd7zXZ\x00"):
                archive_format = "tar.xz"
            else:
                archive_format = "tar"
            return ArchiveProbe(
                archive_format,
                size,
                len(members),
                sum(member.size for member in members if member.isfile()),
            )
    except (tarfile.TarError, OSError, EOFError):
        pass
    suffix = path.name.lower()
    for suffixes, format_name in (
        ((".tar.zst", ".tzst"), "tar.zst"),
        ((".tar.lz4", ".tlz4"), "tar.lz4"),
        ((".gz", ".gzip"), "gzip"),
        ((".bz2", ".bzip2"), "bzip2"),
        ((".xz", ".lzma"), "xz"),
        ((".zst",), "zstd"),
        ((".lz4",), "lz4"),
        ((".cab",), "cab"),
    ):
        if suffix.endswith(suffixes):
            return ArchiveProbe(format_name, size)
    raise UnsupportedArchiveError(f"unsupported or invalid archive format: {path.name}")


def _safe_parts(member_name: str) -> tuple[str, ...]:
    """Normalize a member path and reject traversal/portable-path hazards."""

    if not member_name or "\x00" in member_name:
        raise UnsafeArchiveError("archive member has an empty or NUL-containing path")
    # Treat Windows separators as separators on every platform. This also
    # catches drive and UNC forms before a path is joined to the staging root.
    normalized = member_name.replace("\\", "/")
    if normalized.startswith("/") or normalized.startswith("//") or re.match(r"^[A-Za-z]:", normalized):
        raise UnsafeArchiveError(f"absolute archive path is not allowed: {member_name!r}")
    parts = tuple(part for part in PurePosixPath(normalized).parts if part not in ("", "."))
    if not parts or any(part == ".." for part in parts):
        raise UnsafeArchiveError(f"path traversal or empty path is not allowed: {member_name!r}")
    # A colon can name an NTFS alternate data stream; reject it for portable
    # extraction even when this process is running on POSIX.
    if any(":" in part for part in parts):
        raise UnsafeArchiveError(f"non-portable archive path is not allowed: {member_name!r}")
    return parts


def _member_path(root: Path, name: str) -> Path:
    parts = _safe_parts(name)
    target = root.joinpath(*parts)
    # Keep this explicit even though _safe_parts already excludes traversal.
    if not target.is_relative_to(root):
        raise UnsafeArchiveError(f"archive member escapes extraction root: {name!r}")
    return target


def _ensure_directory(path: Path, root: Path) -> None:
    """Create parent directories without following any unexpected symlink."""

    relative = path.relative_to(root)
    current = root
    for part in relative.parts:
        current = current / part
        try:
            current.mkdir(mode=0o700)
        except FileExistsError:
            if current.is_symlink() or not current.is_dir():
                raise UnsafeArchiveError(f"archive path conflicts with a non-directory: {current}")


def _write_member(
    source: BinaryIO,
    target: Path,
    root: Path,
    *,
    declared_size: int,
    remaining_bytes: int,
    chunk_size: int = 1024 * 1024,
) -> int:
    if declared_size < 0:
        raise UnsafeArchiveError(f"negative member size is not allowed: {target}")
    if declared_size > remaining_bytes:
        raise ArchiveLimitError("maximum extracted byte count exceeded")
    _ensure_directory(target.parent, root)
    total = 0
    try:
        with target.open("xb") as output:
            while True:
                chunk = source.read(chunk_size)
                if not chunk:
                    break
                total += len(chunk)
                if total > remaining_bytes or total > declared_size:
                    raise ArchiveLimitError("maximum extracted byte count exceeded")
                output.write(chunk)
    except FileExistsError as exc:
        raise UnsafeArchiveError(f"duplicate archive output path: {target}") from exc
    if total != declared_size:
        raise ArchiveError(f"archive member size mismatch for {target.name!r}")
    return total


def _check_destination(destination: os.PathLike[str] | str) -> tuple[Path, Path]:
    requested = Path(destination)
    if not requested.name or requested.name in (".", ".."):
        raise ValueError("destination must name a new directory")
    parent = requested.parent.resolve(strict=True)
    target = parent / requested.name
    if target.is_symlink() or target.exists():
        raise FileExistsError(f"destination already exists: {target}")
    return parent, target


def extract_archive(
    archive: os.PathLike[str] | str,
    destination: os.PathLike[str] | str,
    *,
    max_extracted_bytes: int = 2 * 1024 * 1024 * 1024,
    max_entries: int = 10_000,
    external_timeout_seconds: float = 300.0,
    password: str | None = None,
) -> ExtractionResult:
    """Safely extract ZIP/tar or optionally 7z/RAR into a new directory.

    ``destination`` must not already exist. The expanded-byte limit applies to
    actual streamed output, not just archive metadata. Every member counts
    against ``max_entries``. Symbolic/hard links and special files are rejected.
    On any failure the private staging directory is removed and destination is
    left unpublished.
    """

    if max_extracted_bytes < 0 or max_entries < 1 or external_timeout_seconds <= 0:
        raise ValueError("max_extracted_bytes must be nonnegative and max_entries must be positive")
    archive_path = Path(archive)
    parent, target = _check_destination(destination)
    probe = probe_archive(archive_path)
    staging = Path(tempfile.mkdtemp(prefix=".archive-stage-", dir=parent))
    os.chmod(staging, 0o700)
    entry_count = 0
    extracted_bytes = 0
    seen: set[tuple[str, ...]] = set()

    def register(name: str) -> Path:
        nonlocal entry_count
        entry_count += 1
        if entry_count > max_entries:
            raise ArchiveLimitError("maximum archive entry count exceeded")
        parts = _safe_parts(name)
        if parts in seen:
            raise UnsafeArchiveError(f"duplicate archive member path: {name!r}")
        seen.add(parts)
        return staging.joinpath(*parts)

    try:
        if probe.format == "zip":
            with zipfile.ZipFile(archive_path) as bundle:
                for info in bundle.infolist():
                    out_path = register(info.filename)
                    mode = info.external_attr >> 16
                    kind = stat.S_IFMT(mode)
                    if kind == stat.S_IFLNK or (kind not in (0, stat.S_IFREG, stat.S_IFDIR)):
                        raise UnsafeArchiveError(f"links and special ZIP members are not allowed: {info.filename!r}")
                    is_dir = info.is_dir() or kind == stat.S_IFDIR
                    if is_dir:
                        if info.file_size:
                            raise UnsafeArchiveError(f"directory has data: {info.filename!r}")
                        _ensure_directory(out_path, staging)
                        continue
                    if kind == stat.S_IFDIR:
                        raise UnsafeArchiveError(f"invalid ZIP member type: {info.filename!r}")
                    if info.file_size < 0 or info.file_size > max_extracted_bytes - extracted_bytes:
                        raise ArchiveLimitError("maximum extracted byte count exceeded")
                    try:
                        source_context = bundle.open(
                            info,
                            "r",
                            pwd=password.encode("utf-8") if password is not None else None,
                        )
                        with source_context as source:
                            extracted_bytes += _write_member(
                                source,
                                out_path,
                                staging,
                                declared_size=info.file_size,
                                remaining_bytes=max_extracted_bytes - extracted_bytes,
                            )
                    except RuntimeError as exc:
                        if "password" in str(exc).lower() or "encrypted" in str(exc).lower():
                            raise PasswordRequiredError("ZIP archive is password-protected or the password is incorrect") from exc
                        raise
                    except zipfile.BadZipFile as exc:
                        if password is not None or info.flag_bits & 0x1:
                            raise PasswordRequiredError("ZIP archive password is missing or incorrect") from exc
                        raise ArchiveError(f"invalid ZIP member {info.filename!r}") from exc
        elif probe.format in {"tar", "tar.gz", "tar.bz2", "tar.xz"}:
            with tarfile.open(archive_path, mode="r:*") as bundle:
                for member in bundle:
                    out_path = register(member.name)
                    if member.issym() or member.islnk() or not (member.isdir() or member.isfile()):
                        raise UnsafeArchiveError(f"links and special tar members are not allowed: {member.name!r}")
                    if member.isdir():
                        _ensure_directory(out_path, staging)
                        continue
                    if member.size < 0 or member.size > max_extracted_bytes - extracted_bytes:
                        raise ArchiveLimitError("maximum extracted byte count exceeded")
                    source = bundle.extractfile(member)
                    if source is None:
                        raise ArchiveError(f"could not read tar member {member.name!r}")
                    with source:
                        extracted_bytes += _write_member(
                            source,
                            out_path,
                            staging,
                            declared_size=member.size,
                            remaining_bytes=max_extracted_bytes - extracted_bytes,
                        )
        else:
            entry_count, extracted_bytes = _extract_external(
                archive_path,
                probe.format,
                staging,
                max_extracted_bytes=max_extracted_bytes,
                max_entries=max_entries,
                timeout=external_timeout_seconds,
                password=password,
            )

        # The destination was checked before extraction and is checked again
        # just before publication to avoid overwriting a concurrent creation.
        if target.is_symlink() or target.exists():
            raise FileExistsError(f"destination appeared during extraction: {target}")
        os.rename(staging, target)
        return ExtractionResult(target, probe.format, entry_count, extracted_bytes)
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise


def _tool_for(format_name: str) -> str | None:
    if format_name in {"7z", "zip-external", "gzip", "bzip2", "xz", "zstd", "cab", "lz4", "tar.zst", "tar.lz4"}:
        return shutil.which("7zz") or shutil.which("7z") or shutil.which("bsdtar")
    if format_name == "rar":
        return shutil.which("unrar") or shutil.which("unar") or shutil.which("7zz") or shutil.which("7z")
    return None


def _external_run(args: Sequence[str], *, timeout: float) -> subprocess.CompletedProcess[str]:
    try:
        return subprocess.run(
            list(args),
            check=False,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
        )
    except subprocess.TimeoutExpired as exc:
        raise ArchiveError(f"external archive tool timed out after {timeout:g} seconds") from exc
    except OSError as exc:
        raise UnsupportedArchiveError(f"could not run archive tool: {exc}") from exc


def _output_text(result: subprocess.CompletedProcess[str]) -> str:
    return (result.stdout or "") + "\n" + (result.stderr or "")


def _looks_password_protected(text: str) -> bool:
    lower = text.lower()
    return any(
        phrase in lower
        for phrase in (
            "password is required",
            "enter password",
            "need to provide password",
            "wrong password",
            "incorrect password",
            "password is incorrect",
            "encrypted archive",
            "encrypted file",
            "encrypted headers",
            "headers are encrypted",
            "cannot open encrypted",
        )
    )


def _external_failure(result: subprocess.CompletedProcess[str], format_name: str, operation: str) -> None:
    text = _output_text(result)
    if _looks_password_protected(text):
        raise PasswordRequiredError(f"{format_name} archive is password-protected")
    detail = text.strip().splitlines()
    suffix = detail[-1][:240] if detail else f"exit status {result.returncode}"
    raise ArchiveError(f"{format_name} {operation} failed: {suffix}")


def _parse_7z_listing(text: str) -> tuple[list[tuple[str, int, bool]], bool]:
    """Parse 7-Zip ``l -slt`` records: (path, size, directory)."""

    records: list[dict[str, str]] = []
    current: dict[str, str] = {}
    for line in text.splitlines():
        if line.strip() == "----------":
            if current:
                records.append(current)
                current = {}
            continue
        if " = " not in line:
            continue
        key, value = line.split(" = ", 1)
        if key == "Path" and "Path" in current:
            records.append(current)
            current = {}
        current[key.strip()] = value.strip()
    if current:
        records.append(current)

    entries: list[tuple[str, int, bool]] = []
    encrypted = False
    for record in records:
        name = record.get("Path")
        # The first block is archive metadata and has Type but no Size/Folder.
        if not name or ("Size" not in record and "Folder" not in record):
            continue
        _safe_parts(name)
        attrs = record.get("Attributes", "").upper()
        link_fields = ("Symbolic Link", "Hard Link", "Reparse Point")
        if any(key in record for key in link_fields) or "L" in attrs:
            raise UnsafeArchiveError(f"links are not allowed in external archives: {name!r}")
        folder = record.get("Folder", "-").strip() == "+" or "D" in attrs
        try:
            size = int(record.get("Size", "0"))
        except ValueError as exc:
            raise ArchiveError(f"invalid 7z member size for {name!r}") from exc
        if size < 0:
            raise UnsafeArchiveError(f"negative 7z member size for {name!r}")
        encrypted |= record.get("Encrypted", "-").strip() == "+"
        entries.append((name, size, folder))
    if not entries:
        raise ArchiveError("7z listing did not contain any archive member records")
    return entries, encrypted


def _parse_unrar_listing(text: str) -> tuple[list[tuple[str, int, bool]], bool]:
    """Parse ``unrar lt`` technical output conservatively."""

    entries: list[tuple[str, int, bool]] = []
    current: dict[str, str] = {}
    encrypted = False

    def commit() -> None:
        nonlocal current
        name = current.get("Pathname")
        if not name:
            current = {}
            return
        _safe_parts(name)
        type_value = current.get("Type", "").lower()
        redirection = current.get("Redirection type", "").lower()
        flags = current.get("Flags", "").lower()
        if (
            "link" in type_value
            or "redirect" in type_value
            or "junction" in type_value
            or "link" in redirection
            or "redirect" in redirection
            or "link" in flags
            or "redirect" in flags
            or "target" in current
        ):
            raise UnsafeArchiveError(f"links are not allowed in external archives: {name!r}")
        if type_value and type_value not in {"file", "directory", "dir"}:
            raise UnsafeArchiveError(f"unsupported RAR member type {type_value!r}: {name!r}")
        if not type_value and "Attributes" not in current:
            raise ArchiveError(f"unrar did not report the type of member {name!r}")
        try:
            size = int(current.get("Size", "0"))
        except ValueError as exc:
            raise ArchiveError(f"invalid RAR member size for {name!r}") from exc
        directory = type_value in {"directory", "dir"} or bool(
            re.search(r"(?:^|\s)d(?:\s|$)", current.get("Attributes", ""), re.IGNORECASE)
        )
        entries.append((name, size, directory))
        current = {}

    for line in text.splitlines():
        if ":" not in line:
            continue
        key, value = line.split(":", 1)
        key = key.strip()
        if key == "Pathname":
            commit()
            current[key] = value.strip()
        elif current and key in {"Type", "Size", "Attributes", "Flags", "Redirection type", "Target"}:
            current[key] = value.strip()
            if key in {"Flags", "Attributes"} and "encrypt" in value.lower():
                encrypted = True
    commit()
    if not entries:
        raise ArchiveError("unrar listing did not contain any archive member records")
    return entries, encrypted


def _validate_external_tree(root: Path, *, max_extracted_bytes: int, max_entries: int) -> tuple[int, int]:
    """Reject links/special files and measure actual output without following links."""

    count = 0
    total = 0
    pending = [root]
    while pending:
        directory = pending.pop()
        try:
            entries = list(os.scandir(directory))
        except OSError as exc:
            raise ArchiveError(f"could not inspect external extraction output: {exc}") from exc
        for entry in entries:
            path = Path(entry.path)
            relative = path.relative_to(root).as_posix()
            _safe_parts(relative)
            info = entry.stat(follow_symlinks=False)
            count += 1
            if count > max_entries:
                raise ArchiveLimitError("maximum archive entry count exceeded")
            if stat.S_ISLNK(info.st_mode) or not (stat.S_ISDIR(info.st_mode) or stat.S_ISREG(info.st_mode)):
                raise UnsafeArchiveError(f"external extractor created a link or special file: {relative!r}")
            if stat.S_ISDIR(info.st_mode):
                pending.append(path)
            else:
                if info.st_nlink > 1:
                    raise UnsafeArchiveError(f"external extractor created a hard-linked file: {relative!r}")
                total += info.st_size
                if total > max_extracted_bytes:
                    raise ArchiveLimitError("maximum extracted byte count exceeded")
    return count, total


def _extract_external(
    archive: Path,
    format_name: str,
    staging: Path,
    *,
    max_extracted_bytes: int,
    max_entries: int,
    timeout: float,
    password: str | None = None,
) -> tuple[int, int]:
    tool = _tool_for(format_name)
    if tool is None:
        choices = "7zz/7z (recommended) or bsdtar" if format_name != "rar" else "unrar/unar or 7zz/7z"
        raise UnsupportedArchiveError(
            f"{format_name} extraction unavailable: install {choices}; Python zipfile cannot decode all encryption/compression methods"
        )

    archive_path = archive.resolve(strict=True)
    tool_name = Path(tool).name.lower()
    use_7z_cli = tool_name in {"7z", "7zz"}
    use_unrar_cli = tool_name == "unrar"
    use_unar_cli = tool_name == "unar"
    if tool_name == "bsdtar":
        if format_name in {"rar", "7z", "zip-external"}:
            raise UnsupportedArchiveError(f"{format_name} requires 7z/7zz or unrar/unar; bsdtar handles common unencrypted containers only")
        result = _external_run([tool, "-xf", str(archive_path), "-C", str(staging)], timeout=timeout)
        if result.returncode != 0:
            _external_failure(result, format_name, "extraction")
        return _validate_external_tree(staging, max_extracted_bytes=max_extracted_bytes, max_entries=max_entries)
    if use_7z_cli:
        listing_args = [tool, "l", "-slt", "-sccUTF-8"]
        # Encrypted 7z/ZIP headers cannot be listed without the same password
        # supplied to extraction; `-p-` explicitly avoids interactive prompts.
        listing_args.append(f"-p{password}" if password is not None else "-p-")
        listing_args.append(str(archive_path))
        listing = _external_run(listing_args, timeout=timeout)
        if listing.returncode != 0:
            _external_failure(listing, format_name, "listing")
        members, encrypted = _parse_7z_listing(_output_text(listing))
    elif use_unrar_cli:
        listing_args = [tool, "lt"]
        if password is not None:
            listing_args.append(f"-p{password}")
        else:
            listing_args.append("-p-")
        listing_args.append(str(archive_path))
        listing = _external_run(listing_args, timeout=timeout)
        if listing.returncode != 0:
            _external_failure(listing, format_name, "listing")
        members, encrypted = _parse_unrar_listing(_output_text(listing))
    else:
        # unar listing formats differ across versions; it has no reliable
        # machine-readable listing API. The output tree is still fully checked
        # for traversal, symlinks, hard links, count and expanded size.
        members = []
        encrypted = False

    if encrypted and password is None and format_name in {"rar", "7z", "zip-external"}:
        raise PasswordRequiredError(f"{format_name} archive is password-protected")
    if members and len(members) > max_entries:
        raise ArchiveLimitError("maximum archive entry count exceeded")
    declared_total = 0
    for name, size, is_dir in members:
        _safe_parts(name)
        if is_dir and size:
            raise UnsafeArchiveError(f"directory has data in external archive: {name!r}")
        if not is_dir:
            declared_total += size
        if declared_total > max_extracted_bytes:
            raise ArchiveLimitError("maximum extracted byte count exceeded")

    if use_7z_cli:
        extract_args = [tool, "x", "-y", "-bd", "-bb0", f"-o{staging}"]
    elif use_unrar_cli:
        extract_args = [tool, "x", "-y", "-idq"]
    else:
        extract_args = [tool, "-force-overwrite", "-output-directory", str(staging)]
    # Keep the password in an argv item rather than shell text; subprocess is
    # invoked with shell=False. A leading dash is part of the tool's -p option.
    if password is not None:
        extract_args.append(f"-p{password}")
    elif format_name == "rar" and use_unrar_cli:
        extract_args.append("-p-")
    if use_7z_cli:
        extract_args.append(str(archive_path))
    elif format_name == "rar" and use_unrar_cli:
        extract_args.extend([str(archive_path), str(staging) + os.sep])
    else:
        extract_args.append(str(archive_path))
    result = _external_run(extract_args, timeout=timeout)
    if result.returncode != 0:
        _external_failure(result, format_name, "extraction")
    return _validate_external_tree(
        staging,
        max_extracted_bytes=max_extracted_bytes,
        max_entries=max_entries,
    )

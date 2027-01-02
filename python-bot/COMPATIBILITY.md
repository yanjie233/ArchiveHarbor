# Compression and Telegram file-size compatibility

The bot enforces its own archive-bomb/input safety ceiling (`MAX_ARCHIVE_BYTES`,
default 4 GiB) plus expanded-byte and entry-count caps. It does not reject a
Telegram document again based on `MAX_UPLOAD_BYTES`; Telegram's account tier and
Bot API server already enforce transport acceptance before the bot receives it.
If the received file cannot subsequently be fetched, the bot reports that as a
download/API failure rather than calling it too large.

When hosted Bot API `getFile` rejects a Telegram-accepted file with `file is too
big`, the Python bot can retry the original message download over MTProto using an
independent Telethon bot session. Configure `TELEGRAM_API_ID`, `TELEGRAM_API_HASH`,
and a writable `TELEGRAM_MTPROTO_SESSION`; the normal Bot API token remains
unchanged. The source `message_id` is stored per task for this fallback. If
MTProto credentials/session cannot authorize or fetch the message, the user gets
an explicit fallback error.

## Supported decoding paths

- ZIP Store, Deflate, BZIP2 and LZMA: Python standard library.
- ZIP Deflate64, other ZIP methods unknown to Python, legacy encrypted ZIP and
  WinZip AES ZIP: routed to `7z`/`7zz` when installed.
- 7z and RAR: prefer `7z`/`7zz`; otherwise use `unrar`/`unar` as available.
- TAR, gzip, bzip2, xz and common 7-Zip-recognized CAB/Zstandard/LZ4 containers:
  standard library where available, otherwise optional 7-Zip/bsdtar fallback.

External extraction is staged, path-checked, link-checked, and bounded by actual
output bytes/member count before being published. Encrypted archives require the
correct password supplied for the task. Algorithm compatibility depends on the
installed extractor version; no finite list can promise every vendor-specific
method. When no compatible decoder exists, the error names the needed tool or
reports an unsupported method instead of claiming the archive is oversized.

## Size environment variables

- `MAX_ARCHIVE_BYTES`: safety limit in bytes; supports suffixes like `4GiB` or
  `4096MB`.
- `MAX_UPLOAD_BYTES`: optional post-download safety limit; legacy plain integers
  are treated as MiB. It is **not** a preflight Telegram upload cap.
- Current Telegram account limits (including Premium's larger inbound files)
  are left to Telegram. A Local Bot API server may have different operational
  limits; configure archive safety caps separately.

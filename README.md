# ArchiveHarbor

ArchiveHarbor is a self-hosted Telegram cloud extraction bot written in Go. It uses MTProto for large transfers and SQLite (WAL) for users, jobs and quota accounting.

## Features

- ZIP, encrypted ZIP/7z, RAR, TAR, TAR.GZ, TAR.BZ2 and TAR.XZ through bounded extraction and configured `7zz`.
- The separate Python bot in [`python-bot/`](python-bot/) routes ZIP methods Python cannot decode (Deflate64/legacy encryption) to 7-Zip and accepts common size suffixes; Telegram-delivered documents are not rejected by a duplicate upload cap.
- The Python bot's documented decoder requirements and compatibility boundaries are in [`python-bot/COMPATIBILITY.md`](python-bot/COMPATIBILITY.md).
- Daily, weekly and check-in quota buckets with transactional reservations and idempotent settlement.
- Preview and lossless delivery modes; optional FFmpeg/FFprobe video previews.
- Configurable required-channel membership gate, separate from the private history channel.
- Premium CDKs, user preferences, queue workers and task status.

## Requirements

- Go 1.26 and a C toolchain for SQLite (`mattn/go-sqlite3`).
- `7zz` for 7z/RAR/encrypted archives. `ffmpeg` and `ffprobe` enable video processing.
- A Telegram bot with API ID/hash, access to both configured channels, and posting/admin rights required for membership checks and archive delivery.

## Build and verify

The official Linux release includes both architectures:

- `archiveharbor-linux-amd64` — Linux x86-64 with CGO/SQLite.
- `archiveharbor-linux-arm64` — Linux ARM64 with CGO/SQLite.

Release binaries are built inside Ubuntu 22.04, keeping the glibc baseline at the older compatible level instead of inheriting a newer host runner's libc. They use the standard Go CPU baselines (`amd64` GOAMD64 v1 and ARM64 v8.0). A release binary still requires glibc and a C runtime; this is separate from CPU compatibility.

The previous CPU compatibility failure was caused by the released binary being built for `linux/amd64` only. An ARM64 host cannot execute that ELF binary natively. There was also a separate portability risk: a CGO build links against the glibc version available on the build runner, so a binary built on a newer Linux image can fail on an older system with `GLIBC_x.y not found`. The release workflow now addresses both issues by producing an ARM64 artifact and building Linux binaries against an Ubuntu 22.04 glibc baseline.

```sh
go test -race ./...
go vet ./...
go build -trimpath -ldflags='-s -w -X main.version=0.1.6' -o dist/archiveharbor-linux-amd64 ./cmd/archiveharbor
```

## Configuration

Copy `config.example.json` to a private file. Set distinct `history_channel_id`, `required_channel_id`, and `join_url`. Set API credentials in that private config or via `ARCHIVEHARBOR_BOT_TOKEN` and `ARCHIVEHARBOR_API_HASH`. `allowed_user_ids` seeds the initial user allowlist; when it is empty, any user who passes the required-channel membership check is automatically registered with the free tier. Admins can add users later with `/admin allow add <UID>`. Keep the config, session, database and work directory private; never commit them. Start with:

```sh
archiveharbor -config /etc/archiveharbor/config.json
```

The binary version is available with `archiveharbor --version`.

## Admin commands

- `/admin cdk <days> [count]` — generate 1–365 day CDKs.
- `/admin cdks` and `/admin revoke <code>` — list or revoke unused CDKs.
- `/admin limits free|premium <daily-bytes> <weekly-bytes>` — change group quotas.
- `/admin queue free|premium <count>` — change per-user queue limits.
- `/admin workers <count>` — set active global worker concurrency.
- `/admin user <uid> <daily-bytes> <weekly-bytes>` — set an individual premium quota.

`/me`, `/task` and `/about` are available to users; `/me <CDK>` redeems a code. Daily usage resets at Shanghai midnight. Weekly accounting uses the specified Sunday 23:59 boundary.

## Password and history privacy

Passwords stay in process memory for the active task and are omitted from SQLite and logs. At the user's explicit request, the private history channel caption includes the archive filename, user UID and password (or “无密码”). Restrict channel access accordingly.

## Release status

`v0.1.6` adds Bot API long-polling for reliable inbound private messages and callbacks, while keeping MTProto for channel checks and media operations. The legacy Python service is separate and remains unchanged. Validate with a dedicated Telegram bot and test channels before using real users or replacing any service.

## License

MIT; see [LICENSE](LICENSE).

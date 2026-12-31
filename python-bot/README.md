# ArchiveHarbor Python bot (experimental alternative)

This directory contains the Python implementation of the Telegram archive bot. The existing Go project remains at the repository root and is unchanged. This Python bot is a separate, experimental alternative; deploy only one implementation for a given Telegram bot token.

For setup, dependencies, configuration and tests, see the [Python bot README](README.md) in this directory. Quick start:

```sh
cd python-bot
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
cp .env.example .env
# Set TELEGRAM_BOT_TOKEN and optional ADMIN_IDS/HISTORY_CHAT_ID in the service environment.
python -m app.main
```

No credentials or runtime databases are included in this directory.

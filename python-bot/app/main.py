"""Application entry point."""

from __future__ import annotations

import logging
import signal
import sys
import threading

from .bot import Bot
from .config import Config, validate_config
from .engine import Engine
from .storage import Storage


def configure_logging(level: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )


def main() -> int:
    cfg = Config.from_env()
    try:
        validate_config(cfg)
    except ValueError as exc:
        print(str(exc), file=sys.stderr)
        return 2
    configure_logging(cfg.log_level)
    log = logging.getLogger("archive-relay")
    storage = Storage(cfg.db_path)
    # System administrators come from deployment configuration, so reassert
    # that role on each start instead of relying on mutable user-side state.
    for admin_id in cfg.admin_ids:
        storage.ensure_user(admin_id, mode="admin")

    persisted_config = storage.get_config()
    engine = Engine(
        max_workers=int(persisted_config.get("global_workers", cfg.global_workers)),
        work_dir=cfg.work_dir / "tasks",
        storage=storage,
        reserve_bytes=cfg.reserve_bytes,
    )
    bot = Bot(cfg, storage, engine)
    bot.recover_interrupted_tasks()
    stop = threading.Event()

    def shutdown(_signum: int | None = None, _frame: object | None = None) -> None:
        if stop.is_set():
            return
        stop.set()
        bot.stop_event.set()
        log.info("Shutting down task engine")

    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, shutdown)
    try:
        engine.start()
        bot.run()
    except KeyboardInterrupt:
        shutdown()
    except Exception:
        log.exception("Fatal bot error")
        shutdown()
        return 1
    finally:
        shutdown()
        try:
            engine.shutdown(wait=True, timeout=30, cancel_pending=True)
        except Exception:
            log.exception("Error shutting down task engine")
        storage.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

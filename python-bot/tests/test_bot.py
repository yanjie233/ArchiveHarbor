import tempfile
import unittest
from pathlib import Path

from app.bot import Bot
from app.config import Config
from app.storage import GIB, Storage


class DummyEngine:
    def __init__(self):
        self.max_workers = 2
        self.state_map = {}
        self.enqueued = []
        self.paused = set()

    def enqueue(self, task_id, path, callback, required_bytes=0):
        self.enqueued.append((task_id, Path(path), callback, required_bytes))
        self.state_map[task_id] = "queued"

    def state(self, task_id):
        return self.state_map.get(task_id)

    def request_cancel(self, task_id):
        self.paused.add(task_id)
        return True

    def confirm_cancel(self, task_id):
        self.state_map[task_id] = "cancelled"
        return task_id in self.paused

    def continue_task(self, task_id):
        self.paused.discard(task_id)
        self.state_map[task_id] = "running"
        return True

    def resume_task(self, _task_id):
        return False

    def set_max_workers(self, count):
        self.max_workers = count


def config(root: Path) -> Config:
    return Config(
        token="test-token",
        api_base="https://api.telegram.org",
        file_base="https://api.telegram.org",
        db_path=root / "db.sqlite3",
        work_dir=root / "work",
        history_chat_id="",
        admin_ids=frozenset({1}),
        global_workers=2,
        reserve_bytes=0,
        max_archive_bytes=100 * 1024 * 1024,
        max_extract_bytes=100 * 1024 * 1024,
        max_archive_entries=1000,
        max_upload_bytes=50 * 1024 * 1024,
        poll_timeout=1,
        log_level="WARNING",
    )


class BotTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.storage = Storage(self.root / "db.sqlite3")
        self.engine = DummyEngine()
        self.bot = Bot(config(self.root), self.storage, self.engine)
        self.sent = []
        self.bot._send = lambda chat_id, text, keyboard=None, **kwargs: self.sent.append((chat_id, text, keyboard)) or {"message_id": 45}

    def tearDown(self):
        self.storage.close()
        self.temp.cleanup()

    def test_document_reserves_and_sets_password_workflow_state(self):
        self.storage.update_config(free_daily_limit_bytes=10 * GIB, free_weekly_limit_bytes=50 * GIB)
        self.bot._on_document({
            "chat": {"id": 22, "type": "private"},
            "from": {"id": 22, "username": "user"},
            "document": {"file_id": "tg-id", "file_name": "sample.zip", "file_size": 1024},
        })
        task = self.storage.list_tasks(user_id=22, limit=1)[0]
        self.assertEqual(task["state"], "awaiting_password_choice")
        self.assertEqual(task["file_id"], "tg-id")
        self.assertEqual(task["status"], "locked")
        self.assertTrue(self.sent)

    def test_group_message_is_rejected_before_reserving(self):
        self.bot._on_document({
            "chat": {"id": -100, "type": "group"},
            "from": {"id": 22},
            "document": {"file_id": "tg-id", "file_name": "sample.zip", "file_size": 1024},
        })
        self.assertEqual(self.storage.count_tasks(user_id=22), 0)
        self.assertIn("私聊", self.sent[-1][1])

    def test_document_limit_message_never_rounds_to_zero_gib(self):
        cfg = config(self.root)
        object.__setattr__(cfg, "max_archive_bytes", 20 * 1024 * 1024)
        object.__setattr__(cfg, "max_upload_bytes", 20 * 1024 * 1024)
        self.bot.cfg = cfg
        self.bot._on_document({
            "chat": {"id": 22, "type": "private"},
            "from": {"id": 22},
            "document": {"file_id": "too-large", "file_name": "big.zip", "file_size": 25 * 1024 * 1024},
        })
        self.assertEqual(self.storage.count_tasks(user_id=22), 0)
        self.assertNotIn("0.0 GiB", self.sent[-1][1])
        self.assertIn("20 MB", self.sent[-1][1])

    def test_telegram_delivered_file_is_not_rejected_by_secondary_upload_limit(self):
        cfg = config(self.root)
        object.__setattr__(cfg, "max_archive_bytes", 4 * GIB)
        object.__setattr__(cfg, "max_upload_bytes", 20 * 1024 * 1024)
        self.bot.cfg = cfg
        self.bot._on_document({
            "chat": {"id": 22, "type": "private"},
            "from": {"id": 22},
            "document": {"file_id": "telegram-accepted", "file_name": "premium.zip", "file_size": 40 * 1024 * 1024},
        })
        self.assertEqual(self.storage.count_tasks(user_id=22), 1)

    def test_me_checkin_uses_returned_record_not_number(self):
        self.storage.update_config(checkin_reward_bytes=5 * 1024 * 1024)
        self.bot._me_callback(22, 22, "checkin")
        self.assertIn("签到成功", self.sent[0][1])

    def test_send_mode_persists_as_preference(self):
        self.storage.ensure_user(22)
        self.bot._me_callback(22, 22, "toggle")
        self.assertEqual(self.storage.get_preference(22, "send_mode"), "lossless")


if __name__ == "__main__":
    unittest.main()

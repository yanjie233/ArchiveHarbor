import os
import tempfile
import threading
import unittest
from unittest.mock import patch
from datetime import datetime
from pathlib import Path

from app.storage import (
    GIB,
    DuplicateTaskError,
    InsufficientQuotaError,
    QueueLimitError,
    Storage,
)


class StorageTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.storage = Storage(Path(self.tmp.name) / "archive.sqlite3")

    def tearDown(self):
        self.storage.close()
        self.tmp.cleanup()

    def test_size_config_parses_legacy_mb_and_explicit_suffixes(self):
        from app.config import Config
        with patch.dict(os.environ, {"TELEGRAM_BOT_TOKEN": "test", "MAX_UPLOAD_BYTES": "20", "MAX_ARCHIVE_BYTES": "50MB"}, clear=False):
            cfg = Config.from_env()
        self.assertEqual(cfg.max_upload_bytes, 20 * 1024 * 1024)
        self.assertEqual(cfg.max_archive_bytes, 50 * 1_000_000)

    def test_defaults_and_user_modes(self):
        free = self.storage.ensure_user(101)
        self.assertEqual(free["mode"], "free")
        self.assertEqual(free["daily_limit_bytes"], 10 * GIB)
        self.assertEqual(free["weekly_limit_bytes"], 50 * GIB)
        self.assertEqual(free["queue_limit"], 2)

        premium = self.storage.set_user_mode(102, "premium")
        self.assertEqual(premium["daily_limit_bytes"], 20 * GIB)
        self.assertEqual(premium["weekly_limit_bytes"], 100 * GIB)
        self.assertEqual(premium["queue_limit"], 5)

        admin = self.storage.set_user_mode(103, "admin")
        self.assertIsNone(admin["daily_limit_bytes"])
        self.assertIsNone(admin["weekly_limit_bytes"])
        self.assertIsNone(admin["queue_limit"])

    def test_reserve_priority_settle_and_refund_same_period_keys(self):
        self.storage.ensure_user(1)
        self.storage.checkin(1, reward_bytes=100, now=datetime(2026, 12, 31, 10, 0))
        self.storage.update_config(free_daily_limit_bytes=500, free_weekly_limit_bytes=1000)
        task = self.storage.reserve_task(
            1, "t1", "a.zip", "/tmp/a.zip", 450, now=datetime(2026, 12, 31, 10, 1)
        )
        self.assertEqual(task["status"], "locked")
        self.assertEqual(task["reserved_bytes"], 450)
        self.assertEqual([x["bucket"] for x in task["allocation"]], ["checkin", "daily", "weekly"])
        self.assertEqual([x["bytes"] for x in task["allocation"]], [100, 350, 0])

        self.assertTrue(self.storage.settle_task("t1", 300))
        self.assertFalse(self.storage.settle_task("t1", 300))
        settled = self.storage.get_task("t1")
        self.assertEqual(settled["status"], "settled")
        self.assertEqual(settled["actual_bytes"], 300)
        snap = self.storage.user_snapshot(1, now=datetime(2026, 12, 31, 10, 2))
        self.assertEqual(snap["checkin_used_bytes"], 100)
        self.assertEqual(snap["daily_used_bytes"], 200)
        self.assertEqual(snap["daily_reserved_bytes"], 0)

        # A failed task only releases bytes from the exact period keys it used.
        t2 = self.storage.reserve_task(1, "t2", "b.zip", "/tmp/b.zip", 100, now=datetime(2026, 12, 31, 10, 3))
        self.assertTrue(self.storage.refund_task("t2", now=datetime(2027, 1, 1, 0, 1)))
        self.assertEqual(self.storage.get_task("t2")["status"], "refunded")
        new_day = self.storage.user_snapshot(1, now=datetime(2027, 1, 1, 0, 2))
        self.assertEqual(new_day["daily_used_bytes"], 0)
        self.assertEqual(new_day["daily_reserved_bytes"], 0)

    def test_quota_error_has_required_chinese_message_and_no_partial_task(self):
        self.storage.update_config(free_daily_limit_bytes=10, free_weekly_limit_bytes=20)
        with self.assertRaises(InsufficientQuotaError) as raised:
            self.storage.reserve_task(11, "too-large", "x", "/x", 31)
        self.assertEqual(str(raised.exception), "您的流量不足。")
        self.assertIsNone(self.storage.get_task("too-large"))

    def test_queue_limit_and_duplicate_id(self):
        self.storage.update_config(free_daily_limit_bytes=1000, free_weekly_limit_bytes=1000)
        self.storage.reserve_task(12, "q1", "1", "/1", 1)
        self.storage.reserve_task(12, "q2", "2", "/2", 1)
        with self.assertRaises(QueueLimitError):
            self.storage.reserve_task(12, "q3", "3", "/3", 1)
        with self.assertRaises(DuplicateTaskError):
            self.storage.reserve_task(12, "q1", "1", "/1", 1)

    def test_atomic_queue_and_quota_under_threads(self):
        self.storage.update_config(free_daily_limit_bytes=100, free_weekly_limit_bytes=100, free_queue_limit=2)
        barrier = threading.Barrier(8)
        successes = []
        failures = []
        guard = threading.Lock()

        def submit(number):
            barrier.wait()
            try:
                task = self.storage.reserve_task(44, f"concurrent-{number}", "x", "/x", 10)
                with guard:
                    successes.append(task)
            except (QueueLimitError, InsufficientQuotaError) as exc:
                with guard:
                    failures.append(exc)

        threads = [threading.Thread(target=submit, args=(i,)) for i in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=5)
        self.assertTrue(all(not thread.is_alive() for thread in threads))
        self.assertEqual(len(successes), 2)
        self.assertEqual(len(failures), 6)
        self.assertEqual(self.storage.user_snapshot(44)["active_tasks"], 2)
        self.assertEqual(self.storage.user_snapshot(44)["daily_reserved_bytes"], 20)

    def test_period_keys_beijing_daily_and_sunday_reset(self):
        before = Storage.period_keys(datetime(2027, 1, 3, 23, 58))  # Sunday, Beijing local
        at_reset = Storage.period_keys(datetime(2027, 1, 3, 23, 59))
        self.assertEqual(before["weekly"], "2027-01-03")
        self.assertEqual(at_reset["weekly"], "2027-01-10")
        # Daily keys change at Beijing midnight, independently of the weekly
        # Sunday 23:59 reset (both observations are still on Sunday).
        self.assertEqual(before["daily"], at_reset["daily"])
        # Input datetimes with an offset are converted to Beijing before keying.
        utc = Storage.period_keys(datetime.fromisoformat("2027-01-03T15:59:00+00:00"))
        self.assertEqual(utc["weekly"], "2027-01-10")

    def test_checkin_idempotency_config_and_preferences(self):
        self.storage.update_config(checkin_reward_bytes=1234)
        first = self.storage.checkin(70, now=datetime(2026, 4, 5, 12, 0))
        second = self.storage.checkin(70, reward_bytes=9999, now=datetime(2026, 4, 5, 13, 0))
        self.assertTrue(first["checked_in"])
        self.assertFalse(second["checked_in"])
        self.assertEqual(second["reward_bytes"], 1234)
        self.storage.set_preference(70, "notify", {"done": True})
        self.assertEqual(self.storage.get_preference(70, "notify"), {"done": True})
        self.storage.ensure_group(-1001, "Archive group")
        self.storage.set_preference(-1001, "language", "zh-CN", scope="group")
        self.assertEqual(self.storage.get_preference(-1001, "language", scope="group"), "zh-CN")

    def test_checkin_rewards_accumulate_daily_but_reset_weekly(self):
        self.storage.update_config(checkin_reward_bytes=100)
        monday = datetime(2027, 1, 4, 9, 0)
        tuesday = datetime(2027, 1, 5, 9, 0)
        sunday_reset = datetime(2027, 1, 10, 23, 59)
        first = self.storage.checkin(71, now=monday)
        second = self.storage.checkin(71, now=tuesday)
        self.assertTrue(first["checked_in"])
        self.assertTrue(second["checked_in"])
        self.assertEqual(first["weekly_key"], second["weekly_key"])
        snap = self.storage.user_snapshot(71, now=tuesday)
        self.assertEqual(snap["checkin_limit_bytes"], 200)

        task = self.storage.reserve_task(71, "checkin-week", "x", "/x", 150, now=tuesday)
        self.assertEqual(task["allocation"][0]["period_key"], first["weekly_key"])
        self.assertEqual(task["allocation"][0]["bytes"], 150)
        self.assertTrue(self.storage.refund_task("checkin-week", now=sunday_reset))
        after_reset = self.storage.user_snapshot(71, now=sunday_reset)
        self.assertEqual(after_reset["checkin_limit_bytes"], 0)
        self.assertEqual(after_reset["checkin_reserved_bytes"], 0)
        self.assertNotEqual(after_reset["period_keys"]["weekly"], first["weekly_key"])

    def test_workflow_metadata_and_state_based_queue(self):
        self.storage.update_config(free_daily_limit_bytes=1000, free_weekly_limit_bytes=1000, free_queue_limit=1)
        task = self.storage.reserve_task(
            72,
            "metadata",
            "fallback.zip",
            "/archive/fallback.zip",
            10,
            state="awaiting_password_choice",
            file_id="tg-file-id",
            chat_id=-100,
            original_name="source.zip",
            password_mode="ask",
            password_value=None,
            password_deadline=123456,
            prompt_message_id=44,
            local_archive="/tmp/source.zip",
            progress_message_id=45,
            downloaded_bytes=10,
            output_bytes=0,
        )
        self.assertEqual(task["state"], "awaiting_password_choice")
        self.assertEqual(task["file_id"], "tg-file-id")
        self.assertEqual(task["password_deadline"], 123456)
        self.assertEqual(self.storage.count_tasks(user_id=72, active_only=True), 1)
        self.assertEqual(self.storage.load_pending_tasks()[0]["task_id"], "metadata")
        with self.assertRaises(QueueLimitError):
            self.storage.reserve_task(72, "blocked", "x", "/x", 1)
        self.storage.update_task("metadata", state="completed", completed_at=123)
        self.assertEqual(self.storage.count_tasks(user_id=72, active_only=True), 0)
        self.assertEqual(self.storage.user_snapshot(72)["active_tasks"], 0)
        self.assertEqual(self.storage.get_task("metadata")["status"], "locked")

    def test_user_limit_overrides_and_config_updates_are_atomic(self):
        updated = self.storage.update_config({"free_daily_limit_bytes": 777, "free_weekly_limit_bytes": 888})
        self.assertEqual(updated["free_daily_limit_bytes"], 777)
        snap = self.storage.set_user_limits(80, daily_limit_bytes=99, queue_limit=0)
        self.assertEqual(snap["daily_limit_bytes"], 99)
        self.assertEqual(snap["queue_limit"], 0)
        with self.assertRaises(QueueLimitError):
            self.storage.reserve_task(80, "no-queue", "x", "/x", 0)

    def test_settle_overage_checked_in_original_period(self):
        self.storage.update_config(free_daily_limit_bytes=60, free_weekly_limit_bytes=100)
        task = self.storage.reserve_task(90, "over", "x", "/x", 50, now=datetime(2026, 6, 1, 10, 0))
        self.assertEqual(task["allocation"][1]["bytes"], 50)
        self.assertTrue(self.storage.settle_task("over", 60, now=datetime(2026, 6, 1, 10, 1)))
        snapshot = self.storage.user_snapshot(90, now=datetime(2026, 6, 1, 10, 2))
        self.assertEqual(snapshot["daily_used_bytes"], 60)
        self.assertEqual(snapshot["daily_reserved_bytes"], 0)

    def test_increase_reservation_is_atomic_and_uses_original_periods(self):
        self.storage.update_config(free_daily_limit_bytes=100, free_weekly_limit_bytes=200)
        task = self.storage.reserve_task(91, "grow", "x", "/x", 50, now=datetime(2026, 6, 1, 10, 0))
        self.assertTrue(self.storage.increase_reservation("grow", 25, now=datetime(2026, 6, 1, 10, 1)))
        grown = self.storage.get_task("grow")
        self.assertEqual(grown["reserved_bytes"], 75)
        self.assertEqual(sum(item["bytes"] for item in grown["allocation"]), 75)
        self.assertTrue(self.storage.settle_task("grow", 75, now=datetime(2026, 6, 1, 10, 2)))
        self.assertFalse(self.storage.increase_reservation("grow", 1, now=datetime(2026, 6, 1, 10, 2)))

    def test_cdk_redemption_is_one_use_and_applies_plan(self):
        self.storage.create_cdk("PREMIUM-1", mode="premium", max_uses=1)
        first = self.storage.redeem_cdk(111, "PREMIUM-1")
        self.assertEqual(first["mode"], "premium")
        self.assertEqual(self.storage.user_snapshot(111)["daily_limit_bytes"], 20 * GIB)
        with self.assertRaises(ValueError):
            self.storage.redeem_cdk(112, "PREMIUM-1")
        with self.assertRaises(ValueError):
            self.storage.redeem_cdk(111, "PREMIUM-1")

    def test_generated_cdk_grants_expiring_premium(self):
        now = datetime(2026, 9, 1, 12, 0)
        cdk = self.storage.create_cdk(days=14, created_by=7)
        self.assertTrue(cdk["code"])
        self.assertEqual(cdk["premium_days"], 14)
        redeemed = self.storage.redeem_cdk(112, cdk["code"], now=now)
        expected_expiry = Storage._now_ts(now) + 14 * 86400
        self.assertEqual(redeemed["premium_until"], expected_expiry)
        self.assertEqual(self.storage.user_snapshot(112, now=now)["effective_mode"], "premium")
        self.assertEqual(self.storage.user_snapshot(112, now=datetime(2026, 10, 1, 12, 0))["effective_mode"], "free")

    def test_memory_database_and_task_listing(self):
        storage = Storage(":memory:")
        try:
            storage.update_config(free_daily_limit_bytes=100, free_weekly_limit_bytes=100)
            storage.reserve_task(1, "mem", "file", "/file", 10)
            storage.update_task("mem", progress=0.5, error=None)
            self.assertEqual(storage.get_task("mem")["progress"], 0.5)
            self.assertEqual(storage.list_tasks(user_id=1, limit=1)[0]["task_id"], "mem")
            self.assertEqual(storage.count_tasks(user_id=1), 1)
            self.assertEqual(storage.load_pending_tasks()[0]["task_id"], "mem")
            self.assertTrue(storage.transition_task("mem", "locked", "settled", actual_bytes=5))
        finally:
            storage.close()


if __name__ == "__main__":
    unittest.main()

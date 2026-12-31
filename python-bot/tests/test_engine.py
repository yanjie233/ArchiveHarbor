import tempfile
import threading
import time
import unittest
from pathlib import Path

from app.engine import (
    Engine,
    QueueFullError,
    TaskCallbacks,
    TaskEngine,
    TaskSpec,
    TaskState,
)


class EngineTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)

    def tearDown(self):
        self.temp.cleanup()

    def test_bounded_queue_and_global_concurrency(self):
        entered = []
        gate = threading.Event()
        lock = threading.Lock()
        active = 0
        maximum = 0

        def work(_context):
            nonlocal active, maximum
            with lock:
                active += 1
                maximum = max(maximum, active)
                entered.append(True)
            gate.wait(2)
            with lock:
                active -= 1

        engine = TaskEngine(self.root, max_workers=1, max_pending=1, reserve_bytes=0, retry_interval=0.01)
        try:
            engine.submit(TaskSpec("first", work))
            self.assertTrue(self._wait_for(lambda: len(entered) == 1))
            engine.submit(TaskSpec("second", work))
            with self.assertRaises(QueueFullError):
                engine.submit(TaskSpec("third", work))
            gate.set()
            self.assertTrue(self._wait_for(lambda: engine.state("second") == TaskState.SUCCEEDED))
            self.assertEqual(maximum, 1)
        finally:
            gate.set()
            engine.shutdown(timeout=2)

    def test_defer_for_disk_then_run(self):
        free = [5]
        states = []
        done = threading.Event()
        engine = TaskEngine(
            self.root,
            max_workers=1,
            reserve_bytes=10,
            retry_interval=0.01,
            free_bytes=lambda _path: free[0],
            callbacks=TaskCallbacks(on_state=lambda task_id, state, detail: states.append(state)),
        )
        try:
            engine.submit(TaskSpec("disk", lambda _ctx: done.set(), required_bytes=2))
            self.assertTrue(self._wait_for(lambda: engine.state("disk") == TaskState.DEFERRED))
            free[0] = 12
            self.assertTrue(done.wait(1))
            self.assertTrue(self._wait_for(lambda: engine.state("disk") == TaskState.SUCCEEDED))
            self.assertIn(TaskState.DEFERRED, states)
        finally:
            engine.shutdown(timeout=2)

    def test_cancelled_task_observes_checkpoint(self):
        entered = threading.Event()

        def work(context):
            entered.set()
            while True:
                context.checkpoint()
                time.sleep(0.005)

        engine = TaskEngine(self.root, reserve_bytes=0, retry_interval=0.01)
        try:
            engine.submit(TaskSpec("cancel", work))
            self.assertTrue(entered.wait(1))
            self.assertTrue(engine.cancel("cancel"))
            self.assertTrue(self._wait_for(lambda: engine.state("cancel") == TaskState.CANCELLED))
            self.assertTrue(engine.shutdown(timeout=2))
        finally:
            engine.shutdown(timeout=2)

    def test_pause_until_confirmation_then_cancel(self):
        checkpoints = []
        entered = threading.Event()
        engine = TaskEngine(self.root, reserve_bytes=0, retry_interval=0.005)

        def work(context):
            entered.set()
            while True:
                context.checkpoint()
                checkpoints.append("passed")
                time.sleep(0.005)

        try:
            engine.submit(TaskSpec("confirm", work))
            self.assertTrue(entered.wait(1))
            self.assertTrue(engine.pause("confirm"))
            self.assertTrue(self._wait_for(lambda: engine.state("confirm") == TaskState.PAUSED))
            count_at_pause = len(checkpoints)
            time.sleep(0.03)
            self.assertEqual(len(checkpoints), count_at_pause)
            self.assertTrue(engine.continue_task("confirm"))
            self.assertTrue(self._wait_for(lambda: len(checkpoints) > count_at_pause))
            self.assertTrue(engine.pause("confirm"))
            self.assertTrue(engine.cancel("confirm"))
            self.assertTrue(self._wait_for(lambda: engine.state("confirm") == TaskState.CANCELLED))
            self.assertTrue(engine.shutdown(timeout=1))
        finally:
            engine.shutdown(timeout=1)

    def test_facade_request_cancel_pauses_and_resume_continues(self):
        entered = threading.Event()
        loops = []
        archive = self.root / "pause-input"
        archive.write_bytes(b"x")

        def worker(task_id, archive_path, context):
            entered.set()
            while True:
                context.checkpoint()
                loops.append(1)
                time.sleep(0.005)

        engine = Engine(1, self.root / "facade-work", process_callback=worker, reserve_bytes=0, retry_interval=0.005)
        try:
            engine.enqueue("pause-facade", archive)
            self.assertTrue(entered.wait(1))
            self.assertTrue(engine.request_cancel("pause-facade"))
            self.assertTrue(self._wait_for(lambda: engine.state("pause-facade") == TaskState.PAUSED))
            before = len(loops)
            time.sleep(0.03)
            self.assertEqual(len(loops), before)
            self.assertTrue(engine.continue_task("pause-facade"))
            self.assertTrue(self._wait_for(lambda: len(loops) > before))
            self.assertTrue(engine.request_cancel("pause-facade"))
            self.assertTrue(self._wait_for(lambda: engine.state("pause-facade") == TaskState.PAUSED))
            self.assertTrue(engine.confirm_cancel("pause-facade"))
            self.assertTrue(self._wait_for(lambda: engine.state("pause-facade") == TaskState.CANCELLED))
        finally:
            engine.shutdown(timeout=1)

    def test_facade_request_cancel_can_be_confirmed_while_queued(self):
        archive = self.root / "queued-input"
        archive.write_bytes(b"x")
        engine = Engine(
            1,
            self.root / "queued-work",
            process_callback=lambda *_args: self.fail("cancelled queued work must not run"),
            reserve_bytes=100,
            free_bytes=lambda _path: 0,
            retry_interval=0.005,
        )
        try:
            engine.enqueue("queued-cancel", archive)
            self.assertTrue(self._wait_for(lambda: engine.state("queued-cancel") == TaskState.DEFERRED))
            self.assertTrue(engine.request_cancel("queued-cancel"))
            self.assertEqual(engine.state("queued-cancel"), TaskState.PAUSED)
            self.assertTrue(engine.confirm_cancel("queued-cancel"))
            self.assertEqual(engine.state("queued-cancel"), TaskState.CANCELLED)
        finally:
            engine.shutdown(timeout=1)

    def test_facade_resume_queued_pause_restarts_scheduler_eligibility(self):
        free = [0]
        done = threading.Event()
        archive = self.root / "queued-resume-input"
        archive.write_bytes(b"x")
        engine = Engine(
            1,
            self.root / "queued-resume-work",
            process_callback=lambda *_args: done.set(),
            reserve_bytes=1,
            free_bytes=lambda _path: free[0],
            retry_interval=0.005,
        )
        try:
            engine.enqueue("queued-resume", archive)
            self.assertTrue(self._wait_for(lambda: engine.state("queued-resume") == TaskState.DEFERRED))
            self.assertTrue(engine.request_cancel("queued-resume"))
            self.assertTrue(self._wait_for(lambda: engine.state("queued-resume") == TaskState.PAUSED))
            free[0] = 1
            time.sleep(0.02)
            self.assertFalse(done.is_set())
            self.assertTrue(engine.resume_task("queued-resume"))
            self.assertTrue(done.wait(1))
        finally:
            engine.shutdown(timeout=1)

    def test_timeout_is_cooperative_and_automatic(self):
        entered = threading.Event()

        def work(context):
            entered.set()
            while True:
                context.checkpoint()
                time.sleep(0.005)

        engine = TaskEngine(
            self.root,
            reserve_bytes=0,
            task_timeout_seconds=0.05,
            retry_interval=0.01,
        )
        try:
            engine.submit(TaskSpec("timeout", work))
            self.assertTrue(entered.wait(1))
            self.assertTrue(self._wait_for(lambda: engine.state("timeout") == TaskState.TIMED_OUT))
        finally:
            engine.shutdown(timeout=2)

    def test_resume_after_external_password_wait(self):
        archive = self.root / "external.zip"
        archive.write_bytes(b"input")
        attempts = []
        completed = threading.Event()
        engine = Engine(max_workers=1, work_dir=self.root / "tasks", reserve_bytes=0)

        def worker(_task_id, _path, context):
            attempts.append(1)
            if len(attempts) == 1:
                engine.defer_for_external_input(context.task_id)
                context.checkpoint()
            completed.set()

        try:
            engine.enqueue("password", archive, worker)
            self.assertTrue(self._wait_for(lambda: engine.state("password") == TaskState.WAITING_PASSWORD))
            self.assertTrue(engine.resume_task("password"))
            self.assertTrue(completed.wait(1))
            self.assertEqual(len(attempts), 2)
        finally:
            engine.shutdown(timeout=2)

    def test_deferred_queue_task_times_out_after_maximum_age(self):
        engine = TaskEngine(
            self.root,
            reserve_bytes=10,
            task_timeout_seconds=0.05,
            queue_timeout_seconds=0.05,
            retry_interval=0.005,
            free_bytes=lambda _path: 0,
        )
        try:
            engine.submit(TaskSpec("old-queued", lambda _ctx: None))
            self.assertTrue(self._wait_for(lambda: engine.state("old-queued") == TaskState.TIMED_OUT))
            self.assertIn("queue", engine.detail("old-queued"))
        finally:
            engine.shutdown(timeout=1)

    def test_bot_facing_engine_api_is_idempotent_and_cancel_event_compatible(self):
        archive = self.root / "source.bin"
        archive.write_bytes(b"input")
        received = []
        done = threading.Event()

        def worker(task_id, archive_path, context):
            received.append((task_id, archive_path, context.cancel_event.is_set()))
            context.checkpoint()
            done.set()
            return "ok"

        engine = Engine(
            max_workers=1,
            work_dir=self.root / "work",
            process_callback=worker,
            reserve_bytes=0,
            retry_interval=0.01,
        )
        try:
            self.assertIs(engine.start(), engine)
            self.assertIs(engine.start(), engine)
            engine.enqueue("facade-task", archive, worker)
            self.assertTrue(done.wait(1))
            self.assertTrue(self._wait_for(lambda: engine.state("facade-task") == TaskState.SUCCEEDED))
            self.assertEqual(received, [("facade-task", archive.resolve(), False)])
        finally:
            self.assertTrue(engine.shutdown(timeout=2))

    def test_recovery_calls_callbacks_for_tasks_and_orphan_dirs(self):
        orphan = self.root / "task-orphan"
        orphan.mkdir()
        loaded = threading.Event()
        orphan_seen = []
        task = TaskSpec("recovered", lambda _ctx: loaded.set())
        engine = TaskEngine(
            self.root,
            reserve_bytes=0,
            callbacks=TaskCallbacks(
                load_pending=lambda: [task],
                on_orphan_temp=lambda path: orphan_seen.append(path.name),
            ),
        )
        try:
            self.assertEqual(engine.recover(), 1)
            self.assertTrue(loaded.wait(1))
            self.assertEqual(orphan_seen, ["task-orphan"])
        finally:
            engine.shutdown(timeout=2)

    def _wait_for(self, predicate, timeout=1.0):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            if predicate():
                return True
            time.sleep(0.005)
        return bool(predicate())


if __name__ == "__main__":
    unittest.main()

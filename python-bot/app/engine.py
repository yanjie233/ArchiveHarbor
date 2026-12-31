"""A small callback-driven, bounded worker engine for archive jobs.

Persistence is deliberately injected. The application can adapt ``on_state``
and ``load_pending`` to its SQLite storage without making this module depend on
the storage schema or on any third-party package.
"""

from __future__ import annotations

import hashlib
import logging
import shutil
import threading
import time
from collections import OrderedDict
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Any, Callable, Iterable


DEFAULT_TASK_TIMEOUT_SECONDS = 12 * 60 * 60
_TEMP_PREFIX = "task-"


class TaskState(str, Enum):
    QUEUED = "queued"
    DEFERRED = "deferred"
    RUNNING = "running"
    PAUSED = "paused"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"
    TIMED_OUT = "timed_out"
    WAITING_PASSWORD = "waiting_password"

    @property
    def terminal(self) -> bool:
        return self in {
            TaskState.SUCCEEDED,
            TaskState.FAILED,
            TaskState.CANCELLED,
            TaskState.TIMED_OUT,
        }


class QueueFullError(RuntimeError):
    """Raised when the bounded pending-task queue has no remaining capacity."""


class TaskCancelled(Exception):
    """Raised by a task checkpoint after cancellation was requested."""


class TaskTimedOut(TaskCancelled):
    """Raised by a task checkpoint after its deadline has passed."""


@dataclass(frozen=True)
class TaskSpec:
    """One callback-backed unit of work.

    ``required_bytes`` is the estimated additional disk requirement. The
    engine starts a task only when free bytes are at least this estimate plus
    the configured reserve.
    """

    task_id: str
    callback: Callable[["TaskContext"], Any]
    required_bytes: int = 0
    payload: Any = None

    def __post_init__(self) -> None:
        if not self.task_id:
            raise ValueError("task_id must be non-empty")
        if not callable(self.callback):
            raise TypeError("callback must be callable")
        if self.required_bytes < 0:
            raise ValueError("required_bytes must be nonnegative")


@dataclass(frozen=True)
class TaskCallbacks:
    """Optional integration hooks; callbacks execute on engine threads.

    ``on_state(task_id, state, detail)`` is suitable for status persistence.
    ``on_result(task_id, result)`` receives successful callback results.
    ``load_pending()`` may return tasks that were queued/running at process
    shutdown. ``on_orphan_temp(path)`` is called for engine-owned task dirs
    not associated with a recovered task; cleanup policy stays with the caller.
    """

    on_state: Callable[[str, TaskState, str | None], None] | None = None
    on_result: Callable[[str, Any], None] | None = None
    load_pending: Callable[[], Iterable[TaskSpec]] | None = None
    on_orphan_temp: Callable[[Path], None] | None = None


class CancellationToken:
    """Thread-safe cooperative cancellation flag shared with the callback."""

    def __init__(self) -> None:
        self._event = threading.Event()
        self._lock = threading.Lock()
        self._reason: str | None = None

    def cancel(self, reason: str = "cancelled") -> bool:
        with self._lock:
            if self._event.is_set():
                return False
            self._reason = reason
            self._event.set()
            return True

    @property
    def cancelled(self) -> bool:
        return self._event.is_set()

    def is_set(self) -> bool:
        """Compatibility alias for ``threading.Event.is_set()``."""

        return self._event.is_set()

    @property
    def reason(self) -> str | None:
        with self._lock:
            return self._reason

    def wait(self, timeout: float | None = None) -> bool:
        """Wait for cancellation; return True when it was requested."""

        return self._event.wait(timeout)


@dataclass(frozen=True)
class TaskContext:
    """Context passed to task callbacks; call ``checkpoint`` in long loops."""

    task_id: str
    work_dir: Path
    cancellation: CancellationToken
    pause_event: threading.Event
    deadline: float
    _clock: Callable[[], float] = field(repr=False, compare=False)

    def checkpoint(self) -> None:
        while True:
            reason = self.cancellation.reason
            if reason == "timeout":
                raise TaskTimedOut(f"task {self.task_id} exceeded its time limit")
            if self.cancellation.cancelled:
                raise TaskCancelled(f"task {self.task_id} was cancelled")
            remaining = self.deadline - self._clock()
            if remaining <= 0:
                self.cancellation.cancel("timeout")
                raise TaskTimedOut(f"task {self.task_id} exceeded its time limit")
            if not self.pause_event.is_set():
                return
            # Poll both independently waitable events. Event.wait() on a set
            # pause flag would return immediately, while waiting only for
            # cancellation would not wake promptly when pause is cleared.
            time.sleep(min(0.05, remaining))

    @property
    def cancel_event(self) -> CancellationToken:
        """Event-like cancellation adapter for callbacks written for Event."""

        return self.cancellation

    def is_cancelled(self) -> bool:
        """Return whether cancellation has been requested."""

        return self.cancellation.cancelled

    @property
    def remaining_seconds(self) -> float:
        return max(0.0, self.deadline - self._clock())


@dataclass
class _RunningTask:
    spec: TaskSpec
    token: CancellationToken
    pause_event: threading.Event
    started_at: float
    thread: threading.Thread


def _default_free_bytes(path: Path) -> int:
    return shutil.disk_usage(path).free


class TaskEngine:
    """Bounded concurrent scheduler with disk-aware deferral and recovery.

    The number of running callbacks is capped by ``max_workers`` and the
    waiting queue by ``max_pending``. A task remains queued when free disk is
    below ``reserve_bytes + task.required_bytes`` and is periodically retried.
    Timeout/cancellation is cooperative: callbacks should call
    ``context.checkpoint()`` at safe points because Python cannot safely kill a
    blocked thread.
    """

    def __init__(
        self,
        work_root: str | Path,
        *,
        max_workers: int = 2,
        max_pending: int = 100,
        reserve_bytes: int = 256 * 1024 * 1024,
        task_timeout_seconds: float = DEFAULT_TASK_TIMEOUT_SECONDS,
        queue_timeout_seconds: float = DEFAULT_TASK_TIMEOUT_SECONDS,
        retry_interval: float = 1.0,
        free_bytes: Callable[[Path], int] | None = None,
        callbacks: TaskCallbacks | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if max_workers < 1 or max_pending < 1:
            raise ValueError("max_workers and max_pending must be positive")
        if reserve_bytes < 0 or task_timeout_seconds <= 0 or queue_timeout_seconds <= 0 or retry_interval <= 0:
            raise ValueError("reserve_bytes must be nonnegative and time values positive")

        root = Path(work_root)
        root.mkdir(parents=True, exist_ok=True)
        if root.is_symlink() or not root.is_dir():
            raise ValueError("work_root must be a real directory, not a symlink")
        self.work_root = root.resolve()
        self.max_workers = max_workers
        self.max_pending = max_pending
        self.reserve_bytes = reserve_bytes
        self.task_timeout_seconds = task_timeout_seconds
        self.queue_timeout_seconds = queue_timeout_seconds
        self.retry_interval = retry_interval
        self._free_bytes = free_bytes or _default_free_bytes
        self.callbacks = callbacks or TaskCallbacks()
        self._clock = clock

        self._cv = threading.Condition(threading.RLock())
        self._pending: OrderedDict[str, TaskSpec] = OrderedDict()
        self._queued_at: dict[str, float] = {}
        self._pause_requested: set[str] = set()
        self._resume_after_wait: dict[str, TaskSpec] = {}
        self._running: dict[str, _RunningTask] = {}
        self._states: dict[str, TaskState] = {}
        self._details: dict[str, str | None] = {}
        self._closed = False
        self._scheduler = threading.Thread(target=self._schedule, name="archive-task-scheduler", daemon=True)
        self._scheduler.start()

    @staticmethod
    def _task_dir_name(task_id: str) -> str:
        digest = hashlib.sha256(task_id.encode("utf-8")).hexdigest()
        return f"{_TEMP_PREFIX}{digest}"

    def task_work_dir(self, task_id: str) -> Path:
        """Return the stable, traversal-safe work directory for a task ID."""

        return self.work_root / self._task_dir_name(task_id)

    def submit(self, task: TaskSpec) -> None:
        """Add a task or raise ``QueueFullError`` if pending capacity is used."""

        with self._cv:
            if self._closed:
                raise RuntimeError("task engine is shut down")
            if task.task_id in self._states:
                raise ValueError(f"task ID already submitted: {task.task_id}")
            if len(self._pending) >= self.max_pending:
                raise QueueFullError("pending task queue is full")
            self._pending[task.task_id] = task
            self._queued_at[task.task_id] = self._clock()
            self._states[task.task_id] = TaskState.QUEUED
            self._details[task.task_id] = None
            self._cv.notify_all()
        self._emit(task.task_id, TaskState.QUEUED, None)

    def resume(self, task: TaskSpec) -> bool:
        """Requeue a previously completed task ID, preserving its identity.

        Returns ``False`` unless the known task is terminal. Capacity errors
        are reported with :class:`QueueFullError` just like :meth:`submit`.
        """

        with self._cv:
            current = self._states.get(task.task_id)
            if self._closed or current is None or not (current.terminal or current == TaskState.WAITING_PASSWORD):
                return False
            if task.task_id in self._running:
                if current != TaskState.WAITING_PASSWORD:
                    return False
                # The user can reply before the worker unwinds after asking for
                # a password. Defer requeue until _finish removes that worker.
                self._resume_after_wait[task.task_id] = task
                return True
            if task.task_id in self._pending:
                return False
            if current == TaskState.WAITING_PASSWORD:
                self._queued_at.pop(task.task_id, None)
            if len(self._pending) >= self.max_pending:
                raise QueueFullError("pending task queue is full")
            self._pending[task.task_id] = task
            self._queued_at[task.task_id] = self._clock()
            self._set_state_locked(task.task_id, TaskState.QUEUED, None)
            self._cv.notify_all()
        self._emit(task.task_id, TaskState.QUEUED, None)
        return True

    def set_max_workers(self, count: int) -> None:
        """Change the global worker concurrency bound at runtime."""

        if count < 1:
            raise ValueError("max_workers must be positive")
        with self._cv:
            if self._closed:
                raise RuntimeError("task engine is shut down")
            self.max_workers = count
            self._cv.notify_all()

    def recover(self) -> int:
        """Load recoverable tasks and report unclaimed engine temp dirs.

        Recovery hooks are explicit and optional. A task record's callback is
        supplied by the application; this method never imports storage or
        removes directories on its own.
        """

        loader = self.callbacks.load_pending
        recovered = list(loader()) if loader is not None else []
        known_names = {self._task_dir_name(task.task_id) for task in recovered}
        orphan_callback = self.callbacks.on_orphan_temp
        if orphan_callback is not None:
            for child in self.work_root.iterdir():
                if (
                    child.name.startswith(_TEMP_PREFIX)
                    and child.name not in known_names
                    and child.is_dir()
                    and not child.is_symlink()
                ):
                    orphan_callback(child)
        for task in recovered:
            self.submit(task)
        return len(recovered)

    def cancel(self, task_id: str) -> bool:
        """Request cancellation; return False if the task is unknown/terminal."""

        notification: tuple[str, TaskState, str | None] | None = None
        with self._cv:
            current = self._states.get(task_id)
            if current is None or current.terminal:
                return False
            running = self._running.get(task_id)
            if running is not None:
                running.token.cancel("cancelled")
                running.pause_event.clear()
                # A running callback owns its cleanup and accounting. Do not
                # publish terminal state until it reaches a checkpoint and
                # exits; this prevents concurrent settlement/deletion races.
                self._pause_requested.discard(task_id)
                self._cv.notify_all()
                return True
            self._pending.pop(task_id, None)
            self._queued_at.pop(task_id, None)
            self._pause_requested.discard(task_id)
            self._states[task_id] = TaskState.CANCELLED
            detail = "cancellation requested"
            self._details[task_id] = detail
            notification = (task_id, TaskState.CANCELLED, detail)
            self._cv.notify_all()
        if notification:
            self._emit(*notification)
        return True

    def pause(self, task_id: str) -> bool:
        """Cooperatively pause a running task at its next checkpoint."""

        notification: tuple[str, TaskState, str | None] | None = None
        with self._cv:
            running = self._running.get(task_id)
            if running is None:
                if task_id not in self._pending:
                    return False
                if self._states.get(task_id) == TaskState.PAUSED:
                    return True
                self._pause_requested.add(task_id)
                detail = "paused in queue pending cancellation confirmation"
                self._set_state_locked(task_id, TaskState.PAUSED, detail)
                notification = (task_id, TaskState.PAUSED, detail)
                if notification:
                    self._cv.notify_all()
            elif self._states.get(task_id) not in {TaskState.RUNNING, TaskState.PAUSED}:
                return False
            elif running.pause_event.is_set():
                return True
            else:
                running.pause_event.set()
                detail = "paused at next task checkpoint"
                self._set_state_locked(task_id, TaskState.PAUSED, detail)
                notification = (task_id, TaskState.PAUSED, detail)
        if notification:
            self._emit(*notification)
        return True

    def continue_task(self, task_id: str) -> bool:
        """Clear a cooperative pause; return False if task is not paused/running."""

        notification: tuple[str, TaskState, str | None] | None = None
        with self._cv:
            running = self._running.get(task_id)
            if self._states.get(task_id) != TaskState.PAUSED:
                return False
            if running is None:
                if task_id not in self._pending:
                    return False
                self._pause_requested.discard(task_id)
                resumed_state = TaskState.QUEUED
            else:
                running.pause_event.clear()
                resumed_state = TaskState.RUNNING
            self._set_state_locked(task_id, resumed_state, None)
            notification = (task_id, resumed_state, None)
            self._cv.notify_all()
        if notification:
            self._emit(*notification)
        return True

    def state(self, task_id: str) -> TaskState | None:
        with self._cv:
            return self._states.get(task_id)

    def defer_for_external_input(self, task_id: str) -> bool:
        """Release a worker while retaining task identity for later resume."""
        notification: tuple[str, TaskState, str | None] | None = None
        with self._cv:
            current = self._states.get(task_id)
            if current is None or current.terminal:
                return False
            if task_id in self._pending:
                self._pending.pop(task_id, None)
                self._queued_at.pop(task_id, None)
            running = self._running.get(task_id)
            if running is not None:
                running.token.cancel("external-wait")
                running.pause_event.clear()
                # The worker callback notices this special token reason and
                # exits without publishing a terminal state. _finish removes
                # the worker slot while retaining the task identity.
            if running is None and task_id not in self._pending:
                return False
            self._set_state_locked(task_id, TaskState.WAITING_PASSWORD, "waiting for user password")
            notification = (task_id, TaskState.WAITING_PASSWORD, "waiting for user password")
            self._cv.notify_all()
        if notification:
            self._emit(*notification)
        return True

    def detail(self, task_id: str) -> str | None:
        with self._cv:
            return self._details.get(task_id)

    def snapshot(self) -> dict[str, TaskState]:
        """Return a copy of all known task states."""

        with self._cv:
            return dict(self._states)

    def shutdown(
        self,
        *,
        wait: bool = True,
        timeout: float | None = None,
        cancel_pending: bool = True,
    ) -> bool:
        """Stop accepting work and optionally wait for active work to finish.

        By default waiting tasks are cancelled, so a low-disk deferred queue
        cannot make shutdown wait forever. Running tasks receive a cooperative
        cancellation request. Return True if all callbacks have stopped.
        """

        notifications: list[tuple[str, TaskState, str | None]] = []
        with self._cv:
            if not self._closed:
                self._closed = True
                if cancel_pending:
                    for task_id in list(self._pending):
                        self._pending.pop(task_id, None)
                        self._queued_at.pop(task_id, None)
                        self._states[task_id] = TaskState.CANCELLED
                        detail = "engine shutdown"
                        self._details[task_id] = detail
                        notifications.append((task_id, TaskState.CANCELLED, detail))
                    for running in self._running.values():
                        running.token.cancel("cancelled")
                        running.pause_event.clear()
                self._cv.notify_all()
        for event in notifications:
            self._emit(*event)
        if not wait:
            return False

        deadline = None if timeout is None else time.monotonic() + timeout
        with self._cv:
            while self._pending or self._running:
                if deadline is None:
                    self._cv.wait()
                else:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        return False
                    self._cv.wait(remaining)
        if deadline is None:
            self._scheduler.join()
        else:
            self._scheduler.join(timeout=max(0.0, deadline - time.monotonic()))
        return not self._scheduler.is_alive()

    close = shutdown

    def _emit(self, task_id: str, state: TaskState, detail: str | None) -> None:
        callback = self.callbacks.on_state
        if callback is None:
            return
        try:
            callback(task_id, state, detail)
        except Exception:
            logging.exception("task status callback failed for %s", task_id)

    def _set_state_locked(self, task_id: str, state: TaskState, detail: str | None) -> None:
        self._states[task_id] = state
        self._details[task_id] = detail

    def _schedule(self) -> None:
        while True:
            notifications: list[tuple[str, TaskState, str | None]] = []
            starts: list[tuple[str, threading.Thread]] = []
            with self._cv:
                now = self._clock()
                for task_id, running in self._running.items():
                    if now - running.started_at >= self.task_timeout_seconds and not running.token.cancelled:
                        # Signal a cooperative timeout, but don't emit terminal
                        # state while the worker may still be using its files.
                        # _execute publishes TIMED_OUT after callback unwinds.
                        running.token.cancel("timeout")
                        running.pause_event.clear()

                for task_id in list(self._pending):
                    if now - self._queued_at.get(task_id, now) >= self.queue_timeout_seconds:
                        self._pending.pop(task_id, None)
                        self._queued_at.pop(task_id, None)
                        self._pause_requested.discard(task_id)
                        detail = f"queued task exceeded {self.queue_timeout_seconds:g} seconds while waiting"
                        self._set_state_locked(task_id, TaskState.TIMED_OUT, detail)
                        notifications.append((task_id, TaskState.TIMED_OUT, detail))
                        self._queued_at.pop(task_id, None)

                while len(self._running) < self.max_workers and self._pending:
                    try:
                        available = int(self._free_bytes(self.work_root))
                    except Exception:
                        logging.exception("disk-space probe failed; deferring queued tasks")
                        available = -1
                    selected_id: str | None = None
                    selected_spec: TaskSpec | None = None
                    for task_id, spec in self._pending.items():
                        if available >= self.reserve_bytes + spec.required_bytes:
                            if self._states.get(task_id) == TaskState.PAUSED:
                                continue
                            selected_id, selected_spec = task_id, spec
                            break
                        if self._states.get(task_id) == TaskState.PAUSED:
                            continue
                        if self._states.get(task_id) != TaskState.DEFERRED:
                            detail = "insufficient free disk space"
                            self._set_state_locked(task_id, TaskState.DEFERRED, detail)
                            notifications.append((task_id, TaskState.DEFERRED, detail))
                    if selected_id is None or selected_spec is None:
                        break
                    self._pending.pop(selected_id)
                    self._queued_at.pop(selected_id, None)
                    self._pause_requested.discard(selected_id)
                    token = CancellationToken()
                    pause_event = threading.Event()
                    # Placeholder is replaced by the thread object below.
                    thread = threading.Thread(
                        target=self._execute,
                        args=(selected_spec, token),
                        name=f"archive-task-{selected_id[:24]}",
                        daemon=True,
                    )
                    self._running[selected_id] = _RunningTask(selected_spec, token, pause_event, now, thread)
                    self._set_state_locked(selected_id, TaskState.RUNNING, None)
                    notifications.append((selected_id, TaskState.RUNNING, None))
                    starts.append((selected_id, thread))

                if self._closed and not self._pending and not self._running:
                    return
                if not notifications and not starts:
                    self._cv.wait(self.retry_interval)

            for event in notifications:
                self._emit(*event)
            for task_id, thread in starts:
                try:
                    thread.start()
                except Exception as exc:
                    self._finish(task_id, TaskState.FAILED, f"could not start task thread: {exc}")

    def _execute(self, task: TaskSpec, token: CancellationToken) -> None:
        task_id = task.task_id
        try:
            work_dir = self.task_work_dir(task_id)
            try:
                work_dir.mkdir(mode=0o700)
            except FileExistsError:
                if work_dir.is_symlink() or not work_dir.is_dir():
                    raise RuntimeError("task work path is not a safe directory")
            with self._cv:
                running = self._running.get(task_id)
                started_at = running.started_at if running is not None else self._clock()
            context = TaskContext(
                task_id=task_id,
                work_dir=work_dir,
                cancellation=token,
                pause_event=running.pause_event if running is not None else threading.Event(),
                deadline=started_at + self.task_timeout_seconds,
                _clock=self._clock,
            )
            context.checkpoint()
            result = task.callback(context)
            context.checkpoint()
            callback = self.callbacks.on_result
            if callback is not None:
                try:
                    callback(task_id, result)
                except Exception:
                    logging.exception("task result callback failed for %s", task_id)
            self._finish(task_id, TaskState.SUCCEEDED, None)
        except TaskTimedOut as exc:
            self._finish(task_id, TaskState.TIMED_OUT, str(exc))
        except TaskCancelled as exc:
            if token.reason == "external-wait":
                self._finish(task_id, TaskState.WAITING_PASSWORD, "waiting for user password")
            else:
                with self._cv:
                    self._set_state_locked(task_id, TaskState.CANCELLED, str(exc))
                self._finish(task_id, TaskState.CANCELLED, str(exc))
        except Exception as exc:
            self._finish(task_id, TaskState.FAILED, f"{type(exc).__name__}: {exc}")

    def _finish(self, task_id: str, state: TaskState, detail: str | None) -> None:
        notification: tuple[str, TaskState, str | None] | None = None
        with self._cv:
            self._running.pop(task_id, None)
            current = self._states.get(task_id)
            if current == TaskState.WAITING_PASSWORD:
                # The callback yielded for an external password response. Keep
                # the same task identity resumable and free the worker slot.
                resume = self._resume_after_wait.pop(task_id, None)
                if resume is not None and not self._closed:
                    if len(self._pending) < self.max_pending:
                        self._pending[task_id] = resume
                        self._queued_at[task_id] = self._clock()
                        self._set_state_locked(task_id, TaskState.QUEUED, None)
                        notification = (task_id, TaskState.QUEUED, None)
                    else:
                        self._set_state_locked(task_id, TaskState.FAILED, "pending task queue is full")
                        notification = (task_id, TaskState.FAILED, "pending task queue is full")
                self._cv.notify_all()
            else:
                # A timeout/cancel state can be published before the cooperative
                # callback returns; preserve that terminal state in persistence.
                if current is None or not current.terminal:
                    self._set_state_locked(task_id, state, detail)
                    notification = (task_id, state, detail)
                self._cv.notify_all()
        if notification:
            self._emit(*notification)

    def __enter__(self) -> "TaskEngine":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.shutdown(wait=True, cancel_pending=True)


class Engine:
    """Stable bot-facing façade for asynchronous archive task processing.

    ``process_callback`` and per-enqueue ``worker_callback`` use the signature
    ``(task_id, archive_path, context) -> result``. The optional storage adapter
    may implement ``save_task_state(task_id, state, detail)`` and
    ``load_pending_tasks()``. The latter returns ``(task_id, archive_path)``
    pairs; callbacks themselves are reconstructed from ``process_callback``.
    An optional ``orphan_temp_callback(path)`` owns any cleanup/reconciliation
    of orphaned task directories. No storage schema or database dependency is
    built into this module.

    Calling :meth:`enqueue` starts the scheduler on first use, so callers may
    either explicitly call :meth:`start` or enqueue directly.
    """

    def __init__(
        self,
        max_workers: int = 2,
        work_dir: str | Path | None = None,
        storage: Any = None,
        process_callback: Callable[[str, Path, TaskContext], Any] | None = None,
        notify_callback: Callable[[str, TaskState, str | None], None] | None = None,
        reserve_bytes: int = 256 * 1024 * 1024,
        max_pending: int = 100,
        task_timeout_seconds: float = DEFAULT_TASK_TIMEOUT_SECONDS,
        queue_timeout_seconds: float = DEFAULT_TASK_TIMEOUT_SECONDS,
        retry_interval: float = 1.0,
        free_bytes: Callable[[Path], int] | None = None,
        orphan_temp_callback: Callable[[Path], None] | None = None,
    ) -> None:
        if work_dir is None:
            raise TypeError("work_dir is required")
        self.work_dir = Path(work_dir)
        self.storage = storage
        self.process_callback = process_callback
        self.notify_callback = notify_callback
        self.max_workers = max_workers
        self.reserve_bytes = reserve_bytes
        self.max_pending = max_pending
        self.task_timeout_seconds = task_timeout_seconds
        self.queue_timeout_seconds = queue_timeout_seconds
        self.retry_interval = retry_interval
        self.free_bytes = free_bytes
        self.orphan_temp_callback = orphan_temp_callback
        self._engine: TaskEngine | None = None
        self._lock = threading.RLock()
        self._archive_paths: dict[str, Path] = {}
        self._worker_callbacks: dict[str, Callable[[str, Path, TaskContext], Any]] = {}
        self._cancel_requests: set[str] = set()
        self._stopped = False

    def _task_callback(self, task_id: str, archive_path: Path) -> Callable[[TaskContext], Any]:
        def run(context: TaskContext) -> Any:
            worker = self._worker_callbacks.get(task_id) or self.process_callback
            if worker is None:
                raise RuntimeError("no worker_callback or process_callback configured")
            return worker(task_id, archive_path, context)

        return run

    def _load_pending(self) -> list[TaskSpec]:
        loader = getattr(self.storage, "load_pending_tasks", None)
        if not callable(loader):
            return []
        tasks: list[TaskSpec] = []
        for item in loader():
            if isinstance(item, TaskSpec):
                # Storage may return a fully constructed callback-driven task.
                tasks.append(item)
                self._archive_paths[item.task_id] = Path(str(item.payload)) if item.payload else Path()
                continue
            if isinstance(item, dict):
                workflow_state = str(item.get("state", "")).lower()
                # Password prompts are interactive and must not be resumed as
                # background extraction jobs without the in-memory secret.
                if workflow_state in {"awaiting_password", "awaiting_password_choice"}:
                    continue
                task_id = item.get("task_id") or item.get("id")
                archive_value = item.get("local_archive") or item.get("archive_path")
                if task_id is None:
                    raise TypeError("pending task dict requires task_id/id")
                if not archive_value:
                    # A corrupt/incomplete orphan is left to bot startup
                    # reconciliation instead of aborting engine startup.
                    continue
                task_id, archive_path = str(task_id), Path(archive_value)
                self._archive_paths[task_id] = archive_path
                tasks.append(
                    TaskSpec(
                        task_id,
                        self._task_callback(task_id, archive_path),
                        required_bytes=int(item.get("required_bytes", 0)),
                        payload=str(archive_path),
                    )
                )
                continue
            if not isinstance(item, (tuple, list)) or len(item) != 2:
                raise TypeError("load_pending_tasks() must return TaskSpec, task dict, or (task_id, archive_path) pairs")
            task_id, archive_path = str(item[0]), Path(item[1])
            self._archive_paths[task_id] = archive_path
            tasks.append(TaskSpec(task_id, self._task_callback(task_id, archive_path), payload=str(archive_path)))
        return tasks

    def _save_task_state(self, task_id: str, state: TaskState, detail: str | None) -> None:
        saver = getattr(self.storage, "save_task_state", None)
        if callable(saver):
            try:
                saver(task_id, state, detail)
            except Exception:
                logging.exception("storage state callback failed for %s", task_id)
        if self.notify_callback is not None:
            try:
                self.notify_callback(task_id, state, detail)
            except Exception:
                logging.exception("task notification callback failed for %s", task_id)

    def start(self) -> "Engine":
        """Start the worker pool and enqueue storage-provided recoverable tasks."""

        with self._lock:
            if self._stopped:
                raise RuntimeError("engine has been shut down")
            if self._engine is not None:
                return self
            callbacks = TaskCallbacks(
                on_state=self._save_task_state,
                load_pending=self._load_pending if self.storage is not None else None,
                on_orphan_temp=self.orphan_temp_callback,
            )
            self._engine = TaskEngine(
                self.work_dir,
                max_workers=self.max_workers,
                max_pending=self.max_pending,
                reserve_bytes=self.reserve_bytes,
                task_timeout_seconds=self.task_timeout_seconds,
                queue_timeout_seconds=self.queue_timeout_seconds,
                retry_interval=self.retry_interval,
                free_bytes=self.free_bytes,
                callbacks=callbacks,
            )
            try:
                self._engine.recover()
            except Exception:
                self._engine.shutdown(wait=False)
                self._engine = None
                raise
            return self

    def enqueue(
        self,
        task_id: str,
        archive_path: str | Path,
        worker_callback: Callable[[str, Path, TaskContext], Any] | None = None,
        *,
        required_bytes: int = 0,
    ) -> None:
        """Asynchronously enqueue ``archive_path`` for a bot-supplied worker.

        ``required_bytes`` is an estimate of additional disk space; the engine
        also requires ``reserve_bytes`` to remain free. The archive path need
        not be inspected or extracted by this scheduler.
        """

        if worker_callback is None and self.process_callback is None:
            raise ValueError("worker_callback or process_callback is required")
        requested = Path(archive_path)
        # The bot may reserve an output path that the callback creates later.
        # Resolve existing parent components, but allow a missing leaf.
        archive = requested.resolve(strict=False)
        try:
            archive.parent.resolve(strict=True)
        except FileNotFoundError as exc:
            raise ValueError("archive_path parent directory must already exist") from exc
        if archive.exists() and not archive.is_file():
            raise ValueError("archive_path must be a regular file when it already exists")
        self.start()
        assert self._engine is not None
        with self._lock:
            if task_id in self._archive_paths:
                # Reuse is explicit through resume_task; never replace an
                # active task or silently change its input file.
                raise ValueError(f"task ID already known: {task_id}")
            self._archive_paths[task_id] = archive
            if worker_callback is not None:
                self._worker_callbacks[task_id] = worker_callback
            task = TaskSpec(
                task_id,
                self._task_callback(task_id, archive),
                required_bytes=required_bytes,
                payload=str(archive),
            )
            try:
                self._engine.submit(task)
            except Exception:
                self._archive_paths.pop(task_id, None)
                self._worker_callbacks.pop(task_id, None)
                raise

    def request_cancel(self, task_id: str) -> bool:
        """Record cancellation intent and pause active work for confirmation.

        The pause takes effect at the callback's next ``context.checkpoint``;
        a still-queued task has no worker to pause and returns False.
        """

        with self._lock:
            if self._engine is None:
                return False
            state = self._engine.state(task_id)
            if state is None or state.terminal:
                return False
            self._cancel_requests.add(task_id)
            return self._engine.pause(task_id)

    def confirm_cancel(self, task_id: str) -> bool:
        """Confirm a prior request and send the cooperative cancellation token."""

        with self._lock:
            if self._engine is None:
                return False
            if task_id not in self._cancel_requests:
                if self._engine.state(task_id) == TaskState.WAITING_PASSWORD:
                    return self._engine.cancel(task_id)
                return False
            self._cancel_requests.discard(task_id)
            return self._engine.cancel(task_id)

    def resume_task(self, task_id: str) -> bool:
        """Resume paused work, or requeue a terminal task using its original input."""

        self.start()
        assert self._engine is not None
        with self._lock:
            if self._engine.state(task_id) == TaskState.PAUSED:
                self._cancel_requests.discard(task_id)
                return self._engine.continue_task(task_id)
            archive = self._archive_paths.get(task_id)
            if self._engine.state(task_id) == TaskState.WAITING_PASSWORD:
                # Resume the same task identity after an interactive password
                # response. The previously supplied callback is retained.
                if archive is None:
                    getter = getattr(self.storage, "get_archive_path", None)
                    if callable(getter):
                        found = getter(task_id)
                        if found is not None:
                            archive = Path(found).resolve(strict=False)
                            self._archive_paths[task_id] = archive
                if archive is None or not archive.parent.exists():
                    return False
                task = TaskSpec(task_id, self._task_callback(task_id, archive), payload=str(archive))
                self._cancel_requests.discard(task_id)
                return self._engine.resume(task)
            if archive is None:
                getter = getattr(self.storage, "get_archive_path", None)
                if callable(getter):
                    found = getter(task_id)
                    if found is not None:
                        archive = Path(found).resolve(strict=False)
                        self._archive_paths[task_id] = archive
            if archive is None:
                return False
            try:
                archive.parent.resolve(strict=True)
            except FileNotFoundError:
                return False
            if archive.exists() and not archive.is_file():
                return False
            task = TaskSpec(task_id, self._task_callback(task_id, archive), payload=str(archive))
            self._cancel_requests.discard(task_id)
            if task_id in self._engine.snapshot():
                return self._engine.resume(task)
            self._engine.submit(task)
            return True

    def defer_for_external_input(self, task_id: str) -> bool:
        """Mark a running task as waiting for user input and release its slot."""
        engine = self._engine
        return False if engine is None else engine.defer_for_external_input(task_id)

    def pause_task(self, task_id: str) -> bool:
        """Pause a running task at its next callback checkpoint."""

        engine = self._engine
        return False if engine is None else engine.pause(task_id)

    def continue_task(self, task_id: str) -> bool:
        """Resume a running task previously paused by ``pause_task``."""

        engine = self._engine
        if engine is None:
            return False
        with self._lock:
            self._cancel_requests.discard(task_id)
        return engine.continue_task(task_id)

    def state(self, task_id: str) -> TaskState | None:
        """Return the current state, or ``None`` when the ID is unknown."""

        engine = self._engine
        return None if engine is None else engine.state(task_id)

    def set_max_workers(self, count: int) -> None:
        """Adjust global worker concurrency, persisting through an optional adapter."""

        if count < 1:
            raise ValueError("max_workers must be positive")
        self.max_workers = count
        engine = self._engine
        if engine is not None:
            engine.set_max_workers(count)
        setter = getattr(self.storage, "set_max_workers", None)
        if callable(setter):
            setter(count)

    def shutdown(self, *, wait: bool = True, timeout: float | None = None) -> bool:
        """Stop the scheduler and cooperatively cancel queued/running work."""

        with self._lock:
            self._stopped = True
            engine = self._engine
        return True if engine is None else engine.shutdown(wait=wait, timeout=timeout, cancel_pending=True)

    close = shutdown

    def __enter__(self) -> "Engine":
        return self.start()

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.shutdown(wait=True)

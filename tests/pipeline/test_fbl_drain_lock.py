"""Tests for cross-loop drain lock and semaphore safety in PipelineManager."""

from __future__ import annotations

import asyncio
import logging
import threading
import time
from functools import partial
from pathlib import Path
from typing import Any

import pytest

from haven_cli.daemon.provider_health import HealthDeps, provider_health_loop
from haven_cli.pipeline.context import PipelineContext
from haven_cli.pipeline.events import EventBus
from haven_cli.pipeline.manager import (
    PipelineManager,
    _CrossLoopAsyncLock,
    _CrossLoopAsyncSemaphore,
    _Waiter,
)
from haven_cli.pipeline.results import StepResult
from haven_cli.pipeline.step import PipelineStep
from haven_cli.services.retrievability_sink import Dish


class _DualDrainStep(PipelineStep):
    """Stub step exposing both FBL and retrievability-sink drains."""

    def __init__(
        self,
        *,
        fbl_hold: threading.Event | None = None,
        fbl_entered: threading.Event | None = None,
        sink_hold: threading.Event | None = None,
        sink_entered: threading.Event | None = None,
        fbl_descriptors: list[dict[str, Any]] | None = None,
        sink_dishes: list[Dish] | None = None,
        drain_delay: float = 0.01,
    ) -> None:
        super().__init__()
        self._mu = threading.Lock()
        self.fbl_hold = fbl_hold
        self.fbl_entered = fbl_entered
        self.sink_hold = sink_hold
        self.sink_entered = sink_entered
        self._fbl_descriptors = list(fbl_descriptors or [])
        self._sink_dishes = list(sink_dishes or [])
        self.drain_delay = drain_delay

        self.fbl_in_flight = 0
        self.fbl_max_in_flight = 0
        self.fbl_calls: list[bool] = []

        self.sink_in_flight = 0
        self.sink_max_in_flight = 0
        self.sink_calls: list[bool] = []

        self.step_in_flight = 0
        self.step_max_in_flight = 0
        self.processed: list[str] = []

    @property
    def name(self) -> str:
        return "dual_drain"

    async def drain_fbl_progress(
        self,
        *,
        include_topup: bool = True,
    ) -> list[dict[str, Any]]:
        with self._mu:
            self.fbl_in_flight += 1
            self.fbl_max_in_flight = max(self.fbl_max_in_flight, self.fbl_in_flight)
            first = len(self.fbl_calls) == 0
            self.fbl_calls.append(include_topup)
        try:
            if first and self.fbl_entered is not None:
                self.fbl_entered.set()
                while self.fbl_hold is not None and not self.fbl_hold.is_set():
                    await asyncio.sleep(0.01)
            elif self.drain_delay:
                await asyncio.sleep(self.drain_delay)
            with self._mu:
                descriptors = list(self._fbl_descriptors)
                self._fbl_descriptors.clear()
            return descriptors
        finally:
            with self._mu:
                self.fbl_in_flight -= 1

    async def drain_retrievability_sink(
        self,
        *,
        consume_failure_budget: bool = True,
    ) -> list[Dish]:
        with self._mu:
            self.sink_in_flight += 1
            self.sink_max_in_flight = max(self.sink_max_in_flight, self.sink_in_flight)
            first = len(self.sink_calls) == 0
            self.sink_calls.append(consume_failure_budget)
        try:
            if first and self.sink_entered is not None:
                self.sink_entered.set()
                while self.sink_hold is not None and not self.sink_hold.is_set():
                    await asyncio.sleep(0.01)
            elif self.drain_delay:
                await asyncio.sleep(self.drain_delay)
            with self._mu:
                dishes = list(self._sink_dishes)
                self._sink_dishes.clear()
            return dishes
        finally:
            with self._mu:
                self.sink_in_flight -= 1

    async def process(self, context: PipelineContext) -> StepResult:
        with self._mu:
            self.step_in_flight += 1
            self.step_max_in_flight = max(self.step_max_in_flight, self.step_in_flight)
        try:
            if self.drain_delay:
                await asyncio.sleep(self.drain_delay)
            with self._mu:
                self.processed.append(context.video_path)
            return StepResult.ok(self.name)
        finally:
            with self._mu:
                self.step_in_flight -= 1


def test_fbl_drain_cross_loop_contention_serializes_without_error() -> None:
    """Calling drain_fbl_and_requeue from Loop B while Loop A holds the lock
    (with an existing Loop A waiter) must not raise and must not block Loop B."""
    entered_a = threading.Event()
    release_a = threading.Event()
    b_unblocked = threading.Event()
    thread_b_errors: list[BaseException] = []
    heartbeat_ticks = 0

    step = _DualDrainStep(fbl_hold=release_a, fbl_entered=entered_a)
    manager = PipelineManager(max_concurrent=1, event_bus=EventBus())
    manager.register_step(step)

    def _run_thread_b() -> None:
        nonlocal heartbeat_ticks

        async def _loop_b() -> None:
            nonlocal heartbeat_ticks
            drain_task = asyncio.create_task(
                manager.drain_fbl_and_requeue(include_topup=True)
            )
            # Tick Loop B while Loop A still holds the lock to verify waiting
            # never blocks Loop B's event loop thread.
            for _ in range(5):
                await asyncio.sleep(0.01)
                heartbeat_ticks += 1
            assert not drain_task.done()
            b_unblocked.set()
            await drain_task

        try:
            asyncio.run(_loop_b())
        except BaseException as exc:
            thread_b_errors.append(exc)

    async def _loop_a() -> None:
        task_a1 = asyncio.create_task(
            manager.drain_fbl_and_requeue(include_topup=True)
        )
        thread = threading.Thread(target=_run_thread_b, daemon=True)
        try:
            deadline = time.monotonic() + 5.0
            while not entered_a.is_set():
                assert time.monotonic() < deadline
                await asyncio.sleep(0.005)

            # Queue a second waiter on Loop A so the lock is in the exact
            # [locked, waiters:1] state that triggered RuntimeError on
            # asyncio.Lock when a second loop contended.
            task_a2 = asyncio.create_task(
                manager.drain_fbl_and_requeue(include_topup=False)
            )
            await asyncio.sleep(0.01)

            thread.start()
            while not b_unblocked.is_set() and thread.is_alive():
                assert time.monotonic() < deadline
                await asyncio.sleep(0.01)
        finally:
            release_a.set()

        await asyncio.wait_for(asyncio.gather(task_a1, task_a2), timeout=5.0)
        await asyncio.to_thread(thread.join, 5.0)
        assert not thread.is_alive()

    asyncio.run(_loop_a())

    assert thread_b_errors == []
    assert heartbeat_ticks == 5
    assert step.fbl_max_in_flight == 1
    assert len(step.fbl_calls) == 3
    assert not manager._fbl_drain_lock.locked()


def test_sink_drain_cross_loop_contention_serializes_without_error() -> None:
    """Calling drain_retrievability_sink_and_requeue from Loop B while Loop A
    holds _sink_drain_lock must serialize cleanly without cross-loop errors."""
    entered_a = threading.Event()
    release_a = threading.Event()
    b_unblocked = threading.Event()
    thread_b_errors: list[BaseException] = []
    heartbeat_ticks = 0

    step = _DualDrainStep(sink_hold=release_a, sink_entered=entered_a)
    manager = PipelineManager(max_concurrent=1, event_bus=EventBus())
    manager.register_step(step)

    def _run_thread_b() -> None:
        nonlocal heartbeat_ticks

        async def _loop_b() -> None:
            nonlocal heartbeat_ticks
            drain_task = asyncio.create_task(
                manager.drain_retrievability_sink_and_requeue(
                    consume_failure_budget=False
                )
            )
            for _ in range(5):
                await asyncio.sleep(0.01)
                heartbeat_ticks += 1
            assert not drain_task.done()
            b_unblocked.set()
            await drain_task

        try:
            asyncio.run(_loop_b())
        except BaseException as exc:
            thread_b_errors.append(exc)

    async def _loop_a() -> None:
        task_a1 = asyncio.create_task(
            manager.drain_retrievability_sink_and_requeue(
                consume_failure_budget=True
            )
        )
        thread = threading.Thread(target=_run_thread_b, daemon=True)
        try:
            deadline = time.monotonic() + 5.0
            while not entered_a.is_set():
                assert time.monotonic() < deadline
                await asyncio.sleep(0.005)

            task_a2 = asyncio.create_task(
                manager.drain_retrievability_sink_and_requeue(
                    consume_failure_budget=True
                )
            )
            await asyncio.sleep(0.01)

            thread.start()
            while not b_unblocked.is_set() and thread.is_alive():
                assert time.monotonic() < deadline
                await asyncio.sleep(0.01)
        finally:
            release_a.set()

        await asyncio.wait_for(asyncio.gather(task_a1, task_a2), timeout=5.0)
        await asyncio.to_thread(thread.join, 5.0)
        assert not thread.is_alive()

    asyncio.run(_loop_a())

    assert thread_b_errors == []
    assert heartbeat_ticks == 5
    assert step.sink_max_in_flight == 1
    assert step.sink_calls == [True, True, False]
    assert not manager._sink_drain_lock.locked()


@pytest.mark.asyncio
async def test_fbl_drain_same_loop_single_flight(tmp_path: Path) -> None:
    """Same-loop health tick and kickoff FBL drains serialize and requeue once."""
    parked_file = tmp_path / "parked.mp4"
    parked_file.write_bytes(b"parked")
    current_file = tmp_path / "current.mp4"
    current_file.write_bytes(b"current")

    step = _DualDrainStep(
        fbl_descriptors=[
            {
                "file_sha256": "a" * 64,
                "source_path": str(parked_file),
                "state": "parked",
            }
        ],
        drain_delay=0.05,
    )
    manager = PipelineManager(max_concurrent=1, event_bus=EventBus())
    manager.register_step(step)

    await asyncio.gather(
        manager.drain_fbl_and_requeue(include_topup=True),
        manager.process(PipelineContext(source_path=current_file)),
    )

    assert step.fbl_max_in_flight == 1
    assert len(step.fbl_calls) == 2
    assert set(step.fbl_calls) == {True, False}
    assert step.processed.count(str(parked_file)) == 1
    assert step.processed.count(str(current_file)) == 1


def test_provider_health_loop_and_worker_thread_pipeline_no_cross_loop_error(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Reproduce daemon topology: provider_health_loop on Loop A contending
    with a scheduled job thread running PipelineManager.process() on Loop B."""
    caplog.set_level(logging.ERROR, logger="haven_cli.daemon.provider_health")

    parked_file = tmp_path / "parked.mp4"
    parked_file.write_bytes(b"parked")
    job_file = tmp_path / "job.mp4"
    job_file.write_bytes(b"job")

    entered_fbl = threading.Event()
    release_fbl = threading.Event()
    worker_errors: list[BaseException] = []

    step = _DualDrainStep(
        fbl_hold=release_fbl,
        fbl_entered=entered_fbl,
        fbl_descriptors=[
            {
                "file_sha256": "b" * 64,
                "source_path": str(parked_file),
                "state": "parked",
            }
        ],
        drain_delay=0.02,
    )
    manager = PipelineManager(max_concurrent=1, event_bus=EventBus())
    manager.register_step(step)

    def _worker_job() -> None:
        try:
            asyncio.run(manager.process(PipelineContext(source_path=job_file)))
        except BaseException as exc:
            worker_errors.append(exc)

    async def _daemon_loop() -> None:
        stop = asyncio.Event()
        deps = HealthDeps(
            lookup_latest=lambda: None,
            drain_retrievability_sink=partial(
                manager.drain_retrievability_sink_and_requeue,
                consume_failure_budget=False,
            ),
            drain_fbl=manager.drain_fbl_and_requeue,
        )
        health_task = asyncio.create_task(
            provider_health_loop(
                deps,
                interval_seconds=0.05,
                stop_event=stop,
                initial_delay=0.0,
            )
        )
        worker = threading.Thread(target=_worker_job, daemon=True)
        try:
            deadline = time.monotonic() + 5.0
            while not entered_fbl.is_set():
                assert time.monotonic() < deadline
                await asyncio.sleep(0.005)
            # Start worker thread while health loop holds _fbl_drain_lock.
            worker.start()
            await asyncio.sleep(0.05)
        finally:
            release_fbl.set()

        await asyncio.to_thread(worker.join, 5.0)
        assert not worker.is_alive()
        stop.set()
        await asyncio.wait_for(health_task, timeout=5.0)

    asyncio.run(_daemon_loop())

    assert worker_errors == []
    assert "FBL drain failed" not in caplog.text
    assert "Retrievability sink drain failed" not in caplog.text
    assert step.fbl_max_in_flight == 1
    assert step.sink_max_in_flight == 1
    assert step.step_max_in_flight == 1
    assert step.processed.count(str(parked_file)) == 1
    assert step.processed.count(str(job_file)) == 1


def test_cross_loop_lock_cancellation_does_not_leak_lock() -> None:
    """Cancelling a cross-loop waiter while waiting must leave the lock usable."""
    lock = _CrossLoopAsyncLock()
    b_cancelled = threading.Event()
    b_errors: list[BaseException] = []

    def _thread_b() -> None:
        async def _wait_and_timeout() -> None:
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(lock.acquire(), timeout=0.04)
            b_cancelled.set()

        try:
            asyncio.run(_wait_and_timeout())
        except BaseException as exc:
            b_errors.append(exc)

    async def _loop_a() -> None:
        thread = threading.Thread(target=_thread_b, daemon=True)
        async with lock:
            thread.start()
            deadline = time.monotonic() + 5.0
            while not b_cancelled.is_set() and thread.is_alive():
                assert time.monotonic() < deadline
                await asyncio.sleep(0.01)
        await asyncio.to_thread(thread.join, 5.0)
        assert not thread.is_alive()

    asyncio.run(_loop_a())
    assert b_errors == []
    assert not lock.locked()

    # Subsequent acquire on a brand-new loop succeeds immediately.
    async def _loop_c() -> None:
        async with lock:
            assert lock.locked()
        assert not lock.locked()

    asyncio.run(_loop_c())


def test_cross_loop_lock_cancellation_after_handoff_does_not_leak_lock() -> None:
    """If a waiter is cancelled after release() has already handed ownership to
    it (before it resumes), ownership must pass cleanly to the next waiter."""
    lock = _CrossLoopAsyncLock()

    async def _run() -> None:
        await lock.acquire()
        woke_second = False

        async def _first() -> None:
            async with lock:
                pass

        async def _second() -> None:
            nonlocal woke_second
            async with lock:
                woke_second = True

        t1 = asyncio.create_task(_first())
        t2 = asyncio.create_task(_second())
        # Let both tasks queue on lock._waiters.
        await asyncio.sleep(0.01)

        # Hand ownership to t1, then cancel t1 immediately before _wake runs.
        lock.release()
        t1.cancel()
        with pytest.raises(asyncio.CancelledError):
            await t1

        await asyncio.wait_for(t2, timeout=2.0)
        assert woke_second is True
        assert not lock.locked()

    asyncio.run(_run())


def test_cross_loop_lock_closed_waiter_loop_does_not_leak_lock() -> None:
    """If a waiter's loop closes before release(), release() must skip it and
    either wake the next live waiter or unlock cleanly."""
    lock = _CrossLoopAsyncLock()

    async def _run() -> None:
        await lock.acquire()
        dead_loop = asyncio.new_event_loop()
        # Simulate a waiter whose loop was closed before release() ran.
        dead_waiter = _Waiter(dead_loop, dead_loop.create_future())
        dead_loop.close()
        with lock._mu:
            lock._waiters.append(dead_waiter)

        # Queue a healthy waiter on the current running loop behind it.
        woke = False

        async def _healthy_waiter() -> None:
            nonlocal woke
            async with lock:
                woke = True

        task = asyncio.create_task(_healthy_waiter())
        await asyncio.sleep(0.01)
        lock.release()
        await asyncio.wait_for(task, timeout=2.0)
        assert woke is True
        assert not lock.locked()

    asyncio.run(_run())


def test_cross_loop_lock_release_vs_cancel_and_loop_close_no_double_release() -> None:
    """If a handed-off waiter is cancelled (setting released=True and calling
    release()) and its loop closes before the original release() checks the
    loop, the original release() must NOT double-release."""

    class _ClosingLoop:
        """Loop double whose is_closed() simulates concurrent cancel+release."""

        def __init__(
            self,
            target: _CrossLoopAsyncSemaphore,
            waiter_ref: list[_Waiter],
            *,
            reacquire: bool = False,
        ) -> None:
            self._target = target
            self._waiter_ref = waiter_ref
            self._reacquire = reacquire

        def is_closed(self) -> bool:
            waiter = self._waiter_ref[0]
            assert waiter.handed_off is True
            with self._target._mu:
                assert waiter.released is False
                waiter.released = True
            self._target.release()
            if self._reacquire:
                with self._target._mu:
                    assert self._target._value == 1
                    self._target._value = 0
            return True

    async def _run() -> None:
        # 1. Strict mutex (unlocked after cancel): must not raise spurious
        #    "Lock is not acquired." and must leave _value == 1.
        lock = _CrossLoopAsyncLock()
        await lock.acquire()
        waiter_ref: list[_Waiter] = []
        fake_loop: Any = _ClosingLoop(lock, waiter_ref)
        waiter = _Waiter(fake_loop, asyncio.get_running_loop().create_future())
        waiter_ref.append(waiter)
        with lock._mu:
            lock._waiters.append(waiter)

        lock.release()
        assert not lock.locked()
        assert lock._value == 1

        # 2. Strict mutex (immediately re-acquired by another holder): must
        #    not break mutual exclusion by unlocking the new holder.
        lock2 = _CrossLoopAsyncLock()
        await lock2.acquire()
        waiter_ref2: list[_Waiter] = []
        fake_loop2: Any = _ClosingLoop(lock2, waiter_ref2, reacquire=True)
        waiter2 = _Waiter(fake_loop2, asyncio.get_running_loop().create_future())
        waiter_ref2.append(waiter2)
        with lock2._mu:
            lock2._waiters.append(waiter2)

        lock2.release()
        assert lock2.locked()
        assert lock2._value == 0
        lock2.release()
        assert not lock2.locked()

        # 3. Semaphore: _value must stay 1 (must not inflate to 2).
        sem = _CrossLoopAsyncSemaphore(1)
        await sem.acquire()
        sem_waiter_ref: list[_Waiter] = []
        sem_fake_loop: Any = _ClosingLoop(sem, sem_waiter_ref)
        sem_waiter = _Waiter(
            sem_fake_loop, asyncio.get_running_loop().create_future()
        )
        sem_waiter_ref.append(sem_waiter)
        with sem._mu:
            sem._waiters.append(sem_waiter)

        sem.release()
        assert not sem.locked()
        assert sem._value == 1

    asyncio.run(_run())


def test_cross_loop_lock_and_semaphore_contracts() -> None:
    """Strict mutex rejects double-release; semaphore rejects negative init."""
    lock = _CrossLoopAsyncLock()
    with pytest.raises(RuntimeError, match="Lock is not acquired"):
        lock.release()

    with pytest.raises(ValueError):
        _CrossLoopAsyncSemaphore(-1)

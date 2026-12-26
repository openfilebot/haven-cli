"""Pipeline manager for orchestrating step execution.

The PipelineManager is responsible for:
- Registering and ordering pipeline steps
- Executing steps sequentially for a single video
- Managing parallel execution across multiple videos
- Coordinating with the event bus
- Collecting and aggregating results
"""

import asyncio
import contextlib
import logging
import os
import threading
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Type

logger = logging.getLogger(__name__)

from haven_cli.pipeline.context import BatchContext, PipelineContext
from haven_cli.pipeline.events import Event, EventBus, EventType, get_event_bus
from haven_cli.pipeline.results import PipelineResult, StepResult, StepStatus
from haven_cli.pipeline.step import PipelineStep


class _Waiter:
    """One suspended cross-loop waiter for a lock or semaphore."""

    __slots__ = ("loop", "future", "handed_off", "cancelled", "released")

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        future: asyncio.Future[None],
    ) -> None:
        self.loop = loop
        self.future = future
        self.handed_off = False
        self.cancelled = False
        self.released = False


class _CrossLoopAsyncSemaphore:
    """An asyncio-compatible semaphore safe across event loops and threads.

    Unlike ``asyncio.Semaphore`` / ``asyncio.Lock``, which bind lazily to a
    single event loop and raise ``RuntimeError: ... is bound to a different
    event loop`` when contended from another loop (e.g., daemon provider-health
    loop vs APScheduler worker-thread job loops), each waiter here creates its
    ``Future`` on its own running loop and is woken via
    ``loop.call_soon_threadsafe``.

    The internal ``threading.Lock`` is only held for O(1) bookkeeping and never
    across an ``await``, so no event loop thread is ever blocked waiting on
    another loop's async work.
    """

    def __init__(self, value: int = 1) -> None:
        if value < 0:
            raise ValueError("Semaphore initial value must be >= 0")
        self._value = value
        self._mu = threading.Lock()
        self._waiters: deque[_Waiter] = deque()

    def locked(self) -> bool:
        """Return True if a permit cannot be acquired immediately."""
        with self._mu:
            return self._value == 0

    async def acquire(self) -> bool:
        """Acquire a permit without binding to a single event loop."""
        loop = asyncio.get_running_loop()
        with self._mu:
            if self._value > 0:
                self._value -= 1
                return True
            waiter = _Waiter(loop, loop.create_future())
            self._waiters.append(waiter)

        try:
            await waiter.future
            return True
        except BaseException:
            need_release = False
            with self._mu:
                if not waiter.handed_off:
                    waiter.cancelled = True
                    with contextlib.suppress(ValueError):
                        self._waiters.remove(waiter)
                elif not waiter.released:
                    waiter.released = True
                    need_release = True
            if need_release:
                self.release()
            raise

    def _wake(self, waiter: _Waiter) -> None:
        """Resolve a handed-off waiter on its own event loop."""
        need_release = False
        with self._mu:
            if waiter.released:
                return
            if waiter.future.done():
                # Cancelled before _wake ran; pass the permit onward.
                waiter.released = True
                need_release = True
            else:
                waiter.future.set_result(None)
        if need_release:
            self.release()

    def _check_releasable(self) -> None:
        """Subclass hook called under ``self._mu`` before releasing."""

    def release(self) -> None:
        """Release a permit, waking the next live waiter on its own loop."""
        while True:
            with self._mu:
                self._check_releasable()
                while self._waiters:
                    waiter = self._waiters.popleft()
                    if waiter.cancelled:
                        continue
                    waiter.handed_off = True
                    break
                else:
                    self._value += 1
                    return

            try:
                if waiter.loop.is_closed():
                    raise RuntimeError("Event loop is closed")
                try:
                    running = asyncio.get_running_loop()
                except RuntimeError:
                    running = None
                if waiter.loop is running:
                    waiter.loop.call_soon(self._wake, waiter)
                else:
                    waiter.loop.call_soon_threadsafe(self._wake, waiter)
                return
            except RuntimeError:
                # Waiter's loop closed before we could wake it. If acquire()'s
                # cancellation handler already released the permit on its
                # behalf, do not double-release.
                with self._mu:
                    if waiter.released:
                        return
                    waiter.released = True
                continue

    async def __aenter__(self) -> None:
        await self.acquire()

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.release()

    def __repr__(self) -> str:
        with self._mu:
            state = "locked" if self._value == 0 else f"unlocked,value:{self._value}"
            waiters = len(self._waiters)
        return f"<{type(self).__name__} [{state}, waiters:{waiters}]>"


class _CrossLoopAsyncLock(_CrossLoopAsyncSemaphore):
    """Loop- and thread-safe async mutex (strict 0/1 permit)."""

    def __init__(self) -> None:
        super().__init__(1)

    def _check_releasable(self) -> None:
        if self._value > 0:
            raise RuntimeError("Lock is not acquired.")


class PipelineManager:
    """Orchestrates pipeline step execution with parallel processing support.
    
    The PipelineManager coordinates the execution of pipeline steps for
    video processing. It supports:
    
    - Sequential step execution within a single video pipeline
    - Parallel execution across multiple videos
    - Configurable concurrency limits
    - Event emission for pipeline lifecycle
    - Result aggregation and error handling
    
    Example:
        manager = PipelineManager(max_concurrent=4)
        
        # Register steps in order
        manager.register_step(IngestStep())
        manager.register_step(AnalyzeStep())
        manager.register_step(EncryptStep())
        manager.register_step(UploadStep())
        manager.register_step(SyncStep())
        
        # Process a single video
        context = PipelineContext(source_path="/path/to/video.mp4")
        result = await manager.process(context)
        
        # Process multiple videos in parallel
        contexts = [PipelineContext(source_path=p) for p in video_paths]
        results = await manager.process_batch(contexts)
    """
    
    def __init__(
        self,
        max_concurrent: int = 1,
        event_bus: Optional[EventBus] = None,
        config: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Initialize the pipeline manager.
        
        Args:
            max_concurrent: Maximum number of concurrent pipeline executions
            event_bus: Event bus for publishing events (uses default if None)
            config: Pipeline configuration
        """
        self._steps: List[PipelineStep] = []
        self._max_concurrent = max_concurrent
        self._event_bus = event_bus or get_event_bus()
        self._config = config or {}
        # Cross-loop async primitives: daemon provider_health_loop calls
        # drains on the main event loop while APScheduler job threads run
        # PipelineManager.process() on worker-thread event loops. Plain
        # asyncio.Lock / asyncio.Semaphore bind lazily to one loop and
        # raise "is bound to a different event loop" under contention.
        self._semaphore = _CrossLoopAsyncSemaphore(max_concurrent)
        self._active_pipelines: Dict[str, PipelineContext] = {}
        # Retrievability sink drain, bound when a step that owns a sink
        # (UploadStep) is registered. Drained at every pipeline kickoff
        # and on the daemon provider-health tick, always through
        # drain_retrievability_sink_and_requeue() so the two paths
        # cannot race over the (lock-free) sink.
        self._sink_drain: Optional[Any] = None
        self._sink_drain_lock = _CrossLoopAsyncLock()
        # FBL progress drain, bound the same way (UploadStep owns the
        # store). Single-flighted under its own lock; requeued runs
        # carry _fbl_requeue so process() does not drain again.
        self._fbl_drain: Optional[Any] = None
        self._fbl_drain_lock = _CrossLoopAsyncLock()
    
    @property
    def steps(self) -> List[PipelineStep]:
        """Get the registered pipeline steps in execution order."""
        return self._steps.copy()
    
    @property
    def step_names(self) -> List[str]:
        """Get the names of registered steps in execution order."""
        return [step.name for step in self._steps]
    
    def register_step(self, step: PipelineStep) -> "PipelineManager":
        """Register a pipeline step.
        
        Steps are executed in the order they are registered.
        
        Args:
            step: The pipeline step to register
            
        Returns:
            Self for method chaining
        """
        self._steps.append(step)
        drain = getattr(step, "drain_retrievability_sink", None)
        if callable(drain):
            self._sink_drain = drain
        fbl_drain = getattr(step, "drain_fbl_progress", None)
        if callable(fbl_drain):
            self._fbl_drain = fbl_drain
        return self

    def register_steps(self, *steps: PipelineStep) -> "PipelineManager":
        """Register multiple pipeline steps at once.
        
        Args:
            *steps: Pipeline steps to register in order
            
        Returns:
            Self for method chaining
        """
        for step in steps:
            self.register_step(step)
        return self
    
    def clear_steps(self) -> None:
        """Remove all registered steps."""
        self._steps.clear()

    async def drain_retrievability_sink_and_requeue(
        self,
        *,
        exclude_video_path: str | None = None,
        base_options: dict[str, Any] | None = None,
        consume_failure_budget: bool = True,
    ) -> list[Any]:
        """Drain the retrievability sink once and requeue flipped dishes.

        Single-flight: the drain and the requeues it triggers run
        under ``_sink_drain_lock``, so a provider-health tick drain
        and a pipeline-kickoff drain cannot interleave over the sink
        (which has no lock of its own) and double-consume a dish.
        Requeued pipelines carry ``_sink_requeue`` in their options,
        so ``process()`` does not call this helper again for them
        (which would recurse -- and deadlock on the lock).

        Args:
            exclude_video_path: A flipped dish for this path is not
                requeued. At kickoff this is the triggering context's
                own path: that run's ingest finds the dedup proofs
                itself. Tick drains pass None (no triggering job).
            base_options: Options inherited by requeued contexts
                (the triggering context's options at kickoff).
            consume_failure_budget: When False (provider-health tick
                drains), a definitive not-retrievable verdict does not
                consume the dish's failure budget. Kickoff drains pass
                True explicitly, the only budget-consuming path.

        Returns:
            The flipped dishes that were actually requeued.
        """
        if self._sink_drain is None:
            return []
        async with self._sink_drain_lock:
            try:
                flipped = await self._sink_drain(
                    consume_failure_budget=consume_failure_budget)
            except Exception as exc:  # sink must never block a real job
                logger.warning("Retrievability sink drain failed: %s", exc)
                flipped = []
            requeued: list[Any] = []
            for dish in flipped or []:
                dish_path = getattr(dish, "video_path", None)
                if not dish_path or dish_path == exclude_video_path:
                    continue
                if not os.path.exists(dish_path):
                    logger.warning(
                        "Sink requeue skipped, source gone: %s", dish_path)
                    continue
                logger.info(
                    "Sink requeue: piece=%s path=%s",
                    getattr(dish, "piece_cid", "?"), dish_path)
                await self.process(PipelineContext(
                    source_path=Path(dish_path),
                    options={**(base_options or {}), "_sink_requeue": True},
                ))
                requeued.append(dish)
            return requeued

    async def drain_fbl_and_requeue(
        self,
        *,
        exclude_source_path: str | None = None,
        base_options: dict[str, Any] | None = None,
        include_topup: bool = True,
    ) -> list[dict[str, Any]]:
        """Drain FBL progress once and requeue resumable uploads.

        Mirrors ``drain_retrievability_sink_and_requeue``: single-flight
        under ``_fbl_drain_lock`` so a health-tick drain and a kickoff
        drain cannot interleave; requeued pipelines carry both
        ``_fbl_requeue`` and ``_sink_requeue`` so neither drain recurses
        from them. A descriptor for the triggering context's own path
        is skipped (that run resumes the checkpoint itself). The drain
        itself re-probes pending-verification leaves and tops up leaf
        copies; requeueing only restarts the ordinary pipeline, whose
        upload step resumes at the first missing leaf. Never raises.
        """
        if self._fbl_drain is None:
            return []
        async with self._fbl_drain_lock:
            try:
                descriptors = await self._fbl_drain(
                    include_topup=include_topup)
            except TypeError:
                # Step drains predating the include_topup knob.
                descriptors = await self._fbl_drain()
            except Exception as exc:  # drain must never block a real job
                logger.warning("FBL drain failed: %s", exc)
                descriptors = []
            requeued: list[dict[str, Any]] = []
            for desc in descriptors or []:
                if not isinstance(desc, dict):
                    continue
                # Completed (root_cid finalized) and abandoned checkpoints are
                # terminal and must never be requeued (top-up only for completed).
                state = desc.get("state")
                if state in ("completed", "abandoned"):
                    logger.debug(
                        "FBL requeue skipped terminal checkpoint: file=%s state=%s",
                        str(desc.get("file_sha256", "?"))[:12], state)
                    continue
                path = desc.get("source_path")
                if not path or path == exclude_source_path:
                    continue
                ciphertext_path = desc.get("ciphertext_path")
                has_ciphertext = bool(
                    ciphertext_path and os.path.exists(ciphertext_path)
                )
                has_default_encrypted = os.path.exists(f"{path}.encrypted")
                if (
                    not os.path.exists(path)
                    and not has_ciphertext
                    and not has_default_encrypted
                ):
                    logger.warning(
                        "FBL requeue skipped, source gone: %s", path)
                    continue
                requeue_options: dict[str, Any] = {
                    **(base_options or {}),
                    "_fbl_requeue": True,
                    "_sink_requeue": True,
                    "_fbl_resume": dict(desc),
                }
                if desc.get("encrypted") is True or has_ciphertext:
                    requeue_options.setdefault("encrypt", True)
                elif desc.get("encrypted") is False:
                    requeue_options["encrypt"] = False
                logger.info(
                    "FBL requeue (resuming checkpoint): file=%s path=%s "
                    "ciphertext=%s state=%s",
                    str(desc.get("file_sha256", "?"))[:12], path,
                    ciphertext_path or "(unencrypted)", state)
                requeue_ctx = PipelineContext(
                    source_path=Path(path),
                    options=requeue_options,
                )
                if desc.get("video_id") is not None:
                    requeue_ctx.video_id = desc["video_id"]
                await self.process(requeue_ctx)
                requeued.append(desc)
            return requeued

    async def process(self, context: PipelineContext) -> PipelineResult:
        """Process a single video through the pipeline.
        
        Executes all registered steps sequentially for the given context.
        Steps may be skipped based on their conditions.
        
        Args:
            context: The pipeline context with video information
            
        Returns:
            PipelineResult with aggregated step results
        """
        # Kitchen sink: a new job kicking off drains the retrievability
        # sink once. A dish that flipped is already persisted, so a
        # requeued pipeline for it dedup-skips encrypt/upload/cleanup
        # and runs only sync; a flipped dish for *this* context needs no
        # requeue -- this run's own ingest will find the dedup proofs.
        # Requeued runs carry ``_sink_requeue`` so they do not drain
        # again (which would recurse).
        if not context.options.get("_sink_requeue"):
            await self.drain_retrievability_sink_and_requeue(
                exclude_video_path=context.video_path,
                base_options=context.options,
                consume_failure_budget=True,
            )
        # FBL twin of the sink drain: parked/resumable FBL uploads are
        # re-probed, topped up, and requeued through the ordinary
        # pipeline path (whose upload step resumes at the first missing
        # leaf). Requeued runs carry _fbl_requeue + _sink_requeue, so
        # neither drain recurses from them.
        if not context.options.get("_fbl_requeue"):
            await self.drain_fbl_and_requeue(
                exclude_source_path=context.video_path,
                base_options=context.options,
                include_topup=False,
            )

        started_at = datetime.now(timezone.utc)
        step_results: List[StepResult] = []

        # Track active pipeline
        pipeline_id = str(context.context_id)
        self._active_pipelines[pipeline_id] = context

        # Gate concurrent pipelines. Daemon enqueues detached tasks per file
        # via create_task; without this the semaphore never applied (only
        # process_batch used it), so N files hashed/DB-wrote concurrently
        # and ingest DB commits failed with SQLite lock contention that was
        # then swallowed, leaving video_id=None for every file.
        await self._semaphore.acquire()
        try:
            # Emit pipeline started event.
            #
            # ``video_id`` is REQUIRED by event consumers (see
            # tests/pipeline/test_event_payload_contract.py).
            # ``context.video_id`` may legitimately be ``None`` on the
            # very first run (before ingest assigns one), so we forward it
            # as-is — downstream handlers tolerate ``None`` by no-op'ing.
            await self._emit_event(EventType.PIPELINE_STARTED, context, {
                "video_id": context.video_id,
                "video_path": context.video_path,
                "steps": self.step_names,
            })
            
            # Execute each step sequentially
            for step in self._steps:
                result = await step.execute(context)
                step_results.append(result)
                
                # Stop pipeline on fatal error
                if result.failed and result.error:
                    from haven_cli.pipeline.results import ErrorCategory
                    if result.error.category == ErrorCategory.FATAL:
                        break
            
            # Build pipeline result
            pipeline_result = PipelineResult.from_steps(
                step_results,
                video_path=context.video_path,
                started_at=started_at,
            )
            
            # Emit completion event.  ``video_id`` is REQUIRED by event
            # consumers (see tests/pipeline/test_event_payload_contract.py).
            if pipeline_result.success:
                await self._emit_event(EventType.PIPELINE_COMPLETE, context, {
                    "video_id": context.video_id,
                    "video_path": context.video_path,
                    "cid": pipeline_result.final_cid,
                    "duration_ms": pipeline_result.total_duration_ms,
                })
            else:
                await self._emit_event(EventType.PIPELINE_FAILED, context, {
                    "video_id": context.video_id,
                    "video_path": context.video_path,
                    "error": pipeline_result.error,
                    "failed_steps": [r.step_name for r in pipeline_result.failed_steps],
                })
            
            return pipeline_result

        finally:
            self._semaphore.release()
            # Remove from active pipelines
            self._active_pipelines.pop(pipeline_id, None)
    
    async def process_batch(
        self,
        contexts: List[PipelineContext],
    ) -> List[PipelineResult]:
        """Process multiple videos in parallel.
        
        Executes pipelines concurrently up to the max_concurrent limit.
        Each video's pipeline runs sequentially, but multiple videos
        are processed in parallel.
        
        Args:
            contexts: List of pipeline contexts to process
            
        Returns:
            List of PipelineResults in the same order as input contexts
        """
        async def process_with_semaphore(ctx: PipelineContext) -> PipelineResult:
            async with self._semaphore:
                return await self.process(ctx)
        
        # Process all contexts concurrently with semaphore limiting
        results = await asyncio.gather(
            *[process_with_semaphore(ctx) for ctx in contexts],
            return_exceptions=True,
        )
        
        # Convert exceptions to failed results
        processed_results: List[PipelineResult] = []
        for i, result in enumerate(results):
            if isinstance(result, Exception):
                processed_results.append(PipelineResult(
                    success=False,
                    video_path=contexts[i].video_path,
                    error=str(result),
                ))
            else:
                processed_results.append(result)
        
        return processed_results
    
    async def process_batch_context(
        self,
        batch: BatchContext,
    ) -> List[PipelineResult]:
        """Process a batch context with multiple videos.
        
        Args:
            batch: BatchContext containing multiple pipeline contexts
            
        Returns:
            List of PipelineResults
        """
        return await self.process_batch(batch.contexts)
    
    @property
    def active_count(self) -> int:
        """Get the number of currently active pipelines."""
        return len(self._active_pipelines)
    
    @property
    def active_pipelines(self) -> List[PipelineContext]:
        """Get list of currently active pipeline contexts."""
        return list(self._active_pipelines.values())
    
    async def cancel(self, context_id: str) -> bool:
        """Cancel an active pipeline.
        
        Note: This is a placeholder for cancellation support.
        Full implementation requires cooperative cancellation in steps.
        
        Args:
            context_id: The context ID of the pipeline to cancel
            
        Returns:
            True if pipeline was found and cancellation initiated
        """
        if context_id in self._active_pipelines:
            context = self._active_pipelines[context_id]
            
            await self._emit_event(EventType.PIPELINE_CANCELLED, context, {
                "video_path": context.video_path,
            })
            
            # TODO: Implement cooperative cancellation
            return True
        
        return False
    
    async def _emit_event(
        self,
        event_type: EventType,
        context: PipelineContext,
        payload: Dict[str, Any],
    ) -> None:
        """Emit an event to the event bus."""
        event = Event(
            event_type=event_type,
            payload=payload,
            correlation_id=context.correlation_id,
            source="pipeline_manager",
        )
        await self._event_bus.publish(event)


class PipelineBuilder:
    """Builder for constructing pipeline configurations.
    
    Provides a fluent interface for building pipelines with
    common configurations.
    
    Example:
        pipeline = (
            PipelineBuilder()
            .with_ingest()
            .with_analysis(enabled=True)
            .with_encryption(enabled=False)
            .with_upload()
            .with_sync(enabled=True)
            .build()
        )
    """
    
    def __init__(self) -> None:
        """Initialize the pipeline builder."""
        self._steps: List[PipelineStep] = []
        self._config: Dict[str, Any] = {}
        self._max_concurrent: int = 1
    
    def with_max_concurrent(self, max_concurrent: int) -> "PipelineBuilder":
        """Set maximum concurrent pipelines.
        
        Args:
            max_concurrent: Maximum concurrent executions
            
        Returns:
            Self for method chaining
        """
        self._max_concurrent = max_concurrent
        return self
    
    def with_config(self, config: Dict[str, Any]) -> "PipelineBuilder":
        """Set pipeline configuration.
        
        Args:
            config: Configuration dictionary
            
        Returns:
            Self for method chaining
        """
        self._config.update(config)
        return self
    
    def with_step(self, step: PipelineStep) -> "PipelineBuilder":
        """Add a custom step to the pipeline.
        
        Args:
            step: The pipeline step to add
            
        Returns:
            Self for method chaining
        """
        self._steps.append(step)
        return self
    
    def with_ingest(self) -> "PipelineBuilder":
        """Add the ingest step to the pipeline.
        
        Returns:
            Self for method chaining
        """
        from haven_cli.pipeline.steps.ingest_step import IngestStep
        self._steps.append(IngestStep(config=self._config))
        return self
    
    def with_analysis(self, enabled: bool = True) -> "PipelineBuilder":
        """Add the analysis step to the pipeline.
        
        Args:
            enabled: Whether analysis is enabled by default
            
        Returns:
            Self for method chaining
        """
        from haven_cli.pipeline.steps.analyze_step import AnalyzeStep
        step_config = {**self._config, "vlm_enabled": enabled}
        self._steps.append(AnalyzeStep(config=step_config))
        return self
    
    def with_encryption(self, enabled: bool = False) -> "PipelineBuilder":
        """Add the encryption step to the pipeline.
        
        Args:
            enabled: Whether encryption is enabled by default
            
        Returns:
            Self for method chaining
        """
        from haven_cli.pipeline.steps.encrypt_step import EncryptStep
        step_config = {**self._config, "encrypt": enabled}
        self._steps.append(EncryptStep(config=step_config))
        return self
    
    def with_upload(self) -> "PipelineBuilder":
        """Add the upload step to the pipeline.
        
        Returns:
            Self for method chaining
        """
        from haven_cli.pipeline.steps.upload_step import UploadStep
        self._steps.append(UploadStep(config=self._config))
        return self
    
    def with_sync(self, enabled: bool = True) -> "PipelineBuilder":
        """Add the sync step to the pipeline.
        
        Args:
            enabled: Whether Arkiv sync is enabled by default
            
        Returns:
            Self for method chaining
        """
        from haven_cli.pipeline.steps.sync_step import SyncStep
        step_config = {**self._config, "arkiv_sync_enabled": enabled}
        self._steps.append(SyncStep(config=step_config))
        return self
    
    def with_source_cleanup(self, enabled: bool = False) -> "PipelineBuilder":
        """Add the final source-cleanup step (after sync)."""
        from haven_cli.pipeline.steps.source_cleanup_step import SourceCleanupStep
        step_config = {**self._config, "source_cleanup_enabled": enabled}
        self._steps.append(SourceCleanupStep(config=step_config))
        return self

    def with_cleanup(self, enabled: bool = False) -> "PipelineBuilder":
        """Add the cleanup step to the pipeline.
        
        The cleanup step removes local files after successful upload:
        - Original video file
        - Encrypted video file (if encryption was enabled)
        - Encryption metadata file (if encryption was enabled)
        
        Args:
            enabled: Whether cleanup is enabled by default (default: False for safety)
            
        Returns:
            Self for method chaining
        """
        from haven_cli.pipeline.steps.cleanup_step import CleanupStep
        step_config = {**self._config, "cleanup_enabled": enabled}
        self._steps.append(CleanupStep(config=step_config))
        return self
    
    def with_default_steps(self) -> "PipelineBuilder":
        """Add all default pipeline steps.
        
        Adds: ingest → analyze → encrypt → upload → cleanup → sync → source_cleanup
        
        Returns:
            Self for method chaining
        """
        return (
            self
            .with_ingest()
            .with_analysis()
            .with_encryption()
            .with_upload()
            .with_cleanup()
            .with_sync()
            .with_source_cleanup()
        )
    
    def with_upload_phase_steps(
        self, cleanup_enabled: bool = False
    ) -> "PipelineBuilder":
        """Add upload-phase-only steps (no sync).

        Registers: ingest → analyze → encrypt → upload → cleanup
        Sync is handled by BatchSyncProcessor via FlushQueue.

        Args:
            cleanup_enabled: Forwarded to the cleanup step; callers must
                pass the configured value explicitly -- the previous
                no-arg call silently dropped ``cleanup_enabled=True``.

        Returns:
            Self for method chaining
        """
        return (
            self
            .with_ingest()
            .with_analysis()
            .with_encryption()
            .with_upload()
            .with_cleanup(enabled=cleanup_enabled)
        )
    
    def build(self) -> PipelineManager:
        """Build the pipeline manager with configured steps.
        
        Returns:
            Configured PipelineManager instance
        """
        manager = PipelineManager(
            max_concurrent=self._max_concurrent,
            config=self._config,
        )
        
        for step in self._steps:
            manager.register_step(step)
        
        return manager


def create_default_pipeline(
    max_concurrent: int = 1,
    config: Optional[Dict[str, Any]] = None,
) -> PipelineManager:
    """Create a pipeline manager with default steps.
    
    Convenience function for creating a standard pipeline with
    all processing steps. Steps are enabled/disabled based on config.
    
    Pipeline config keys (all in 'pipeline' section):
        - vlm_enabled: Enable VLM analysis (default: False)
        - encryption_enabled: Enable encryption (default: False)
        - upload_enabled: Enable Filecoin upload (default: True)
        - arkiv_sync_enabled: Enable Arkiv sync (default: False)
        - cleanup_enabled: Enable cleanup after upload (default: False)
    
    Args:
        max_concurrent: Maximum concurrent pipeline executions
        config: Optional configuration dictionary
        
    Returns:
        Configured PipelineManager with default steps
    """
    builder = PipelineBuilder().with_max_concurrent(max_concurrent)
    
    if config:
        # Add computed blockchain network values to config for pipeline steps
        # These are derived from blockchain config and passed to steps for convenience
        blockchain_config = config.get("blockchain")
        if blockchain_config:
            filecoin_mode = blockchain_config.effective_filecoin_network_mode
            arkiv_mode = blockchain_config.effective_arkiv_network_mode
            config = {
                **config,
                "network_mode": filecoin_mode,
                "filecoin_network_mode": filecoin_mode,
                "arkiv_network_mode": arkiv_mode,
                "filecoin_rpc_url": blockchain_config.get_filecoin_rpc_url(),
                "arkiv_rpc_url": blockchain_config.get_arkiv_rpc_url(),
            }
        builder.with_config(config)
    
    # Always include ingest step
    builder.with_ingest()
    
    # Get pipeline config - could be nested under 'pipeline' or flat
    pipeline_config = config.get("pipeline", None) if config else None
    
    # Helper to get config value from PipelineConfig object or dict
    def get_config_value(name, default):
        if pipeline_config is None:
            return default
        return getattr(pipeline_config, name, default)
    
    # Check flags from context options (CLI flags) or config file
    # CLI flags take precedence if they're in context options
    vlm_enabled = get_config_value("vlm_enabled", False)
    encryption_enabled = get_config_value("encryption_enabled", True)
    upload_enabled = get_config_value("upload_enabled", True)
    sync_enabled = get_config_value("sync_enabled", False) or get_config_value("arkiv_sync_enabled", False)
    cleanup_enabled = get_config_value("cleanup_enabled", False)
    
    # Add steps based on configuration
    builder.with_analysis(enabled=vlm_enabled)
    builder.with_encryption(enabled=encryption_enabled)
    builder.with_upload() if upload_enabled else None  # Upload step is always added but can be skipped via context
    builder.with_cleanup(enabled=cleanup_enabled)
    builder.with_sync(enabled=sync_enabled)
    builder.with_source_cleanup(enabled=get_config_value("source_cleanup_enabled", False))
    return builder.build()


def create_batched_pipeline(
    max_concurrent: int = 1,
    batch_size: int = 10,
    flush_timeout: Optional[float] = None,
    max_pending: Optional[int] = None,
    config: Optional[Dict[str, Any]] = None,
) -> tuple["PipelineManager", "BatchAccumulator", "FlushQueue"]:
    """Create a pipeline with batched background sync.

    Args:
        max_concurrent: Max concurrent upload-phase pipelines.
        batch_size: How many contexts to accumulate before a flush.
        flush_timeout: Seconds to wait before flushing a partial batch.
            Defaults to ``BatchAccumulator``'s default
            (``BATCH_FLUSH_TIMEOUT_SECONDS`` = 18000.0). Phase 4 wires this
            through from ``PipelineConfig.batch_sync_flush_timeout``; the
            previous implementation silently ignored the user's config.
        max_pending: Advisory backpressure threshold — when buffered count
            reaches this, ``accumulator.has_backpressure`` becomes True.
            Defaults to ``BatchAccumulator``'s default (50). Phase 4 wires
            this through from ``PipelineConfig.batch_sync_max_pending``.
        config: Pipeline configuration dict.

    Returns:
        - PipelineManager configured for upload-phase only
        - BatchAccumulator for collecting completed contexts
        - FlushQueue running BatchSyncProcessor in background
    """
    from haven_cli.pipeline.batch_accumulator import BatchAccumulator
    from haven_cli.pipeline.batch_sync import BatchSyncProcessor
    from haven_cli.pipeline.flush_queue import FlushQueue
    from haven_cli.services.arkiv_sync import ArkivSyncConfig, build_arkiv_config

    builder = PipelineBuilder().with_max_concurrent(max_concurrent)
    if config:
        builder.with_config(config)
    # cleanup_enabled may live on a PipelineConfig object (nested under
    # "pipeline" or flat in the builder config) or in a plain dict.
    _cleanup_cfg = config.get("pipeline", config) if config else None
    if _cleanup_cfg is None:
        cleanup_enabled = False
    elif isinstance(_cleanup_cfg, dict):
        cleanup_enabled = bool(_cleanup_cfg.get("cleanup_enabled", False))
    else:
        cleanup_enabled = bool(getattr(_cleanup_cfg, "cleanup_enabled", False))
    if config and config.get("cleanup_enabled") is not None:
        cleanup_enabled = bool(config["cleanup_enabled"])
    builder.with_upload_phase_steps(cleanup_enabled=cleanup_enabled)
    manager = builder.build()

    # Build accumulator kwargs lazily so we keep BatchAccumulator's own
    # defaults when callers pass None — this preserves the contract that
    # passing the new parameters is opt-in. Phase 4: callers in
    # daemon/service.py and cli/jobs.py pass these from config; older
    # callers (none in-tree, but external integrators) still work.
    accumulator_kwargs: Dict[str, Any] = {"batch_size": batch_size}
    if flush_timeout is not None:
        accumulator_kwargs["flush_timeout"] = flush_timeout
    if max_pending is not None:
        accumulator_kwargs["max_pending"] = max_pending
    accumulator = BatchAccumulator(**accumulator_kwargs)

    # Build Arkiv config from environment/config
    arkiv_config = build_arkiv_config(
        private_key=(config or {}).get("arkiv_private_key"),
        rpc_url=(config or {}).get("arkiv_rpc_url"),
        enabled=(config or {}).get("arkiv_sync_enabled", True),
    )

    processor = BatchSyncProcessor(
        arkiv_config=arkiv_config,
        private_key=(config or {}).get("arkiv_private_key"),
    )

    queue: FlushQueue = FlushQueue(processor=processor)

    return manager, accumulator, queue

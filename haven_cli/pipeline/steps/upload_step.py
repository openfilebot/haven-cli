"""Upload step - Filecoin upload via Synapse SDK.

This step uploads video content to the Filecoin network using
the Synapse SDK. It:
1. Creates a CAR file from the video
2. Uploads to Filecoin via Synapse
3. Records the CID and transaction details

The step uses the JS Runtime Bridge to communicate with the
Synapse SDK running in a Node.js subprocess.

The step is conditional and can be skipped via the upload_enabled option.

Task 12: Writes progress to UploadJob and PipelineSnapshot tables.
"""

import asyncio
import base64
import math
import logging
import os
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, List, Optional

from haven_cli.config import get_config
from haven_cli.crypto.gate_metadata import (
    gate_metadata_any_to_json,
    is_gate_metadata_any,
    merge_encrypt_result_gate,
)
from haven_cli.database.connection import get_db_session
from haven_cli.database.repositories import VideoRepository
from haven_cli.js_runtime.bridge import JSRuntimeBridge
from haven_cli.js_runtime.manager import JSBridgeManager
from haven_cli.js_runtime.protocol import JSONRPCError, JSONRPCErrorCode
from haven_cli.pipeline.context import (
    CidEncryptionMetadata,
    EncryptionMetadata,
    PipelineContext,
    UploadResult,
)
from haven_cli.pipeline.events import EventType
from haven_cli.pipeline.results import ErrorCategory, StepError, StepResult
from haven_cli.pipeline.step import ConditionalStep
from haven_cli.pipeline.waste import disposal_enabled, waste_paths
from haven_cli.services.blockchain_network import get_network_config
from haven_cli.services.evm_utils import normalize_haven_aol_chain
from haven_cli.services.foc_upload import FocUploadError, verify_foc_upload_js_result

logger = logging.getLogger(__name__)


def _is_non_public_url(url: str) -> bool:
    """Staging/test service URLs are registered but not public SPs."""
    host = url.split("://", 1)[-1].split("/", 1)[0].split(":", 1)[0].lower()
    return host.startswith("staging.") or ".staging." in host



# ============================================================================
# Progress Stage Constants
# ============================================================================
# These constants define the upload progress stages and their percentage ranges.
# The Synapse SDK reports progress from 0-100, but not all percentages
# represent actual network upload activity.
#
# Progress mapping from synapse-wrapper.ts:
#   0-10%   = Connecting to Synapse SDK
#   20%     = CAR file created (local preparation, no network activity)
#   25-35%  = Payment/validation checks
#   80-100% = Actual network upload to Filecoin
#
# Therefore:
#   - bytes_uploaded = 0 during preparation phase (< 80%)
#   - upload_speed = 0 during preparation phase (< 80%)
#   - Real bytes/speed only calculated during network phase (>= 80%)

# Stage names for UploadJob.stage and PipelineSnapshot tracking
STAGE_CONNECTING = "connecting"   # 0-10%: Initial connection
STAGE_PREPARING = "preparing"     # 20%: CAR file creation
STAGE_UPLOADING = "uploading"     # 80-89%: Actual network upload
STAGE_CONFIRMING = "confirming"   # 90%: Transaction confirmation
# STAGE_FINALIZING covers the post-network-upload work that previously
# happened invisibly between the synapse-sdk returning and the
# ``UPLOAD_COMPLETE`` event firing:
#   * verifyPieceRetrieval JS RPC (can take up to 300s)
#   * optional getStatus polling loop (when wait_for_deal=True)
#   * VLM AI.json secondary upload
#   * encrypt_cid for Arkiv sync
#   * database persistence (root_cid + piece_cid)
# We surface a 95% checkpoint so the TUI no longer shows a frozen-looking
# "upload 100%" for 5-30+ seconds while these run.
STAGE_FINALIZING = "finalizing"   # 95%: Post-network finalization (CID encryption, DB writes)
STAGE_COMPLETE = "complete"       # 100%: Upload truly finished (CID persisted to DB)

# Progress thresholds
NETWORK_UPLOAD_START_PERCENT = 80  # Actual network upload starts at 80%
CAR_CREATION_PERCENT = 20          # CAR file created at 20%
CONNECTION_PERCENT = 10            # Connected at 10%
CONFIRMATION_PERCENT = 90          # Confirming at 90%
FINALIZING_PERCENT = 95            # Post-network finalization at 95%
COMPLETION_PERCENT = 100           # Complete at 100%


class _FblRunAborted(RuntimeError):
    """An FBL leaf failure that aborting the run (disk full / permanent).

    Carries its error class so ``_upload_fbl`` parks the checkpoint with
    the right classification before the step-level permanent/transient
    handling takes over. The message preserves the underlying error text
    (balance patterns must survive wrapping for ``_categorize_error``).
    """

    def __init__(self, message: str, error_class: str):
        super().__init__(message)
        self.error_class = error_class


class _RetrievabilityNotConfirmed(RuntimeError):
    """Raised when a Filecoin piece never becomes retrievable (item 9).

    Carries the committed upload ``result`` so the caller can park the
    upload in the retrievability sink instead of losing the CID/piece
    that were never persisted on this failure path.
    """

    def __init__(self, message: str, result: Optional[Dict[str, Any]] = None):
        super().__init__(message)
        self.result = result


def sweep_stale_upload_jobs(daemon_started_at: datetime) -> int:
    """Mark orphaned ``uploading`` rows as ``failed`` at daemon boot (B6).

    A ``kill -9`` / cancelled run can leave an ``upload_jobs`` row stuck at
    ``status='uploading'`` forever (nothing else touches it until a new
    attempt for the *same* video). Rows created before this daemon's start
    cannot belong to a live upload, so they are swept to a terminal
    ``failed`` state with an explanatory message.

    Returns the number of rows swept. Never raises (defensive startup hook).
    """
    from haven_cli.database.models import UploadJob

    swept = 0
    try:
        with get_db_session() as session:
            stale = (
                session.query(UploadJob)
                .filter(UploadJob.status == "uploading")
                .filter(UploadJob.created_at < daemon_started_at)
                .all()
            )
            for job in stale:
                job.status = "failed"
                job.error_message = (
                    "Abandoned at daemon startup: orphaned 'uploading' row "
                    "from a previous (killed/cancelled) run"
                )
                job.completed_at = datetime.now(timezone.utc)
                swept += 1
            # get_db_session commits on successful exit.
        if swept:
            logger.info(
                "B6 startup sweep: marked %d orphaned 'uploading' job(s) "
                "as failed (older than daemon start %s).",
                swept,
                daemon_started_at.isoformat(),
            )
    except Exception as e:  # pragma: no cover - defensive startup hook
        logger.warning("B6 startup sweep failed (non-fatal): %s", e)
    return swept


class UploadStep(ConditionalStep):
    """Pipeline step for Filecoin upload.
    
    This step uploads video content to the Filecoin network using
    the Synapse SDK. It handles CAR file creation, upload, and
    transaction confirmation.
    
    The upload is performed via the JS Runtime Bridge, which
    communicates with the Synapse SDK running in a Node.js subprocess.
    
    Emits:
        - UPLOAD_REQUESTED event when starting
        - UPLOAD_PROGRESS events during upload
        - UPLOAD_COMPLETE event on success
        - UPLOAD_FAILED event on failure
    
    Output data:
        - root_cid: Content ID of the uploaded file
        - piece_cid: Piece CID for Filecoin deals
        - transaction_hash: Blockchain transaction hash
    
    Task 12: Creates/updates UploadJob and PipelineSnapshot records.
    """
    
    def __init__(self, config: Optional[Dict[str, Any]] = None):
        """Initialize the upload step.
        
        Args:
            config: Step configuration (passed to base class)
        """
        super().__init__(config=config)
        self._job_id: Optional[int] = None
        self._start_time: Optional[float] = None
        # FBL resumable-upload knobs (plan §3/§4): per-file locks so a
        # drain requeue can never race the run that parked the file, the
        # per-run leaf attempt budget, and its backoff ladder. Tests
        # shrink the backoffs to zero.
        self._fbl_locks: Dict[str, asyncio.Lock] = {}
        self._fbl_leaf_max_attempts = 5
        self._fbl_retry_backoffs = (10.0, 30.0, 90.0, 240.0)
        self._fbl_topup_max_units_per_drain = 10
        from haven_cli.services.retrievability_sink import RetrievabilitySink

        self._sink = RetrievabilitySink(
            max_iterations=int((config or {}).get("sink_max_iterations", 3) or 3),
            store_path=self._retrievability_sink_store_path(config or {}),
        )
    
    @property
    def name(self) -> str:
        """Step identifier."""
        return "upload"
    
    @property
    def enabled_option(self) -> str:
        """Context option that enables this step."""
        return "upload_enabled"
    
    @property
    def default_enabled(self) -> bool:
        """Upload is enabled by default."""
        return True
    
    @property
    def max_retries(self) -> int:
        """Upload can retry on transient network errors."""
        return 3
    
    @property
    def retry_delay_seconds(self) -> float:
        """Longer delay for upload retries."""
        return 5.0
    
    async def should_skip(self, context: PipelineContext) -> bool:
        """Skip if the step is not enabled in context options.
        
        Also skips if encryption was requested but failed (security measure).
        This prevents uploading unencrypted files when encryption fails.
        """
        # Tier 1 pre-upload dedup short-circuit. ``IngestStep`` sets
        # ``context.skip_upload`` when ``original_hash`` matches an
        # existing catalog row — the file is already on Filecoin from a
        # previous run of this node, so re-uploading it would be a
        # 2-15-minute waste on the slow-hardware target. See
        # docs/BATCH_SYNC_TIER1_PREUPLOAD_DEDUP.md.
        if getattr(context, "skip_upload", False):
            self._skip_reason = (
                "Tier 1 dedup: file already uploaded to Filecoin "
                "(matched by original_hash)"
            )
            return True

        # Check if upload is disabled
        enabled = context.options.get(self.enabled_option, self.default_enabled)
        if not enabled:
            self._skip_reason = "upload_enabled is disabled"
            return True
        
        # SECURITY CHECK: If encryption was requested but failed, skip upload
        # This prevents "fail open" behavior where unencrypted files could be uploaded
        if context.options.get("encrypt", False):
            # Encryption was requested - check if it succeeded
            if context.encryption_metadata is None:
                # No encryption metadata means encryption failed or did not complete
                logger.warning(
                    "Skipping upload: encryption was requested but failed or did not complete. "
                    "This is a security measure to prevent uploading unencrypted content."
                )
                self._skip_reason = "encryption was requested but failed or did not complete"
                return True
            
            # Verify encrypted file exists
            if context.encrypted_video_path:
                if not os.path.exists(context.encrypted_video_path):
                    logger.error(
                        f"Skipping upload: encrypted file not found at {context.encrypted_video_path}"
                    )
                    self._skip_reason = f"encrypted file not found at {context.encrypted_video_path}"
                    return True
        
        return False
    
    async def _get_skip_reason(self, context: PipelineContext) -> str:
        """Get the reason for skipping this step."""
        return getattr(self, '_skip_reason', f"{self.enabled_option} is disabled")
    
    async def process(self, context: PipelineContext) -> StepResult:
        """Process Filecoin upload with retry logic.
        
        Args:
            context: Pipeline context with video path
            
        Returns:
            StepResult with upload details
        """
        last_error = None
        
        for attempt in range(self.max_retries + 1):
            try:
                return await self._do_upload(context)
            except Exception as e:
                last_error = e
                category = self._categorize_error(e)
                
                if category == ErrorCategory.PERMANENT:
                    break  # Don't retry permanent errors
                
                if attempt < self.max_retries:
                    delay = self.retry_delay_seconds * (attempt + 1)
                    logger.warning(f"Upload attempt {attempt + 1} failed, retrying in {delay}s: {e}")
                    await asyncio.sleep(delay)
        
        # All retries exhausted or permanent error
        # Format user-friendly error message for insufficient balance
        error_message = str(last_error)
        error_details: Dict[str, Any] = {}
        error_code = "UPLOAD_ERROR"
        
        # Check if this is an insufficient balance error
        if self._is_insufficient_balance_error(last_error):
            error_code = "INSUFFICIENT_BALANCE"
            # Try to extract balance details from JSON-RPC error data
            available, required = self._extract_balance_details(last_error)
            if available and required:
                error_message = (
                    f"Insufficient funds for transaction. "
                    f"Required: {required} FIL, "
                    f"Available: {available} FIL. "
                    f"Please fund your wallet to proceed."
                )
                error_details = {
                    "available_fil": available,
                    "required_fil": required,
                    "shortfall_fil": str(float(required) - float(available)),
                }
            else:
                error_message = (
                    f"Insufficient funds for transaction. "
                    f"Please fund your wallet to proceed. "
                    f"Original error: {error_message}"
                )
        
        await self._emit_event(EventType.UPLOAD_FAILED, context, {
            "video_path": context.video_path,
            "error": error_message,
            "error_code": error_code,
            **error_details,
        })
        
        step_error = StepError.from_exception(
            last_error, 
            code=error_code,
            category=ErrorCategory.PERMANENT if error_code == "INSUFFICIENT_BALANCE" else ErrorCategory.UNKNOWN,
        )
        step_error.message = error_message  # Use formatted message
        step_error.details.update(error_details)

        # Chemistry rule: terminal upload failure makes .encrypted/.meta
        # waste — encrypt cannot reuse them, a rerun re-encrypts from the
        # original (which is deliberately kept for exactly that rerun).
        # Exception: when an FBL upload parked with a live resumable
        # checkpoint, keep the .encrypted file on disk so the resumed run
        # hashes the identical ciphertext and continues from the first
        # missing leaf instead of re-encrypting from scratch.
        if disposal_enabled(context, self._config) and not context.get_step_data(
            "upload", "fbl_checkpoint_preserved", False
        ):
            waste_paths(
                [
                    context.encrypted_video_path,
                    context.get_step_data("encrypt", "metadata_path", None),
                    f"{context.encrypted_video_path}.meta"
                    if context.encrypted_video_path
                    else None,
                ],
                reason="upload terminally failed: ciphertext superseded by re-encrypt",
            )

        return StepResult.fail(self.name, step_error)
    
    def _is_insufficient_balance_error(self, error: Exception) -> bool:
        """Check if the error is an insufficient balance error.
        
        Args:
            error: The exception to check
            
        Returns:
            True if this is an insufficient balance error
        """
        error_str = str(error).lower()
        error_type = type(error).__name__.lower()
        
        # Check for JSON-RPC error with specific code
        if isinstance(error, JSONRPCError):
            if error.code == JSONRPCErrorCode.INSUFFICIENT_BALANCE:
                return True
        
        # Check for balance error patterns in message
        balance_patterns = [
            "insufficient balance",
            "insufficient funds",
            "actor balance less than needed",
            "syserrsenderstateinvalid",
            "retcode=2",
            "not enough funds",
            "sender has insufficient funds",
            "insufficient usdfc",
        ]
        for pattern in balance_patterns:
            if pattern in error_str:
                return True
        
        return False
    
    def _extract_balance_details(self, error: Exception) -> tuple[str | None, str | None]:
        """Extract available and required balance from error.
        
        Args:
            error: The exception to extract from
            
        Returns:
            Tuple of (available, required) as strings, or (None, None) if not found
        """
        # Try to extract from JSON-RPC error data
        if isinstance(error, JSONRPCError) and error.data:
            data = error.data
            if isinstance(data, dict):
                available = data.get("available")
                required = data.get("required")
                if available and required:
                    # Convert from wei/attoFIL to FIL if they look like big integers
                    try:
                        available_fil = float(available) / 1e18
                        required_fil = float(required) / 1e18
                        return f"{available_fil:.6f}", f"{required_fil:.6f}"
                    except (ValueError, TypeError):
                        return str(available), str(required)
        
        # Try to parse from error message
        import re
        error_message = str(error)
        
        # Pattern: "Actor balance less than needed 0.002286105823689615 < 0.069999999883052615"
        match = re.search(
            r"(?:balance|needed)[\s:=]*([\d.]+)\s*[<:+-]?\s*(?:need|required|than)?[\s:=]*([\d.]+)",
            error_message,
            re.IGNORECASE
        )
        if match:
            return match.group(1), match.group(2)
        
        return None, None
    
    async def _do_upload(self, context: PipelineContext) -> StepResult:
        """Perform the actual upload.
        
        Task 12: Creates UploadJob and updates PipelineSnapshot.
        
        Args:
            context: Pipeline context with video path
            
        Returns:
            StepResult with upload details
        """
        video_path = context.video_path
        self._start_time = time.time()
        
        # Create UploadJob record for tracking
        if context.video_id:
            file_size = context.video_metadata.file_size if context.video_metadata else 0
            self._job_id = await self._create_upload_job(context.video_id, file_size)
            await self._update_pipeline_snapshot(context.video_id, "upload", 0)
        
        # Emit upload requested event
        await self._emit_event(EventType.UPLOAD_REQUESTED, context, {
            "video_path": video_path,
            "encrypted": context.encryption_metadata is not None,
        })
        
        # Get Filecoin configuration
        filecoin_config = self._get_filecoin_config(context)
        
        # Get JS Runtime Bridge for progress notifications
        # Note: Actual JS calls use _js_call_with_retry for resilience
        bridge = await self._get_js_bridge()
        
        # Track actual network upload start time and bytes
        self._network_upload_started = False
        self._network_upload_start_time: Optional[float] = None
        self._actual_bytes_uploaded = 0
        
        # Create progress callback
        async def on_progress(stage: str, percent: int, bytes_uploaded: int = 0, total_bytes: int = 0) -> None:
            # The JS wrapper emits `uploading_retry` at the start of every
            # retry attempt so we reset the speed/byte window — without this,
            # a previously-completed attempt's bytes inflate the apparent
            # throughput of the retry.
            if stage == "uploading_retry":
                self._network_upload_started = False
                self._network_upload_start_time = None
                self._actual_bytes_uploaded = 0

            # BUG HISTORY: ``upload_speed`` is used in the UPLOAD_PROGRESS
            # event payload below regardless of whether ``_job_id`` is set,
            # but its assignment was nested inside the ``if self._job_id
            # and context.video_id:`` block — so when no job row exists
            # (which happens in unit tests and any code path that doesn't
            # set ``context.video_id``) the event handler raised
            # ``UnboundLocalError: cannot access local variable
            # 'upload_speed' where it is not associated with a value``
            # and the whole upload attempt failed. We seed the variable
            # here so the event path always has a definite value.
            upload_speed = 0

            # Update job progress with accurate data
            if self._job_id and context.video_id:
                file_size = context.video_metadata.file_size if context.video_metadata else 0

                # Determine if we're in preparation or actual network upload phase
                # Based on synapse-wrapper.ts stages:
                # 0-35% = Preparation (CAR creation, payment check)
                # 80%+ = Actual network upload
                is_preparation = percent < NETWORK_UPLOAD_START_PERCENT

                if is_preparation:
                    # During preparation, no actual network bytes have been transferred
                    display_bytes_uploaded = 0
                    upload_speed = 0
                else:
                    # Track network upload start
                    if not self._network_upload_started:
                        self._network_upload_started = True
                        self._network_upload_start_time = time.time()
                        self._actual_bytes_uploaded = bytes_uploaded if bytes_uploaded > 0 else 0

                    # Prefer the real byte counter from synapse-sdk's TransformStream
                    # (forwarded by js-services/synapse-wrapper.ts via the
                    # `uploadProgress` event). Fall back to a percentage estimate
                    # only when the wrapper has not provided a byte count yet.
                    if bytes_uploaded > 0:
                        display_bytes_uploaded = bytes_uploaded
                    else:
                        display_bytes_uploaded = int(
                            file_size * (percent - NETWORK_UPLOAD_START_PERCENT)
                            / max(1, COMPLETION_PERCENT - NETWORK_UPLOAD_START_PERCENT)
                        )
                    self._actual_bytes_uploaded = display_bytes_uploaded

                    # Calculate speed only during actual network upload
                    if self._network_upload_start_time:
                        network_elapsed = time.time() - self._network_upload_start_time
                        upload_speed = int(display_bytes_uploaded / network_elapsed) if network_elapsed > 0 else 0
                    else:
                        upload_speed = 0

                await self._update_job_progress(
                    context.video_id,
                    display_bytes_uploaded,
                    percent,
                    upload_speed,
                    stage=stage  # Pass actual stage to database
                )

            await self._emit_event(EventType.UPLOAD_PROGRESS, context, {
                "video_path": video_path,
                "video_id": context.video_id,
                "job_id": self._job_id,
                "stage": stage,
                "progress_percent": percent,
                "bytes_uploaded": bytes_uploaded if bytes_uploaded > 0 else None,
                "total_bytes": total_bytes if total_bytes > 0 else None,
                # ``upload_speed`` is only non-zero during the network-upload
                # phase (see ``_network_upload_start_time`` above). It's
                # consumed by ``haven_cli/services/speed_history.py`` to fill
                # the historical upload graph. The TUI's live ``upload_speed``
                # is still derived from byte-deltas in ``StateManager`` so
                # the in-memory ring graph keeps working if this field is 0.
                "upload_speed": upload_speed,
            })


        # Set up progress notification handler
        unregister_progress = None

        def handle_progress(params: dict) -> None:
            """Handle progress notifications from JS runtime.

            The Node-side `synapse.upload` RPC forwards every SynapseUploadProgress
            object verbatim. We funnel it through the same ``on_progress``
            coroutine used by the in-process callback so the UploadJob row
            (and therefore the TUI speed graph) sees byte-level updates,
            including the per-chunk events emitted by synapse-sdk's
            TransformStream byte counter.
            """
            try:
                percentage = int(params.get("percentage", 0) or 0)
            except (TypeError, ValueError):
                percentage = 0
            stage = params.get("stage", "uploading") or "uploading"
            try:
                bytes_uploaded = int(params.get("bytesUploaded", 0) or 0)
            except (TypeError, ValueError):
                bytes_uploaded = 0
            try:
                total_bytes = int(params.get("totalBytes", 0) or 0)
            except (TypeError, ValueError):
                total_bytes = 0

            if percentage < COMPLETION_PERCENT:
                asyncio.create_task(
                    on_progress(stage, percentage, bytes_uploaded, total_bytes)
                )
        
        try:
            # Register for progress notifications
            unregister_progress = bridge.on_notification(
                "synapse.uploadProgress", handle_progress
            )
            
            # Upload to Filecoin (uses _js_call_with_retry internally)
            resume_desc = context.options.get("_fbl_resume")
            expected_fbl_sha256 = (
                str(resume_desc.get("file_sha256"))
                if isinstance(resume_desc, dict) and resume_desc.get("file_sha256")
                else None
            )
            fbl_state: Dict[str, Any] = {}
            try:
                upload_result = await self._upload_to_filecoin(
                    video_path,
                    filecoin_config,
                    context.encryption_metadata,
                    on_progress,
                    video_id=context.video_id,
                    original_hash=(
                        context.get_step_data("encrypt", "original_hash")
                        or context.original_hash
                    ),
                    metadata_path=context.get_step_data("encrypt", "metadata_path"),
                    data_to_encrypt_hash=context.get_step_data(
                        "encrypt", "data_to_encrypt_hash"
                    ),
                    expected_fbl_sha256=expected_fbl_sha256,
                    fbl_state=fbl_state,
                )
            except _RetrievabilityNotConfirmed as exc:
                # Committed but not (yet) retrievable: park it in the
                # sink instead of losing it. The job is still marked
                # failed below; the sink re-probes on later kickoffs and
                # either flips it (persist + requeue) or permanently
                # fails it after max_iterations definitive misses.
                if exc.result and exc.result.get("piece_cid"):
                    from haven_cli.services.retrievability_sink import Dish

                    self._sink.add(Dish(
                        video_id=context.video_id,
                        job_id=self._job_id,
                        video_path=video_path,
                        root_cid=exc.result.get("root_cid", ""),
                        piece_cid=exc.result["piece_cid"],
                        filecoin_data_set_id=exc.result.get(
                            "filecoin_data_set_id"),
                        filecoin_uploaded_at=exc.result.get(
                            "filecoin_uploaded_at"),
                    ))
                raise
            except Exception:
                if fbl_state.get("checkpoint_preserved"):
                    context.set_step_data(
                        "upload", "fbl_checkpoint_preserved", True
                    )
                raise

            # Item 12: record which dataset this epoch used, so the next
            # upload in this epoch reuses it and a future epoch rolls over.
            try:
                epoch_used = filecoin_config.get("epoch_dataset_epoch")
                if epoch_used is not None:
                    from haven_cli.services.datasets import record_epoch_dataset

                    record_epoch_dataset(
                        self._config.get("data_dir"),
                        epoch_used,
                        upload_result.get("filecoin_data_set_id"),
                    )
            except Exception as exc:  # bookkeeping must not fail the upload
                logger.warning("Could not record epoch dataset mapping: %s", exc)

            # Item 9: persist the provider-health verdict per video so the
            # result is observable (step data + log) rather than assumed.
            context.set_step_data("upload", "upload_outcome",
                                  upload_result.get("upload_outcome"))
            foc_retrievable = upload_result.get("foc_retrievable")
            context.set_step_data("upload", "foc_retrievable", foc_retrievable)
            if foc_retrievable is False:
                logger.error(
                    "Storage provider health: upload of %s completed without "
                    "confirmed retrievability (foc_retrievable=False)",
                    video_path,
                )

            # Surface degraded replication the same way as foc_retrievable.
            replication_degraded = upload_result.get("replication_degraded")
            context.set_step_data(
                "upload", "replication_degraded", replication_degraded)
            if replication_degraded:
                logger.warning(
                    "Replication degraded for %s: %s/%s range-capable copies",
                    video_path,
                    upload_result.get("range_capable_copy_count"),
                    upload_result.get("target_copies"),
                )

            # Persist the CID now, before any Arkiv work: root_cid is the
            # upload-completed signal, so the record must be durable the
            # moment we have it. Reputation was already recorded during
            # the upload/top-up itself, not here.
            result = UploadResult(
                video_path=video_path,
                root_cid=upload_result.get("root_cid", ""),
                piece_cid=upload_result.get("piece_cid", ""),
                transaction_hash=upload_result.get("transaction_hash", ""),
                filecoin_data_set_id=upload_result.get("filecoin_data_set_id"),
                filecoin_uploaded_at=upload_result.get("filecoin_uploaded_at"),
                filecoin_service_provider=upload_result.get("filecoin_service_provider"),
                encryption_metadata=context.encryption_metadata,
                vlm_json_cid=None,
                layout=upload_result.get("layout"),
                leaf_pieces=upload_result.get("leaf_pieces"),
                manifest_piece_cid=upload_result.get("manifest_piece_cid"),
            )
            context.upload_result = result
            await self._update_database(video_path, result)

            # Upload VLM AI.json file if available
            vlm_json_cid = None
            ai_json_path = None
            if context.analysis_result and context.analysis_result.ai_json_path:
                ai_json_path = context.analysis_result.ai_json_path
                if os.path.exists(ai_json_path):
                    try:
                        logger.info(f"Uploading VLM AI.json file: {ai_json_path}")
                        vlm_json_result = await self._upload_vlm_json(
                            ai_json_path,
                            filecoin_config,
                            upload_result.get("root_cid", ""),  # Parent CID
                        )
                        vlm_json_cid = vlm_json_result.get("root_cid")
                        logger.info(f"VLM AI.json uploaded with CID: {vlm_json_cid}")
                        result.vlm_json_cid = vlm_json_cid
                        await self._update_database(video_path, result)
                    except Exception as e:
                        # Log but don't fail - video upload succeeded
                        logger.warning(f"Failed to upload VLM AI.json file: {e}")
            
            # Encrypt CID for Arkiv sync — opt-in only
            # (`pipeline.encrypt_cid_for_arkiv`, default off). When off,
            # sync records the piece CID in cleartext (see arkiv_sync
            # gated payload) and no vetKD CID encryption is attempted.
            cid_encryption_metadata = None
            cid_encryption_result = None
            # The flattened config nests this under "pipeline" (see
            # config.get_config_dict); the scheduler path may omit it from
            # context.options entirely. Check all three spellings so the
            # daemon path doesn't silently skip an opted-in encryption.
            _pipeline_cfg = self._config.get("pipeline") or {}
            if not isinstance(_pipeline_cfg, dict):
                _pipeline_cfg = {}
            _encrypt_cid_opted_in = (
                context.options.get("encrypt_cid_for_arkiv")
                if "encrypt_cid_for_arkiv" in (context.options or {})
                else self._config.get(
                    "encrypt_cid_for_arkiv",
                    _pipeline_cfg.get("encrypt_cid_for_arkiv", False),
                )
            )
            if (
                _encrypt_cid_opted_in
                and context.encryption_metadata
                and upload_result.get("root_cid")
            ):
                try:
                    cid_encryption_result = await self._encrypt_cid(
                        upload_result.get("root_cid"),
                        context.encryption_metadata.gate,
                        context,
                    )
                    # Create CidEncryptionMetadata from result (excluding encrypted_cid)
                    cid_gate = merge_encrypt_result_gate(
                        cid_encryption_result["gate"],
                        cid_encryption_result["encryptedKey"],
                    )
                    cid_encryption_metadata = CidEncryptionMetadata(gate=cid_gate)
                    logger.info(f"CID encrypted for Arkiv sync")
                except Exception as e:
                    # Don't fail the pipeline: the CID is already persisted
                    # above, and Arkiv sync proceeds without an encrypted
                    # CID rather than stranding a completed upload. But
                    # the operator explicitly opted in, so be LOUD — a
                    # quiet warning here previously hid a permanently
                    # broken vetkd_py binding on every upload.
                    logger.error(
                        f"Failed to encrypt CID for Arkiv sync (opted in): {e}",
                        exc_info=True,
                    )

            # Store CID encryption metadata for Arkiv sync
            if cid_encryption_metadata:
                context.cid_encryption_metadata = cid_encryption_metadata
            if cid_encryption_result:
                context.encrypted_cid = cid_encryption_result.get("encryptedCid")

            # Chemistry rule: upload-verified is the terminal point for
            # every local byte — sync reads no file content, so the
            # ciphertext (or the plaintext, when encryption was off),
            # its .meta and the uploaded .AI.json are waste now, not at
            # pipeline end. The cleanup step stays as backstop.
            wasted: list[str] = []
            if disposal_enabled(context, self._config):
                uploaded_file = context.encrypted_video_path or video_path
                wasted = waste_paths(
                    [
                        uploaded_file,
                        context.get_step_data("encrypt", "metadata_path", None),
                        f"{uploaded_file}.meta" if context.encrypted_video_path else None,
                        ai_json_path
                        if context.analysis_result and context.analysis_result.ai_json_path
                        else None,
                    ],
                    reason="upload-verified: local bytes superseded by Filecoin copies",
                )

            # BUG HISTORY: ``STAGE_COMPLETE`` (100%) used to be emitted inside
            # ``_upload_to_filecoin`` before this DB write, which meant the TUI
            # showed "upload 100%" for 5-30+ seconds with a still-empty CID
            # column. We now emit the real 100% only here, after
            # ``_update_database`` has persisted root_cid + piece_cid. The
            # 95% "finalizing" emit at the end of ``_upload_to_filecoin``
            # tells the user the network upload is done and post-processing
            # is in flight.
            await on_progress(STAGE_COMPLETE, COMPLETION_PERCENT, 0, 0)

            # Mark job as completed
            if self._job_id and context.video_id:
                await self._complete_upload_job(
                    self._job_id, result.root_cid, result.piece_cid
                )
                await self._update_pipeline_snapshot(context.video_id, "upload", 100, status="completed")

            # Emit upload complete event
            # ``video_id`` is REQUIRED by event consumers (see
            # tests/pipeline/test_event_payload_contract.py).
            await self._emit_event(EventType.UPLOAD_COMPLETE, context, {
                "video_id": context.video_id,
                "video_path": video_path,
                "root_cid": result.root_cid,
                "piece_cid": result.piece_cid,
                "transaction_hash": result.transaction_hash,
                "vlm_json_cid": result.vlm_json_cid,
            })
            
            return StepResult.ok(
                self.name,
                root_cid=result.root_cid,
                piece_cid=result.piece_cid,
                transaction_hash=result.transaction_hash,
                vlm_json_cid=result.vlm_json_cid,
                cid=result.root_cid,  # Alias for convenience
                wasted=wasted,
            )
            
        except Exception as e:
            # Mark job as failed
            error_msg = str(e)
            if self._job_id and context.video_id:
                await self._fail_upload_job(self._job_id, error_msg)
                await self._update_pipeline_snapshot(
                    context.video_id, "upload", 0, status="failed", error=error_msg
                )
            raise
            
        finally:
            # Unregister progress handler
            if unregister_progress:
                unregister_progress()
    
    def _get_filecoin_config(self, context: PipelineContext) -> Dict[str, Any]:
        """Get Filecoin configuration from context and config.
        
        Returns:
            Dictionary with Filecoin configuration
        """
        filecoin_mode = self._config.get(
            "filecoin_network_mode",
            self._config.get("network_mode", "testnet"),
        )
        rpc_url = self._config.get("filecoin_rpc_url")
        if not rpc_url:
            rpc_url = get_network_config(filecoin_mode).filecoin_rpc_url

        # Item 12: dataset-per-epoch grouping.  When enabled, the
        # video's own gate_epoch picks its dataset: a known epoch
        # reuses its recorded dataset, the first upload of a new
        # epoch gets a fresh one, and the choice is recorded after
        # the upload completes (see ``_do_upload``).
        epoch_dataset_id: Optional[str] = None
        epoch_fresh_dataset = False
        epoch_dataset_epoch: Optional[int] = None
        pipeline_cfg = self._config.get("pipeline")
        per_epoch = (
            getattr(pipeline_cfg, "dataset_per_epoch_enabled", False)
            if pipeline_cfg is not None
            else False
        )
        if per_epoch and context.encryption_metadata:
            try:
                from haven_cli.services.datasets import choose_epoch_dataset, epoch_from_gate

                epoch = epoch_from_gate(context.encryption_metadata.gate)
                if epoch is not None:
                    choice = choose_epoch_dataset(self._config.get("data_dir"), epoch)
                    epoch_dataset_epoch = choice.epoch
                    epoch_fresh_dataset = choice.fresh
                    if not choice.fresh and choice.dataset_id is not None:
                        epoch_dataset_id = choice.dataset_id
                    logger.info(
                        "Dataset-per-epoch: epoch=%s dataset=%s fresh=%s",
                        choice.epoch,
                        epoch_dataset_id,
                        epoch_fresh_dataset,
                    )
            except Exception as exc:  # never block the upload on grouping
                logger.warning("Dataset-per-epoch selection failed (%s); using default reuse", exc)

        # The daemon passes HavenConfig.__dict__, where synapse_* lives
        # on the nested ``pipeline`` object, not at top level. Fall back
        # to it so the configured replication target is not silently 1.
        def synapse_value(name: str, default: Any) -> Any:
            value = self._config.get(name)
            if value is not None:
                return value
            if pipeline_cfg is not None:
                if isinstance(pipeline_cfg, dict):
                    return pipeline_cfg.get(name, default)
                return getattr(pipeline_cfg, name, default)
            return default

        return {
            "data_set_id": context.options.get("dataset_id") or epoch_dataset_id or self._config.get("data_set_id", 1),
            "epoch_dataset_id": epoch_dataset_id,
            "epoch_fresh_dataset": epoch_fresh_dataset,
            "epoch_dataset_epoch": epoch_dataset_epoch,
            "wait_for_deal": self._config.get("wait_for_deal", False),
            "synapse_copies": int(synapse_value("synapse_copies", 1) or 1),
            "synapse_min_copies": int(synapse_value("synapse_min_copies", 1) or 1),
            "synapse_provider_ids": list(synapse_value("synapse_provider_ids", []) or []),
            "synapse_exclude_provider_ids": list(
                synapse_value("synapse_exclude_provider_ids", []) or []),
            "synapse_upload_batches": int(
                synapse_value("synapse_upload_batches", 3) or 3),
            "data_dir": self._config.get("data_dir"),
            "reputation_db_path": self._config.get("reputation_db_path"),
            "fbl_progress_db_path": synapse_value("fbl_progress_db_path", "") or "",
            "fbl_leaf_concurrency": int(
                synapse_value("fbl_leaf_concurrency", 3) or 3),
            "rpc_url": rpc_url,
            "network_mode": filecoin_mode,
        }
    
    async def _get_js_bridge(self) -> JSRuntimeBridge:
        """Get the JS Runtime Bridge for Synapse SDK communication.
        
        Uses the JSBridgeManager singleton for connection reuse and
        automatic reconnection handling.
        
        Returns:
            JSRuntimeBridge instance ready for Synapse SDK calls.
        """
        return await JSBridgeManager.get_instance().get_bridge()
    
    async def _js_call_with_retry(
        self,
        method: str,
        params: Optional[Dict[str, Any]] = None,
        timeout: Optional[float] = None,
        max_retries: int = 3,
    ) -> Any:
        """Call JS runtime method with automatic retry on bridge failure.
        
        This method wraps JSBridgeManager.call_with_retry() to handle
        bridge restart scenarios gracefully. When the bridge is stopped
        (e.g., due to health check failure or concurrent operation timeout),
        this method will automatically retry with a fresh bridge.
        
        Args:
            method: The method name to call
            params: Optional parameters for the method
            timeout: Optional timeout override
            max_retries: Maximum retry attempts (default 3)
            
        Returns:
            The result from the JS runtime
            
        Raises:
            RuntimeError: If all retry attempts fail
        """
        return await JSBridgeManager.get_instance().call_with_retry(
            method, params, max_retries=max_retries, timeout=timeout
        )
    
    def _reputation_store(self, config: Dict[str, Any]):
        """Open the reputation SQLite store (data_dir/reputation.db)."""
        from pathlib import Path

        from haven_cli.services.reputation import ReputationStore

        raw = config.get("reputation_db_path") or self._config.get("reputation_db_path")
        if raw:
            return ReputationStore(Path(str(raw)))
        data_dir = config.get("data_dir") or self._config.get("data_dir")
        base = Path(str(data_dir)) if data_dir else Path.cwd()
        return ReputationStore(base / "reputation.db")

    def _retrievability_sink_store_path(self, config: dict) -> Path:
        """Sink SQLite store path (data_dir/retrievability_sink.db)."""
        raw = config.get("retrievability_sink_db_path") or self._config.get(
            "retrievability_sink_db_path")
        if raw:
            return Path(str(raw))
        data_dir = config.get("data_dir") or self._config.get("data_dir")
        base = Path(str(data_dir)) if data_dir else Path.cwd()
        return base / "retrievability_sink.db"

    def _pipeline_value(self, name: str, default: Any = None,
                        config: Optional[Dict[str, Any]] = None) -> Any:
        """Resolve a pipeline knob from the passed config, then this
        step's flat config, then its nested ``pipeline`` section (the
        daemon passes HavenConfig.__dict__ with synapse_*/fbl_* nested)."""
        if config is not None:
            value = config.get(name)
            if value is not None:
                return value
        value = self._config.get(name)
        if value is not None:
            return value
        nested = self._config.get("pipeline")
        if isinstance(nested, dict):
            return nested.get(name, default)
        if nested is not None:
            return getattr(nested, name, default)
        return default

    def _fbl_progress_store(self, config: Optional[Dict[str, Any]] = None):
        """Open the FBL progress store (data_dir/fbl_progress.db).

        Resolution mirrors ``_reputation_store``: an explicit
        ``fbl_progress_db_path`` wins, else ``<data_dir>/fbl_progress.db``.
        """
        from haven_cli.services.fbl_progress import FblProgressStore

        cfg = config or {}
        raw = (cfg.get("fbl_progress_db_path")
               or self._pipeline_value("fbl_progress_db_path", None, cfg))
        if raw:
            return FblProgressStore(Path(str(raw)))
        data_dir = cfg.get("data_dir") or self._config.get("data_dir")
        base = Path(str(data_dir)) if data_dir else Path.cwd()
        return FblProgressStore(base / "fbl_progress.db")

    async def drain_retrievability_sink(
        self, *, consume_failure_budget: bool = True,
    ) -> List[Any]:
        """One sink iteration; returns dishes that flipped retrievable.

        Called by the pipeline manager when a later job kicks off.
        Flipped dishes are already persisted (dedup proofs written) and
        their providers healed, so the manager only has to requeue
        their pipelines. Never raises: a sink failure must not block
        the job that triggered the drain.
        """
        if len(self._sink) == 0:
            return []
        from haven_cli.services.retrievability_sink import (
            mark_permanently_failed,
            persist_retrievable_dish,
        )

        network_mode = self._config.get(
            "filecoin_network_mode",
            self._config.get("network_mode", "testnet"),
        )

        async def probe_status(piece_cid: str):
            payload = await self._js_call_with_retry(
                "synapse.getStatus", {"pieceCid": piece_cid},
                timeout=120.0, max_retries=1)
            payload = payload or {}
            if payload.get("retrievable") or payload.get("status") in (
                    "active", "confirmed"):
                return True
            return False

        async def probe_providers(piece_cid: str):
            return await self._probe_piece_providers(piece_cid, network_mode)

        try:
            store = self._reputation_store(self._config)
        except Exception:
            store = None

        flipped: List[Any] = []

        def _on_retrievable(dish: Any) -> bool:
            persisted = persist_retrievable_dish(dish)
            if persisted:
                flipped.append(dish)
            return persisted

        try:
            await self._sink.drain_once(
                probe_status=probe_status,
                probe_providers=probe_providers,
                store=store,
                on_retrievable=_on_retrievable,
                on_permanent=mark_permanently_failed,
                consume_failure_budget=consume_failure_budget,
            )
        except Exception as exc:  # never block the triggering job
            logger.warning("Retrievability sink drain failed: %s", exc)
        finally:
            if store is not None:
                try:
                    store.close()
                except Exception:
                    pass
        return flipped

    @staticmethod
    def _hash_file_sha256(path: str) -> str:
        """Streaming SHA-256 hex digest of *path*."""
        import hashlib

        digest = hashlib.sha256()
        with open(path, "rb") as fh:
            while True:
                chunk = fh.read(1 << 20)
                if not chunk:
                    break
                digest.update(chunk)
        return digest.hexdigest()

    def _verify_fbl_checkpoint_on_disk(
        self, up: Dict[str, Any],
    ) -> tuple[bool, Optional[str], bool, str, str]:
        """Verify a resumable FBL checkpoint against stored bytes on disk.

        Returns ``(valid, verified_path, is_encrypted, reason, error_class)``.
        Enforces Option 3: if the recorded ciphertext is missing or its
        SHA-256 does not match ``file_sha256``, the caller abandons the
        checkpoint instead of silently minting a new identity.
        """
        expected_sha = str(up.get("file_sha256") or "").strip()
        source_path = str(up.get("source_path") or "").strip()
        ciphertext_path = str(up.get("ciphertext_path") or "").strip()
        has_enc_meta = bool(up.get("encryption_metadata_json"))

        def _safe_hash(candidate_path: str) -> Optional[str]:
            try:
                return self._hash_file_sha256(candidate_path)
            except FileNotFoundError:
                return None

        if ciphertext_path:
            if not os.path.isfile(ciphertext_path):
                return (
                    False,
                    None,
                    True,
                    f"Recorded ciphertext file missing on disk: {ciphertext_path}",
                    "ciphertext_missing",
                )
            actual_sha = _safe_hash(ciphertext_path)
            if actual_sha is None:
                return (
                    False,
                    None,
                    True,
                    f"Recorded ciphertext file missing on disk: {ciphertext_path}",
                    "ciphertext_missing",
                )
            if actual_sha != expected_sha:
                return (
                    False,
                    None,
                    True,
                    f"Ciphertext SHA-256 mismatch for {ciphertext_path}: "
                    f"expected {expected_sha}, got {actual_sha}",
                    "ciphertext_mismatch",
                )
            return True, ciphertext_path, True, "", ""

        if has_enc_meta:
            default_enc = f"{source_path}.encrypted" if source_path else ""
            if not default_enc or not os.path.isfile(default_enc):
                return (
                    False,
                    None,
                    True,
                    f"Encrypted file missing on disk: {default_enc or source_path}",
                    "ciphertext_missing",
                )
            actual_sha = _safe_hash(default_enc)
            if actual_sha is None:
                return (
                    False,
                    None,
                    True,
                    f"Encrypted file missing on disk: {default_enc}",
                    "ciphertext_missing",
                )
            if actual_sha != expected_sha:
                return (
                    False,
                    None,
                    True,
                    f"Ciphertext SHA-256 mismatch for {default_enc}: "
                    f"expected {expected_sha}, got {actual_sha}",
                    "ciphertext_mismatch",
                )
            return True, default_enc, True, "", ""

        # Legacy v1 checkpoint (no ciphertext_path/encryption_metadata_json)
        # or unencrypted FBL upload: check sibling .encrypted first, then source.
        default_enc = f"{source_path}.encrypted" if source_path else ""
        if default_enc and os.path.isfile(default_enc):
            enc_sha = _safe_hash(default_enc)
            if enc_sha == expected_sha:
                return True, default_enc, True, "", ""
            if source_path and os.path.isfile(source_path):
                src_sha = _safe_hash(source_path)
                if src_sha == expected_sha:
                    return True, source_path, False, "", ""
            if enc_sha is None:
                return (
                    False,
                    None,
                    True,
                    f"Encrypted file missing on disk: {default_enc}",
                    "ciphertext_missing",
                )
            return (
                False,
                None,
                True,
                f"Ciphertext SHA-256 mismatch for {default_enc}: "
                f"expected {expected_sha}, got {enc_sha}",
                "ciphertext_mismatch",
            )

        if source_path and os.path.isfile(source_path):
            src_sha = _safe_hash(source_path)
            if src_sha == expected_sha:
                return True, source_path, False, "", ""
            if src_sha is None:
                return (
                    False,
                    None,
                    False,
                    f"Source file missing on disk: {source_path}",
                    "ciphertext_missing",
                )
            return (
                False,
                None,
                False,
                f"Stored bytes SHA-256 mismatch for {source_path} "
                f"(expected {expected_sha}, got {src_sha}; "
                "recorded .encrypted file may be missing)",
                "ciphertext_mismatch",
            )

        return (
            False,
            None,
            False,
            f"Source and ciphertext files missing on disk for {source_path}",
            "ciphertext_missing",
        )

    async def drain_fbl_progress(
        self, *, include_topup: bool = True,
    ) -> List[Dict[str, Any]]:
        """One FBL drain iteration; returns requeue descriptors.

        Services the FBL progress store the way the retrievability sink
        drain services dishes (plan §6): checkpoints older than 30 days
        are dropped, orphaned checkpoints whose ciphertext is missing or
        mismatched are marked terminally ``abandoned``,
        ``pending_verification`` leaves are re-probed (transport unknowns
        consume nothing; definitive misses discard the commitment so the
        leaf re-uploads elsewhere), parked / in-progress uploads are
        returned for pipeline requeue, and completed uploads below the
        copy target are topped up per leaf (bounded per drain). Never
        raises: a drain failure must not block the job or health tick
        that triggered it.
        """
        store = None
        rep_store = None
        try:
            store = self._fbl_progress_store(self._config)
            dropped = store.prune_expired()
            if dropped:
                logger.warning(
                    "FBL drain: dropped %d expired checkpoint(s) (30d cap)",
                    dropped)
            network_mode = str(
                self._config.get("network_mode", "testnet"))
            try:
                rep_store = self._reputation_store(self._config)
            except Exception:
                rep_store = None

            # 0. Guardrail (Option 3): validate every resumable checkpoint's
            # recorded stored bytes on disk before probing or requeuing.
            # Missing or mismatched ciphertext transitions the checkpoint to
            # terminal 'abandoned' instead of leaving a zombie in_progress row.
            valid_resumable: List[tuple[Dict[str, Any], Optional[str], bool]] = []
            for up in store.resumable_uploads():
                sha = str(up["file_sha256"])
                path = up.get("source_path")
                if not path:
                    logger.warning(
                        "FBL drain: checkpoint %s has no source path; "
                        "cannot requeue", sha[:12])
                    continue
                valid, verified_path, is_encrypted, reason, error_class = (
                    await asyncio.to_thread(
                        self._verify_fbl_checkpoint_on_disk, up
                    )
                )
                if not valid:
                    store.abandon_upload(
                        sha, reason=reason, error_class=error_class
                    )
                    logger.warning(
                        "FBL drain: abandoning orphaned checkpoint %s "
                        "(source=%s, state=%s): %s",
                        sha[:12], path, up.get("state"), reason)
                    continue
                valid_resumable.append((up, verified_path, is_encrypted))

            # Best-effort connect so probes work on a fresh bridge.
            try:
                rpc_url = self._config.get("filecoin_rpc_url") or (
                    get_network_config(network_mode).filecoin_rpc_url)
                await self._js_call_with_retry(
                    "synapse.connect",
                    {"rpcUrl": rpc_url, "networkMode": network_mode},
                    timeout=120.0, max_retries=1)
            except Exception as exc:
                logger.debug("FBL drain connect skipped/failed: %s", exc)

            # 1. Re-probe pending_verification leaves of valid resumable uploads.
            for up, _verified_path, _is_encrypted in valid_resumable:
                sha = str(up["file_sha256"])
                rows = {int(r["leaf_index"]): r for r in store.leaves(sha)}
                for idx in store.unverified_leaf_indexes(sha):
                    row = rows.get(idx)
                    if not row or not row.get("piece_cid"):
                        continue
                    verdict = await self._probe_leaf_piece(
                        str(row["piece_cid"]), row.get("provider_id"),
                        network_mode)
                    if verdict is True:
                        store.record_leaf_verified(sha, idx)
                        self._record_fbl_provider_success(
                            rep_store, row.get("provider_id"),
                            str(row["piece_cid"]), row.get("data_set_id"),
                            True)
                        logger.info(
                            "FBL drain: leaf %s of %s now verified (%s)",
                            idx, sha[:12], row["piece_cid"])
                    elif verdict is False:
                        logger.warning(
                            "FBL drain: leaf %s of %s definitively "
                            "missing on provider %s; commitment "
                            "discarded for re-upload",
                            idx, sha[:12], row.get("provider_id"))
                        self._record_fbl_provider_failure(
                            rep_store, row.get("provider_id"))
                        store.discard_leaf(sha, idx)
                    # None (transport unknown) consumes nothing.

            # 2. Requeue descriptors for valid resumable uploads.
            requeue: List[Dict[str, Any]] = []
            db_path_str = str(store._path) if store._path is not None else None
            for up, verified_path, is_encrypted in valid_resumable:
                sha = str(up["file_sha256"])
                path = str(up["source_path"])
                desc: Dict[str, Any] = {
                    "file_sha256": sha,
                    "source_path": path,
                    "ciphertext_path": verified_path if is_encrypted else None,
                    "encrypted": is_encrypted,
                    "video_id": up.get("video_id"),
                    "state": up.get("state"),
                    "encryption_metadata_json": up.get("encryption_metadata_json"),
                    "encryption_iv": up.get("encryption_iv"),
                    "original_hash": up.get("original_hash"),
                    "metadata_path": up.get("metadata_path"),
                    "data_to_encrypt_hash": up.get("data_to_encrypt_hash"),
                }
                if db_path_str:
                    desc["fbl_progress_db_path"] = db_path_str
                logger.info(
                    "FBL drain: queueing resume for existing identity %s "
                    "(source=%s, ciphertext=%s, state=%s)",
                    sha[:12], path,
                    desc["ciphertext_path"] or "(unencrypted)",
                    up.get("state"))
                requeue.append(desc)

            # 3. Per-leaf top-up of completed uploads (bounded/drain).
            # Kickoff drains pass include_topup=False: top-up units take
            # minutes each and must never delay the job that triggered
            # the drain; the hourly health tick owns top-up.
            try:
                target = int(self._pipeline_value("synapse_copies", 1)
                             or 1)
            except (TypeError, ValueError):
                target = 1
            if include_topup and target > 1:
                units = await self._top_up_fbl_leaves(
                    store, target=target, network_mode=network_mode,
                    rep_store=rep_store)
                if units:
                    logger.info(
                        "FBL drain: topped up %d leaf copie(s) toward "
                        "target=%d", units, target)
            return requeue
        except Exception as exc:  # never block the triggering tick/job
            logger.warning("FBL drain failed: %s", exc)
            return []
        finally:
            if rep_store is not None:
                try:
                    rep_store.close()
                except Exception:
                    pass
            if store is not None:
                try:
                    store.close()
                except Exception:
                    pass

    async def _top_up_fbl_leaves(self, store: Any, *, target: int,
                                 network_mode: str,
                                 rep_store: Any) -> int:
        """Add missing copies per leaf for completed FBL uploads.

        Each unit re-slices one leaf from the recorded stored bytes —
        validated against the recorded leaf CID before any upload, so a
        source that no longer matches (re-encrypted plaintext, wasted
        ciphertext) is skipped, never uploaded wrong. Bounded to
        ``_fbl_topup_max_units_per_drain`` units per drain call; later
        ticks continue round by round. Returns units attempted.
        """
        import tempfile

        needing = store.uploads_needing_topup(target)
        if not needing:
            return 0
        pinned = [int(p) for p in (
            self._pipeline_value("synapse_provider_ids", []) or [])]
        candidates = pinned or await self._list_provider_candidates(
            {"network_mode": network_mode})
        if not candidates:
            logger.warning(
                "FBL top-up: no provider candidates; skipping %d upload(s)",
                len(needing))
            return 0
        exclude_global = {
            int(p) for p in
            (self._pipeline_value("synapse_exclude_provider_ids", [])
             or [])}
        exclude_global |= {
            int(p) for p in
            (getattr(self, "_non_public_provider_ids", set()) or set())}
        max_units = max(1, int(self._fbl_topup_max_units_per_drain))
        units = 0
        tmpdir = tempfile.mkdtemp(prefix="haven-fbl-topup-")
        try:
            for up in needing:
                if units >= max_units:
                    break
                sha = str(up["file_sha256"])
                source_path = str(up.get("source_path") or "")
                recorded_ct = str(up.get("ciphertext_path") or "")
                # Stored bytes: the recorded ciphertext path or sibling when
                # encryption produced one, else the recorded source path.
                # Every candidate is CID-validated per leaf below.
                stored_candidates = [
                    p for p in dict.fromkeys(
                        (recorded_ct, f"{source_path}.encrypted", source_path)
                    )
                    if p and os.path.exists(p)]
                if not stored_candidates:
                    logger.warning(
                        "FBL top-up skipped for %s: stored bytes gone "
                        "(source=%s)", sha[:12], source_path)
                    continue
                counts = store.leaf_copy_counts(sha)
                rows = {int(r["leaf_index"]): r for r in store.leaves(sha)}
                for idx in sorted(rows):
                    if units >= max_units:
                        break
                    if counts.get(idx, 0) >= target:
                        continue
                    row = rows[idx]
                    holding = {
                        int(c["provider_id"])
                        for c in store.leaf_copies(sha, idx)
                        if c.get("state") in ("committed", "verified")}
                    provider = self._pick_leaf_provider_for_file(
                        candidates, exclude=exclude_global | holding,
                        store=rep_store, fbl_store=store,
                        file_sha256=sha)
                    if provider is None:
                        logger.info(
                            "FBL top-up: no unused provider for leaf %s "
                            "of %s (target=%d)", idx, sha[:12], target)
                        break
                    leaf_path = os.path.join(tmpdir, "leaf.bin")
                    sliced_cid: Optional[str] = None
                    used_source = None
                    for cand in stored_candidates:
                        try:
                            sliced_cid = self._slice_leaf_file(
                                cand, int(row["leaf_offset"]),
                                int(row["leaf_length"]), leaf_path)
                        except Exception:
                            sliced_cid = None
                            continue
                        if sliced_cid == row["leaf_cid"]:
                            used_source = cand
                            break
                    if used_source is None:
                        logger.warning(
                            "FBL top-up skipped leaf %s of %s: stored "
                            "bytes no longer match recorded leaf CID",
                            idx, sha[:12])
                        continue
                    params = self._fbl_leaf_params(
                        {"onProgress": False}, leaf_path,
                        {"encrypted": used_source.endswith(".encrypted")},
                        provider, exclude_global)
                    units += 1
                    try:
                        res = await self._js_call_with_retry(
                            "synapse.upload", params, timeout=6000.0,
                            max_retries=1)
                    except Exception as exc:
                        error_class = self._classify_fbl_error(exc)
                        if error_class == "provider_store":
                            self._record_fbl_provider_failure(
                                rep_store, provider)
                        logger.warning(
                            "FBL top-up leaf %s of %s failed (%s): %s",
                            idx, sha[:12], error_class, exc)
                        continue
                    res = res or {}
                    copies = [c for c in (res.get("copies") or [])
                              if isinstance(c, dict)]
                    primary = copies[0] if copies else {}
                    raw_pid = primary.get("providerId")
                    try:
                        provider_id = (int(raw_pid)
                                       if raw_pid is not None else provider)
                    except (TypeError, ValueError):
                        provider_id = provider
                    raw_ds = primary.get("dataSetId") or res.get("dataSetId")
                    data_set_id = str(raw_ds) if raw_ds else None
                    range_capable = primary.get("rangeCapable")
                    if not isinstance(range_capable, bool):
                        range_capable = None
                    piece_raw = str(res.get("pieceCid")
                                    or res.get("dealId") or "")
                    try:
                        from haven_cli.services.piece_cid import (
                            require_piece_cid,
                        )

                        piece = require_piece_cid(
                            piece_raw,
                            context=f"FBL top-up leaf {idx}")
                    except ValueError as exc:
                        self._record_fbl_provider_failure(
                            rep_store, provider_id)
                        logger.warning(
                            "FBL top-up leaf %s of %s rejected: %s",
                            idx, sha[:12], exc)
                        continue
                    if str(res.get("cid") or "") not in ("", row["leaf_cid"]):
                        logger.warning(
                            "FBL top-up leaf %s of %s: wrapper CID "
                            "mismatch; refusing piece", idx, sha[:12])
                        continue
                    store.record_leaf_copy(
                        sha, idx, piece_cid=piece,
                        provider_id=provider_id,
                        data_set_id=data_set_id,
                        range_capable=range_capable)
                    self._record_fbl_provider_success(
                        rep_store, provider_id, piece, data_set_id,
                        range_capable)
                    logger.info(
                        "FBL top-up: leaf %s of %s now on provider %s "
                        "(%d/%d)", idx, sha[:12], provider_id,
                        counts.get(idx, 0) + 1, target)
        finally:
            import shutil

            shutil.rmtree(tmpdir, ignore_errors=True)
        return units

    async def _list_provider_candidates(self, config: Dict[str, Any]) -> List[int]:
        """All registered providers passing preflight (reachable != False)."""
        try:
            payload = await self._js_call_with_retry(
                "synapse.listProviders",
                {"networkMode": config.get("network_mode", "testnet")},
                timeout=300.0, max_retries=1)
        except Exception as exc:
            logger.warning("Provider registry lookup failed (%s); top-up degraded", exc)
            return []
        ids: List[int] = []
        non_public: set[int] = set()
        for row in (payload or {}).get("providers") or []:
            if row.get("reachable") is False:
                continue
            try:
                pid = int(row.get("providerId"))
            except (TypeError, ValueError):
                continue
            if _is_non_public_url(str(row.get("serviceUrl") or "")):
                # Auth-gated staging boxes are registered on-chain but
                # not public SPs; never attempt them.
                non_public.add(pid)
                continue
            ids.append(pid)
        self._non_public_provider_ids = non_public
        return ids

    async def _probe_piece_providers(self, piece_cid, network_mode="testnet"):
        """Map providerId -> rangeCapable for a piece, via the JS registry probe.

        ``synapse.listProviders`` with a pieceCid range-probes every
        registered provider's ``/piece/{cid}`` endpoint, independent of
        what any single upload round reported. Returns {} on any bridge
        failure (probe inconclusive for every provider).
        """
        if not piece_cid:
            return {}
        try:
            payload = await self._js_call_with_retry(
                "synapse.listProviders",
                {"pieceCid": piece_cid, "networkMode": network_mode},
                timeout=300.0, max_retries=1)
        except Exception as exc:
            logger.warning("PieceCID provider probe failed (%s)", exc)
            return {}
        out = {}
        for row in (payload or {}).get("providers") or []:
            try:
                pid = int(row.get("providerId"))
            except (TypeError, ValueError):
                continue
            if row.get("rangeCapable") is not None:
                out[pid] = bool(row.get("rangeCapable"))
        return out

    async def _record_failed_providers(self, store, provider_ids, *,
                                       piece_cid="", network_mode="testnet") -> None:
        """Record providers that were tried but did not commit.

        A non-commit inside one round is timing, not proof a provider
        lacks the piece (secondaries may still be pulling), so each
        provider is first re-probed by PieceCID: one that serves the
        piece with 206 ranges is recorded as a successful copy, and
        only the rest earn a failure -- unverified, so a first miss
        does not quarantine (see ReputationStore.record_outcome).

        Best-effort: reputation bookkeeping must never fail the upload.
        """
        probe = await self._probe_piece_providers(piece_cid, network_mode) \
            if piece_cid else {}
        for raw in provider_ids or []:
            try:
                pid = int(raw)
            except (TypeError, ValueError):
                continue
            try:
                if probe.get(pid):
                    store.record_outcome(pid, success=True)
                    store.record_range(pid, capable=True)
                    if piece_cid:
                        store.record_copy(piece_cid, pid, range_capable=True)
                else:
                    store.record_outcome(pid, success=False, verified=False)
            except Exception as exc:  # pragma: no cover - defensive
                logger.warning(
                    "Could not record outcome for provider %s: %s", pid, exc
                )

    async def _initial_upload(self, upload_params, initial_provider_ids,
                              batch_count):
        """Initial upload, batched concurrently inside the wrapper.

        One ``synapse.upload`` RPC: the wrapper splits ``providerIds``
        into ``parallelBatches`` disjoint groups, each with its own SDK
        primary, all streaming from the single CAR built for this call
        (fresh stream per batch, one dispose). One flaky or non-public
        primary fails only its batch; the wrapper merges the rest and
        reports auth-gated primaries as ``nonPublicProviders``.
        """
        params = dict(upload_params)
        if initial_provider_ids and batch_count > 1:
            params["parallelBatches"] = batch_count
        return await self._js_call_with_retry(
            "synapse.upload", params, timeout=6000.0, max_retries=1)

    async def _top_up_to_target(self, *, result, file_to_upload, upload_metadata,
                                target_copies, min_copies, candidates,
                                exclude_ids, store, non_public_ids=frozenset()):
        """Run the top-up loop and merge its copies into ``result``."""
        from haven_cli.services.replication import MinCopiesNotMet, top_up_replication

        piece_cid = str(result.get("pieceCid") or result.get("dealId") or "")
        initial = [dict(c) for c in (result.get("copies") or []) if isinstance(c, dict)]

        # Learn from the initial round before topping up: providers that
        # did not commit are re-probed by PieceCID first (see
        # _record_failed_providers), so a provider still pulling is
        # credited, not quarantined and dropped from the pool.
        network_mode = self._config.get("network_mode", "testnet")
        initial_failed = [p for p in (result.get("failedProviders") or [])
                          if p not in non_public_ids
                          and str(p) not in {str(x) for x in non_public_ids}]
        await self._record_failed_providers(
            store, initial_failed,
            piece_cid=piece_cid, network_mode=network_mode)
        probe_cache: dict = {}

        async def probe_copy(pid: int):
            if not probe_cache:
                probe_cache.update(await self._probe_piece_providers(
                    piece_cid, network_mode))
            return probe_cache.get(pid)

        async def upload_batch(pids: List[int]):
            # One multi-provider call for the whole round: the wrapper's
            # executeUpload streams to a primary and secondaries pull
            # SP-to-SP, so CAR builds/uploads stay O(1) in len(pids).
            payload = await self._js_call_with_retry(
                "synapse.upload",
                {"filePath": file_to_upload, "metadata": upload_metadata,
                 "providerIds": list(pids), "copies": len(pids),
                 "onProgress": False},
                timeout=6000.0, max_retries=1)
            return [c for c in (payload or {}).get("copies") or []
                    if isinstance(c, dict)]

        try:
            replication = await top_up_replication(
                initial_copies=initial, target=target_copies,
                min_copies=min_copies, candidates=candidates, store=store,
                upload_batch=upload_batch, piece_cid=piece_cid, exclude=exclude_ids,
                probe_copy=probe_copy, non_public_providers=set(non_public_ids))
        except MinCopiesNotMet as exc:
            raise RuntimeError(str(exc)) from exc
        merged = dict(result)
        merged["copies"] = replication.copies
        merged["copyCount"] = len(replication.copies)
        merged.update(replication.as_dict())
        # Surface BOTH rounds' failures: as_dict()'s failedProviders
        # carries top-up failures only and would otherwise overwrite
        # (erase) the initial round's. Dedup by str form so a provider
        # reported as "4" initially and 4 in top-up is one entry,
        # keeping the initial element's original representation.
        combined_failed_providers: list[Any] = []
        seen_failed: set[str] = set()
        for pid in [*initial_failed, *replication.failed_providers]:
            key = str(pid)
            if key in seen_failed:
                continue
            seen_failed.add(key)
            combined_failed_providers.append(pid)
        merged["failedProviders"] = combined_failed_providers
        if replication.degraded:
            logger.warning(
                "Replication degraded: %s/%s range-capable copies "
                "(failedProviders=%s)",
                replication.range_capable_copy_count, target_copies,
                combined_failed_providers)
        return merged

    # ── FBL resumable engine helpers (plan §§2-4) ─────────────────────

    def _classify_fbl_error(self, error: BaseException) -> str:
        """Classify a leaf-upload failure (plan §4 vocabulary).

        ``transport_unknown`` consumes nothing (no strike, no reputation
        effect); ``payment_wallet`` never touches reputation;
        ``provider_store`` is the only class that strikes a provider;
        ``local_disk`` parks immediately; ``permanent`` aborts the run
        through the existing step-level permanent handling.
        """
        parts = [str(error)]
        cause = getattr(error, "cause", None)
        if cause is not None:
            parts.append(str(cause))
        msg = " ".join(parts).lower()
        errno = getattr(error, "errno", None)
        if errno == 28 or "no space left on device" in msg or "enospc" in msg \
                or "disk full" in msg:
            return "local_disk"
        if self._is_insufficient_balance_error(error) or any(p in msg for p in (
                "insufficient balance", "insufficient funds",
                "actor balance less than needed", "not enough funds",
                "insufficient usdfc")):
            return "permanent"
        if any(p in msg for p in (
                "depositwithpermitandapproveoperator", "eip2612",
                "invalid signature", "permit", "allowance",
                "approveoperator")):
            return "payment_wallet"
        if any(p in msg for p in (
                "invalid configuration", "not configured", "invalid api key",
                "unauthorized", "forbidden", "bad request")):
            return "permanent"
        if isinstance(error, (ValueError, TypeError)) and not isinstance(
                error, _FblRunAborted):
            # Programming/config-shaped errors (but never the leaf CID /
            # piece validation errors, which are classified where raised).
            return "permanent"
        if any(p in msg for p in (
                "failed to store", "did not commit", "not committed to warm",
                "failed to store piece", "store failed",
                # Wrapper commit failures: the provider accepted the bytes
                # but failed to add the piece / create its data set on
                # chain (e.g. PDP CleanupDepositRequired()). Attribution
                # is provider-side, so this must strike the provider —
                # misclassifying it as transport_unknown retries the same
                # provider forever with no reputation effect.
                "failed to commit", "failed to add pieces",
                "failed to create data set", "failed to create dataset",
                "cleanupdepositrequired", "cleanup deposit",
                "data is stored but not on-chain")):
            return "provider_store"
        # RPC failures, bridge failures, timeouts (incl. account-summary),
        # connection resets — and anything unrecognised — are transport
        # unknowns: probe if a piece CID exists, else retry; no strike.
        return "transport_unknown"

    @staticmethod
    def _slice_leaf_file(source_path: str, offset: int, length: int,
                         dest_path: str) -> str:
        """Copy one leaf span to *dest_path*; return its raw leaf CID str."""
        import hashlib

        from haven_cli.services.fbl import cid_bytes_to_str

        digest = hashlib.sha256()
        remaining = length
        with open(source_path, "rb") as src, open(dest_path, "wb") as dst:
            src.seek(offset)
            while remaining > 0:
                chunk = src.read(min(1 << 20, remaining))
                if not chunk:
                    raise RuntimeError(
                        f"FBL slice hit EOF at offset {offset} "
                        f"({length - remaining}/{length} bytes)")
                digest.update(chunk)
                dst.write(chunk)
                remaining -= len(chunk)
        return cid_bytes_to_str(b"\x01\x55\x12\x20" + digest.digest())

    @staticmethod
    def _discover_fbl_identity(file_to_upload: str):
        """One streaming pass: (file_sha256, spans, per-leaf CID strings).

        The file is never loaded into memory; each span is read exactly
        once here. Committed leaves are validated against these CIDs on
        resume, so a matching leaf is never re-sliced or re-uploaded.
        """
        import hashlib

        from haven_aol.fbl import plan_leaves

        from haven_cli.services.fbl import cid_bytes_to_str

        file_size = os.path.getsize(file_to_upload)
        spans = plan_leaves(file_size)
        file_digest = hashlib.sha256()
        leaf_cids: List[str] = []
        with open(file_to_upload, "rb") as src:
            for offset, length in spans:
                leaf_digest = hashlib.sha256()
                remaining = length
                while remaining > 0:
                    chunk = src.read(min(1 << 20, remaining))
                    if not chunk:
                        raise RuntimeError(
                            f"FBL discovery hit EOF at offset {offset} "
                            f"({length - remaining}/{length} bytes)")
                    file_digest.update(chunk)
                    leaf_digest.update(chunk)
                    remaining -= len(chunk)
                leaf_cids.append(cid_bytes_to_str(
                    b"\x01\x55\x12\x20" + leaf_digest.digest()))
        return file_digest.hexdigest(), spans, leaf_cids

    def _best_leaf_provider(self, candidates: List[int], *,
                            exclude: set, store: Any,
                            used: Optional[Any] = None,
                            explore_unknowns: bool = True) -> Optional[int]:
        """Best-reputation provider for one leaf (plan §3).

        Quarantined/excluded providers are skipped; reputation order
        always wins. Only on an exact score tie does the picker prefer
        a provider not in *used* (already holding a leaf of this file —
        spreading PDP load), then the smallest provider id. Scores are
        snapshotted once: they decay with wall-clock time, so
        recomputing them between max() and the tie filter would make
        the tie set spuriously empty.
        """
        pool = [int(p) for p in dict.fromkeys(candidates or [])
                if int(p) not in exclude]
        if store is not None and pool:
            try:
                pool = [p for p in pool if not store.is_quarantined(p)]
            except Exception:
                pass
        if not pool:
            return None
        scores: Dict[int, float] = {}
        known: Dict[int, bool] = {}
        totals: Dict[int, float] = {}
        for pid in pool:
            if store is None:
                scores[pid] = 0.5
                known[pid] = True
                totals[pid] = 0.0
                continue
            try:
                sc = store.score(pid)
                scores[pid] = float(sc.score)
                known[pid] = bool(getattr(sc, "known", True))
                totals[pid] = (float(getattr(sc, "successes", 0.0))
                               + float(getattr(sc, "failures", 0.0)))
            except Exception:
                scores[pid] = 0.5
                known[pid] = True
                totals[pid] = 0.0
        best = max(scores.values())

        def _tol(pid: int) -> float:
            # Laplace-score noise scale: with few outcomes a score gap
            # is mostly sampling noise and must not win over spreading.
            p = min(1.0, max(0.0, scores[pid]))
            return math.sqrt(p * (1.0 - p) / (totals[pid] + 3.0))

        # "Otherwise equal" scores (plan §3): reputation scores decay
        # continuously, so float-exact ties essentially never occur for
        # distinct providers, and one Laplace success moves a fresh
        # provider 0.5 -> 0.667. A provider counts as tied with the
        # best when its gap is within the noise scale of either score
        # or within 0.25 absolute — the floor keeps fan-out sustained
        # over a long run once leaves have landed on a few providers:
        # as totals grow the noise scale shrinks below one-success
        # steps, which would otherwise strand a slower provider
        # outside the tie set permanently. Providers with no recorded
        # outcomes count as tied while the leader's evidence is thin,
        # so each gets explored. A gap beyond the band (failing or
        # well-evidenced inferior providers) still always loses.
        # Spreading: among tied providers prefer the one holding the
        # fewest leaves of this file (counts), then smallest id. A
        # plain used/not-used set re-pins to the smallest id once every
        # provider holds one leaf.
        counts: Dict[int, int] = {}
        if used:
            if isinstance(used, dict):
                counts = {int(k): int(v) for k, v in used.items()}
            else:
                counts = {int(p): 1 for p in used}
        best_pid = max(pool, key=lambda q: scores[q])
        tol_best = _tol(best_pid)
        tied = [p for p in pool
                if scores[p] >= best - max(0.25, _tol(p), tol_best)
                # Unexplored providers auto-tie while the leader's
                # evidence is thin (<~5 outcomes, decay makes exact
                # thresholds fuzzy) or once the leader already holds
                # a leaf of this file — the leader keeps the first
                # pick, then exploration fans out. A well-evidenced
                # leader holding nothing yet keeps priority.
                # Callers bound exploration per leaf/run
                # (explore_unknowns=False): without a bound, every
                # count-0 unknown wins the tie-break over proven
                # providers, so a run burns its attempt budgets
                # exhaustively probing dud providers that fail
                # commits instead of consolidating on reliable ones.
                or (explore_unknowns
                    and not known[p]
                    and (totals[best_pid] < 4.5
                         or counts.get(best_pid, 0) >= 1))]
        if counts:
            return min(tied, key=lambda p: (counts.get(p, 0), p))
        return min(tied)

    def _pick_leaf_provider(self, candidates: List[int], *,
                            exclude: set, store: Any,
                            file_sha256: Optional[str] = None) -> Optional[int]:
        return self._best_leaf_provider(candidates, exclude=exclude,
                                        store=store)

    def _pick_leaf_provider_for_file(self, candidates: List[int], *,
                                     exclude: set, store: Any,
                                     fbl_store: Any,
                                     file_sha256: str,
                                     explore_unknowns: bool = True) -> Optional[int]:
        """``_best_leaf_provider`` plus the equal-score spreading rule
        against providers already holding leaves of this file (counts,
        so spreading keeps balancing instead of re-pinning)."""
        used: Dict[int, int] = {}
        try:
            for copy in fbl_store.leaf_copies(file_sha256):
                if copy.get("state") in ("committed", "verified"):
                    pid = int(copy["provider_id"])
                    used[pid] = used.get(pid, 0) + 1
        except Exception:
            used = {}
        return self._best_leaf_provider(candidates, exclude=exclude,
                                        store=store, used=used,
                                        explore_unknowns=explore_unknowns)

    async def _probe_leaf_piece(self, piece_cid: str,
                                provider_id: Optional[int] = None,
                                network_mode: str = "testnet") -> Optional[bool]:
        """Tri-state probe: True serving / False definitive miss / None unknown.

        ``verifyPieceRetrieval`` first; on failure fall back to the
        registry range probe. Transport errors are unknown (None) and
        consume nothing — never a strike.
        """
        if not piece_cid:
            return None
        try:
            await self._js_call_with_retry(
                "synapse.verifyPieceRetrieval",
                {"pieceCid": piece_cid}, timeout=600.0, max_retries=1)
            return True
        except Exception:
            pass
        try:
            providers = await self._probe_piece_providers(piece_cid,
                                                          network_mode)
        except Exception:
            return None
        if not providers:
            return None
        if provider_id is not None:
            return bool(providers.get(int(provider_id)))
        return any(providers.values())

    @staticmethod
    def _record_fbl_provider_success(store: Any, provider_id: int,
                                     piece_cid: str,
                                     data_set_id: Optional[str],
                                     range_capable: Any) -> None:
        if store is None or provider_id is None:
            return
        try:
            store.record_outcome(int(provider_id), success=True)
            if range_capable is not None:
                store.record_range(int(provider_id),
                                   capable=bool(range_capable))
            if piece_cid:
                store.record_copy(
                    piece_cid, int(provider_id),
                    data_set_id=str(data_set_id) if data_set_id else None,
                    range_capable=(None if range_capable is None
                                   else bool(range_capable)))
        except Exception as exc:  # reputation bookkeeping never fails leaves
            logger.warning("Could not record FBL provider success %s: %s",
                           provider_id, exc)

    @staticmethod
    def _record_fbl_provider_failure(store: Any, provider_id: int, *,
                                     verified: bool = False) -> None:
        if store is None or provider_id is None:
            return
        try:
            store.record_outcome(int(provider_id), success=False,
                                 verified=verified)
        except Exception as exc:
            logger.warning("Could not record FBL provider failure %s: %s",
                           provider_id, exc)

    @staticmethod
    def _fbl_leaf_params(base_params: Dict[str, Any],
                         leaf_path: str,
                         upload_metadata: Dict[str, Any],
                         provider_id: Optional[int],
                         exclude_ids: set) -> Dict[str, Any]:
        """One leaf = exactly one copy to exactly one provider (plan §3)."""
        params = dict(base_params)
        params["filePath"] = leaf_path
        params["metadata"] = upload_metadata
        params["copies"] = 1
        params.pop("parallelBatches", None)
        if provider_id is not None:
            params["providerIds"] = [int(provider_id)]
        else:
            params.pop("providerIds", None)
        if exclude_ids:
            params["excludeProviderIds"] = sorted(int(p) for p in exclude_ids)
        else:
            params.pop("excludeProviderIds", None)
        return params

    @staticmethod
    def _note_provider_strike(run_state: Dict[str, Any],
                              provider_id: Optional[int],
                              leaf_index: int = -1) -> int:
        """One strike for a provider on one leaf; the second strike
        excludes it for the rest of this file run (plan §4, mirroring
        the top-up loop's two-strikes rule). Keyed per (leaf, provider):
        concurrent leaves succeeding on the same provider must not
        erase this leaf's strike evidence."""
        if provider_id is None:
            return 0
        key = (int(leaf_index), int(provider_id))
        consecutive = run_state["consecutive"]
        consecutive[key] = consecutive.get(key, 0) + 1
        strikes = consecutive[key]
        if strikes >= 2:
            run_state["excluded"].add(int(provider_id))
        return strikes

    def _fbl_backoff(self, attempt: int) -> float:
        delays = self._fbl_retry_backoffs
        if not delays:
            return 0.0
        return float(delays[min(max(0, attempt - 1), len(delays) - 1)])

    async def _upload_one_fbl_leaf(
        self, *, index: int, offset: int, length: int,
        expected_leaf_cid: str, total_leaves: int, worker_id: int,
        file_to_upload: str, tmpdir: str, store: Any, file_sha256: str,
        attempts_base: int, base_params: Dict[str, Any],
        upload_metadata: Dict[str, Any], candidates: List[int],
        rep_store: Any, network_mode: str,
        run_state: Dict[str, Any],
    ) -> Optional[Dict[str, Any]]:
        """Upload one missing leaf (retry/classify/probe, plan §4).

        Returns the committed leaf record, or None when the per-run
        attempt budget is exhausted (the file then parks). Raises
        ``_FblRunAborted`` for disk-full / permanent failures.
        """
        from haven_cli.services.piece_cid import require_piece_cid

        leaf_path = os.path.join(tmpdir, f"w{worker_id}.bin")
        max_attempts = max(1, int(self._fbl_leaf_max_attempts))
        forced_provider: Optional[int] = None
        last_error: Exception | None = None
        last_class = "transport_unknown"

        def _record_failure(error: Any, error_class: str, strike: bool) -> None:
            store.record_leaf_failure(
                file_sha256, index, error=error, error_class=error_class,
                strike=strike, leaf_offset=offset, leaf_length=length,
                leaf_cid=expected_leaf_cid)

        # Bounded exploration: an unknown provider that double-strikes
        # stops exploration for this leaf, and three such providers in
        # one run stop it run-wide — later leaves consolidate on proven
        # providers instead of probing every dud candidate.
        leaf_unknown_failed = False
        attempt_was_exploration = False

        def _note_unknown_double_strike(blamed: Any, strikes: int) -> None:
            nonlocal leaf_unknown_failed
            if attempt_was_exploration and strikes >= 2 and blamed is not None:
                leaf_unknown_failed = True
                run_state.setdefault(
                    "unknown_double_struck", set()).add(int(blamed))

        for attempt in range(1, max_attempts + 1):
            attempts_used = attempts_base + attempt
            provider = forced_provider
            forced_provider = None
            if provider is None:
                provider = self._pick_leaf_provider_for_file(
                    candidates, exclude=run_state["excluded"],
                    store=rep_store, fbl_store=store,
                    file_sha256=file_sha256,
                    explore_unknowns=(
                        not leaf_unknown_failed
                        and len(run_state.setdefault(
                            "unknown_double_struck", set())) < 3))
                attempt_was_exploration = False
                if provider is not None and rep_store is not None:
                    try:
                        sc = rep_store.score(int(provider))
                        attempt_was_exploration = (
                            float(getattr(sc, "successes", 0.0))
                            + float(getattr(sc, "failures", 0.0))) < 0.5
                    except Exception:
                        attempt_was_exploration = False
            # Slice this attempt's span to the worker's own temp file.
            try:
                sliced_cid = self._slice_leaf_file(
                    file_to_upload, offset, length, leaf_path)
            except OSError as exc:
                error_class = self._classify_fbl_error(exc)
                if error_class == "local_disk":
                    _record_failure(exc, error_class, strike=False)
                    raise _FblRunAborted(str(exc), "local_disk") from exc
                last_error, last_class = exc, error_class
                _record_failure(exc, error_class, strike=False)
                if attempt < max_attempts:
                    await asyncio.sleep(self._fbl_backoff(attempt))
                continue
            except RuntimeError as exc:
                # EOF while slicing: the source changed under the run.
                # Abort (parked by the caller), never escape unparked.
                raise _FblRunAborted(str(exc), "permanent") from exc
            if sliced_cid != expected_leaf_cid:
                raise _FblRunAborted(
                    f"FBL source bytes changed during upload at leaf "
                    f"{index}: sliced CID {sliced_cid} != discovered "
                    f"{expected_leaf_cid}", "permanent")
            params = self._fbl_leaf_params(
                base_params, leaf_path, upload_metadata, provider,
                run_state["global_exclude"])
            try:
                res = await self._js_call_with_retry(
                    "synapse.upload", params, timeout=6000.0, max_retries=1)
            except Exception as exc:
                error_class = self._classify_fbl_error(exc)
                last_error, last_class = exc, error_class
                if error_class == "permanent":
                    # No leaf attempt consumed (plan §Tests): park via the
                    # abort path and let step-level permanent handling run.
                    raise _FblRunAborted(str(exc), "permanent") from exc
                if error_class == "local_disk":
                    _record_failure(exc, error_class, strike=False)
                    raise _FblRunAborted(str(exc), "local_disk") from exc
                if error_class == "provider_store":
                    _record_failure(exc, error_class, strike=True)
                    if provider is not None:
                        self._record_fbl_provider_failure(rep_store, provider)
                        strikes = self._note_provider_strike(
                            run_state, provider, index)
                        _note_unknown_double_strike(provider, strikes)
                        if strikes < 2:
                            # Two-strike rule: one store failure does
                            # not abandon the provider — retry it once
                            # (picker bands must not pre-empt this).
                            forced_provider = provider
                elif error_class == "payment_wallet":
                    # Wrapper invalidates its preflight cache on payment
                    # errors (§5), so the retry re-prepares with a fresh
                    # permit. No provider/strike effect, ever.
                    _record_failure(exc, error_class, strike=False)
                else:  # transport_unknown: probe impossible (no piece
                    # CID on the exception path); retry same provider —
                    # re-adding an identical piece is idempotent (§4).
                    _record_failure(exc, error_class, strike=False)
                    forced_provider = provider
                if attempt < max_attempts:
                    await asyncio.sleep(self._fbl_backoff(attempt))
                continue

            res = res or {}
            copies = [c for c in (res.get("copies") or [])
                      if isinstance(c, dict)]
            primary = copies[0] if copies else {}
            raw_pid = primary.get("providerId")
            try:
                provider_id = int(raw_pid) if raw_pid is not None else provider
            except (TypeError, ValueError):
                provider_id = provider
            raw_ds = primary.get("dataSetId") or res.get("dataSetId")
            data_set_id = str(raw_ds) if raw_ds else None
            range_capable = primary.get("rangeCapable")
            if not isinstance(range_capable, bool):
                range_capable = None
            piece_raw = str(res.get("pieceCid") or res.get("dealId") or "")

            validation_error: Optional[str] = None
            got_cid = str(res.get("cid") or "")
            if got_cid != expected_leaf_cid:
                validation_error = (
                    f"FBL leaf {index}: wrapper root CID {got_cid} "
                    f"!= raw leaf CID {expected_leaf_cid}; refusing piece")
            piece: Optional[str] = None
            if validation_error is None:
                try:
                    piece = require_piece_cid(
                        piece_raw, context=f"FBL leaf {index} upload")
                except ValueError as exc:
                    validation_error = str(exc)
            if validation_error is not None:
                last_error = RuntimeError(validation_error)
                last_class = "provider_store"
                _record_failure(validation_error, "provider_store",
                                strike=True)
                if provider_id is not None:
                    self._record_fbl_provider_failure(rep_store, provider_id)
                    _note_unknown_double_strike(
                        provider_id,
                        self._note_provider_strike(
                            run_state, provider_id, index))
                if attempt < max_attempts:
                    await asyncio.sleep(self._fbl_backoff(attempt))
                continue

            if provider_id is None or not copies:
                # Wrapper reported no committed copy: probe by PieceCID
                # before blaming the provider (secondaries may pull).
                serving: List[int] = []
                try:
                    probe_map = await self._probe_piece_providers(
                        piece or "", network_mode)
                    serving = [int(pid) for pid, cap in probe_map.items()
                               if cap]
                except Exception:
                    serving = []
                if serving:
                    provider_id = serving[0]
                    range_capable = True
                    copies = [{"providerId": provider_id}]
                else:
                    err = (f"FBL leaf {index}: wrapper reported no "
                           f"committed copy for piece {piece}")
                    last_error, last_class = RuntimeError(err), "provider_store"
                    _record_failure(err, "provider_store", strike=True)
                    blamed = provider_id if provider_id is not None else provider
                    if blamed is not None:
                        self._record_fbl_provider_failure(rep_store, blamed)
                        _note_unknown_double_strike(
                            blamed,
                            self._note_provider_strike(
                                run_state, blamed, index))
                    if attempt < max_attempts:
                        await asyncio.sleep(self._fbl_backoff(attempt))
                    continue

            # Committed: persist BEFORE anything else (plan §1) — the
            # next leaf is sliced only after this hits the store.
            store.record_leaf_committed(
                file_sha256, index, leaf_cid=expected_leaf_cid,
                piece_cid=piece, provider_id=provider_id,
                data_set_id=data_set_id, leaf_offset=offset,
                leaf_length=length, attempts=attempts_used)
            store.record_leaf_copy(
                file_sha256, index, piece_cid=piece,
                provider_id=provider_id, data_set_id=data_set_id,
                range_capable=range_capable)
            self._record_fbl_provider_success(
                rep_store, provider_id, piece or "", data_set_id,
                range_capable)
            if provider_id is not None:
                run_state["consecutive"].pop((index, int(provider_id)), None)
            logger.info(
                "FBL leaf %s/%s uploaded: %s -> %s",
                index + 1, total_leaves, expected_leaf_cid, piece)

            verdict = await self._probe_leaf_piece(
                piece or "", provider_id, network_mode)
            if verdict is True:
                store.record_leaf_verified(file_sha256, index)
                return {"index": index, "piece": piece, "verified": True}
            if verdict is False:
                # Definitive miss: provider does not serve the piece it
                # committed. Strike it, discard the commitment, and let
                # the leaf move to another provider.
                logger.warning(
                    "FBL leaf %s committed to provider %s but probe "
                    "misses piece %s; striking provider and re-uploading",
                    index, provider_id, piece)
                self._record_fbl_provider_failure(rep_store, provider_id)
                store.discard_leaf(file_sha256, index)
                _note_unknown_double_strike(
                    provider_id,
                    self._note_provider_strike(
                        run_state, provider_id, index))
                last_error = RuntimeError(
                    f"FBL leaf {index}: provider {provider_id} does not "
                    f"serve committed piece {piece}")
                last_class = "provider_store"
                if attempt < max_attempts:
                    await asyncio.sleep(self._fbl_backoff(attempt))
                continue
            # Unknown: committed work is parked for re-probe by the drain,
            # never re-uploaded while a probe can still find it.
            store.record_leaf_pending_verification(file_sha256, index)
            return {"index": index, "piece": piece, "verified": False}

        run_state["failures"].append(
            (str(last_error) if last_error else "FBL leaf upload failed",
             last_class))
        return None

    async def _upload_fbl_manifest(
        self, *, store: Any, file_sha256: str, root_cid_str: str,
        manifest_bytes: bytes, tmpdir: str,
        base_params: Dict[str, Any], upload_metadata: Dict[str, Any],
        candidates: List[int], rep_store: Any, network_mode: str,
        run_state: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Upload (or re-probe/reuse) the manifest piece (plan §2 step 4).

        A recorded manifest is re-probed and reused; a definitive miss
        clears it for one re-upload of the manifest alone (the CAR bytes
        are deterministic, so the piece CID is identical — idempotent).
        Raises ``_FblRunAborted`` when the run must park.
        """
        from haven_cli.services.piece_cid import require_piece_cid

        existing = store.get_upload(file_sha256) or {}
        existing_piece = existing.get("manifest_piece_cid")
        if existing_piece and existing.get("root_cid") in (None, root_cid_str):
            verdict = await self._probe_leaf_piece(
                str(existing_piece), existing.get("manifest_provider_id"),
                network_mode)
            if verdict is True:
                logger.info(
                    "FBL manifest already committed (%s); reusing after "
                    "re-probe", existing_piece)
                pid = existing.get("manifest_provider_id")
                return {
                    "cid": root_cid_str,
                    "pieceCid": str(existing_piece),
                    "complete": True,
                    "copies": [{
                        "providerId": str(pid) if pid is not None else "manifest",
                        "dataSetId": (str(existing["manifest_data_set_id"])
                                      if existing.get("manifest_data_set_id")
                                      else ""),
                        "rangeCapable": True,
                    }],
                    "dataSetId": (str(existing["manifest_data_set_id"])
                                  if existing.get("manifest_data_set_id")
                                  else ""),
                }
            if verdict is False:
                logger.warning(
                    "FBL manifest %s proven not committed on re-probe; "
                    "clearing and re-uploading manifest only",
                    existing_piece)
                store.clear_manifest(file_sha256)
            else:
                raise _FblRunAborted(
                    f"FBL manifest {existing_piece} committed but probe "
                    f"inconclusive; parking for drain re-probe",
                    "transport_unknown")
        elif existing_piece:
            store.clear_manifest(file_sha256)

        manifest_path = os.path.join(tmpdir, "manifest.car")
        Path(manifest_path).write_bytes(manifest_bytes)
        max_attempts = max(1, int(self._fbl_leaf_max_attempts))
        forced_provider: Optional[int] = None
        last_error: Exception | None = None
        last_class = "transport_unknown"
        for attempt in range(1, max_attempts + 1):
            provider = forced_provider
            forced_provider = None
            if provider is None:
                provider = self._pick_leaf_provider_for_file(
                    candidates, exclude=run_state["excluded"],
                    store=rep_store, fbl_store=store,
                    file_sha256=file_sha256)
            params = self._fbl_leaf_params(
                base_params, manifest_path, upload_metadata, provider,
                run_state["global_exclude"])
            try:
                res = await self._js_call_with_retry(
                    "synapse.upload", params, timeout=6000.0, max_retries=1)
            except Exception as exc:
                error_class = self._classify_fbl_error(exc)
                last_error, last_class = exc, error_class
                if error_class == "permanent":
                    raise _FblRunAborted(str(exc), "permanent") from exc
                if error_class == "local_disk":
                    raise _FblRunAborted(str(exc), "local_disk") from exc
                if error_class == "provider_store" and provider is not None:
                    self._record_fbl_provider_failure(rep_store, provider)
                    self._note_provider_strike(run_state, provider)
                elif error_class == "transport_unknown":
                    forced_provider = provider
                if attempt < max_attempts:
                    await asyncio.sleep(self._fbl_backoff(attempt))
                continue
            res = res or {}
            copies = [c for c in (res.get("copies") or [])
                      if isinstance(c, dict)]
            primary = copies[0] if copies else {}
            raw_pid = primary.get("providerId")
            try:
                provider_id = int(raw_pid) if raw_pid is not None else provider
            except (TypeError, ValueError):
                provider_id = provider
            raw_ds = primary.get("dataSetId") or res.get("dataSetId")
            data_set_id = str(raw_ds) if raw_ds else None
            piece_raw = str(res.get("pieceCid") or res.get("dealId") or "")
            # No CID-equality check for the manifest: the wrapper packs
            # the CAR file as a single-block CAR, so its returned root
            # CID is the raw CID of the CAR bytes, not the FBL root
            # (readers unwrap the piece, then parse the inner CAR).
            # The valid PieceCID plus the retrieval probe are the proof.
            validation_error: Optional[str] = None
            piece: Optional[str] = None
            if validation_error is None:
                try:
                    piece = require_piece_cid(
                        piece_raw, context="FBL manifest upload")
                except ValueError as exc:
                    validation_error = str(exc)
            if validation_error is not None or provider_id is None or not copies:
                err = validation_error or (
                    "FBL manifest: wrapper reported no committed copy")
                last_error, last_class = RuntimeError(err), "provider_store"
                blamed = provider_id if provider_id is not None else provider
                if blamed is not None:
                    self._record_fbl_provider_failure(rep_store, blamed)
                    self._note_provider_strike(run_state, blamed)
                if attempt < max_attempts:
                    await asyncio.sleep(self._fbl_backoff(attempt))
                continue
            # Persisted immediately, before verification (plan §2 step 4).
            store.record_manifest(
                file_sha256, root_cid=root_cid_str,
                manifest_piece_cid=piece, provider_id=provider_id,
                data_set_id=data_set_id)
            range_capable = primary.get("rangeCapable")
            self._record_fbl_provider_success(
                rep_store, provider_id, piece, data_set_id,
                range_capable if isinstance(range_capable, bool) else None)
            verdict = await self._probe_leaf_piece(
                piece, provider_id, network_mode)
            if verdict is True:
                return res
            # Committed but not yet provably serving: park; the next run
            # re-probes the recorded manifest instead of re-uploading.
            raise _FblRunAborted(
                f"FBL manifest {piece} committed but not yet verifiable; "
                f"parking for re-probe", "transport_unknown")
        raise _FblRunAborted(
            str(last_error) if last_error else "FBL manifest upload failed",
            last_class)

    async def _upload_fbl(
        self,
        file_to_upload: str,
        upload_params: Dict[str, Any],
        upload_metadata: Dict[str, Any],
        *,
        config: Optional[Dict[str, Any]] = None,
        reputation_store: Any = None,
        candidates: Optional[List[int]] = None,
        pinned_ids: Optional[List[int]] = None,
        exclude_ids: Optional[set] = None,
        target_copies: int = 1,
        video_path: Optional[str] = None,
        video_id: Optional[int] = None,
        job_id: Optional[int] = None,
        encryption_metadata: Optional[EncryptionMetadata] = None,
        original_hash: Optional[str] = None,
        metadata_path: Optional[str] = None,
        data_to_encrypt_hash: Optional[str] = None,
        expected_fbl_sha256: Optional[str] = None,
        fbl_state: Optional[Dict[str, Any]] = None,
    ):
        """Slice oversize stored bytes into leaf pieces under one FBL root,
        resumably (plan §2).

        Encrypt-then-slice: *file_to_upload* is already the final stored
        bytes (FEE ciphertext when encryption is on), so leaves are
        slices of that blob and FBL lengths are stored-byte lengths.
        Each leaf is exactly one copy to one reputation-picked provider;
        every committed leaf is persisted in the FBL progress store
        before the next leaf is sliced, so any retry/restart resumes at
        the first missing leaf. Returns ``(manifest_js_result,
        leaf_pieces, root_cid_str)``; the caller verifies the manifest
        result with the normal FOC checks and overrides the root CID.
        Keyword arguments are optional: direct callers keep the original
        three-positional shape.
        """
        file_sha256, spans, leaf_cids = self._discover_fbl_identity(
            file_to_upload)
        lock = self._fbl_locks.setdefault(file_sha256, asyncio.Lock())
        async with lock:
            return await self._upload_fbl_locked(
                file_to_upload, upload_params, upload_metadata,
                file_sha256=file_sha256, spans=spans, leaf_cids=leaf_cids,
                config=config, reputation_store=reputation_store,
                candidates=candidates, pinned_ids=pinned_ids,
                exclude_ids=exclude_ids, target_copies=target_copies,
                video_path=video_path, video_id=video_id, job_id=job_id,
                encryption_metadata=encryption_metadata,
                original_hash=original_hash,
                metadata_path=metadata_path,
                data_to_encrypt_hash=data_to_encrypt_hash,
                expected_fbl_sha256=expected_fbl_sha256,
                fbl_state=fbl_state)

    async def _upload_fbl_locked(
        self,
        file_to_upload: str,
        upload_params: Dict[str, Any],
        upload_metadata: Dict[str, Any],
        *,
        file_sha256: str,
        spans: List,
        leaf_cids: List[str],
        config: Optional[Dict[str, Any]],
        reputation_store: Any,
        candidates: Optional[List[int]],
        pinned_ids: Optional[List[int]],
        exclude_ids: Optional[set],
        target_copies: int,
        video_path: Optional[str],
        video_id: Optional[int],
        job_id: Optional[int],
        encryption_metadata: Optional[EncryptionMetadata] = None,
        original_hash: Optional[str] = None,
        metadata_path: Optional[str] = None,
        data_to_encrypt_hash: Optional[str] = None,
        expected_fbl_sha256: Optional[str] = None,
        fbl_state: Optional[Dict[str, Any]] = None,
    ):
        import shutil
        import tempfile

        from haven_aol.fbl import encode_root

        from haven_cli.services.fbl import (
            build_manifest_car,
            cid_bytes_to_str,
            cid_str_to_bytes,
        )

        cfg = config or {}
        network_mode = str(
            cfg.get("network_mode")
            or self._config.get("network_mode", "testnet"))
        leaf_size = int(spans[0][1]) if spans else 0
        file_size = os.path.getsize(file_to_upload)
        effective_source_path = video_path or file_to_upload
        store = self._fbl_progress_store(cfg)
        tmpdir = tempfile.mkdtemp(prefix="haven-fbl-")
        try:
            # Belt-and-suspenders Option 3 guardrail: if this run was
            # requeued to resume an explicit checkpoint identity and the
            # file we are about to upload hashes differently, abandon the
            # orphaned checkpoint instead of silently minting a second row.
            if expected_fbl_sha256 and expected_fbl_sha256 != file_sha256:
                reason = (
                    f"Ciphertext SHA-256 mismatch on FBL resume for "
                    f"{file_to_upload}: expected {expected_fbl_sha256}, "
                    f"got {file_sha256}"
                )
                store.abandon_upload(
                    expected_fbl_sha256,
                    reason=reason,
                    error_class="ciphertext_mismatch",
                )
                logger.warning(
                    "Abandoning orphaned FBL checkpoint %s: %s",
                    expected_fbl_sha256[:12], reason)
                raise _FblRunAborted(reason, "permanent")

            # Abandon any older orphaned resumable checkpoints for the same
            # source_path whose recorded ciphertext no longer exists or was
            # superseded by this file path with a different hash.
            for other in store.find_resumable_by_source_path(effective_source_path):
                other_sha = str(other["file_sha256"])
                if other_sha == file_sha256:
                    continue
                other_ct = other.get("ciphertext_path")
                if other_ct in (None, file_to_upload) or not os.path.isfile(str(other_ct)):
                    orphan_reason = (
                        f"Superseded by new upload identity {file_sha256[:12]} "
                        f"for {effective_source_path}"
                    )
                    store.abandon_upload(
                        other_sha,
                        reason=orphan_reason,
                        error_class="ciphertext_mismatch",
                    )
                    logger.warning(
                        "Abandoning orphaned FBL checkpoint %s (source=%s): %s",
                        other_sha[:12], effective_source_path, orphan_reason)

            # Extract encryption metadata to persist alongside the checkpoint
            # so a restart/requeue can restore EncryptionMetadata + pt_hash
            # without re-encrypting.
            ciphertext_path: Optional[str] = None
            encryption_metadata_json: Optional[str] = None
            encryption_iv: Optional[str] = None
            if encryption_metadata is not None:
                ciphertext_path = (
                    encryption_metadata.ciphertext or file_to_upload
                )
                if is_gate_metadata_any(encryption_metadata.gate):
                    encryption_metadata_json = gate_metadata_any_to_json(
                        encryption_metadata.gate
                    )
                if encryption_metadata.iv:
                    encryption_iv = encryption_metadata.iv

            existing_before = store.get_upload(file_sha256)
            resuming_existing = (
                existing_before is not None
                and existing_before.get("state") != "abandoned"
                and int(existing_before["file_size"]) == int(file_size)
                and int(existing_before["leaf_size"]) == int(leaf_size)
                and int(existing_before["leaf_count"]) == int(len(spans))
            )

            store.get_or_create_upload(
                file_sha256=file_sha256,
                file_size=file_size,
                leaf_size=leaf_size, leaf_count=len(spans),
                source_path=effective_source_path,
                video_id=video_id,
                job_id=job_id if job_id is not None else self._job_id,
                ciphertext_path=ciphertext_path,
                encryption_metadata_json=encryption_metadata_json,
                encryption_iv=encryption_iv,
                original_hash=original_hash,
                metadata_path=metadata_path,
                data_to_encrypt_hash=data_to_encrypt_hash,
            )

            if resuming_existing:
                assert existing_before is not None
                logger.info(
                    "FBL upload resuming existing identity %s (prev_state=%s, "
                    "committed_leaves=%d/%d, missing=%d, unverified=%d, file=%s)",
                    file_sha256[:12],
                    existing_before.get("state"),
                    len(spans) - len(store.missing_leaf_indexes(file_sha256)),
                    len(spans),
                    len(store.missing_leaf_indexes(file_sha256)),
                    len(store.unverified_leaf_indexes(file_sha256)),
                    file_to_upload,
                )
            else:
                logger.info(
                    "FBL upload starting fresh identity %s (leaves=%d, "
                    "size=%d, encrypted=%s, file=%s)",
                    file_sha256[:12],
                    len(spans),
                    file_size,
                    ciphertext_path is not None,
                    file_to_upload,
                )

            # Resume validation: a recorded leaf whose CID no longer
            # matches the presented bytes is discarded back to the work
            # list; matching leaves are never touched again.
            for row in store.leaves(file_sha256):
                idx = int(row["leaf_index"])
                if row.get("piece_cid") and (
                        idx >= len(leaf_cids)
                        or row.get("leaf_cid") != leaf_cids[idx]):
                    logger.warning(
                        "FBL leaf %s checkpoint CID mismatch (recorded "
                        "%s, presented %s); discarding and re-uploading",
                        idx, row.get("leaf_cid"),
                        leaf_cids[idx] if idx < len(leaf_cids) else None)
                    store.discard_leaf(file_sha256, idx)

            if candidates is None:
                if pinned_ids is not None:
                    candidates = [int(p) for p in pinned_ids]
                else:
                    candidates = [
                        int(p) for p in (upload_params.get("providerIds")
                                         or [])]
            global_exclude = {int(p) for p in (exclude_ids or set())}
            global_exclude |= {
                int(p) for p in
                (getattr(self, "_non_public_provider_ids", set()) or set())}
            rep_store = reputation_store
            run_state: Dict[str, Any] = {
                "excluded": set(global_exclude),
                "global_exclude": set(global_exclude),
                "consecutive": {},
                "failures": [],
                "fatal": None,
            }

            # Re-probe committed-but-unverified leaves first (transport
            # unknowns consume nothing; definitive misses re-upload).
            for idx in store.unverified_leaf_indexes(file_sha256):
                rows = {int(r["leaf_index"]): r
                        for r in store.leaves(file_sha256)}
                row = rows.get(idx)
                if not row or not row.get("piece_cid"):
                    continue
                verdict = await self._probe_leaf_piece(
                    str(row["piece_cid"]), row.get("provider_id"),
                    network_mode)
                if verdict is True:
                    store.record_leaf_verified(file_sha256, idx)
                    self._record_fbl_provider_success(
                        rep_store, row.get("provider_id"),
                        str(row["piece_cid"]), row.get("data_set_id"), True)
                elif verdict is False:
                    logger.warning(
                        "FBL leaf %s re-probe definitively misses piece "
                        "%s; discarding commitment for re-upload",
                        idx, row["piece_cid"])
                    self._record_fbl_provider_failure(
                        rep_store, row.get("provider_id"))
                    store.discard_leaf(file_sha256, idx)
                    if row.get("provider_id") is not None:
                        run_state["excluded"].add(
                            int(row["provider_id"]))

            missing = store.missing_leaf_indexes(file_sha256)
            if missing:
                try:
                    concurrency = int(
                        self._pipeline_value("fbl_leaf_concurrency", 3, cfg)
                        or 3)
                except (TypeError, ValueError):
                    concurrency = 3
                concurrency = max(1, min(16, concurrency))
                # Disk precheck (kept): never start slicing what cannot fit.
                try:
                    free = shutil.disk_usage(tmpdir).free
                except Exception:
                    free = None
                if free is not None and free < leaf_size * concurrency:
                    err = ("No space left on device while slicing FBL "
                           "leaves (precheck)")
                    store.set_state(file_sha256, "parked", error=err,
                                    error_class="local_disk")
                    if fbl_state is not None:
                        fbl_state["checkpoint_preserved"] = True
                    raise RuntimeError(err)

                attempts_base = {
                    int(r["leaf_index"]): int(r.get("attempts") or 0)
                    for r in store.leaves(file_sha256)}
                queue: asyncio.Queue = asyncio.Queue()
                for idx in missing:
                    queue.put_nowait(idx)

                async def _worker(worker_id: int) -> None:
                    while not queue.empty():
                        if run_state["fatal"] is not None:
                            return
                        idx = queue.get_nowait()
                        offset, length = spans[idx]
                        try:
                            await self._upload_one_fbl_leaf(
                                index=idx, offset=int(offset),
                                length=int(length),
                                expected_leaf_cid=leaf_cids[idx],
                                total_leaves=len(spans),
                                worker_id=worker_id,
                                file_to_upload=file_to_upload,
                                tmpdir=tmpdir, store=store,
                                file_sha256=file_sha256,
                                attempts_base=attempts_base.get(idx, 0),
                                base_params=upload_params,
                                upload_metadata=upload_metadata,
                                candidates=candidates,
                                rep_store=rep_store,
                                network_mode=network_mode,
                                run_state=run_state)
                        except _FblRunAborted as ab:
                            if run_state["fatal"] is None:
                                run_state["fatal"] = ab
                            run_state["failures"].append(
                                (str(ab), ab.error_class))
                        except Exception as exc:  # defensive: one leaf
                            # must never kill the pool unparked
                            run_state["failures"].append(
                                (str(exc), self._classify_fbl_error(exc)))
                            logger.error(
                                "FBL leaf %s failed unexpectedly: %s",
                                idx, exc, exc_info=True)
                        finally:
                            queue.task_done()

                workers = [asyncio.create_task(_worker(w))
                           for w in range(min(concurrency, len(missing)))]
                await asyncio.gather(*workers)

            missing_after = store.missing_leaf_indexes(file_sha256)
            unverified_after = store.unverified_leaf_indexes(file_sha256)
            if missing_after or unverified_after:
                if fbl_state is not None:
                    fbl_state["checkpoint_preserved"] = True
                fatal: Optional[_FblRunAborted] = run_state["fatal"]
                if fatal is not None:
                    store.set_state(file_sha256, "parked", error=str(fatal),
                                    error_class=fatal.error_class)
                    raise RuntimeError(str(fatal)) from fatal
                if run_state["failures"]:
                    err_text, err_class = run_state["failures"][0]
                elif unverified_after:
                    err_text = (f"FBL leaves pending verification: "
                                f"{unverified_after}")
                    err_class = "transport_unknown"
                else:
                    err_text = f"FBL leaves missing: {missing_after}"
                    err_class = "transport_unknown"
                store.set_state(file_sha256, "parked", error=err_text,
                                error_class=err_class)
                raise RuntimeError(
                    f"FBL upload parked (missing={len(missing_after)} "
                    f"unverified={len(unverified_after)}): {err_text}")

            store.set_state(file_sha256, "leaves_complete")
            leaf_pieces: List[Dict[str, Any]] = [
                {"cid": str(r["leaf_cid"]), "piece": str(r["piece_cid"]),
                 "length": int(r["leaf_length"])}
                for r in store.leaves(file_sha256)]
            root_bytes, blocks = encode_root(
                [(p["length"], cid_str_to_bytes(p["cid"]))
                 for p in leaf_pieces])
            root_cid_str = cid_bytes_to_str(root_bytes)
            manifest_bytes = build_manifest_car(
                root_bytes, blocks, leaf_pieces)
            try:
                manifest_result = await self._upload_fbl_manifest(
                    store=store, file_sha256=file_sha256,
                    root_cid_str=root_cid_str,
                    manifest_bytes=manifest_bytes, tmpdir=tmpdir,
                    base_params=upload_params,
                    upload_metadata=upload_metadata,
                    candidates=candidates, rep_store=rep_store,
                    network_mode=network_mode, run_state=run_state)
            except _FblRunAborted as ab:
                if fbl_state is not None:
                    fbl_state["checkpoint_preserved"] = True
                store.set_state(file_sha256, "parked", error=str(ab),
                                error_class=ab.error_class)
                raise RuntimeError(str(ab)) from ab

            store.set_state(file_sha256, "completed")
            counts = store.leaf_copy_counts(file_sha256)
            min_copies = min(counts.values()) if counts else 0
            range_counts: Dict[int, int] = {}
            for copy in store.leaf_copies(file_sha256):
                if copy.get("range_capable"):
                    li = int(copy["leaf_index"])
                    range_counts[li] = range_counts.get(li, 0) + 1
            min_range = (min(range_counts.get(i, 0)
                             for i in range(len(spans))) if spans else 0)
            manifest_result = dict(manifest_result or {})
            manifest_result["fblMinLeafCopies"] = min_copies
            manifest_result["fblMinRangeCapableLeafCopies"] = min_range
            manifest_result["fblReplicationDegraded"] = bool(
                target_copies > 1 and min_copies < target_copies)
            return manifest_result, leaf_pieces, root_cid_str
        finally:
            shutil.rmtree(tmpdir, ignore_errors=True)
            try:
                store.close()
            except Exception:
                pass

    async def _upload_to_filecoin(
        self,
        video_path: str,
        config: Dict[str, Any],
        encryption_metadata: Optional[EncryptionMetadata],
        on_progress: Callable[[str, int, int, int], Awaitable[None]],
        *,
        video_id: Optional[int] = None,
        original_hash: Optional[str] = None,
        metadata_path: Optional[str] = None,
        data_to_encrypt_hash: Optional[str] = None,
        expected_fbl_sha256: Optional[str] = None,
        fbl_state: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Upload content to Filecoin via Synapse SDK.
        
        The process:
        1. Connect to Synapse
        2. Upload file to Filecoin
        3. Wait for transaction confirmation (optional)
        4. Return CIDs and transaction hash
        
        Uses _js_call_with_retry for all JS runtime calls to handle
        bridge restart scenarios gracefully during concurrent uploads.
        
        Args:
            video_path: Path to video file
            config: Filecoin configuration
            encryption_metadata: Encryption metadata if encrypted
            on_progress: Progress callback
            
        Returns:
            Dictionary with upload result
            
        Raises:
            RuntimeError: If upload fails
        """
        # Determine file to upload (encrypted or original)
        file_to_upload = video_path
        if encryption_metadata and encryption_metadata.ciphertext:
            if os.path.exists(encryption_metadata.ciphertext):
                file_to_upload = encryption_metadata.ciphertext
                logger.info(f"Using encrypted file for upload: {file_to_upload}")

        if not os.path.exists(file_to_upload):
            raise FileNotFoundError(f"File to upload not found: {file_to_upload}")

        # Connect to Synapse with network configuration
        logger.info("Connecting to Synapse...")

        filecoin_mode = self._config.get(
            "filecoin_network_mode",
            self._config.get("network_mode", "testnet"),
        )
        rpc_url = self._config.get("filecoin_rpc_url")
        if not rpc_url:
            rpc_url = get_network_config(filecoin_mode).filecoin_rpc_url

        try:
            await self._js_call_with_retry(
                "synapse.connect",
                {
                    "rpcUrl": rpc_url,
                    "networkMode": filecoin_mode,
                },
                timeout=120.0,
            )
        except Exception as e:
            logger.error(f"Failed to connect to Synapse: {e}")
            raise RuntimeError(f"Synapse connection failed: {e}") from e

        await on_progress(STAGE_CONNECTING, CONNECTION_PERCENT, 0, 0)
        
        # Upload to Filecoin
        # Note: Progress 20% from synapse means CAR file created, not actual upload started
        await on_progress(STAGE_PREPARING, CAR_CREATION_PERCENT, 0, 0)
        
        logger.info(f"Starting Filecoin upload for: {file_to_upload}")

        # Reputation-driven high replication: explicit providerIds on
        # every multi-copy upload (no SDK auto-selection). At target=1
        # the legacy single-call shape is kept and no registry call is
        # made. Initial batch over-provisions +20% for expected failures.
        target_copies = max(1, int(config.get("synapse_copies", 1) or 1))
        min_copies = max(1, int(config.get("synapse_min_copies", 1) or 1))
        pinned_ids = [int(p) for p in (config.get("synapse_provider_ids") or [])]
        exclude_ids = {int(p) for p in (config.get("synapse_exclude_provider_ids") or [])}
        candidates: List[int] = list(pinned_ids)
        initial_provider_ids: List[int] = list(pinned_ids)
        # FBL is decided up front: oversize files pick leaf providers by
        # reputation even at target=1 (one copy per leaf, topped up later).
        from haven_cli.services.fbl import fbl_required_for_size

        use_fbl = fbl_required_for_size(os.path.getsize(file_to_upload))
        store = None
        if target_copies > 1 or use_fbl:
            try:
                store = self._reputation_store(config)
            except Exception as exc:
                logger.warning(
                    "Reputation store unavailable (%s); FBL leaf picking "
                    "degrades to configured providers", exc)
                store = None
            if not pinned_ids:
                candidates = await self._list_provider_candidates(config)
                if store is not None and target_copies > 1:
                    import math

                    initial_provider_ids = store.pick_providers(
                        candidates, math.ceil(target_copies * 1.2),
                        exclude=exclude_ids)
            elif len(initial_provider_ids) < target_copies:
                initial_provider_ids = initial_provider_ids[:target_copies]

        # Dynamic per-DAO tag: the gate token contract for this upload,
        # stamped on the data set as gate=<address> alongside source=haven
        # so storage aggregates per DAO on-chain. Empty when ungated.
        _gate_token = ""
        if encryption_metadata is not None:
            _gate = getattr(encryption_metadata, "gate", None)
            if isinstance(_gate, dict):
                _gate_token = str(_gate.get("tokenAddress") or "")
        if not _gate_token:
            _pipeline_cfg2 = self._config.get("pipeline") or {}
            _gate_token = str(
                self._config.get("token_contract")
                or (_pipeline_cfg2.get("token_contract") if isinstance(_pipeline_cfg2, dict) else "")
                or config.get("token_contract")
                or ""
            )
        upload_metadata = {
            "encrypted": encryption_metadata is not None,
            "gate": _gate_token.strip().lower(),
            "dataSetId": config.get("data_set_id"),
            # Item 12: freshDataSet forces a new dataset for
            # the first upload of a new AOL epoch.
            "freshDataSet": "1" if config.get("epoch_fresh_dataset") else "0",
        }
        upload_params: Dict[str, Any] = {
            "filePath": file_to_upload,
            "metadata": upload_metadata,
            "onProgress": True,
        }
        if target_copies > 1:
            upload_params["copies"] = len(initial_provider_ids) or target_copies
            if initial_provider_ids:
                upload_params["providerIds"] = initial_provider_ids
            if exclude_ids:
                upload_params["excludeProviderIds"] = sorted(exclude_ids)

        batch_count = max(1, int(config.get("synapse_upload_batches", 3) or 3))

        # FBL multi-piece path: a file whose stored bytes cannot fit one
        # piece is sliced into leaves, each uploaded as its own piece,
        # with one FBL root CID over all of them (haven-aol PLAN.md §7).
        # Files at or under the cap keep the single-piece path above and
        # below bit-for-bit. Resumable FBL (FBL plan): each leaf costs one
        # copy and is persisted in the progress store as it commits, so
        # any failure parks the file and the next run resumes at the
        # first missing leaf. Replication above one copy per leaf is
        # topped up per leaf by the drain after completion — the file is
        # done (and downloadable) at one verified copy per leaf, with
        # replication_degraded reported until top-up reaches target.
        fbl_leaf_pieces: Optional[List[Dict[str, Any]]] = None
        fbl_root_cid: Optional[str] = None
        if use_fbl:
            logger.info(
                "FBL layout for oversize file %s (%s bytes): slicing into leaf pieces",
                file_to_upload, os.path.getsize(file_to_upload),
            )
            try:
                result, fbl_leaf_pieces, fbl_root_cid = await self._upload_fbl(
                    file_to_upload, upload_params, upload_metadata,
                    config=config, reputation_store=store,
                    candidates=candidates, pinned_ids=pinned_ids,
                    exclude_ids=exclude_ids, target_copies=target_copies,
                    video_path=video_path, video_id=video_id, job_id=self._job_id,
                    encryption_metadata=encryption_metadata,
                    original_hash=original_hash,
                    metadata_path=metadata_path,
                    data_to_encrypt_hash=data_to_encrypt_hash,
                    expected_fbl_sha256=expected_fbl_sha256,
                    fbl_state=fbl_state)
            except Exception as e:
                # No blanket _record_failed_providers here (plan §4):
                # provider outcomes are recorded inside the leaf loop,
                # per provider per leaf, after probing — wallet,
                # transport, and disk failures never pollute reputation.
                logger.error(f"Filecoin FBL upload failed: {e}")
                raise RuntimeError(f"Upload to Filecoin failed: {e}") from e
        else:
          try:
            result = await self._initial_upload(
                upload_params, initial_provider_ids, batch_count)
          except Exception as e:
            logger.error(f"Filecoin upload failed: {e}")
            # The initial batch produced no committed copy. Record the
            # providers we tried as failures so a failed run still teaches
            # reputation (unless this is a wallet/balance problem, which is
            # not the providers' fault).
            if store is not None and not self._is_insufficient_balance_error(e):
                await self._record_failed_providers(store, initial_provider_ids)
            raise RuntimeError(f"Upload to Filecoin failed: {e}") from e

        if target_copies > 1 and store is not None and not use_fbl:
            non_public_ids = set(getattr(self, "_non_public_provider_ids", set()))
            for raw in result.get("nonPublicProviders") or []:
                try:
                    non_public_ids.add(int(raw))
                except (TypeError, ValueError):
                    continue
            result = await self._top_up_to_target(
                result=result,
                file_to_upload=file_to_upload,
                upload_metadata=upload_metadata,
                target_copies=target_copies,
                min_copies=min_copies,
                candidates=candidates,
                exclude_ids=exclude_ids,
                store=store,
                non_public_ids=non_public_ids,
            )

        await on_progress(STAGE_CONFIRMING, CONFIRMATION_PERCENT, 0, 0)

        from haven_cli.services.piece_cid import require_piece_cid

        piece_cid = require_piece_cid(
            result.get("pieceCid") or result.get("dealId", ""),
            context="Filecoin video upload",
        )

        try:
            foc = verify_foc_upload_js_result(result, context="Filecoin video upload", min_copies=min_copies)
        except FocUploadError as exc:
            raise RuntimeError(str(exc)) from exc

        if foc.degraded:
            logger.warning(
                "FOC upload degraded but retrievable: %s/%s range-capable "
                "copies (complete=%s); accepting as uploaded and "
                "continuing to Arkiv sync with IPFS cid %s "
                "(failedAttempts=%s)",
                foc.range_capable_copy_count, foc.target_copies or foc.copy_count,
                foc.complete, foc.ipfs_cid,
                [dict(a) for a in foc.failed_attempts])
        logger.info(
            "FOC commit verified: piece_cid=%s copies=%s data_set_id=%s provider=%s owner=%s",
            foc.piece_cid,
            foc.copy_count,
            foc.data_set_id,
            foc.service_provider or "(unknown)",
            foc.catalog_owner or "(unknown)",
        )

        # Committed identity, captured before any retrievability wait so
        # a not-yet-retrievable verdict can park it in the sink.
        sink_result: Dict[str, Any] = {
            "root_cid": fbl_root_cid or foc.ipfs_cid,
            "piece_cid": foc.piece_cid,
            "filecoin_data_set_id": foc.data_set_id,
            "filecoin_uploaded_at": datetime.now(timezone.utc).isoformat(),
        }

        verify_params: Dict[str, Any] = {"pieceCid": foc.piece_cid}
        if foc.catalog_owner:
            verify_params["catalogOwner"] = foc.catalog_owner

        try:
            await self._js_call_with_retry(
                "synapse.verifyPieceRetrieval",
                verify_params,
                timeout=600.0,
                max_retries=1,
            )
            logger.info("FOC piece retrievability verified")
        except Exception as e:
            # Verification failure is not fatal - the upload succeeded
            logger.warning(f"FOC retrievability verification failed (non-fatal): {e}")

        # Item 9: persist the provider-health verdict per upload. True means
        # getStatus reached active/confirmed (or wait_for_deal is off, in
        # which case the operator opted out of verification).
        retrievability_confirmed = not config.get("wait_for_deal", False)

        if config.get("wait_for_deal", False):
            logger.info("Waiting for FOC retrievability confirmation...")
            try:
                status_params: Dict[str, Any] = {
                    "cid": fbl_root_cid or result["cid"],
                    "pieceCid": foc.piece_cid,
                }
                if foc.catalog_owner:
                    status_params["catalogOwner"] = foc.catalog_owner

                status = await self._js_call_with_retry("synapse.getStatus", status_params)
                max_wait_attempts = 60
                attempts = 0

                def _is_retrievable(status_payload: Dict[str, Any]) -> bool:
                    if status_payload.get("retrievable"):
                        return True
                    return status_payload.get("status") in ("active", "confirmed")

                while not _is_retrievable(status) and attempts < max_wait_attempts:
                    await asyncio.sleep(5)
                    status = await self._js_call_with_retry("synapse.getStatus", status_params)
                    attempts += 1
                    logger.debug(
                        "FOC retrieval status: %s (attempt %s)",
                        status.get("status"),
                        attempts,
                    )

                if not _is_retrievable(status):
                    # Item 9: a seed that is not retrievable is NOT a seed.
                    # Logging a warning and returning success would persist a
                    # CID for content the provider cannot serve, and the next
                    # run would skip it (Tier-1 dedup) — silently losing the
                    # seed. Fail loudly instead: the outer handler marks the
                    # UploadJob failed and no CID is written, so item 3's
                    # retry-without---force path can pick it up next cycle.
                    msg = (
                        f"FOC piece retrievability NOT confirmed after "
                        f"{attempts} attempts (status={status.get('status')}, "
                        f"retrievable={status.get('retrievable')}); "
                        f"refusing to mark upload completed — dead storage "
                        f"provider or not-yet-active piece"
                    )
                    logger.error("Storage provider health: %s", msg)
                    raise _RetrievabilityNotConfirmed(msg, result=sink_result)
                else:
                    logger.info("FOC piece retrievability confirmed")
                    retrievability_confirmed = True
            except _RetrievabilityNotConfirmed:
                raise  # propagate the explicit dead-provider failure
            except Exception as e:
                # RPC/transport errors while polling are also treated as a
                # failure to prove the seed lives (fail closed, retryable).
                logger.error(
                    "Could not confirm FOC retrieval status: %s; "
                    "failing upload so it is retried next cycle.", e,
                )
                raise _RetrievabilityNotConfirmed(
                    f"Could not confirm FOC retrieval status: {e}",
                    result=sink_result,
                ) from e

        # BUG HISTORY: ``STAGE_COMPLETE`` (100%) used to be emitted here, but at
        # this point the caller in ``_do_upload`` still needs to:
        #   * upload the VLM AI.json (a whole second upload)
        #   * encrypt the CID for Arkiv sync
        #   * persist root_cid + piece_cid to the database
        # The TUI would show "upload 100%" for 5-30+ seconds with no CID
        # visible before the upload row finally flipped to "completed".
        # We now emit ``STAGE_FINALIZING`` (95%) here and let ``_do_upload``
        # emit the real 100% only after the DB write lands.
        await on_progress(STAGE_FINALIZING, FINALIZING_PERCENT, 0, 0)

        logger.info(f"Network upload complete. CID: {result.get('cid', '')}")

        uploaded_at = datetime.now(timezone.utc)

        return {
            "root_cid": fbl_root_cid or foc.ipfs_cid,
            "piece_cid": foc.piece_cid,
            "deal_id": foc.piece_cid,
            # FBL only: layout tag + ordered leaf index. ``piece_cid``
            # above is the manifest piece; readers resolve the root CID
            # through ``leaf_pieces`` (see cli/download.py).
            "layout": "fbl-v1" if use_fbl else None,
            "leaf_pieces": fbl_leaf_pieces,
            "manifest_piece_cid": foc.piece_cid if use_fbl else None,
            "transaction_hash": result.get("txHash", ""),
            "filecoin_data_set_id": foc.data_set_id,
            "filecoin_uploaded_at": uploaded_at.isoformat(),
            "filecoin_service_provider": foc.service_provider or None,
            "foc_copy_count": foc.copy_count,
            # FBL: replication accounting is per leaf (plan §3/§7) — the
            # manifest's own single copy is not the file's replication.
            # Committed/range counts are the per-leaf minimum across
            # leaves; degraded until every leaf reaches target copies.
            "target_copies": target_copies if use_fbl else foc.target_copies,
            "committed_copies": (
                int(result.get("fblMinLeafCopies", foc.committed_copies))
                if use_fbl else foc.committed_copies),
            "range_capable_copy_count": (
                int(result.get("fblMinRangeCapableLeafCopies",
                               foc.range_capable_copy_count))
                if use_fbl else foc.range_capable_copy_count),
            "failed_providers": list(foc.failed_providers),
            "replication_degraded": (
                bool(result.get("fblReplicationDegraded", foc.degraded))
                if use_fbl else foc.degraded),
            # Item 9: provider-health verdict, persisted per video below.
            "foc_retrievable": retrievability_confirmed,
            # Tri-state: proven | degraded. Both proceed to Arkiv;
            # below-floor raised above and never reaches here.
            "upload_outcome": foc.outcome,
        }
    
    async def _upload_vlm_json(
        self,
        ai_json_path: str,
        config: Dict[str, Any],
        parent_cid: str,
    ) -> Dict[str, Any]:
        """Upload VLM AI.json file to Filecoin via Synapse SDK.
        
        This uploads the AI analysis JSON file separately from the video,
        allowing the backend to reference it by CID for Arkiv sync.
        
        Uses _js_call_with_retry for resilience during concurrent operations.
        
        Args:
            ai_json_path: Path to the AI.json file
            config: Filecoin configuration
            parent_cid: CID of the parent video file (for metadata linking)
            
        Returns:
            Dictionary with upload result
            
        Raises:
            RuntimeError: If upload fails
        """
        logger.info(f"Uploading VLM AI.json to Filecoin: {ai_json_path}")
        
        # Verify file exists
        if not os.path.exists(ai_json_path):
            raise FileNotFoundError(f"AI.json file not found: {ai_json_path}")
        
        try:
            result = await self._js_call_with_retry(
                "synapse.upload",
                {
                    "filePath": ai_json_path,
                    "metadata": {
                        "type": "vlm_analysis",
                        "parentCid": parent_cid,
                        "dataSetId": config.get("data_set_id"),
                    },
                    "onProgress": False,  # Disable progress for secondary upload
                },
                timeout=60.0,  # Shorter timeout for smaller JSON files
            )
        except Exception as e:
            logger.error(f"VLM AI.json upload failed: {e}")
            raise RuntimeError(f"Upload of VLM AI.json to Filecoin failed: {e}") from e
        
        logger.info(f"VLM AI.json upload complete. CID: {result.get('cid', '')}")
        
        return {
            "root_cid": foc.ipfs_cid,
            "piece_cid": result.get("pieceCid") or result.get("dealId", ""),
            "deal_id": result.get("dealId", ""),
            "transaction_hash": result.get("txHash", ""),
        }
    
    async def _encrypt_cid(
        self,
        cid: str,
        content_gate: Dict[str, Any],
        context: PipelineContext,
    ) -> Dict[str, Any]:
        """Encrypt the CID with local Haven-AOL logic for Arkiv sync."""
        logger.info(f"Encrypting CID for Arkiv sync: {cid[:30]}...")

        token_address = str(content_gate.get("tokenAddress", "")).strip()
        if not token_address:
            raise RuntimeError("content gate missing tokenAddress for CID encryption")
        try:
            threshold = int(str(content_gate.get("threshold", "1")))
        except (TypeError, ValueError) as exc:
            raise RuntimeError("Invalid gate threshold in content encryption metadata") from exc

        chain_raw = str(content_gate.get("chain", "")).strip()
        if chain_raw:
            chain = normalize_haven_aol_chain(chain_raw)
        else:
            pipeline_cfg = self._config.get("pipeline")
            config_chain = getattr(pipeline_cfg, "evm_chain", None) if pipeline_cfg is not None else self._config.get("evm_chain")
            configured_chain = context.options.get("evm_chain") or config_chain
            if not configured_chain:
                raise RuntimeError(
                    "evm_chain is required for CID encryption "
                    "(set gate.chain, --evm-chain, or pipeline.evm_chain)."
                )
            chain = normalize_haven_aol_chain(str(configured_chain))

        try:
            from haven_cli.crypto.fee import (
                GATE_MODE_PER_CID,
                GATE_MODE_PER_EPOCH,
                encrypt_bytes_fee,
            )
            from haven_cli.crypto.epoch_key_cache import epoch_aes_key_cache

            # Preserve the content gate's mode: mode 1 seals per-CID with
            # no epoch; mode 3 reuses the epoch bucket (content epoch, or
            # the wall-clock epoch when the gate carries none).
            raw_version = content_gate.get("version")
            try:
                content_mode = int(raw_version)  # type: ignore[arg-type]
            except (TypeError, ValueError):
                raise RuntimeError(
                    f"Invalid gate version in content gate: {raw_version!r}"
                )
            if content_mode not in (GATE_MODE_PER_CID, GATE_MODE_PER_EPOCH):
                raise RuntimeError(
                    f"Unsupported content gate version: {raw_version!r}"
                )
            if content_mode == GATE_MODE_PER_CID:
                encrypted = encrypt_bytes_fee(
                    cid.encode("utf-8"),
                    chain=chain,
                    token_address=token_address,
                    threshold=threshold,
                    cid=cid,
                    gate_mode=content_mode,
                )
            else:
                raw_epoch = content_gate.get("epoch")
                if raw_epoch is None:
                    effective_epoch: int | None = None
                else:
                    try:
                        effective_epoch = int(str(raw_epoch))
                    except (TypeError, ValueError) as exc:
                        raise RuntimeError(
                            "Invalid gate epoch in content encryption metadata"
                        ) from exc
                if effective_epoch is None:
                    # No epoch on the gate: mint via the epoch cache so the
                    # CID layer shares the content epoch's KEK bucket.
                    from haven_cli.crypto.fee import mint_epoch_kek
                    from haven_cli.crypto.epoch_key_cache import EpochAesKeyCache
                    from haven_aol.v3 import current_epoch

                    eff = 0 if threshold == 0 else current_epoch()
                    from haven_cli.crypto.epoch_key_cache import EpochAesKey

                    def _mint() -> EpochAesKey:
                        raw, wrapped = mint_epoch_kek(
                            chain=chain, token_address=token_address,
                            threshold=threshold, epoch=eff,
                        )
                        return EpochAesKey(raw_key=raw, encrypted_aes_key_b64=wrapped)

                    key = EpochAesKeyCache.make_key(
                        chain=chain, token_address=token_address,
                        threshold=threshold, epoch=eff,
                    )
                    cached = epoch_aes_key_cache.get_or_create(key, _mint)
                    encrypted = encrypt_bytes_fee(
                        cid.encode("utf-8"),
                        chain=chain,
                        token_address=token_address,
                        threshold=threshold,
                        cid=cid,
                        epoch=eff,
                        kek=cached.raw_key,
                        wrapped_kek_b64=cached.encrypted_aes_key_b64,
                        gate_mode=content_mode,
                    )
                else:
                    encrypted = encrypt_bytes_fee(
                        cid.encode("utf-8"),
                        chain=chain,
                        token_address=token_address,
                        threshold=threshold,
                        cid=cid,
                        epoch=effective_epoch,
                        gate_mode=content_mode,
                    )
            logger.info(f"CID encrypted successfully")
            cid_gate = merge_encrypt_result_gate(encrypted["gate"], encrypted["encrypted_key_b64"])
            return {
                "encryptedCid": base64.b64encode(encrypted["ciphertext_bytes"]).decode("ascii"),
                "encryptedKey": encrypted["encrypted_key_b64"],
                "gate": cid_gate,
            }
        except Exception as e:
            logger.error(f"CID encryption failed: {e}")
            raise RuntimeError(f"CID encryption failed: {e}") from e

    def _categorize_error(self, error: Exception) -> ErrorCategory:
        """Categorize error for retry decisions.
        
        Network errors are transient and can be retried.
        Configuration errors are permanent.
        Insufficient balance errors are permanent (user must fund wallet).
        
        Args:
            error: The exception to categorize
            
        Returns:
            ErrorCategory for the error
        """
        error_str = str(error).lower()
        error_type = type(error).__name__.lower()

        # A committed-but-unretrievable piece must not be re-uploaded
        # in-run: the retrievability sink owns its retries now.
        if isinstance(error, _RetrievabilityNotConfirmed):
            return ErrorCategory.PERMANENT

        # Permanent FBL aborts (e.g. abandoned mismatched checkpoint) must
        # not be retried inside UploadStep.process(). Walk __cause__ since
        # _upload_to_filecoin wraps FBL errors in RuntimeError.
        cur: Optional[BaseException] = error
        seen_ids: set[int] = set()
        while cur is not None and id(cur) not in seen_ids:
            seen_ids.add(id(cur))
            if isinstance(cur, _FblRunAborted) and cur.error_class == "permanent":
                return ErrorCategory.PERMANENT
            cur = getattr(cur, "__cause__", None)

        # CRITICAL: Insufficient balance errors are PERMANENT - don't retry
        # These require user action (funding wallet) and retrying wastes time
        balance_error_patterns = [
            "insufficient balance",
            "insufficient funds",
            "actor balance less than needed",
            "syserrsenderstateinvalid",
            "retcode=2",
            "not enough funds",
            "sender has insufficient funds",
            "insufficient usdfc",
        ]
        for pattern in balance_error_patterns:
            if pattern in error_str:
                logger.warning(f"Detected insufficient balance error (non-retryable): {error}")
                return ErrorCategory.PERMANENT
        
        # Check for JSON-RPC insufficient balance error code
        if isinstance(error, JSONRPCError):
            if error.code == JSONRPCErrorCode.INSUFFICIENT_BALANCE:
                logger.warning(f"Detected JSON-RPC insufficient balance error (non-retryable): {error}")
                return ErrorCategory.PERMANENT
        
        # Permanent errors (no retry) - check first for wrapped errors
        permanent_patterns = [
            "unauthorized",
            "forbidden",
            "401",
            "403",
            "404",
            "bad request",
            "invalid api key",
            "not configured",
            "not found",
        ]
        
        for pattern in permanent_patterns:
            if pattern in error_str:
                return ErrorCategory.PERMANENT
        
        # Transient errors (retry)
        transient_patterns = [
            "timeout",
            "connection",
            "network",
            "rate limit",
            "503",
            "502",
            "504",
            "temporary",
            "unavailable",
        ]
        
        for pattern in transient_patterns:
            if pattern in error_str:
                return ErrorCategory.TRANSIENT
        
        # ValueError and TypeError are typically permanent (programming errors)
        if error_type in ("valueerror", "typeerror"):
            return ErrorCategory.PERMANENT
        
        return ErrorCategory.UNKNOWN
    
    async def _update_database(
        self,
        video_path: str,
        result: UploadResult,
    ) -> None:
        """Update database with upload result.
        
        Args:
            video_path: Path to the video file
            result: Upload result with CID information
        """
        try:
            with get_db_session() as session:
                repo = VideoRepository(session)
                video = repo.get_by_source_path(video_path)
                
                if video:
                    update_kwargs: Dict[str, Any] = {
                        "cid": result.root_cid,
                        "piece_cid": result.piece_cid,
                    }
                    if result.filecoin_data_set_id:
                        update_kwargs["filecoin_data_set_id"] = result.filecoin_data_set_id
                    if result.filecoin_uploaded_at:
                        try:
                            uploaded_at = datetime.fromisoformat(result.filecoin_uploaded_at)
                            if uploaded_at.tzinfo is None:
                                uploaded_at = uploaded_at.replace(tzinfo=timezone.utc)
                            update_kwargs["filecoin_uploaded_at"] = uploaded_at
                        except ValueError:
                            update_kwargs["filecoin_uploaded_at"] = datetime.now(timezone.utc)
                    # Include vlm_json_cid if available
                    if result.vlm_json_cid:
                        update_kwargs["vlm_json_cid"] = result.vlm_json_cid
                    # FBL index: layout tag + ordered leaf pieces, so a
                    # reader can resolve the root CID without Arkiv.
                    if result.layout:
                        update_kwargs["filecoin_layout"] = result.layout
                    if result.leaf_pieces:
                        update_kwargs["filecoin_pieces"] = result.leaf_pieces
                    
                    repo.update(video, **update_kwargs)
                    logger.info(
                        f"Updated database with CID for video: {video_path} "
                        f"(vlm_json_cid: {result.vlm_json_cid or 'N/A'})"
                    )
                else:
                    logger.warning(f"Video not found in database: {video_path}")
                    
        except Exception as e:
            # Log error but don't fail the step - upload succeeded
            logger.error(f"Failed to update database with upload result: {e}")
    
    # =========================================================================
    # Task 12: Job tracking helper methods
    # =========================================================================
    
    async def _create_upload_job(
        self,
        video_id: int,
        bytes_total: int,
    ) -> Optional[int]:
        """Create an UploadJob record for tracking.
        
        Args:
            video_id: Video ID
            bytes_total: Total bytes to upload
            
        Returns:
            Job ID or None if creation failed
        """
        try:
            from haven_cli.database.connection import get_db_session
            from haven_cli.database.repositories import UploadJobRepository
            
            with get_db_session() as session:
                repo = UploadJobRepository(session)

                # Abandon any prior 'uploading' job for this video. A new
                # upload attempt is starting, so a still-'uploading' row is
                # orphaned (e.g. the daemon was restarted/killed mid-upload,
                # or the connection wedged) and would otherwise leave the
                # TUI stuck at 0.0% forever. Mark it failed so the operator
                # sees a terminal state and the next attempt supersedes it.
                for stale in repo.get_by_video_id(video_id):
                    if stale.status == "uploading":
                        stale.status = "failed"
                        stale.error_message = (
                            "Abandoned: superseded by a new upload attempt"
                        )

                job = repo.create(
                    video_id=video_id,
                    target="filecoin",
                    status="uploading",
                    bytes_total=bytes_total,
                )
                logger.debug(f"Created UploadJob {job.id} for video {video_id}")
                return job.id
        except Exception as e:
            logger.warning(f"Failed to create UploadJob: {e}")
            return None
    
    async def _update_job_progress(
        self,
        video_id: int,
        bytes_uploaded: int,
        progress_percent: float,
        upload_speed: int = 0,
        stage: str = "uploading",
    ) -> None:
        """Update UploadJob progress.
        
        Args:
            video_id: Video ID
            bytes_uploaded: Bytes uploaded so far (actual network bytes)
            progress_percent: Progress percentage (0-100)
            upload_speed: Upload speed in bytes/sec (only during network upload)
            stage: Current upload stage (e.g., 'preparing', 'uploading', 'confirming')
        """
        try:
            from haven_cli.database.connection import get_db_session
            from haven_cli.database.repositories import UploadJobRepository, PipelineSnapshotRepository
            
            with get_db_session() as session:
                job_repo = UploadJobRepository(session)
                if self._job_id:
                    job_repo.update_progress(self._job_id, bytes_uploaded, upload_speed, stage)
                
                # Also update pipeline snapshot with accurate stage info
                snapshot_repo = PipelineSnapshotRepository(session)
                
                # Check if this job has already failed - don't overwrite failed status
                existing_snapshot = snapshot_repo.get_by_video_id(video_id)
                if existing_snapshot and existing_snapshot.overall_status == "failed":
                    # Job has already failed, only update progress metrics without changing status
                    snapshot_repo.update_bytes_metrics(
                        video_id=video_id,
                        uploaded_bytes=bytes_uploaded,
                    )
                    return
                
                # Store detailed stage in status field for visibility
                # Format: "upload:stage_name" to indicate upload sub-stage
                stage_detail = f"upload:{stage}" if stage != "uploading" else "upload"
                snapshot_repo.update_stage(
                    video_id=video_id,
                    stage=stage_detail,
                    status="active",
                    progress_percent=progress_percent,
                    stage_speed=upload_speed,
                )
                snapshot_repo.update_bytes_metrics(
                    video_id=video_id,
                    uploaded_bytes=bytes_uploaded,
                )
        except Exception as e:
            logger.debug(f"Failed to update UploadJob progress: {e}")
    
    async def _complete_upload_job(
        self,
        job_id: int,
        remote_cid: str,
        piece_cid: Optional[str] = None,
    ) -> None:
        """Mark UploadJob as completed.
        
        Args:
            job_id: Job ID
            remote_cid: Remote CID
            piece_cid: Piece CID (if available)
        """
        # Don't mark as completed if CID is empty - this indicates failure
        if not remote_cid:
            logger.warning(f"Cannot complete UploadJob {job_id}: empty remote_cid")
            return
            
        try:
            from haven_cli.database.connection import get_db_session
            from haven_cli.database.repositories import UploadJobRepository
            
            with get_db_session() as session:
                repo = UploadJobRepository(session)
                repo.complete_upload(job_id, remote_cid)
                logger.debug(f"Completed UploadJob {job_id}")
        except Exception as e:
            logger.warning(f"Failed to complete UploadJob: {e}")
    
    async def _fail_upload_job(self, job_id: int, error_message: str) -> None:
        """Mark UploadJob as failed.
        
        Args:
            job_id: Job ID
            error_message: Error description
        """
        try:
            from haven_cli.database.connection import get_db_session
            from haven_cli.database.models import UploadJob
            
            with get_db_session() as session:
                job = session.query(UploadJob).filter(UploadJob.id == job_id).first()
                if job:
                    job.status = "failed"
                    job.error_message = error_message
                    session.commit()
                logger.debug(f"Failed UploadJob {job_id}: {error_message}")
        except Exception as e:
            logger.warning(f"Failed to mark UploadJob as failed: {e}")
    
    async def _update_pipeline_snapshot(
        self,
        video_id: int,
        stage: str,
        progress_percent: float,
        status: str = "active",
        error: Optional[str] = None,
    ) -> None:
        """Update PipelineSnapshot for TUI dashboard.
        
        Args:
            video_id: Video ID
            stage: Current stage name
            progress_percent: Stage progress (0-100)
            status: Overall status
            error: Error message if failed
        """
        try:
            from haven_cli.database.connection import get_db_session
            from haven_cli.database.repositories import PipelineSnapshotRepository
            
            with get_db_session() as session:
                repo = PipelineSnapshotRepository(session)
                
                if status == "failed" and error:
                    repo.mark_error(video_id, stage, error)
                elif status == "completed":
                    repo.mark_completed(video_id)
                else:
                    repo.update_stage(
                        video_id=video_id,
                        stage=stage,
                        status=status,
                        progress_percent=progress_percent,
                    )
        except Exception as e:
            logger.debug(f"Failed to update PipelineSnapshot: {e}")

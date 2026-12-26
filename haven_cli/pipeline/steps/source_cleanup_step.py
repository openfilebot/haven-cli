"""Final-stage source cleanup — free local storage after sync.

Runs after the (final) sync step in the default pipeline, and after a
successful batch-sync flush in the batched pipeline. Deletes the
downloaded source files a plugin handed to the pipeline
(``source_cleanup_paths`` in context options: e.g. the torrent client's
content path, whose torrent entry the acquisition clients already drop
at download-complete with ``deleteFiles=false``/``delete-local-data=false``
so the bytes survive until the pipeline is done with them).

Opt-in via ``pipeline.source_cleanup_enabled``; disabled by default.
Refuses to run without a completed upload, without a completed sync
(when sync is enabled), or on Tier-1 dedup hits — matching CleanupStep.
"""

import logging
import shutil
from pathlib import Path

from haven_cli.pipeline.context import PipelineContext
from haven_cli.pipeline.events import EventType
from haven_cli.pipeline.results import StepResult
from haven_cli.pipeline.step import ConditionalStep

logger = logging.getLogger(__name__)

_REJECT = {Path("/"), Path.home()}


def _is_enabled(ctx_value: object, cfg_value: object) -> bool:
    if ctx_value is not None:
        return bool(ctx_value)
    if cfg_value is not None:
        return bool(cfg_value)
    return False


class SourceCleanupStep(ConditionalStep):
    @property
    def name(self) -> str:
        return "source_cleanup"

    @property
    def enabled_option(self) -> str:
        return "source_cleanup_enabled"

    @property
    def default_enabled(self) -> bool:
        return False

    def _enabled(self, context: PipelineContext) -> bool:
        return _is_enabled(
            context.options.get(self.enabled_option),
            self._config.get(self.enabled_option),
        )

    def source_paths(self, context: PipelineContext) -> list[Path]:
        raw = context.options.get("source_cleanup_paths") or []
        if isinstance(raw, (str, Path)):
            raw = [raw]
        paths = [Path(p) for p in raw if p]
        if not paths and context.video_path:
            paths = [Path(context.video_path)]
        return paths

    async def should_skip(self, context: PipelineContext) -> bool:
        if getattr(context, "skip_cleanup", False):
            self._skip_reason = "Tier 1 dedup: no upload performed, nothing to clean"
            return True
        if not self._enabled(context):
            self._skip_reason = "source_cleanup_enabled is disabled"
            return True
        if not (context.upload_result and context.upload_result.root_cid):
            self._skip_reason = "upload did not complete successfully (no root_cid)"
            return True
        sync_on = bool(
            context.options.get("sync_enabled") or context.options.get("arkiv_sync_enabled")
        )
        if sync_on and not getattr(context, "arkiv_entity_key", None):
            self._skip_reason = "sync did not complete (no arkiv_entity_key)"
            return True
        return False

    async def _get_skip_reason(self, context: PipelineContext) -> str:
        return getattr(self, "_skip_reason", "source_cleanup_enabled is disabled")

    def _delete(self, path: Path) -> int:
        if path in _REJECT or len(path.parts) < 2:
            logger.warning("Refusing to delete unsafe source path %s", path)
            return 0
        if path.is_symlink() or path.is_file():
            size = path.stat().st_size if path.exists() else 0
            path.unlink(missing_ok=True)
            return size
        if path.is_dir():
            total = sum(p.stat().st_size for p in path.rglob("*") if p.is_file())
            shutil.rmtree(path, ignore_errors=True)
            return total
        return 0

    async def process(self, context: PipelineContext) -> StepResult:
        deleted: list[str] = []
        failed: list[str] = []
        freed = 0
        await self._emit_event(
            EventType.CLEANUP_STARTED, context, {"video_path": context.video_path}
        )
        for path in self.source_paths(context):
            try:
                freed += self._delete(path)
                if not path.exists():
                    deleted.append(str(path))
                else:
                    failed.append(str(path))
            except OSError as exc:
                logger.warning("Source cleanup failed for %s: %s", path, exc)
                failed.append(str(path))
        await self._emit_event(
            EventType.CLEANUP_COMPLETE,
            context,
            {"video_path": context.video_path, "files_deleted": deleted, "bytes_freed": freed},
        )
        return StepResult.ok(
            self.name, files_deleted=deleted, files_failed=failed,
            bytes_freed=freed, partial=bool(failed),
        )

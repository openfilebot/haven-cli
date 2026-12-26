"""Final-stage source cleanup: delete downloaded source files after sync."""

from pathlib import Path
from types import SimpleNamespace

import pytest

from haven_cli.pipeline.context import PipelineContext
from haven_cli.pipeline.steps.source_cleanup_step import SourceCleanupStep


def _ctx(tmp_path: Path, **opts: object) -> tuple[PipelineContext, Path, Path]:
    src_dir = tmp_path / "torrent"
    src_dir.mkdir(exist_ok=True)
    src = src_dir / "movie.mp4"
    src.write_bytes(b"x" * 10)
    imported = tmp_path / "imports" / "movie.mp4"
    imported.parent.mkdir(exist_ok=True)
    imported.write_bytes(b"x" * 10)
    options = {
        "source_cleanup_enabled": True,
        "source_cleanup_paths": [str(src_dir)],
        "arkiv_sync_enabled": True,
    }
    options.update(opts)
    ctx = PipelineContext(source_path=imported, options=options)
    ctx.upload_result = SimpleNamespace(root_cid="bafy-test")
    ctx.arkiv_entity_key = "entity-1"
    return ctx, src_dir, imported


@pytest.mark.asyncio
async def test_deletes_source_tree_after_sync(tmp_path: Path) -> None:
    ctx, src_dir, imported = _ctx(tmp_path)
    step = SourceCleanupStep()
    assert await step.should_skip(ctx) is False
    result = await step.process(ctx)
    assert result.status.name == "SUCCESS" or result.is_success
    assert not src_dir.exists()
    assert imported.exists()  # the imported copy is CleanupStep's job


@pytest.mark.asyncio
async def test_skips_when_sync_did_not_complete(tmp_path: Path) -> None:
    ctx, src_dir, _ = _ctx(tmp_path)
    ctx.arkiv_entity_key = None
    step = SourceCleanupStep()
    assert await step.should_skip(ctx) is True
    assert src_dir.exists()


@pytest.mark.asyncio
async def test_disabled_by_default_and_dedup_skip(tmp_path: Path) -> None:
    ctx, src_dir, _ = _ctx(tmp_path, source_cleanup_enabled=False)
    assert await SourceCleanupStep().should_skip(ctx) is True
    ctx2, src_dir2, _ = _ctx(tmp_path)
    ctx2.skip_cleanup = True
    assert await SourceCleanupStep().should_skip(ctx2) is True
    assert src_dir.exists() and src_dir2.exists()


def test_default_pipeline_order_source_cleanup_last() -> None:
    from haven_cli.pipeline.manager import create_default_pipeline

    mgr = create_default_pipeline(config={"pipeline": {"source_cleanup_enabled": True}})
    assert mgr.step_names[-1] == "source_cleanup"
    assert mgr.step_names.index("sync") < mgr.step_names.index("source_cleanup")

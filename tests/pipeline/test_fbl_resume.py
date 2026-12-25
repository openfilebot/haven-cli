"""End-to-end tests for FBL restart/resume without re-encryption (Option 1 + Option 3).

Verifies that:
1. When an encrypted FBL upload is interrupted/killed after K leaves commit
   (leaving an ``in_progress`` or ``parked`` checkpoint) and the service
   restarts, ``PipelineManager.drain_fbl_and_requeue`` reuses the existing
   ``.encrypted`` ciphertext without re-encrypting, preserves the exact
   ``file_sha256``, uploads leaf K next (zero leaf re-uploads by CID), and
   faithfully restores ``EncryptionMetadata`` + ``original_hash`` (``pt_hash``)
   required by downstream Arkiv sync and cleanup.
2. Guardrail (Option 3): when the recorded ``.encrypted`` file is missing or
   its SHA-256 no longer matches the checkpoint, the orphaned checkpoint is
   marked terminally ``abandoned`` with a clear log line instead of silently
   minting a duplicate identity and leaving a zombie ``in_progress`` row.
3. Regression invariants: fresh uploads create exactly one checkpoint;
   completed uploads (``root_cid`` set) are never requeued (top-up only).
"""

from __future__ import annotations

import base64
import hashlib
import logging
import os
import sqlite3
import time
from pathlib import Path
from typing import Any, Dict, List, Optional
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from haven_cli.crypto.gate_metadata import (
    build_gate_metadata_v3,
    gate_metadata_any_to_json,
)
from haven_cli.pipeline.context import PipelineContext
from haven_cli.pipeline.manager import PipelineManager
from haven_cli.pipeline.results import StepResult
from haven_cli.pipeline.step import PipelineStep
from haven_cli.pipeline.steps.encrypt_step import EncryptStep
from haven_cli.pipeline.steps.upload_step import UploadStep
from haven_cli.services.arkiv_sync import _build_attributes, _build_payload
from haven_cli.services.fbl import cid_bytes_to_str, raw_leaf_cid_bytes
from haven_cli.services.fbl_progress import FblProgressStore

TOKEN_ADDR = "0x1111111111111111111111111111111111111111"
OWNER_WALLET = "0x2222222222222222222222222222222222222222"
CATALOG_OWNER = "0xb24ca10fb6907a2d94b0dc5dbea6b5e379d19ffd"


def _piece_cid(seed: bytes) -> str:
    return "bafkzcib" + cid_bytes_to_str(raw_leaf_cid_bytes(seed))[4:]


def _sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _make_plaintext(nbytes: int) -> bytes:
    out = bytearray()
    i = 0
    while len(out) < nbytes:
        out += hashlib.sha256(f"fbl-resume-pt-{i}".encode()).digest()
        i += 1
    return bytes(out[:nbytes])


class _SimulatedCrash(BaseException):
    """Hard process kill / crash raised mid-upload (bypasses normal park)."""


class _StubFblBridge:
    """Stub Synapse bridge tracking every uploaded leaf by raw leaf CID."""

    def __init__(
        self,
        *,
        providers: tuple[int, ...] = (2, 9),
        crash_after_leaves: Optional[int] = None,
        fail_leaf_index: Optional[int] = None,
    ) -> None:
        self.providers = list(providers)
        self.crash_after_leaves = crash_after_leaves
        self.fail_leaf_index = fail_leaf_index
        self.leaf_uploads: List[Dict[str, Any]] = []
        self.manifest_uploads: List[Dict[str, Any]] = []
        self.serving_pieces: set[str] = set()
        self._committed_count = 0

    def reset_faults(self) -> None:
        self.crash_after_leaves = None
        self.fail_leaf_index = None

    async def __call__(self, method: str, params: Optional[Dict[str, Any]] = None, **kwargs: Any) -> Any:
        params = params or {}
        if method == "synapse.connect":
            return None
        if method == "synapse.listProviders":
            piece = params.get("pieceCid")
            rows = []
            for p in self.providers:
                row: Dict[str, Any] = {
                    "providerId": str(p),
                    "serviceUrl": "https://sp.example",
                    "reachable": True,
                }
                if piece:
                    row["rangeCapable"] = piece in self.serving_pieces
                rows.append(row)
            return {"providers": rows}
        if method == "synapse.verifyPieceRetrieval":
            piece = str(params["pieceCid"])
            if piece in self.serving_pieces:
                return {"retrievable": True}
            raise RuntimeError("FOC retrieval probe failed: HTTP 404")
        if method != "synapse.upload":
            raise AssertionError(f"Unexpected JS bridge method: {method}")

        file_path = str(params["filePath"])
        raw = Path(file_path).read_bytes()
        pinned = [int(x) for x in (params.get("providerIds") or [])]
        provider = pinned[0] if pinned else self.providers[0]
        is_manifest = file_path.endswith("manifest.car")
        leaf_cid = cid_bytes_to_str(raw_leaf_cid_bytes(raw))
        piece = _piece_cid(raw)

        if is_manifest:
            self.serving_pieces.add(piece)
            self.manifest_uploads.append({
                "piece": piece,
                "provider": provider,
            })
            return {
                "cid": leaf_cid,
                "pieceCid": piece,
                "complete": True,
                "copies": [{
                    "dataSetId": "42",
                    "providerId": str(provider),
                    "rangeCapable": True,
                }],
                "catalogOwner": CATALOG_OWNER,
            }

        if (
            self.crash_after_leaves is not None
            and self._committed_count >= self.crash_after_leaves
        ):
            raise _SimulatedCrash("Simulated SIGKILL after committing K leaves")

        if (
            self.fail_leaf_index is not None
            and len(self.leaf_uploads) >= self.fail_leaf_index
        ):
            raise RuntimeError("RPC request failed")

        self._committed_count += 1
        self.serving_pieces.add(piece)
        self.leaf_uploads.append({
            "leaf_cid": leaf_cid,
            "piece": piece,
            "provider": provider,
            "size": len(raw),
        })
        return {
            "cid": leaf_cid,
            "pieceCid": piece,
            "complete": True,
            "copies": [{
                "dataSetId": "42",
                "providerId": str(provider),
                "rangeCapable": True,
            }],
            "catalogOwner": CATALOG_OWNER,
        }


class _RandomizedFeeEncryptRecorder:
    """Simulates randomized FEE encryption (fresh random nonce per call).

    Each invocation writes different ciphertext bytes (different SHA-256),
    faithfully reproducing why re-encrypting on restart broke FBL resume.
    """

    def __init__(self) -> None:
        self.calls: int = 0
        self.last_gate: Optional[Dict[str, Any]] = None
        self.last_iv: str = ""
        self.last_original_hash: str = ""
        self.last_ciphertext_sha256: str = ""

    async def __call__(
        self,
        video_path: str,
        access_conditions: List[Dict[str, Any]],
        context: PipelineContext,
    ) -> Dict[str, Any]:
        self.calls += 1
        plaintext = Path(video_path).read_bytes()
        original_hash = hashlib.sha256(plaintext).hexdigest()
        # Fresh random 7-byte nonce + 16-byte salt per run -> new SHA-256 every time.
        nonce = os.urandom(7)
        iv_b64 = base64.b64encode(nonce).decode("ascii")
        salt = hashlib.sha256(nonce + f"run-{self.calls}".encode()).digest()
        ciphertext = salt + plaintext
        encrypted_path = f"{video_path}.encrypted"
        Path(encrypted_path).write_bytes(ciphertext)

        enc_key_b64 = base64.b64encode(b"wrapped-epoch-kek-" + nonce).decode("ascii")
        gate = build_gate_metadata_v3(
            cid=f"sha256:{original_hash}",
            chain="EthMainnet",
            token_address=TOKEN_ADDR,
            threshold=1,
            epoch=77,
            encrypted_aes_key_b64=enc_key_b64,
        )
        self.last_gate = dict(gate)
        self.last_iv = iv_b64
        self.last_original_hash = original_hash
        self.last_ciphertext_sha256 = hashlib.sha256(ciphertext).hexdigest()

        return {
            "ciphertext_path": encrypted_path,
            "data_to_encrypt_hash": hashlib.sha256(
                f"derivation-{original_hash}".encode()
            ).hexdigest(),
            "access_control_condition_hash": "",
            "chain": "EthMainnet",
            "original_hash": original_hash,
            "metadata_path": "",
            "gate": gate,
            "encrypted_key": enc_key_b64,
            "key_hash": hashlib.sha256(nonce).hexdigest(),
            "iv": iv_b64,
        }


class _CaptureSyncStep(PipelineStep):
    """Captures the resumed PipelineContext and validates Arkiv sync payloads."""

    def __init__(self) -> None:
        super().__init__()
        self.captured_contexts: List[PipelineContext] = []
        self.captured_attributes: List[Dict[str, Any]] = []
        self.captured_payloads: List[Dict[str, Any]] = []

    @property
    def name(self) -> str:
        return "capture_sync"

    async def process(self, context: PipelineContext) -> StepResult:
        self.captured_contexts.append(context)
        self.captured_attributes.append(_build_attributes(context))
        self.captured_payloads.append(_build_payload(context))
        return StepResult.ok(self.name)


def _build_steps(
    tmp_path: Path,
    *,
    encrypt_recorder: _RandomizedFeeEncryptRecorder,
    bridge: _StubFblBridge,
    cleanup_enabled: bool = False,
    synapse_copies: int = 1,
) -> tuple[EncryptStep, UploadStep]:
    encrypt_step = EncryptStep(config={
        "encrypt": True,
        "evm_chain": "ethereum",
        "access_pattern": "owner_only",
        "owner_wallet": OWNER_WALLET,
        "token_contract": TOKEN_ADDR,
        "data_dir": str(tmp_path),
        "cleanup_enabled": False,  # keep source video for restart tests
    })
    encrypt_step._encrypt_with_haven_aol = encrypt_recorder  # type: ignore[method-assign]
    encrypt_step._save_encryption_metadata = AsyncMock()  # type: ignore[method-assign]
    encrypt_step._create_encryption_job = AsyncMock(return_value=None)  # type: ignore[method-assign]
    encrypt_step._update_pipeline_snapshot = AsyncMock()  # type: ignore[method-assign]

    upload_step = UploadStep(config={
        "network_mode": "testnet",
        "data_dir": str(tmp_path),
        "fbl_leaf_concurrency": 1,  # deterministic leaf order for K -> K+1 checks
        "synapse_copies": synapse_copies,
        "cleanup_enabled": cleanup_enabled,
    })
    upload_step._fbl_retry_backoffs = (0.0, 0.0, 0.0, 0.0)
    upload_step._fbl_leaf_max_attempts = 2
    mock_bridge = MagicMock()
    mock_bridge.on_notification = MagicMock(return_value=MagicMock())
    upload_step._get_js_bridge = AsyncMock(return_value=mock_bridge)  # type: ignore[method-assign]
    upload_step._js_call_with_retry = AsyncMock(side_effect=bridge.__call__)  # type: ignore[method-assign]
    upload_step._update_database = AsyncMock()  # type: ignore[method-assign]
    upload_step._create_upload_job = AsyncMock(return_value=None)  # type: ignore[method-assign]
    upload_step._update_pipeline_snapshot = AsyncMock()  # type: ignore[method-assign]
    return encrypt_step, upload_step


class TestFblResumeAfterRestart:
    @pytest.mark.asyncio
    async def test_restart_reuses_ciphertext_resumes_at_leaf_k_plus_1_and_restores_sync_metadata(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Commit K=2 leaves, simulate kill (in_progress), restart & drain_fbl_and_requeue.

        Verifies Option 1 end-to-end:
        - Exact same file_sha256 reused (no re-encryption, encrypt_calls == 1)
        - Leaf K+1 (index 2, then 3) uploaded next — zero duplicate leaf CIDs
        - EncryptionMetadata (gate, ciphertext, iv) + original_hash (pt_hash)
          faithfully restored on the fresh PipelineContext for Arkiv sync
        - Single checkpoint row in fbl_progress.db transitions to completed
        """
        import haven_aol.fbl as aol_fbl

        real_plan = aol_fbl.plan_leaves
        video = tmp_path / "big_video.mp4"
        # 4096 * 4 - 32 bytes plaintext + 32-byte salt = exact 4 * 4096 = 4 leaves
        plaintext = _make_plaintext(4 * 4096 - 32)
        video.write_bytes(plaintext)
        expected_pt_hash = hashlib.sha256(plaintext).hexdigest()

        encrypt_recorder = _RandomizedFeeEncryptRecorder()
        bridge = _StubFblBridge(crash_after_leaves=2)

        # ---- Run 1: encrypt + upload first K=2 leaves, then hard crash ----
        enc1, up1 = _build_steps(
            tmp_path, encrypt_recorder=encrypt_recorder, bridge=bridge
        )
        manager1 = PipelineManager(max_concurrent=1)
        manager1.register_steps(enc1, up1)

        with caplog.at_level(logging.INFO), \
                patch("haven_cli.services.fbl.fbl_required", lambda size, enc=False: True), \
                patch.object(aol_fbl, "plan_leaves", lambda total, leaf_size=4096: real_plan(total, 4096)):
            with pytest.raises(_SimulatedCrash):
                await manager1.process(PipelineContext(
                    source_path=video,
                    options={"encrypt": True},
                ))

        assert encrypt_recorder.calls == 1
        sha_a = encrypt_recorder.last_ciphertext_sha256
        encrypted_path = Path(f"{video}.encrypted")
        assert encrypted_path.is_file()
        assert _sha256_file(encrypted_path) == sha_a
        assert len(bridge.leaf_uploads) == 2
        run1_leaf_cids = [u["leaf_cid"] for u in bridge.leaf_uploads]

        # Inspect persisted checkpoint after crash: still 'in_progress' with K=2 leaves.
        store = FblProgressStore(tmp_path / "fbl_progress.db")
        try:
            all_rows = store.all_uploads()
            assert len(all_rows) == 1
            row = all_rows[0]
            assert row["file_sha256"] == sha_a
            assert row["state"] == "in_progress"
            assert row["ciphertext_path"] == str(encrypted_path)
            assert row["original_hash"] == expected_pt_hash
            assert row["encryption_metadata_json"] is not None
            assert store.missing_leaf_indexes(sha_a) == [2, 3]
        finally:
            store.close()

        # ---- Simulated full process restart: brand-new manager & steps ----
        bridge.reset_faults()
        caplog.clear()
        enc2, up2 = _build_steps(
            tmp_path, encrypt_recorder=encrypt_recorder, bridge=bridge
        )
        capture_sync = _CaptureSyncStep()
        manager2 = PipelineManager(max_concurrent=1)
        manager2.register_steps(enc2, up2, capture_sync)

        with caplog.at_level(logging.INFO), \
                patch("haven_cli.services.fbl.fbl_required", lambda size, enc=False: True), \
                patch.object(aol_fbl, "plan_leaves", lambda total, leaf_size=4096: real_plan(total, 4096)):
            requeued = await manager2.drain_fbl_and_requeue()

        # Requeue ran once for checkpoint A, did NOT re-encrypt!
        assert len(requeued) == 1
        assert requeued[0]["file_sha256"] == sha_a
        assert encrypt_recorder.calls == 1, "Must reuse existing .encrypted without re-encrypting"
        assert _sha256_file(encrypted_path) == sha_a

        # Leaves 2 and 3 uploaded next — ZERO duplicate leaf uploads by CID!
        assert len(bridge.leaf_uploads) == 4
        all_leaf_cids = [u["leaf_cid"] for u in bridge.leaf_uploads]
        run2_leaf_cids = all_leaf_cids[2:]
        assert set(run1_leaf_cids).isdisjoint(set(run2_leaf_cids))
        assert len(set(all_leaf_cids)) == 4
        assert len(bridge.manifest_uploads) == 1

        # Verify expected leaf CIDs match the exact leaf spans of ciphertext A.
        ct_bytes = encrypted_path.read_bytes()
        expected_cids = [
            cid_bytes_to_str(raw_leaf_cid_bytes(ct_bytes[i * 4096:(i + 1) * 4096]))
            for i in range(4)
        ]
        assert run1_leaf_cids == expected_cids[:2]
        assert run2_leaf_cids == expected_cids[2:]

        # Single checkpoint row in DB, now completed with root_cid set.
        store = FblProgressStore(tmp_path / "fbl_progress.db")
        try:
            all_rows = store.all_uploads()
            assert len(all_rows) == 1
            assert all_rows[0]["file_sha256"] == sha_a
            assert all_rows[0]["state"] == "completed"
            assert all_rows[0]["root_cid"]
            assert store.resumable_uploads() == []
        finally:
            store.close()

        # Verify encryption metadata + original_hash restored on fresh context for Arkiv sync.
        assert len(capture_sync.captured_contexts) == 1
        resumed_ctx = capture_sync.captured_contexts[0]
        assert resumed_ctx.encrypted_video_path == str(encrypted_path)
        assert resumed_ctx.encryption_metadata is not None
        assert resumed_ctx.encryption_metadata.gate == encrypt_recorder.last_gate
        assert resumed_ctx.encryption_metadata.ciphertext == str(encrypted_path)
        assert resumed_ctx.encryption_metadata.iv == encrypt_recorder.last_iv
        assert resumed_ctx.get_step_data("encrypt", "original_hash") == expected_pt_hash
        assert resumed_ctx.get_step_data("encrypt", "resumed") is True

        attrs = capture_sync.captured_attributes[0]
        payload = capture_sync.captured_payloads[0]
        assert attrs["gate_type"] == 3
        assert attrs["gate_token"] == TOKEN_ADDR.lower()
        assert attrs["gate_chain"] == 1
        assert attrs["gate_threshold"] == 1
        assert attrs["gate_epoch"] == 77
        assert "sha256_ct" in attrs
        assert payload["pt_hash"] == expected_pt_hash
        assert payload["gate"] == gate_metadata_any_to_json(encrypt_recorder.last_gate)
        assert payload["piece"] == resumed_ctx.upload_result.piece_cid

        # Clear logging: reusing ciphertext and resuming existing identity.
        log_text = caplog.text.lower()
        assert "reusing existing ciphertext" in log_text
        assert "resuming existing identity" in log_text

    @pytest.mark.asyncio
    async def test_parked_fbl_preserves_ciphertext_even_when_cleanup_enabled(
        self, tmp_path: Path
    ) -> None:
        """UploadStep must not delete .encrypted when an FBL upload parks."""
        import haven_aol.fbl as aol_fbl

        real_plan = aol_fbl.plan_leaves
        video = tmp_path / "parked.mp4"
        video.write_bytes(_make_plaintext(3 * 4096 - 32))

        encrypt_recorder = _RandomizedFeeEncryptRecorder()
        bridge = _StubFblBridge(fail_leaf_index=1)
        enc1, up1 = _build_steps(
            tmp_path,
            encrypt_recorder=encrypt_recorder,
            bridge=bridge,
            cleanup_enabled=True,
        )
        manager1 = PipelineManager(max_concurrent=1)
        manager1.register_steps(enc1, up1)

        with patch("haven_cli.services.fbl.fbl_required", lambda size, enc=False: True), \
                patch.object(aol_fbl, "plan_leaves", lambda total, leaf_size=4096: real_plan(total, 4096)), \
                patch("haven_cli.pipeline.steps.upload_step.asyncio.sleep", new_callable=AsyncMock):
            res1 = await manager1.process(PipelineContext(
                source_path=video,
                options={"encrypt": True, "cleanup_enabled": True},
            ))

        assert res1.success is False
        encrypted_path = Path(f"{video}.encrypted")
        # Ciphertext MUST survive FBL parking so drain_fbl_and_requeue can resume.
        assert encrypted_path.is_file()

        # Resume after fault clears: finishes without re-encrypting and then disposes ciphertext.
        bridge.reset_faults()
        enc2, up2 = _build_steps(
            tmp_path,
            encrypt_recorder=encrypt_recorder,
            bridge=bridge,
            cleanup_enabled=True,
        )
        manager2 = PipelineManager(max_concurrent=1)
        manager2.register_steps(enc2, up2)
        with patch("haven_cli.services.fbl.fbl_required", lambda size, enc=False: True), \
                patch.object(aol_fbl, "plan_leaves", lambda total, leaf_size=4096: real_plan(total, 4096)):
            requeued = await manager2.drain_fbl_and_requeue(
                base_options={"cleanup_enabled": True}
            )

        assert len(requeued) == 1
        assert encrypt_recorder.calls == 1
        assert not encrypted_path.exists()  # cleaned up after verified completion

    @pytest.mark.asyncio
    async def test_legacy_v1_checkpoint_restores_gate_from_db_and_iv_from_fee_header(
        self, tmp_path: Path
    ) -> None:
        """Migrated v1 checkpoint lacking encryption columns falls back to videos DB + FEE header."""
        import haven_aol.fbl as aol_fbl

        real_plan = aol_fbl.plan_leaves
        video = tmp_path / "legacy.mp4"
        plaintext = _make_plaintext(2 * 4096)
        video.write_bytes(plaintext)
        pt_hash = hashlib.sha256(plaintext).hexdigest()

        encrypted_path = Path(f"{video}.encrypted")
        ct_bytes = _make_plaintext(2 * 4096)
        encrypted_path.write_bytes(ct_bytes)
        ct_sha = hashlib.sha256(ct_bytes).hexdigest()

        # Seed a legacy v1 SQLite database (no ciphertext_path / encryption_metadata_json).
        db_path = tmp_path / "fbl_progress.db"
        conn = sqlite3.connect(str(db_path))
        conn.executescript(
            """
            CREATE TABLE fbl_uploads (
                file_sha256 TEXT PRIMARY KEY,
                file_size INTEGER NOT NULL,
                leaf_size INTEGER NOT NULL,
                leaf_count INTEGER NOT NULL,
                source_path TEXT NULL,
                video_id INTEGER NULL,
                job_id INTEGER NULL,
                state TEXT NOT NULL DEFAULT 'in_progress',
                root_cid TEXT NULL,
                manifest_piece_cid TEXT NULL,
                manifest_provider_id INTEGER NULL,
                manifest_data_set_id TEXT NULL,
                last_error TEXT NULL,
                last_error_class TEXT NULL,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL,
                completed_at REAL NULL,
                schema_version INTEGER NOT NULL DEFAULT 1
            );
            CREATE TABLE fbl_leaves (
                file_sha256 TEXT NOT NULL,
                leaf_index INTEGER NOT NULL,
                leaf_offset INTEGER NOT NULL,
                leaf_length INTEGER NOT NULL,
                leaf_cid TEXT NOT NULL,
                piece_cid TEXT NULL,
                provider_id INTEGER NULL,
                data_set_id TEXT NULL,
                state TEXT NOT NULL DEFAULT 'pending',
                attempts INTEGER NOT NULL DEFAULT 0,
                strikes INTEGER NOT NULL DEFAULT 0,
                last_error TEXT NULL,
                last_error_class TEXT NULL,
                committed_at REAL NULL,
                verified_at REAL NULL,
                updated_at REAL NOT NULL,
                PRIMARY KEY (file_sha256, leaf_index)
            );
            CREATE TABLE fbl_leaf_copies (
                file_sha256 TEXT NOT NULL,
                leaf_index INTEGER NOT NULL,
                piece_cid TEXT NOT NULL,
                provider_id INTEGER NOT NULL,
                data_set_id TEXT NULL,
                range_capable INTEGER NULL,
                state TEXT NOT NULL,
                committed_at REAL NULL,
                verified_at REAL NULL,
                updated_at REAL NOT NULL,
                PRIMARY KEY (file_sha256, leaf_index, provider_id)
            );
            """
        )
        now = time.time()
        conn.execute(
            "INSERT INTO fbl_uploads (file_sha256, file_size, leaf_size, "
            "leaf_count, source_path, video_id, state, created_at, updated_at, schema_version) "
            "VALUES (?, ?, ?, ?, ?, ?, 'in_progress', ?, ?, 1)",
            (ct_sha, len(ct_bytes), 4096, 2, str(video), 15, now, now),
        )
        leaf0 = ct_bytes[:4096]
        leaf0_cid = cid_bytes_to_str(raw_leaf_cid_bytes(leaf0))
        leaf0_piece = _piece_cid(leaf0)
        conn.execute(
            "INSERT INTO fbl_leaves (file_sha256, leaf_index, leaf_offset, leaf_length, "
            "leaf_cid, piece_cid, provider_id, data_set_id, state, attempts, strikes, "
            "committed_at, verified_at, updated_at) "
            "VALUES (?, 0, 0, 4096, ?, ?, 2, '42', 'verified', 1, 0, ?, ?, ?)",
            (ct_sha, leaf0_cid, leaf0_piece, now, now, now),
        )
        conn.commit()
        conn.close()

        db_gate = build_gate_metadata_v3(
            cid=f"sha256:{pt_hash}",
            chain="EthMainnet",
            token_address=TOKEN_ADDR,
            threshold=1,
            epoch=5,
            encrypted_aes_key_b64=base64.b64encode(b"db-kek").decode("ascii"),
        )
        expected_iv = base64.b64encode(b"1234567").decode("ascii")

        encrypt_recorder = _RandomizedFeeEncryptRecorder()
        bridge = _StubFblBridge()
        bridge.serving_pieces.add(leaf0_piece)
        enc, up = _build_steps(
            tmp_path, encrypt_recorder=encrypt_recorder, bridge=bridge
        )
        capture_sync = _CaptureSyncStep()
        manager = PipelineManager(max_concurrent=1)
        manager.register_steps(enc, up, capture_sync)

        with patch.object(
            EncryptStep,
            "_restore_encryption_metadata_from_db",
            staticmethod(lambda vid, vp: (db_gate, pt_hash)),
        ), patch.object(
            EncryptStep,
            "_extract_iv_from_fee_file",
            staticmethod(lambda p: expected_iv),
        ), patch(
            "haven_cli.services.fbl.fbl_required", lambda size, enc=False: True
        ), patch.object(
            aol_fbl, "plan_leaves", lambda total, leaf_size=4096: real_plan(total, 4096)
        ):
            requeued = await manager.drain_fbl_and_requeue()

        assert len(requeued) == 1
        assert encrypt_recorder.calls == 0  # never re-encrypted
        # Only leaf 1 uploaded (leaf 0 was already verified).
        assert len(bridge.leaf_uploads) == 1
        assert bridge.leaf_uploads[0]["leaf_cid"] == cid_bytes_to_str(
            raw_leaf_cid_bytes(ct_bytes[4096:])
        )
        ctx = capture_sync.captured_contexts[0]
        assert ctx.encryption_metadata is not None
        assert ctx.encryption_metadata.gate == db_gate
        assert ctx.encryption_metadata.iv == expected_iv
        assert ctx.get_step_data("encrypt", "original_hash") == pt_hash


class TestFblAbandonGuardrail:
    def _seed_encrypted_checkpoint(
        self, tmp_path: Path, video: Path, encrypted_path: Path, ct_bytes: bytes
    ) -> str:
        encrypted_path.write_bytes(ct_bytes)
        sha_a = hashlib.sha256(ct_bytes).hexdigest()
        gate_json = gate_metadata_any_to_json(build_gate_metadata_v3(
            cid="sha256:" + "1" * 64,
            chain="EthMainnet",
            token_address=TOKEN_ADDR,
            threshold=1,
            epoch=77,
            encrypted_aes_key_b64=base64.b64encode(b"wrapped-key").decode("ascii"),
        ))
        store = FblProgressStore(tmp_path / "fbl_progress.db")
        store.get_or_create_upload(
            file_sha256=sha_a,
            file_size=len(ct_bytes),
            leaf_size=4096,
            leaf_count=2,
            source_path=str(video),
            ciphertext_path=str(encrypted_path),
            encryption_metadata_json=gate_json,
            encryption_iv=base64.b64encode(b"1234567").decode("ascii"),
            original_hash="1" * 64,
        )
        store.record_leaf_committed(
            sha_a,
            0,
            leaf_cid=cid_bytes_to_str(raw_leaf_cid_bytes(ct_bytes[:4096])),
            piece_cid=_piece_cid(ct_bytes[:4096]),
            provider_id=2,
            data_set_id="42",
            leaf_offset=0,
            leaf_length=4096,
        )
        store.record_leaf_verified(sha_a, 0)
        store.close()
        return sha_a

    @pytest.mark.asyncio
    async def test_missing_encrypted_file_abandons_checkpoint_without_duplicate(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        video = tmp_path / "video.mp4"
        video.write_bytes(_make_plaintext(2 * 4096))
        encrypted_path = Path(f"{video}.encrypted")
        sha_a = self._seed_encrypted_checkpoint(
            tmp_path, video, encrypted_path, _make_plaintext(2 * 4096)
        )
        # Simulate .encrypted file disappearing before restart.
        encrypted_path.unlink()

        encrypt_recorder = _RandomizedFeeEncryptRecorder()
        bridge = _StubFblBridge()
        enc, up = _build_steps(
            tmp_path, encrypt_recorder=encrypt_recorder, bridge=bridge
        )
        manager = PipelineManager(max_concurrent=1)
        manager.register_steps(enc, up)

        with caplog.at_level(logging.WARNING):
            requeued = await manager.drain_fbl_and_requeue()

        assert requeued == []
        assert encrypt_recorder.calls == 0
        assert bridge.leaf_uploads == []

        store = FblProgressStore(tmp_path / "fbl_progress.db")
        try:
            all_rows = store.all_uploads()
            assert len(all_rows) == 1  # NO duplicate checkpoint created
            assert all_rows[0]["file_sha256"] == sha_a
            assert all_rows[0]["state"] == "abandoned"
            assert all_rows[0]["last_error_class"] == "ciphertext_missing"
            assert store.resumable_uploads() == []
        finally:
            store.close()

        log_text = caplog.text.lower()
        assert "abandon" in log_text
        assert sha_a[:12] in log_text

    @pytest.mark.asyncio
    async def test_mismatched_ciphertext_hash_abandons_checkpoint_without_duplicate(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        video = tmp_path / "video.mp4"
        video.write_bytes(_make_plaintext(2 * 4096))
        encrypted_path = Path(f"{video}.encrypted")
        sha_a = self._seed_encrypted_checkpoint(
            tmp_path, video, encrypted_path, _make_plaintext(2 * 4096)
        )
        # Overwrite .encrypted with different ciphertext bytes (hash B != A).
        encrypted_path.write_bytes(b"\xff" * (2 * 4096))

        encrypt_recorder = _RandomizedFeeEncryptRecorder()
        bridge = _StubFblBridge()
        enc, up = _build_steps(
            tmp_path, encrypt_recorder=encrypt_recorder, bridge=bridge
        )
        manager = PipelineManager(max_concurrent=1)
        manager.register_steps(enc, up)

        with caplog.at_level(logging.WARNING):
            requeued = await manager.drain_fbl_and_requeue()

        assert requeued == []
        assert encrypt_recorder.calls == 0
        assert bridge.leaf_uploads == []

        store = FblProgressStore(tmp_path / "fbl_progress.db")
        try:
            all_rows = store.all_uploads()
            assert len(all_rows) == 1  # NO duplicate checkpoint created
            assert all_rows[0]["file_sha256"] == sha_a
            assert all_rows[0]["state"] == "abandoned"
            assert all_rows[0]["last_error_class"] == "ciphertext_mismatch"
            assert store.resumable_uploads() == []
        finally:
            store.close()

        log_text = caplog.text.lower()
        assert "abandon" in log_text
        assert "mismatch" in log_text
        assert sha_a[:12] in log_text

    @pytest.mark.asyncio
    async def test_encrypt_step_guardrail_abandons_on_requeue_hash_mismatch(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Even if .encrypted mutates after drain, EncryptStep abandons and halts."""
        video = tmp_path / "video.mp4"
        video.write_bytes(_make_plaintext(2 * 4096))
        encrypted_path = Path(f"{video}.encrypted")
        sha_a = self._seed_encrypted_checkpoint(
            tmp_path, video, encrypted_path, _make_plaintext(2 * 4096)
        )
        # Mutate ciphertext after descriptor was already created.
        encrypted_path.write_bytes(b"\xaa" * (2 * 4096))

        encrypt_recorder = _RandomizedFeeEncryptRecorder()
        bridge = _StubFblBridge()
        enc, up = _build_steps(
            tmp_path, encrypt_recorder=encrypt_recorder, bridge=bridge
        )
        manager = PipelineManager(max_concurrent=1)
        manager.register_steps(enc, up)

        ctx = PipelineContext(
            source_path=video,
            options={
                "encrypt": True,
                "_fbl_requeue": True,
                "_sink_requeue": True,
                "_fbl_resume": {
                    "file_sha256": sha_a,
                    "source_path": str(video),
                    "ciphertext_path": str(encrypted_path),
                    "encrypted": True,
                    "fbl_progress_db_path": str(tmp_path / "fbl_progress.db"),
                },
            },
        )
        with caplog.at_level(logging.WARNING):
            result = await manager.process(ctx)

        assert result.success is False
        assert encrypt_recorder.calls == 0
        assert bridge.leaf_uploads == []

        store = FblProgressStore(tmp_path / "fbl_progress.db")
        try:
            all_rows = store.all_uploads()
            assert len(all_rows) == 1
            assert all_rows[0]["file_sha256"] == sha_a
            assert all_rows[0]["state"] == "abandoned"
            assert all_rows[0]["last_error_class"] == "ciphertext_mismatch"
        finally:
            store.close()
        assert "abandon" in caplog.text.lower()

    @pytest.mark.asyncio
    async def test_upload_step_guardrail_abandons_on_expected_sha_mismatch(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Belt-and-suspenders: UploadStep abandons if expected_fbl_sha256 != actual."""
        import haven_aol.fbl as aol_fbl

        real_plan = aol_fbl.plan_leaves
        video = tmp_path / "video.mp4"
        video.write_bytes(_make_plaintext(2 * 4096))
        encrypted_path = Path(f"{video}.encrypted")
        sha_a = self._seed_encrypted_checkpoint(
            tmp_path, video, encrypted_path, _make_plaintext(2 * 4096)
        )
        # Mutate the file before UploadStep hashes it.
        video.write_bytes(b"\xbb" * (2 * 4096))

        encrypt_recorder = _RandomizedFeeEncryptRecorder()
        bridge = _StubFblBridge()
        _enc, up = _build_steps(
            tmp_path, encrypt_recorder=encrypt_recorder, bridge=bridge
        )
        ctx = PipelineContext(
            source_path=video,
            options={
                "encrypt": False,
                "_fbl_requeue": True,
                "_fbl_resume": {"file_sha256": sha_a, "source_path": str(video)},
            },
        )
        with caplog.at_level(logging.WARNING), \
                patch("haven_cli.services.fbl.fbl_required", lambda size, enc=False: True), \
                patch.object(aol_fbl, "plan_leaves", lambda total, leaf_size=4096: real_plan(total, 4096)):
            step_res = await up.process(ctx)

        assert step_res.failed
        assert bridge.leaf_uploads == []
        store = FblProgressStore(tmp_path / "fbl_progress.db")
        try:
            all_rows = store.all_uploads()
            assert len(all_rows) == 1
            assert all_rows[0]["file_sha256"] == sha_a
            assert all_rows[0]["state"] == "abandoned"
        finally:
            store.close()
        assert "abandon" in caplog.text.lower()


class TestFblRegressionInvariants:
    @pytest.mark.asyncio
    async def test_fresh_upload_creates_exactly_one_checkpoint_and_completed_never_requeued(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Fresh upload creates exactly 1 checkpoint; once completed (root_cid set),
        drain_fbl_and_requeue never requeues it (top-up only).
        """
        import haven_aol.fbl as aol_fbl

        real_plan = aol_fbl.plan_leaves
        video = tmp_path / "fresh.mp4"
        video.write_bytes(_make_plaintext(3 * 4096 - 32))

        encrypt_recorder = _RandomizedFeeEncryptRecorder()
        bridge = _StubFblBridge()
        enc, up = _build_steps(
            tmp_path,
            encrypt_recorder=encrypt_recorder,
            bridge=bridge,
            synapse_copies=2,
        )
        manager = PipelineManager(max_concurrent=1)
        manager.register_steps(enc, up)

        with caplog.at_level(logging.INFO), \
                patch("haven_cli.services.fbl.fbl_required", lambda size, enc=False: True), \
                patch.object(aol_fbl, "plan_leaves", lambda total, leaf_size=4096: real_plan(total, 4096)):
            res = await manager.process(PipelineContext(
                source_path=video,
                options={"encrypt": True},
            ))

        assert res.success is True
        assert encrypt_recorder.calls == 1
        assert "starting fresh identity" in caplog.text.lower()

        store = FblProgressStore(tmp_path / "fbl_progress.db")
        try:
            all_rows = store.all_uploads()
            assert len(all_rows) == 1
            row = all_rows[0]
            assert row["state"] == "completed"
            assert row["root_cid"]
            assert store.resumable_uploads() == []
            sha = row["file_sha256"]
        finally:
            store.close()

        # Subsequent drain_fbl_and_requeue MUST NOT requeue the completed upload
        # (top-up only when include_topup=True).
        manager.process = AsyncMock()  # type: ignore[method-assign]
        requeued_no_topup = await manager.drain_fbl_and_requeue(include_topup=False)
        assert requeued_no_topup == []
        manager.process.assert_not_awaited()

        uploads_before_topup = len(bridge.leaf_uploads)
        requeued_with_topup = await manager.drain_fbl_and_requeue(include_topup=True)
        assert requeued_with_topup == []
        manager.process.assert_not_awaited()
        # Top-up added the missing second copy for each of the 3 leaves.
        assert len(bridge.leaf_uploads) == uploads_before_topup + 3

        store = FblProgressStore(tmp_path / "fbl_progress.db")
        try:
            assert store.leaf_copy_counts(sha) == {0: 2, 1: 2, 2: 2}
            assert len(store.all_uploads()) == 1
        finally:
            store.close()

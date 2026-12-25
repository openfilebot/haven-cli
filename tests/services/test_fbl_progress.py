"""Tests for the FBL progress store (resumable FBL upload plan §1)."""

import time

import pytest

from haven_cli.services.fbl_progress import FblProgressStore

SHA = "a" * 64
SHA2 = "b" * 64


def _create(store, sha=SHA, **kw):
    kw.setdefault("file_size", 10000)
    kw.setdefault("leaf_size", 4096)
    kw.setdefault("leaf_count", 3)
    return store.get_or_create_upload(file_sha256=sha, **kw)


def _commit(store, idx, sha=SHA):
    return store.record_leaf_committed(
        sha, idx, leaf_cid=f"leaf-{idx}", piece_cid=f"piece-{idx}",
        provider_id=7, data_set_id="42", leaf_offset=idx * 4096,
        leaf_length=4096)


class TestPersistence:
    def test_create_and_reopen_recovers_committed_leaves(self, tmp_path):
        path = tmp_path / "sub" / "fbl_progress.db"
        store = FblProgressStore(path)
        _create(store)
        _commit(store, 0)
        _commit(store, 1)
        store.record_leaf_verified(SHA, 0)
        store.record_leaf_copy(SHA, 0, piece_cid="piece-0", provider_id=7,
                               data_set_id="42", range_capable=True)
        store.close()

        reopened = FblProgressStore(path)
        try:
            leaves = reopened.leaves(SHA)
            assert [l["leaf_index"] for l in leaves] == [0, 1]
            assert leaves[0]["state"] == "verified"
            assert leaves[0]["piece_cid"] == "piece-0"
            assert leaves[1]["state"] == "committed"
            assert reopened.missing_leaf_indexes(SHA) == [2]
            assert reopened.unverified_leaf_indexes(SHA) == [1]
            copies = reopened.leaf_copies(SHA, 0)
            assert copies[0]["provider_id"] == 7
            assert copies[0]["state"] == "verified"
        finally:
            reopened.close()

    def test_close_is_idempotent(self, tmp_path):
        store = FblProgressStore(tmp_path / "f.db")
        store.close()
        store.close()

    def test_corrupt_database_constructs_without_raising(self, tmp_path):
        path = tmp_path / "fbl_progress.db"
        path.write_bytes(b"this is not a sqlite database" * 100)
        store = FblProgressStore(path)  # must not raise
        assert store.enabled is False
        # In-memory behaviour still works for this run (no resume).
        _create(store)
        _commit(store, 0)
        assert store.missing_leaf_indexes(SHA) == [1, 2]
        store.close()


class TestIdentity:
    def test_changed_file_hash_starts_new_identity(self, tmp_path):
        store = FblProgressStore(tmp_path / "f.db")
        _create(store)
        _commit(store, 0)
        _create(store, sha=SHA2)
        assert store.missing_leaf_indexes(SHA2) == [0, 1, 2]
        assert store.missing_leaf_indexes(SHA) == [1, 2]
        store.close()

    def test_geometry_mismatch_discards_checkpoint(self, tmp_path):
        store = FblProgressStore(tmp_path / "f.db")
        _create(store)
        _commit(store, 0)
        # Same hash, different leaf geometry -> whole checkpoint discarded.
        _create(store, leaf_size=2048, leaf_count=5)
        assert store.leaves(SHA) == []
        assert store.missing_leaf_indexes(SHA) == [0, 1, 2, 3, 4]
        store.close()


class TestLeafLifecycle:
    def test_missing_and_unverified_calculations(self, tmp_path):
        store = FblProgressStore(tmp_path / "f.db")
        _create(store)
        _commit(store, 0)
        store.record_leaf_pending_verification(SHA, 0)
        _commit(store, 1)
        store.record_leaf_verified(SHA, 1)
        # pending_verification is committed work: not missing, is unverified.
        assert store.missing_leaf_indexes(SHA) == [2]
        assert store.unverified_leaf_indexes(SHA) == [0]
        store.close()

    def test_discard_leaf_returns_it_to_work_list(self, tmp_path):
        store = FblProgressStore(tmp_path / "f.db")
        _create(store)
        _commit(store, 0)
        store.record_leaf_copy(SHA, 0, piece_cid="piece-0", provider_id=7,
                               data_set_id="42")
        store.discard_leaf(SHA, 0)
        assert store.missing_leaf_indexes(SHA) == [0, 1, 2]
        assert store.leaf_copies(SHA, 0)[0]["state"] == "superseded"
        store.close()

    def test_failure_attempts_and_strikes(self, tmp_path):
        store = FblProgressStore(tmp_path / "f.db")
        _create(store)
        store.record_leaf_failure(SHA, 0, error="rpc down",
                                  error_class="transport_unknown",
                                  strike=False, leaf_cid="leaf-0")
        leaf = store.leaves(SHA)[0]
        assert leaf["attempts"] == 1 and leaf["strikes"] == 0
        store.record_leaf_failure(SHA, 0, error="SP failed to store",
                                  error_class="provider_store", strike=True)
        leaf = store.leaves(SHA)[0]
        assert leaf["attempts"] == 2 and leaf["strikes"] == 1
        # Failure-only rows are still missing work.
        assert store.missing_leaf_indexes(SHA) == [0, 1, 2]
        store.close()

    def test_manifest_record_and_clear(self, tmp_path):
        store = FblProgressStore(tmp_path / "f.db")
        _create(store)
        store.record_manifest(SHA, root_cid="bafyroot",
                              manifest_piece_cid="bafkzcibx",
                              provider_id=9, data_set_id="11")
        up = store.get_upload(SHA)
        assert up["state"] == "manifest_uploaded"
        assert up["manifest_piece_cid"] == "bafkzcibx"
        store.clear_manifest(SHA)
        up = store.get_upload(SHA)
        assert up["manifest_piece_cid"] is None
        assert up["state"] == "leaves_complete"
        store.close()

    def test_parked_upload_is_resumable_and_reactivates(self, tmp_path):
        store = FblProgressStore(tmp_path / "f.db")
        _create(store)
        store.set_state(SHA, "parked", error="boom", error_class="provider_store")
        resumable = store.resumable_uploads()
        assert [r["file_sha256"] for r in resumable] == [SHA]
        again = _create(store)
        assert again["state"] == "in_progress"
        store.close()

    def test_expired_checkpoint_pruned(self, tmp_path):
        store = FblProgressStore(tmp_path / "f.db")
        _create(store)
        store._uploads[SHA]["created_at"] = time.time() - 31 * 86400
        assert store.prune_expired() == 1
        assert store.get_upload(SHA) is None
        store.close()

    def test_topup_candidates(self, tmp_path):
        store = FblProgressStore(tmp_path / "f.db")
        _create(store, leaf_count=2)
        store.set_state(SHA, "completed")
        _commit(store, 0)
        _commit(store, 1)
        store.record_leaf_copy(SHA, 0, piece_cid="piece-0", provider_id=7,
                               data_set_id="42")
        assert [r["file_sha256"] for r in store.uploads_needing_topup(7)] == [SHA]
        assert store.uploads_needing_topup(1) == []
        store.record_leaf_copy(SHA, 1, piece_cid="piece-1", provider_id=7,
                               data_set_id="42")
        for sha_idx in (0, 1):
            for pid in (2, 3, 4, 5, 6, 8):
                store.record_leaf_copy(SHA, sha_idx, piece_cid=f"piece-{sha_idx}",
                                       provider_id=pid, data_set_id="42")
        assert store.uploads_needing_topup(7) == []
        store.close()


@pytest.mark.parametrize("state", ["committed", "verified",
                                   "pending_verification"])
def test_committed_states_are_not_missing(tmp_path, state):
    store = FblProgressStore(tmp_path / "f.db")
    _create(store)
    _commit(store, 0)
    if state == "verified":
        store.record_leaf_verified(SHA, 0)
    elif state == "pending_verification":
        store.record_leaf_pending_verification(SHA, 0)
    assert 0 not in store.missing_leaf_indexes(SHA)
    store.close()


class TestEncryptionMetadataAndAbandon:
    def test_persists_and_reloads_encryption_metadata(self, tmp_path):
        path = tmp_path / "fbl_progress.db"
        gate_json = (
            '{"version":3,"cid":"sha256:abc","chain":"EthMainnet",'
            '"tokenAddress":"0x1111111111111111111111111111111111111111",'
            '"threshold":"1","epoch":42,"encryptedAesKey":"a2V5"}'
        )
        store = FblProgressStore(path)
        _create(
            store,
            source_path="/tmp/video.mp4",
            video_id=7,
            ciphertext_path="/tmp/video.mp4.encrypted",
            encryption_metadata_json=gate_json,
            encryption_iv="MTIzNDU2Nw==",
            original_hash="d" * 64,
            metadata_path="/tmp/video.mp4.encrypted.meta",
            data_to_encrypt_hash="e" * 64,
        )
        store.close()

        reopened = FblProgressStore(path)
        try:
            up = reopened.get_upload(SHA)
            assert up is not None
            assert up["video_id"] == 7
            assert up["ciphertext_path"] == "/tmp/video.mp4.encrypted"
            assert up["encryption_metadata_json"] == gate_json
            assert up["encryption_iv"] == "MTIzNDU2Nw=="
            assert up["original_hash"] == "d" * 64
            assert up["metadata_path"] == "/tmp/video.mp4.encrypted.meta"
            assert up["data_to_encrypt_hash"] == "e" * 64
        finally:
            reopened.close()

    def test_schema_v1_database_migrates_cleanly(self, tmp_path):
        import sqlite3

        path = tmp_path / "legacy_v1.db"
        conn = sqlite3.connect(str(path))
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
            "leaf_count, source_path, state, created_at, updated_at, schema_version) "
            "VALUES (?, ?, ?, ?, ?, 'in_progress', ?, ?, 1)",
            (SHA, 10000, 4096, 3, "/tmp/legacy.mp4", now, now),
        )
        conn.commit()
        conn.close()

        store = FblProgressStore(path)
        try:
            assert store.enabled is True
            up = store.get_upload(SHA)
            assert up is not None
            assert up["source_path"] == "/tmp/legacy.mp4"
            assert up["ciphertext_path"] is None
            assert up["encryption_metadata_json"] is None
            assert up["original_hash"] is None
            # Updating migrated row with new columns persists cleanly.
            _create(
                store,
                source_path="/tmp/legacy.mp4",
                ciphertext_path="/tmp/legacy.mp4.encrypted",
                original_hash="f" * 64,
            )
        finally:
            store.close()

        reopened = FblProgressStore(path)
        try:
            up = reopened.get_upload(SHA)
            assert up is not None
            assert up["ciphertext_path"] == "/tmp/legacy.mp4.encrypted"
            assert up["original_hash"] == "f" * 64
        finally:
            reopened.close()

    def test_abandon_upload_is_terminal_and_never_abandons_completed(self, tmp_path):
        path = tmp_path / "fbl_progress.db"
        store = FblProgressStore(path)
        _create(store, sha=SHA, source_path="/tmp/a.mp4")
        _create(store, sha=SHA2, source_path="/tmp/b.mp4")
        store.record_manifest(
            SHA2,
            root_cid="bafyroot",
            manifest_piece_cid="bafkzcibx",
            provider_id=2,
            data_set_id="1",
        )
        store.set_state(SHA2, "completed")

        assert store.abandon_upload(
            SHA, reason="ciphertext missing", error_class="ciphertext_missing"
        ) is True
        # Second abandon is a no-op.
        assert store.abandon_upload(
            SHA, reason="again", error_class="ciphertext_missing"
        ) is False
        # Completed uploads can never be abandoned.
        assert store.abandon_upload(
            SHA2, reason="must not abandon", error_class="ciphertext_mismatch"
        ) is False
        assert store.resumable_uploads() == []
        store.close()

        reopened = FblProgressStore(path)
        try:
            up_a = reopened.get_upload(SHA)
            up_b = reopened.get_upload(SHA2)
            assert up_a is not None and up_a["state"] == "abandoned"
            assert up_a["last_error"] == "ciphertext missing"
            assert up_a["last_error_class"] == "ciphertext_missing"
            assert up_b is not None and up_b["state"] == "completed"
            assert reopened.resumable_uploads() == []
            assert reopened.find_resumable_by_source_path("/tmp/a.mp4") == []
        finally:
            reopened.close()

    def test_find_resumable_by_source_path_orders_newest_first(self, tmp_path):
        store = FblProgressStore(tmp_path / "f.db")
        _create(store, sha=SHA, source_path="/tmp/v.mp4")
        store._uploads[SHA]["updated_at"] = 100.0
        _create(store, sha=SHA2, source_path="/tmp/v.mp4")
        store._uploads[SHA2]["updated_at"] = 200.0
        found = store.find_resumable_by_source_path("/tmp/v.mp4")
        assert [r["file_sha256"] for r in found] == [SHA2, SHA]
        store.close()

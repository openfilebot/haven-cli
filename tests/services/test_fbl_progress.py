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

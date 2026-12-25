"""Tests for the haven-cli FBL consumer layer (PLAN.md §7 in haven-aol).

Covers CID string conversion, the manifest CAR, the per-piece gate, and
the ``FblPieceSource`` range reader over fake pieces — plus the upload
step's multi-piece orchestration with the JS bridge mocked, and ingest
no longer rejecting oversize files.
"""

import asyncio
import hashlib
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from haven_cli.pipeline.upload_limits import fbl_required, max_upload_size
from haven_cli.services.fbl import (
    FBL_LAYOUT_ID,
    FblPieceSource,
    build_manifest_car,
    cid_bytes_to_str,
    cid_str_to_bytes,
    extract_piece_index,
    fbl_required_for_size,
    is_fbl_root_candidate,
    leaf_pieces_from_manifest,
    parse_manifest_car,
    raw_leaf_cid_bytes,
)


def _piece_cid(seed: bytes) -> str:
    # Fake but well-formed-looking PieceCIDv2 string for require_piece_cid.
    return "bafkzcib" + cid_bytes_to_str(raw_leaf_cid_bytes(seed))[4:]


class TestCidConversion:
    def test_round_trip(self):
        cid = raw_leaf_cid_bytes(b"hello leaf")
        s = cid_bytes_to_str(cid)
        assert s.startswith("bafk")  # CIDv1 raw
        assert cid_str_to_bytes(s) == cid

    def test_raw_leaf_cid_matches_sha256(self):
        cid = raw_leaf_cid_bytes(b"abc")
        assert cid[:4] == b"\x01\x55\x12\x20"
        assert cid[4:] == hashlib.sha256(b"abc").digest()

    def test_rejects_garbage(self):
        with pytest.raises(ValueError):
            cid_str_to_bytes("not-a-cid")
        with pytest.raises(ValueError):
            cid_bytes_to_str(b"\x02\x55")


class TestSizeGate:
    def test_small_file_not_fbl(self):
        assert fbl_required_for_size(1024) is False
        assert fbl_required(1024, True) is False

    def test_over_cap_requires_fbl_not_rejection(self):
        assert fbl_required_for_size(max_upload_size()) is True
        assert fbl_required(max_upload_size(), True) is True


class TestManifestCar:
    def test_round_trip(self):
        from haven_aol.fbl import encode_root

        leaves = [(3, raw_leaf_cid_bytes(b"aaa")), (3, raw_leaf_cid_bytes(b"bbb"))]
        root, blocks = encode_root(leaves)
        data = build_manifest_car(root, blocks)
        parsed = parse_manifest_car(data)
        assert parsed == dict(blocks)
        assert cid_bytes_to_str(root).startswith("bafy")  # dag-cbor

    def test_parse_rejects_non_car(self):
        with pytest.raises(ValueError):
            parse_manifest_car(b"plain bytes, not a car")

    def test_piece_index_block_round_trip(self):
        """The leaf->piece index lives in the manifest CAR (off-chain)."""
        from haven_aol.fbl import encode_root

        leaves = [(3, raw_leaf_cid_bytes(b"aaa")), (3, raw_leaf_cid_bytes(b"bbb"))]
        root, blocks = encode_root(leaves)
        leaf_pieces = [
            {"cid": cid_bytes_to_str(leaves[0][1]), "piece": _piece_cid(b"aaa"), "length": 3},
            {"cid": cid_bytes_to_str(leaves[1][1]), "piece": _piece_cid(b"bbb"), "length": 3},
        ]
        parsed = parse_manifest_car(build_manifest_car(root, blocks, leaf_pieces))
        # FBL blocks are untouched; exactly one extra index block is added.
        assert {k: parsed[k] for k, _ in blocks} == dict(blocks)
        assert len(parsed) == len(blocks) + 1
        assert extract_piece_index(parsed) == [p["piece"] for p in leaf_pieces]
        # The full leaf index rebuilds from root + manifest alone.
        rebuilt = leaf_pieces_from_manifest(cid_bytes_to_str(root), parsed)
        assert rebuilt == leaf_pieces

    def test_no_index_block_without_leaf_pieces(self):
        from haven_aol.fbl import encode_root

        leaves = [(3, raw_leaf_cid_bytes(b"aaa")), (3, raw_leaf_cid_bytes(b"bbb"))]
        root, blocks = encode_root(leaves)
        parsed = parse_manifest_car(build_manifest_car(root, blocks))
        assert extract_piece_index(parsed) is None
        assert leaf_pieces_from_manifest(cid_bytes_to_str(root), parsed) is None


class TestFblPieceSource:
    def _make(self):
        from haven_aol.fbl import encode_root

        payload = bytes(range(256)) * 40  # 10240 bytes
        leaf_size = 4096
        leaves, pieces, leaf_pieces = [], {}, []
        for off in range(0, len(payload), leaf_size):
            chunk = payload[off:off + leaf_size]
            cid = raw_leaf_cid_bytes(chunk)
            piece = _piece_cid(chunk)
            leaves.append((len(chunk), cid))
            pieces[piece] = chunk
            leaf_pieces.append(
                {"cid": cid_bytes_to_str(cid), "piece": piece, "length": len(chunk)}
            )
        root, blocks = encode_root(leaves)
        manifest = parse_manifest_car(build_manifest_car(root, blocks))
        fetched = []

        def fetch_piece(piece: str) -> bytes:
            fetched.append(piece)
            return pieces[piece]

        src = FblPieceSource(cid_bytes_to_str(root), manifest, leaf_pieces, fetch_piece)
        return payload, src, fetched, pieces

    def test_size_and_full_read(self):
        payload, src, _, _pieces = self._make()
        assert src.size() == len(payload)
        assert src.read_at(0, len(payload)) == payload

    def test_range_read_fetches_only_covering_pieces(self):
        payload, src, fetched, _pieces = self._make()
        assert src.read_at(5000, 100) == payload[5000:5100]
        assert len(fetched) == 1  # one 4096-byte leaf covers the range

    def test_length_lie_raises(self):
        _payload, src, _fetched, pieces = self._make()
        first_piece = src._leaf_pieces[0]["piece"]
        pieces[first_piece] = pieces[first_piece][:-1]  # actual != declared in tree
        from haven_aol.fbl import FblLengthMismatch

        with pytest.raises(FblLengthMismatch):
            src.read_at(0, 10)


class TestManifestDiscovery:
    def test_root_candidate_is_dag_cbor_only(self):
        from haven_aol.fbl import encode_root

        leaves = [(3, raw_leaf_cid_bytes(b"aaa")), (3, raw_leaf_cid_bytes(b"bbb"))]
        root, _blocks = encode_root(leaves)
        # FBL roots are dag-cbor; raw leaves and garbage are not candidates.
        assert is_fbl_root_candidate(cid_bytes_to_str(root)) is True
        assert is_fbl_root_candidate(cid_bytes_to_str(raw_leaf_cid_bytes(b"x"))) is False
        assert is_fbl_root_candidate("not-a-cid") is False
        assert is_fbl_root_candidate(_piece_cid(b"p")) is False


class TestUploadStepFbl:
    def test_oversize_upload_splits_into_leaf_pieces(self, tmp_path):
        from haven_cli.pipeline.steps.upload_step import UploadStep

        step = UploadStep(config={"network_mode": "testnet",
                                  "data_dir": str(tmp_path)})
        big = tmp_path / "big.bin"
        big.write_bytes(b"z" * 10_000)
        # Shrink the gate and the leaf size so the multi-piece path runs
        # on a small file (same code path, no 1 GiB fixture).
        import haven_aol.fbl as aol_fbl

        real_plan = aol_fbl.plan_leaves

        async def fake_js(method, params, **kwargs):
            if method == "synapse.connect":
                return None
            if method == "synapse.upload":
                data = open(params["filePath"], "rb").read()
                from haven_cli.crypto.car_extract import extract_car_bytes

                raw = extract_car_bytes(data)
                # Manifest CAR uploads contain FBL blocks; leaf uploads are bytes.
                cid = cid_bytes_to_str(raw_leaf_cid_bytes(raw))
                return {
                    "cid": cid,
                    "pieceCid": _piece_cid(raw),
                    "complete": True,
                    "copies": [{"dataSetId": "42", "providerId": "7"}],
                    "catalogOwner": "0xb24ca10fb6907a2d94b0dc5dbea6b5e379d19ffd",
                }
            if method == "synapse.verifyPieceRetrieval":
                return {"retrievable": True}
            raise AssertionError(method)

        async def on_progress(stage, percent, bytes_uploaded=0, total_bytes=0):
            pass

        with patch.object(step, "_js_call_with_retry", new=AsyncMock(side_effect=fake_js)), \
             patch("haven_cli.services.fbl.fbl_required", lambda size, enc=False: True), \
             patch.object(aol_fbl, "plan_leaves", lambda total, leaf_size=4096: real_plan(total, 4096)):
            result = asyncio.run(
                step._upload_to_filecoin(
                    str(big), {"data_set_id": 1, "wait_for_deal": False,
                               "data_dir": str(tmp_path)}, None, on_progress
                )
            )

        assert result["layout"] == FBL_LAYOUT_ID
        assert result["piece_cid"] == result["manifest_piece_cid"]
        assert len(result["leaf_pieces"]) >= 2
        assert [p["length"] for p in result["leaf_pieces"]][:-1] == [
            4096
        ] * (len(result["leaf_pieces"]) - 1)
        # Root CID must be the FBL root over the leaf CIDs, in order.
        from haven_aol.fbl import encode_root

        root, _blocks = encode_root(
            [(p["length"], cid_str_to_bytes(p["cid"])) for p in result["leaf_pieces"]]
        )
        assert result["root_cid"] == cid_bytes_to_str(root)


def _payload(nbytes: int) -> bytes:
    out = bytearray()
    counter = 0
    while len(out) < nbytes:
        out += hashlib.sha256(f"leaf-seed-{counter}".encode()).digest()
        counter += 1
    return bytes(out[:nbytes])


class _FakeFblBridge:
    """Programmable synapse fake for resumable-FBL scenarios.

    Leaves are identified by content (the fake unwraps the single-block
    CAR exactly like the real wrapper). Failure plans raise the queued
    exceptions on successive attempts for a leaf / the manifest.
    """

    def __init__(self, payload: bytes, leaf_size: int = 4096,
                 providers=(2, 9)):
        self.providers = list(providers)
        self.leaf_index_by_content = {}
        idx = 0
        for off in range(0, len(payload), leaf_size):
            self.leaf_index_by_content[payload[off:off + leaf_size]] = idx
            idx += 1
        self.uploads = []
        self.committed_pieces: set[str] = set()
        self.serving_pieces: set[str] = set()
        self.fail_plan: dict[int, list[Exception]] = {}
        self.manifest_fail: list[Exception] = []
        self.empty_copies_once: set[int] = set()
        self.nonserving_once: set[int] = set()
        self.verify_unknown_pieces: set[str] = set()
        self.delays: dict[int, float] = {}
        self.inflight = 0
        self.max_inflight = 0
        self.completions: list[tuple[str, int | None]] = []

    def leaf_piece(self, idx: int) -> str:
        for content, i in self.leaf_index_by_content.items():
            if i == idx:
                return _piece_cid(content)
        raise KeyError(idx)

    def uploads_for(self, kind: str, idx: int | None = None):
        return [u for u in self.uploads
                if u["kind"] == kind and (idx is None or u["index"] == idx)]

    async def __call__(self, method, params, **kwargs):
        if method == "synapse.connect":
            return None
        if method == "synapse.listProviders":
            piece = params.get("pieceCid")
            if piece and piece in self.verify_unknown_pieces:
                raise RuntimeError("RPC request failed")
            rows = []
            for p in self.providers:
                row = {"providerId": str(p),
                       "serviceUrl": "https://sp.example", "reachable": True}
                if piece:
                    row["rangeCapable"] = piece in self.serving_pieces
                rows.append(row)
            return {"providers": rows}
        if method == "synapse.verifyPieceRetrieval":
            piece = params["pieceCid"]
            if piece in self.verify_unknown_pieces:
                raise RuntimeError("FOC retrieval probe failed: HTTP 503")
            if piece in self.serving_pieces:
                return {"retrievable": True}
            raise RuntimeError("FOC retrieval probe failed: HTTP 404")
        if method != "synapse.upload":
            raise AssertionError(method)
        self.inflight += 1
        self.max_inflight = max(self.max_inflight, self.inflight)
        try:
            pinned = [int(x) for x in params.get("providerIds") or []]
            provider = pinned[0] if pinned else 7
            with open(params["filePath"], "rb") as fh:
                data = fh.read()
            from haven_cli.crypto.car_extract import extract_car_bytes

            raw = extract_car_bytes(data)
            is_manifest = str(params["filePath"]).endswith("manifest.car")
            idx = None if is_manifest else self.leaf_index_by_content.get(raw)
            self.uploads.append({
                "kind": "manifest" if is_manifest else "leaf",
                "index": idx, "provider": provider,
                "copies": params.get("copies"), "providerIds": pinned,
                "piece": _piece_cid(raw),
            })
            if idx is not None and idx in self.delays:
                await asyncio.sleep(self.delays[idx])
            if is_manifest:
                if self.manifest_fail:
                    raise self.manifest_fail.pop(0)
                piece = _piece_cid(raw)
                self.committed_pieces.add(piece)
                self.serving_pieces.add(piece)
                self.completions.append(("manifest", None))
                return {"cid": cid_bytes_to_str(raw_leaf_cid_bytes(raw)),
                        "pieceCid": piece, "complete": True,
                        "copies": [{"dataSetId": "42",
                                    "providerId": str(provider),
                                    "rangeCapable": True}],
                        "catalogOwner": "0xb24ca10fb6907a2d94b0dc5dbea6b5e379d19ffd"}
            assert idx is not None, f"unknown leaf content {raw[:16]!r}"
            fails = self.fail_plan.get(idx)
            if fails:
                raise fails.pop(0)
            piece = _piece_cid(raw)
            self.committed_pieces.add(piece)
            if idx in self.nonserving_once:
                self.nonserving_once.discard(idx)
            else:
                self.serving_pieces.add(piece)
            self.completions.append(("leaf", idx))
            if idx in self.empty_copies_once:
                self.empty_copies_once.discard(idx)
                self.serving_pieces.add(piece)
                return {"cid": cid_bytes_to_str(raw_leaf_cid_bytes(raw)),
                        "pieceCid": piece, "complete": False, "copies": []}
            return {"cid": cid_bytes_to_str(raw_leaf_cid_bytes(raw)),
                    "pieceCid": piece, "complete": True,
                    "copies": [{"dataSetId": "42",
                                "providerId": str(provider),
                                "rangeCapable": True}],
                    "catalogOwner": "0xb24ca10fb6907a2d94b0dc5dbea6b5e379d19ffd"}
        finally:
            self.inflight -= 1


def _run_fbl(tmp_path, bridge: _FakeFblBridge, payload: bytes, **overrides):
    """One full _upload_to_filecoin run with a fresh step (fresh locks /
    store connections), sharing the tmp data dir across runs — the
    daemon-restart shape."""
    from haven_cli.pipeline.steps.upload_step import UploadStep

    import haven_aol.fbl as aol_fbl

    real_plan = aol_fbl.plan_leaves
    step = UploadStep(config={"network_mode": "testnet",
                              "data_dir": str(tmp_path)})
    step._fbl_retry_backoffs = (0.0, 0.0, 0.0, 0.0)
    big = tmp_path / "big.bin"
    big.write_bytes(payload)

    async def on_progress(stage, percent, bytes_uploaded=0, total_bytes=0):
        pass

    config = {"data_set_id": 1, "wait_for_deal": False,
              "data_dir": str(tmp_path), "synapse_copies": 7,
              "synapse_min_copies": 1}
    config.update(overrides)
    import inspect

    side_effect = bridge if inspect.iscoroutinefunction(bridge) \
        else bridge.__call__
    with patch.object(step, "_js_call_with_retry",
                      new=AsyncMock(side_effect=side_effect)), \
         patch("haven_cli.services.fbl.fbl_required",
               lambda size, enc=False: True), \
         patch.object(aol_fbl, "plan_leaves",
                      lambda total, leaf_size=4096: real_plan(total, 4096)):
        return asyncio.run(step._upload_to_filecoin(
            str(big), config, None, on_progress))


def _fbl_store(tmp_path):
    from haven_cli.services.fbl_progress import FblProgressStore

    return FblProgressStore(tmp_path / "fbl_progress.db")


def _reputation(tmp_path):
    from haven_cli.services.reputation import ReputationStore

    return ReputationStore(tmp_path / "reputation.db")


class TestUploadStepFblResumable:
    def test_transport_failure_resumes_at_first_missing_leaf(self, tmp_path):
        payload = _payload(5 * 4096)
        bridge = _FakeFblBridge(payload)
        # Leaf 2 transport-fails every attempt of run 1 (budget of 5).
        bridge.fail_plan[2] = [RuntimeError("RPC request failed")] * 10

        with pytest.raises(RuntimeError):
            _run_fbl(tmp_path, bridge, payload)

        store = _fbl_store(tmp_path)
        sha = store.resumable_uploads()[0]["file_sha256"]
        assert store.missing_leaf_indexes(sha) == [2]
        leaf2 = [l for l in store.leaves(sha) if l["leaf_index"] == 2][0]
        assert leaf2["attempts"] == 5 and leaf2["strikes"] == 0
        assert bridge.uploads_for("manifest") == []
        store.close()
        # Transport errors record no provider *failure* outcomes
        # (successful leaves legitimately record successes).
        rep = _reputation(tmp_path)
        for pid in (2, 9):
            row = rep._row(pid)
            assert row is None or row[1] == 0, (pid, row)
        rep.close()

        bridge.fail_plan.clear()
        uploads_before = len(bridge.uploads)
        result = _run_fbl(tmp_path, bridge, payload)

        # Run 2 uploads ONLY leaf 2 + manifest; leaves 0/1/3/4 untouched.
        run2 = bridge.uploads[uploads_before:]
        assert [(u["kind"], u["index"]) for u in run2] == [
            ("leaf", 2), ("manifest", None)]
        assert len(bridge.uploads_for("leaf", 0)) == 1
        assert result["layout"] == FBL_LAYOUT_ID
        assert len(result["leaf_pieces"]) == 5

    def test_resumed_root_matches_uninterrupted_run(self, tmp_path):
        payload = _payload(5 * 4096)
        bridge = _FakeFblBridge(payload)
        bridge.fail_plan[3] = [RuntimeError("RPC request failed")] * 10
        with pytest.raises(RuntimeError):
            _run_fbl(tmp_path, bridge, payload)
        bridge.fail_plan.clear()
        resumed = _run_fbl(tmp_path, bridge, payload)

        clean_dir = tmp_path / "clean"
        clean_dir.mkdir()
        clean = _run_fbl(clean_dir, _FakeFblBridge(payload), payload)
        assert resumed["root_cid"] == clean["root_cid"]
        assert resumed["leaf_pieces"] == clean["leaf_pieces"]

    def test_failure_after_last_leaf_retries_manifest_only(self, tmp_path):
        payload = _payload(4 * 4096)
        bridge = _FakeFblBridge(payload)
        bridge.manifest_fail = [RuntimeError("RPC request failed")] * 10
        with pytest.raises(RuntimeError):
            _run_fbl(tmp_path, bridge, payload)
        assert len(bridge.uploads_for("leaf")) == 4
        assert len(bridge.uploads_for("manifest")) == 5  # per-run budget

        bridge.manifest_fail.clear()
        result = _run_fbl(tmp_path, bridge, payload)
        assert len(bridge.uploads_for("leaf")) == 4  # leaves never re-done
        assert len(bridge.uploads_for("manifest")) == 6
        assert result["manifest_piece_cid"] == result["piece_cid"]

    def test_payment_error_records_no_provider_outcome(self, tmp_path):
        payload = _payload(4 * 4096)
        bridge = _FakeFblBridge(payload)
        bridge.fail_plan[1] = [RuntimeError(
            "depositWithPermitAndApproveOperator reverted: "
            "EIP2612: invalid signature")] * 10
        with pytest.raises(RuntimeError):
            _run_fbl(tmp_path, bridge, payload)

        rep = _reputation(tmp_path)
        for pid in bridge.providers:
            row = rep._row(pid)
            assert row is None or row[1] == 0, (pid, row)
        rep.close()
        store = _fbl_store(tmp_path)
        sha = store.resumable_uploads()[0]["file_sha256"]
        assert store.get_upload(sha)["last_error_class"] == "payment_wallet"
        leaf1 = [l for l in store.leaves(sha) if l["leaf_index"] == 1][0]
        assert leaf1["attempts"] == 5 and leaf1["strikes"] == 0
        store.close()

    def test_provider_store_probe_finds_piece_before_recording_failure(
            self, tmp_path):
        payload = _payload(4 * 4096)
        bridge = _FakeFblBridge(payload)
        bridge.empty_copies_once.add(1)  # copies=[] but SP 9 serves it
        result = _run_fbl(tmp_path, bridge, payload)
        assert result["layout"] == FBL_LAYOUT_ID
        rep = _reputation(tmp_path)
        # The serving provider was credited via the probe, not blamed:
        # zero failure outcomes anywhere.
        for pid in bridge.providers:
            row = rep._row(pid)
            assert row is None or row[1] == 0, (pid, row)
        rep.close()
        store = _fbl_store(tmp_path)
        sha = _sha_of(payload)
        leaf1 = [l for l in store.leaves(sha) if l["leaf_index"] == 1][0]
        assert leaf1["attempts"] == 1 and leaf1["strikes"] == 0
        assert leaf1["state"] == "verified"
        store.close()

    def test_second_strike_moves_leaf_to_another_provider(self, tmp_path):
        payload = _payload(3 * 4096)
        bridge = _FakeFblBridge(payload, providers=(9, 2))
        rep = _reputation(tmp_path)
        for _ in range(5):
            rep.record_outcome(9, success=True)  # SP 9 picked first
        rep.close()
        # Fail only when the leaf is pinned to provider 9; provider 2 works.
        orig = bridge.__call__

        async def gated(method, params, **kw):
            if method == "synapse.upload" and \
                    [int(x) for x in params.get("providerIds") or []] == [9]:
                with open(params["filePath"], "rb") as fh:
                    data = fh.read()
                from haven_cli.crypto.car_extract import extract_car_bytes

                if bridge.leaf_index_by_content.get(
                        extract_car_bytes(data)) == 0:
                    bridge.uploads.append({
                        "kind": "leaf", "index": 0, "provider": 9,
                        "copies": params.get("copies"), "providerIds": [9],
                        "piece": None})
                    raise RuntimeError("SP 9 failed to store piece")
            return await orig(method, params, **kw)

        bridge.fail_plan.clear()
        result = _run_fbl(tmp_path, gated, payload)
        assert result["layout"] == FBL_LAYOUT_ID
        leaf0_providers = [u["provider"] for u in bridge.uploads_for("leaf", 0)]
        assert leaf0_providers == [9, 9, 2]  # two strikes, then moved
        rep = _reputation(tmp_path)
        # Two unverified failures were recorded against SP 9 (concurrent
        # successes by other leaves may have reset its quarantine state,
        # so assert the failure evidence, not the quarantine flag).
        row9 = rep._row(9)
        assert row9 is not None and row9[1] >= 1
        rep.close()

    def test_every_leaf_is_one_copy_to_one_provider(self, tmp_path):
        payload = _payload(4 * 4096)
        bridge = _FakeFblBridge(payload)
        _run_fbl(tmp_path, bridge, payload)
        assert bridge.uploads  # sanity
        for u in bridge.uploads:
            assert u["copies"] == 1, u
            assert len(u["providerIds"]) == 1, u

    def test_three_workers_persist_out_of_order_completions(self, tmp_path):
        payload = _payload(6 * 4096)
        bridge = _FakeFblBridge(payload)
        bridge.delays = {0: 0.30, 1: 0.20, 2: 0.10, 3: 0.05, 4: 0.02, 5: 0.0}
        result = _run_fbl(tmp_path, bridge, payload)
        leaf_completions = [i for kind, i in bridge.completions
                            if kind == "leaf"]
        assert leaf_completions != sorted(leaf_completions)  # out of order
        assert bridge.max_inflight == 3
        # ...yet the ordered leaf list and root are exactly index order.
        assert [p["length"] for p in result["leaf_pieces"]] == [4096] * 6
        from haven_aol.fbl import encode_root

        root, _blocks = encode_root(
            [(p["length"], cid_str_to_bytes(p["cid"]))
             for p in result["leaf_pieces"]])
        assert result["root_cid"] == cid_bytes_to_str(root)

    def test_pending_verification_resumes_without_reupload(self, tmp_path):
        payload = _payload(3 * 4096)
        bridge = _FakeFblBridge(payload)
        piece1 = bridge.leaf_piece(1)
        bridge.verify_unknown_pieces.add(piece1)
        with pytest.raises(RuntimeError):
            _run_fbl(tmp_path, bridge, payload)
        store = _fbl_store(tmp_path)
        sha = store.resumable_uploads()[0]["file_sha256"]
        assert store.unverified_leaf_indexes(sha) == [1]
        assert store.missing_leaf_indexes(sha) == []
        store.close()

        # Probe path heals: leaf 1 verifies by re-probe, never re-uploads.
        bridge.verify_unknown_pieces.discard(piece1)
        bridge.serving_pieces.add(piece1)
        result = _run_fbl(tmp_path, bridge, payload)
        assert result["layout"] == FBL_LAYOUT_ID
        assert len(bridge.uploads_for("leaf", 1)) == 1

    def test_committed_but_unserved_leaf_reuploads_elsewhere(self, tmp_path):
        payload = _payload(3 * 4096)
        bridge = _FakeFblBridge(payload)
        bridge.nonserving_once.add(0)
        result = _run_fbl(tmp_path, bridge, payload)
        assert result["layout"] == FBL_LAYOUT_ID
        assert len(bridge.uploads_for("leaf", 0)) == 2

    def test_insufficient_balance_permanent_without_consuming_attempts(
            self, tmp_path):
        from haven_cli.pipeline.results import ErrorCategory
        from haven_cli.pipeline.steps.upload_step import UploadStep

        payload = _payload(3 * 4096)
        bridge = _FakeFblBridge(payload)
        bridge.fail_plan[0] = [RuntimeError(
            "Actor balance less than needed 0.001 < 0.07")] * 3
        step = UploadStep(config={"network_mode": "testnet"})
        with pytest.raises(RuntimeError) as excinfo:
            _run_fbl(tmp_path, bridge, payload)
        assert step._categorize_error(excinfo.value) == ErrorCategory.PERMANENT
        store = _fbl_store(tmp_path)
        sha = store.resumable_uploads()[0]["file_sha256"]
        assert store.get_upload(sha)["last_error_class"] == "permanent"
        assert all((l["attempts"] or 0) == 0 for l in store.leaves(sha))
        store.close()

    def test_fresh_reputation_spreads_across_providers(self, tmp_path):
        # From an empty reputation DB every provider is unknown (0.5).
        # One Laplace success lifts a provider to 0.667, so a fixed
        # tolerance would pin all later picks to the first provider.
        # Picks must keep alternating as counts/scores move.
        from types import SimpleNamespace

        from haven_cli.pipeline.steps.upload_step import UploadStep

        step = UploadStep(config={"network_mode": "testnet"})
        rep = _reputation(tmp_path)
        counts: dict = {}
        fake_fbl = SimpleNamespace(leaf_copies=lambda sha: [
            {"provider_id": p, "state": "verified"}
            for p, c in counts.items() for _ in range(c)])
        picks = []
        for _ in range(6):
            pid = step._pick_leaf_provider_for_file(
                [2, 9], exclude=set(), store=rep,
                fbl_store=fake_fbl, file_sha256="unused")
            picks.append(pid)
            counts[pid] = counts.get(pid, 0) + 1
            rep.record_outcome(pid, success=True)
        assert picks == [2, 9, 2, 9, 2, 9]

    def test_well_evidenced_reputation_gap_still_wins(self, tmp_path):
        from haven_cli.pipeline.steps.upload_step import UploadStep

        step = UploadStep(config={"network_mode": "testnet"})
        rep = _reputation(tmp_path)
        for _ in range(50):
            rep.record_outcome(2, success=True)
            rep.record_outcome(9, success=False)
        pid = step._best_leaf_provider(
            [2, 9], exclude=set(), store=rep, used={2: 10, 9: 0})
        assert pid == 2

    def test_unknown_explored_once_leader_holds_leaf(self, tmp_path):
        # Live proving run shape: SP 2 raced to 8 successes (score
        # 0.9) from the three concurrent first picks while SP 9 stayed
        # unknown. The leader must win the first pick, but once it
        # holds leaves the unknown provider gets explored instead of
        # being starved by the score gap forever.
        from haven_cli.pipeline.steps.upload_step import UploadStep

        step = UploadStep(config={"network_mode": "testnet"})
        rep = _reputation(tmp_path)
        for _ in range(8):
            rep.record_outcome(2, success=True)
        first = step._best_leaf_provider([2, 9], exclude=set(), store=rep)
        assert first == 2
        later = step._best_leaf_provider(
            [2, 9], exclude=set(), store=rep, used={2: 3})
        assert later == 9

    def test_exploration_bounded_when_disabled(self, tmp_path):
        # Once a run's exploration budget is spent (unknowns kept
        # double-striking), picks must consolidate on the proven
        # provider instead of probing the next unknown — live runs
        # showed unbounded exploration burning every leaf's budget
        # on commit-failing dud providers.
        from haven_cli.pipeline.steps.upload_step import UploadStep

        step = UploadStep(config={"network_mode": "testnet"})
        rep = _reputation(tmp_path)
        for _ in range(8):
            rep.record_outcome(2, success=True)
        pid = step._best_leaf_provider(
            [2, 9], exclude=set(), store=rep, used={2: 3},
            explore_unknowns=False)
        assert pid == 2

    def test_sustained_fanout_keeps_slower_provider_in_rotation(
            self, tmp_path):
        # Late in a long run the leader's totals are large (noise
        # scale ~0.03) while a slower provider sits 0.22 behind with
        # thin evidence — outside the pure noise band. The 0.25
        # absolute floor must still tie it in so counts-based
        # spreading keeps rotating to it instead of pinning.
        from haven_cli.pipeline.steps.upload_step import UploadStep

        step = UploadStep(config={"network_mode": "testnet"})
        rep = _reputation(tmp_path)
        for _ in range(30):
            rep.record_outcome(2, success=True)
        for _ in range(2):
            rep.record_outcome(9, success=True)
        pid = step._best_leaf_provider(
            [2, 9], exclude=set(), store=rep, used={2: 10, 9: 1})
        assert pid == 9


def _sha_of(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


class TestFblDrainWiring:
    def test_manager_requeues_resumable_uploads_only(self, tmp_path):
        from types import SimpleNamespace

        from haven_cli.pipeline.manager import PipelineManager

        existing = tmp_path / "video.mp4"
        existing.write_bytes(b"x")
        manager = PipelineManager()
        step = SimpleNamespace(
            drain_fbl_progress=AsyncMock(return_value=[
                {"file_sha256": "a" * 64, "source_path": str(existing),
                 "state": "parked"},
                {"file_sha256": "b" * 64,
                 "source_path": str(tmp_path / "gone.mp4"),
                 "state": "parked"},
            ]))
        manager.register_step(step)
        manager.process = AsyncMock()

        requeued = asyncio.run(manager.drain_fbl_and_requeue())
        assert len(requeued) == 1
        ctx = manager.process.await_args.args[0]
        assert ctx.options["_fbl_requeue"] is True
        assert ctx.options["_sink_requeue"] is True
        assert str(ctx.source_path) == str(existing)

    def test_manager_drain_excludes_triggering_path(self, tmp_path):
        from types import SimpleNamespace

        from haven_cli.pipeline.manager import PipelineManager

        existing = tmp_path / "video.mp4"
        existing.write_bytes(b"x")
        manager = PipelineManager()
        manager.register_step(SimpleNamespace(
            drain_fbl_progress=AsyncMock(return_value=[
                {"file_sha256": "a" * 64, "source_path": str(existing),
                 "state": "parked"}])))
        manager.process = AsyncMock()
        requeued = asyncio.run(manager.drain_fbl_and_requeue(
            exclude_source_path=str(existing)))
        assert requeued == []
        manager.process.assert_not_awaited()

    def test_health_loop_calls_fbl_drain(self):
        from haven_cli.daemon.provider_health import (
            HealthDeps,
            provider_health_loop,
        )

        async def run():
            stop = asyncio.Event()
            calls = []

            async def fake_drain():
                calls.append(1)
                stop.set()

            deps = HealthDeps(
                lookup_latest=lambda: None,
                probe=AsyncMock(),
                drain_fbl=fake_drain,
            )
            await provider_health_loop(deps, interval_seconds=60,
                                       stop_event=stop, initial_delay=0)
            return calls

        assert asyncio.run(run()) == [1]

    def test_drain_reprobes_pending_verification_and_returns_descriptor(
            self, tmp_path):
        from haven_cli.pipeline.steps.upload_step import UploadStep
        from haven_cli.services.fbl_progress import FblProgressStore

        payload = _payload(2 * 4096)
        video = tmp_path / "video.mp4"
        video.write_bytes(payload)
        sha = _sha_of(payload)
        store = FblProgressStore(tmp_path / "fbl_progress.db")
        store.get_or_create_upload(
            file_sha256=sha, file_size=len(payload), leaf_size=4096,
            leaf_count=2, source_path=str(video))
        for idx in range(2):
            chunk = payload[idx * 4096:(idx + 1) * 4096]
            store.record_leaf_committed(
                sha, idx,
                leaf_cid=cid_bytes_to_str(raw_leaf_cid_bytes(chunk)),
                piece_cid=_piece_cid(chunk), provider_id=2,
                data_set_id="42", leaf_offset=idx * 4096,
                leaf_length=len(chunk))
        store.record_leaf_pending_verification(sha, 1)
        store.set_state(sha, "parked", error="boom",
                        error_class="transport_unknown")
        store.close()

        bridge = _FakeFblBridge(payload)
        bridge.serving_pieces.update(
            {bridge.leaf_piece(0), bridge.leaf_piece(1)})
        step = UploadStep(config={"network_mode": "testnet",
                                  "data_dir": str(tmp_path)})
        with patch.object(step, "_js_call_with_retry",
                          new=AsyncMock(side_effect=bridge.__call__)):
            descriptors = asyncio.run(step.drain_fbl_progress())

        assert [d["source_path"] for d in descriptors] == [str(video)]
        store = FblProgressStore(tmp_path / "fbl_progress.db")
        assert store.unverified_leaf_indexes(sha) == []
        store.close()

    def test_drain_tops_up_leaf_copies_toward_target(self, tmp_path):
        from haven_cli.pipeline.steps.upload_step import UploadStep
        from haven_cli.services.fbl_progress import FblProgressStore

        payload = _payload(2 * 4096)
        video = tmp_path / "video.mp4"
        video.write_bytes(payload)
        sha = _sha_of(payload)
        store = FblProgressStore(tmp_path / "fbl_progress.db")
        store.get_or_create_upload(
            file_sha256=sha, file_size=len(payload), leaf_size=4096,
            leaf_count=2, source_path=str(video))
        for idx in range(2):
            chunk = payload[idx * 4096:(idx + 1) * 4096]
            store.record_leaf_committed(
                sha, idx,
                leaf_cid=cid_bytes_to_str(raw_leaf_cid_bytes(chunk)),
                piece_cid=_piece_cid(chunk), provider_id=2,
                data_set_id="42", leaf_offset=idx * 4096,
                leaf_length=len(chunk))
            store.record_leaf_verified(sha, idx)
            store.record_leaf_copy(
                sha, idx, piece_cid=_piece_cid(chunk), provider_id=2,
                data_set_id="42", range_capable=True)
        store.set_state(sha, "completed")
        store.close()

        bridge = _FakeFblBridge(payload)
        step = UploadStep(config={"network_mode": "testnet",
                                  "data_dir": str(tmp_path),
                                  "synapse_copies": 2})
        with patch.object(step, "_js_call_with_retry",
                          new=AsyncMock(side_effect=bridge.__call__)):
            descriptors = asyncio.run(step.drain_fbl_progress())

        assert descriptors == []  # completed uploads are not requeued
        assert len(bridge.uploads_for("leaf")) == 2  # one top-up per leaf
        store = FblProgressStore(tmp_path / "fbl_progress.db")
        try:
            assert store.leaf_copy_counts(sha) == {0: 2, 1: 2}
            assert store.uploads_needing_topup(2) == []
        finally:
            store.close()


class TestIngestNoLongerRejectsOversize:
    def test_oversize_passes_size_gate(self, tmp_path):
        from haven_cli.pipeline.context import PipelineContext
        from haven_cli.pipeline.steps.ingest_step import IngestStep

        big = tmp_path / "big.mp4"
        with open(big, "wb") as f:
            f.truncate(max_upload_size() + 1024)
        context = PipelineContext(source_path=big)
        step = IngestStep()

        async def run():
            with patch.multiple(
                "haven_cli.pipeline.steps.ingest_step",
                detect_mime_type=MagicMock(return_value="video/mp4"),
                extract_video_metadata=AsyncMock(return_value=MagicMock(duration=1.0)),
            ), patch.object(step, "_calculate_phash", new_callable=AsyncMock, return_value="phash"), \
               patch.object(step, "_check_duplicate", new_callable=AsyncMock, return_value=False), \
               patch.object(step, "_save_to_database", new_callable=AsyncMock, return_value=1), \
               patch("haven_cli.pipeline.steps.ingest_step.hash_file_sha256_with_progress", return_value="a" * 64), \
               patch.object(step, "_check_original_hash_dedup", new_callable=AsyncMock, return_value=None):
                return await step.process(context)

        result = asyncio.run(run())
        assert "FILE_TOO_LARGE" not in str(result.error or "")

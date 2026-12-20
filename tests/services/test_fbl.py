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

        step = UploadStep(config={"network_mode": "testnet"})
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
                    str(big), {"data_set_id": 1, "wait_for_deal": False}, None, on_progress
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

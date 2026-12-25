"""FBL consumer layer for haven-cli (haven-aol PLAN.md §7).

The codec and range reader live in the shared ``haven_aol.fbl`` module.
This module is everything haven-cli-specific around it:

* CID string <-> bytes conversion (the codec speaks raw CID bytes; the
  pipeline, database and Arkiv records speak base32 CID strings).
* The per-piece size gate (delegates to ``upload_limits`` so Python and
  the JS wrapper keep one source of truth for the cap).
* The manifest CAR: the FBL blocks (root + intermediates) packed into
  one CARv1 whose header root is the FBL root CID, uploaded as one
  piece. The leaf->piece index rides in the manifest as one extra block,
  so the Arkiv record (ARKIV_FORMAT 2.0.0) needs no FBL fields at all:
  for ``filecoin_layout=fbl-v1`` gated records, ``piece`` addresses the
  manifest piece and gated entities carry no root (readers must read
  the FBL root from the manifest CAR's header), while for clear records
  ``fcid`` is the FBL root. The index bytes live on Filecoin (stored,
  replicated) instead of on-chain where every byte is paid for per
  record.
* ``FblPieceSource``: a FEE ``RangeSource`` whose ``fetch_block`` serves
  manifest blocks from memory and leaf blocks by downloading the leaf's
  piece (whole-leaf fetch is the contract; sub-leaf ranges are never
  required).

Declared FBL lengths are hints only (the spec's "length is not secure"
rule): ``FblReader`` verifies every fetched leaf against its declared
length, and quota/billing keep using actual piece sizes, as before.
"""

from __future__ import annotations

import base64
import hashlib
from typing import Callable, Dict, List, Mapping, Sequence, Tuple

import cbor2

from haven_cli.pipeline.upload_limits import fbl_required

try:  # The shared codec is a hard dependency of this module.
    from haven_aol.fbl import (
        FBL_LAYOUT_ID,
        LEAF_SIZE_BYTES,
        MAX_DEPTH,
        MAX_LEAVES,
        FblReader,
    )
except ImportError as exc:  # pragma: no cover - install-time problem
    raise ImportError(
        "haven_aol.fbl is required for FBL support; install haven-aol>=0.2 "
        "(packages/python in openfilebot/haven-aol)"
    ) from exc

__all__ = [
    "FBL_LAYOUT_ID",
    "LEAF_SIZE_BYTES",
    "FblPieceSource",
    "build_manifest_car",
    "cid_bytes_to_str",
    "cid_str_to_bytes",
    "extract_piece_index",
    "fbl_required_for_size",
    "is_fbl_root_candidate",
    "leaf_pieces_from_manifest",
    "parse_manifest_car",
    "raw_leaf_cid_bytes",
]

_CODEC_RAW = 0x55
_CODEC_DAG_CBOR = 0x71
_SHA2_256 = 0x12

#: Marker key of the manifest block holding the ordered leaf piece CIDs.
INDEX_MARKER = "haven_fbl_piece_index"


# ── CID string <-> bytes ────────────────────────────────────────────

def _encode_varint(value: int) -> bytes:
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def _decode_varint(data: bytes, pos: int) -> Tuple[int, int]:
    result, shift = 0, 0
    while True:
        if pos >= len(data) or shift > 63:
            raise ValueError("malformed CID varint")
        byte = data[pos]
        pos += 1
        result |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return result, pos
        shift += 7


def cid_bytes_to_str(cid: bytes) -> str:
    """Encode CIDv1 bytes as a base32 multibase ('b…') CID string."""
    if not isinstance(cid, (bytes, bytearray)) or not cid or cid[0] != 1:
        raise ValueError("expected CIDv1 bytes")
    return "b" + base64.b32encode(bytes(cid)).decode("ascii").lower().rstrip("=")


def cid_str_to_bytes(cid: str) -> bytes:
    """Decode a base32 CIDv1 string ('baf…') to raw CID bytes."""
    if not isinstance(cid, str):
        raise ValueError("CID must be a string")
    text = cid.strip()
    if len(text) < 2 or text[0] != "b":
        raise ValueError(f"unsupported CID string (expected CIDv1 base32): {cid[:16]}…")
    body = text[1:].upper()
    body += "=" * (-len(body) % 8)
    try:
        raw = base64.b32decode(body)
    except Exception as exc:
        raise ValueError(f"invalid base32 CID: {cid[:16]}…") from exc
    if not raw or raw[0] != 1:
        raise ValueError("CID version is not 1")
    # Validate structure: version, codec, sha2-256, 32-byte digest.
    pos = 0
    _version, pos = _decode_varint(raw, pos)
    _codec, pos = _decode_varint(raw, pos)
    hash_type, pos = _decode_varint(raw, pos)
    digest_len, pos = _decode_varint(raw, pos)
    if hash_type != _SHA2_256 or digest_len != 32 or pos + digest_len != len(raw):
        raise ValueError("malformed CIDv1 sha2-256 digest")
    return raw


def _cid_codec(cid: bytes) -> int:
    """Codec varint of a CIDv1 byte string."""
    pos = 0
    _version, pos = _decode_varint(bytes(cid), pos)
    codec, _pos = _decode_varint(bytes(cid), pos)
    return codec


def is_fbl_root_candidate(cid: "str | bytes") -> bool:
    """Cheap pre-filter: FBL roots are dag-cbor CIDs.

    This only decides whether fetching the manifest piece is worth it;
    the manifest's explicit index block is the actual proof, so a
    coincidental dag-cbor root is never misread as a file tree.
    """
    try:
        raw = cid_str_to_bytes(cid) if isinstance(cid, str) else bytes(cid)
        return _cid_codec(raw) == _CODEC_DAG_CBOR
    except Exception:
        return False


def raw_leaf_cid_bytes(data: bytes) -> bytes:
    """CIDv1 (raw codec, sha2-256) bytes for a leaf's exact bytes."""
    return (
        _encode_varint(1) + _encode_varint(_CODEC_RAW)
        + _encode_varint(_SHA2_256) + _encode_varint(32)
        + hashlib.sha256(bytes(data)).digest()
    )


# ── Size gate ───────────────────────────────────────────────────────

def fbl_required_for_size(size_bytes: int, encryption_enabled: bool = False) -> bool:
    """True when *size_bytes* (final stored bytes) cannot fit one piece.

    Callers pass the size of the file that will actually be uploaded
    (ciphertext when encryption is on), so the encryption factor is not
    applied twice; ingest uses ``upload_limits.fbl_required`` on the
    plaintext size with the factor on, and both agree at the boundary.
    """
    return fbl_required(size_bytes, encryption_enabled)


# ── Manifest CAR ────────────────────────────────────────────────────

def _uvarint(value: int) -> bytes:
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def _dag_cbor_cid(block: bytes) -> bytes:
    return (
        _encode_varint(1) + _encode_varint(_CODEC_DAG_CBOR)
        + _encode_varint(_SHA2_256) + _encode_varint(32)
        + hashlib.sha256(bytes(block)).digest()
    )


def build_manifest_car(
    root_cid: bytes,
    blocks: Sequence[Tuple[bytes, bytes]],
    leaf_pieces: Sequence[Mapping[str, object]] | None = None,
) -> bytes:
    """Pack FBL *blocks* into a CARv1 whose root is the FBL root CID.

    When *leaf_pieces* is given, one extra block carries the ordered
    leaf piece CIDs (``{INDEX_MARKER: [piece, ...]}``). That block is
    the discovery record for the whole layout — it is stored with the
    manifest piece on Filecoin, so no Arkiv field has to carry it.
    """
    header = cbor2.dumps(
        {"roots": [cbor2.CBORTag(42, b"\x00" + bytes(root_cid))], "version": 1}
    )
    out = bytearray()
    out += _uvarint(len(header)) + header
    seen = set()
    all_blocks = [(bytes(cid), bytes(block)) for cid, block in blocks]
    if leaf_pieces:
        pieces = [str(p.get("piece") or "") for p in leaf_pieces]
        if any(not piece.startswith("bafkzcib") for piece in pieces):
            raise ValueError("leaf_pieces entries need PieceCIDv2 strings")
        index_block = cbor2.dumps({INDEX_MARKER: pieces})
        all_blocks.append((_dag_cbor_cid(index_block), index_block))
    for cid_b, block_b in all_blocks:
        if cid_b in seen:
            continue
        seen.add(cid_b)
        section = cid_b + block_b
        out += _uvarint(len(section)) + section
    return bytes(out)


def extract_piece_index(blocks: Mapping[bytes, bytes]) -> List[str] | None:
    """Ordered leaf piece CIDs from a manifest's index block, or None."""
    for block in blocks.values():
        try:
            value = cbor2.loads(bytes(block))
        except Exception:
            continue
        if isinstance(value, dict) and INDEX_MARKER in value:
            pieces = value[INDEX_MARKER]
            if (
                isinstance(pieces, list)
                and pieces
                and all(isinstance(p, str) and p.startswith("bafkzcib") for p in pieces)
            ):
                return list(pieces)
            return None
    return None


def _flatten_manifest(
    cid: bytes, blocks: Mapping[bytes, bytes], depth: int, out: List[dict]
) -> None:
    if depth > MAX_DEPTH:
        raise ValueError("FBL tree deeper than MAX_DEPTH")
    codec = _cid_codec(cid)
    if codec == _CODEC_RAW:
        out.append({"cid": cid_bytes_to_str(cid), "length": None})
        return
    if codec != _CODEC_DAG_CBOR:
        raise ValueError(f"unsupported CID codec 0x{codec:x} in FBL tree")
    block = blocks.get(bytes(cid))
    if block is None:
        raise ValueError(f"FBL block {cid_bytes_to_str(cid)} missing from manifest")
    value = cbor2.loads(block)
    if not isinstance(value, list):
        raise ValueError("FBL node is not a NestedByteList")
    for element in value:
        if not (isinstance(element, list) and len(element) == 2):
            raise ValueError("NestedByteList entry must be [length, part]")
        length, part = element
        if isinstance(length, bool) or not isinstance(length, int) or length < 0:
            raise ValueError("NestedByteList length is not a non-negative int")
        before = len(out)
        if isinstance(part, cbor2.CBORTag) and part.tag == 42:
            link = bytes(part.value)
            if not link or link[0] != 0:
                raise ValueError("malformed CID link in FBL node")
            _flatten_manifest(link[1:], blocks, depth + 1, out)
        elif isinstance(part, bytes):
            out.append({"cid": "", "length": length})  # inline bytes leaf
            continue
        else:
            raise ValueError("unsupported NestedByteList part")
        # Declared lengths are hints; record them per leaf for the
        # reader's per-leaf verification, splitting a subtree's total
        # only when it resolves to exactly one leaf.
        if len(out) == before + 1 and out[-1]["length"] is None:
            out[-1]["length"] = length


def leaf_pieces_from_manifest(
    root_cid: "str | bytes", manifest_blocks: Mapping[bytes, bytes]
) -> List[dict] | None:
    """Rebuild ``[{cid, piece, length}]`` from a parsed manifest CAR.

    Returns None when the manifest carries no piece index (a legacy or
    single-piece CAR), so callers fall back to their normal path. The
    *length* values come from the FBL tree itself and stay hints: the
    reader verifies every fetched leaf against them.
    """
    pieces = extract_piece_index(manifest_blocks)
    if pieces is None:
        return None
    try:
        root_bytes = (
            cid_str_to_bytes(root_cid) if isinstance(root_cid, str) else bytes(root_cid)
        )
        leaves: List[dict] = []
        _flatten_manifest(root_bytes, manifest_blocks, 0, leaves)
    except Exception:
        return None
    leaves = [leaf for leaf in leaves if leaf["cid"]]
    if len(leaves) != len(pieces) or len(leaves) > MAX_LEAVES:
        return None
    return [
        {"cid": leaf["cid"], "piece": piece, "length": int(leaf["length"] or 0)}
        for leaf, piece in zip(leaves, pieces)
    ]


def parse_manifest_car(data: bytes) -> Dict[bytes, bytes]:
    """Parse a manifest CAR into ``{cid_bytes: block_bytes}``.

    Raises ValueError on anything that is not a well-formed CARv1.
    """
    from haven_cli.crypto.car_extract import _parse_cid_prefix, _read_uvarint_bytes

    if not data:
        raise ValueError("empty manifest CAR")
    try:
        header_len, pos = _read_uvarint_bytes(data, 0)
        header = cbor2.loads(data[pos:pos + header_len])
        if not isinstance(header, dict) or header.get("version") != 1:
            raise ValueError("not a CARv1 header")
        pos += header_len
        blocks: Dict[bytes, bytes] = {}
        while pos < len(data):
            section_len, pos = _read_uvarint_bytes(data, pos)
            if section_len <= 0 or pos + section_len > len(data):
                raise ValueError("truncated CAR block section")
            section = data[pos:pos + section_len]
            cid_bytes, _codec, cid_len = _parse_cid_prefix(section, 0)
            blocks[cid_bytes] = section[cid_len:]
            pos += section_len
    except ValueError:
        raise
    except Exception as exc:
        raise ValueError(f"malformed manifest CAR: {exc}") from exc
    if not blocks:
        raise ValueError("manifest CAR contains no blocks")
    return blocks


# ── RangeSource over pieces ─────────────────────────────────────────

class FblPieceSource:
    """FEE ``RangeSource`` over an FBL tree stored as many pieces.

    ``fetch_piece_bytes(piece_cid)`` must return the leaf's exact stored
    bytes (the consumer downloads the piece and unwraps its CAR). The
    FBL root's intermediate blocks come from the manifest CAR, parsed
    into *manifest_blocks* by the caller.
    """

    def __init__(
        self,
        root_cid: "str | bytes",
        manifest_blocks: Mapping[bytes, bytes],
        leaf_pieces: Sequence[Mapping[str, object]],
        fetch_piece_bytes: Callable[[str], bytes],
    ) -> None:
        root_bytes = cid_str_to_bytes(root_cid) if isinstance(root_cid, str) else bytes(root_cid)
        self._manifest = {bytes(k): bytes(v) for k, v in manifest_blocks.items()}
        self._leaf_pieces: List[dict] = [dict(p) for p in leaf_pieces]
        self._by_cid: Dict[bytes, dict] = {}
        for entry in self._leaf_pieces:
            cid_text = str(entry.get("cid") or "")
            if cid_text:
                self._by_cid[cid_str_to_bytes(cid_text)] = entry
        self._fetch_piece_bytes = fetch_piece_bytes
        self._leaf_cache: Dict[bytes, bytes] = {}
        self._reader = FblReader(root_bytes, self._fetch_block)

    @property
    def leaf_pieces(self) -> List[dict]:
        return self._leaf_pieces

    def _fetch_block(self, cid: bytes) -> bytes:
        cid_b = bytes(cid)
        if cid_b in self._manifest:
            return self._manifest[cid_b]
        if cid_b in self._leaf_cache:
            return self._leaf_cache[cid_b]
        entry = self._by_cid.get(cid_b)
        if entry is None:
            raise ValueError(f"no piece known for FBL block {cid_bytes_to_str(cid_b)}")
        data = bytes(self._fetch_piece_bytes(str(entry["piece"])))
        self._leaf_cache[cid_b] = data
        return data

    def size(self) -> int:
        """Declared total (verified per leaf on read; never for quota)."""
        return self._reader.size()

    def read_at(self, offset: int, length: int) -> bytes:
        return self._reader.read_at(offset, length)

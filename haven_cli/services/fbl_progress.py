"""FBL upload progress store: every committed leaf, persisted immediately.

A Flexible Byte Layout file is ~200 leaf pieces uploaded over hours of
provider-side proving work. Holding that progress in a local list (the
pre-existing behaviour) meant one transient failure discarded hours of
paid provider work and the retry restarted at leaf 0. This actor-local
SQLite store (``{data_dir}/fbl_progress.db``, mirroring
``services/retrievability_sink.py`` persistence) records each leaf the
moment it commits, so any later run — step retry, daemon restart,
scheduled rerun, or the drain — resumes at the first missing leaf.

Keyed by the identity of the stored bytes (SHA-256 of the ciphertext
when encryption is on), never by path or video id: a checkpoint only
ever resumes for the exact bytes it was created from.

Persistence fails open exactly like the sink and reputation stores:
construction never raises for a corrupt/unwritable database; the store
logs a warning, disables the DB for this instance, and keeps serving
reads/writes from memory (same-run behaviour identical to the old
in-memory list, only without cross-process resume).
"""

from __future__ import annotations

import logging
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

# Drain drops checkpoints older than this (mirrors the sink's 30d cap):
# expiry only — no permanent-failure marking, the file simply starts fresh.
MAX_CHECKPOINT_AGE_SECONDS = 30 * 24 * 60 * 60

UPLOAD_STATES = ("in_progress", "leaves_complete", "manifest_uploaded",
                 "completed", "parked", "abandoned")
LEAF_STATES = ("pending", "committed", "verified", "pending_verification",
               "parked")
# States the drain requeues through the ordinary pipeline path.
# Terminal states ("completed", "abandoned") are intentionally excluded.
RESUMABLE_STATES = ("parked", "in_progress", "leaves_complete",
                    "manifest_uploaded")

_SCHEMA = """
CREATE TABLE IF NOT EXISTS fbl_uploads (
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
    ciphertext_path TEXT NULL,
    encryption_metadata_json TEXT NULL,
    encryption_iv TEXT NULL,
    original_hash TEXT NULL,
    metadata_path TEXT NULL,
    data_to_encrypt_hash TEXT NULL,
    schema_version INTEGER NOT NULL DEFAULT 2
);
CREATE TABLE IF NOT EXISTS fbl_leaves (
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
CREATE TABLE IF NOT EXISTS fbl_leaf_copies (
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

_UPLOAD_COLS = (
    "file_sha256", "file_size", "leaf_size", "leaf_count", "source_path",
    "video_id", "job_id", "state", "root_cid", "manifest_piece_cid",
    "manifest_provider_id", "manifest_data_set_id", "last_error",
    "last_error_class", "created_at", "updated_at", "completed_at",
    "ciphertext_path", "encryption_metadata_json", "encryption_iv",
    "original_hash", "metadata_path", "data_to_encrypt_hash",
)
_UPLOAD_MIGRATION_COLUMNS = (
    ("ciphertext_path", "TEXT NULL"),
    ("encryption_metadata_json", "TEXT NULL"),
    ("encryption_iv", "TEXT NULL"),
    ("original_hash", "TEXT NULL"),
    ("metadata_path", "TEXT NULL"),
    ("data_to_encrypt_hash", "TEXT NULL"),
)
_LEAF_COLS = (
    "file_sha256", "leaf_index", "leaf_offset", "leaf_length", "leaf_cid",
    "piece_cid", "provider_id", "data_set_id", "state", "attempts",
    "strikes", "last_error", "last_error_class", "committed_at",
    "verified_at", "updated_at",
)
_COPY_COLS = (
    "file_sha256", "leaf_index", "piece_cid", "provider_id", "data_set_id",
    "range_capable", "state", "committed_at", "verified_at", "updated_at",
)


def _row_dict(cols: tuple[str, ...], row: tuple) -> dict[str, Any]:
    return dict(zip(cols, row, strict=True))


class FblProgressStore:
    """SQLite-backed FBL progress, fail-open to in-memory on store errors.

    Reads always come from the in-memory mirror (populated from SQLite
    at construction); writes update memory first, then persist
    best-effort. A store error disables persistence for this instance
    (logged once) and never propagates to the caller.
    """

    def __init__(self, path: Path | str | None = None) -> None:
        self._path: Path | None = Path(path) if path is not None else None
        self._lock = threading.Lock()
        self._conn: sqlite3.Connection | None = None
        self._enabled = False
        self._disable_logged = False
        self._uploads: dict[str, dict[str, Any]] = {}
        self._leaves: dict[tuple[str, int], dict[str, Any]] = {}
        self._copies: dict[tuple[str, int, int], dict[str, Any]] = {}
        if self._path is None:
            return
        try:
            self._path.parent.mkdir(parents=True, exist_ok=True)
            self._conn = sqlite3.connect(str(self._path),
                                         check_same_thread=False)
            # WAL + busy timeout: the drain may open a second connection
            # to the same file while an upload run holds its own.
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA busy_timeout=5000")
            self._conn.executescript(_SCHEMA)
            self._migrate_schema()
            self._conn.commit()
            self._enabled = True
            self._load()
        except Exception as exc:  # never raise: in-memory only
            self._disable("initialisation", exc)
            self._uploads.clear()
            self._leaves.clear()
            self._copies.clear()

    # -- persistence plumbing -------------------------------------------

    @property
    def enabled(self) -> bool:
        """True when SQLite persistence is live for this instance."""
        return self._enabled

    def _disable(self, context: str, exc: Exception) -> None:
        self._enabled = False
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:
                logger.debug("FBL store close during disable failed",
                             exc_info=True)
            self._conn = None
        if not self._disable_logged:
            self._disable_logged = True
            logger.warning(
                "FBL progress store disabled (%s); continuing in-memory "
                "only (no cross-restart resume): %s", context, exc)

    def _persist(self, fn: Any) -> None:
        if not self._enabled or self._conn is None:
            return
        try:
            fn(self._conn)
            self._conn.commit()
        except Exception as exc:
            self._disable("write", exc)

    def _migrate_schema(self) -> None:
        """Add columns introduced after schema_version 1 to existing DBs."""
        if self._conn is None:
            return
        existing_cols = {
            row[1]
            for row in self._conn.execute("PRAGMA table_info(fbl_uploads)")
        }
        migrated = False
        for col_name, col_def in _UPLOAD_MIGRATION_COLUMNS:
            if col_name not in existing_cols:
                self._conn.execute(
                    f"ALTER TABLE fbl_uploads ADD COLUMN {col_name} {col_def}"
                )
                migrated = True
        if migrated:
            self._conn.execute("UPDATE fbl_uploads SET schema_version = 2")

    def _load(self) -> None:
        if self._conn is None:
            return
        for row in self._conn.execute(
                f"SELECT {','.join(_UPLOAD_COLS)} FROM fbl_uploads"):
            rec = _row_dict(_UPLOAD_COLS, row)
            self._uploads[rec["file_sha256"]] = rec
        for row in self._conn.execute(
                f"SELECT {','.join(_LEAF_COLS)} FROM fbl_leaves"):
            rec = _row_dict(_LEAF_COLS, row)
            self._leaves[(rec["file_sha256"], int(rec["leaf_index"]))] = rec
        for row in self._conn.execute(
                f"SELECT {','.join(_COPY_COLS)} FROM fbl_leaf_copies"):
            rec = _row_dict(_COPY_COLS, row)
            self._copies[(rec["file_sha256"], int(rec["leaf_index"]),
                          int(rec["provider_id"]))] = rec

    def close(self) -> None:
        """Close the DB handle. Safe to call repeatedly."""
        with self._lock:
            if self._conn is not None:
                try:
                    self._conn.close()
                except Exception:
                    logger.debug("FBL store close failed", exc_info=True)
                self._conn = None
            self._enabled = False

    # -- uploads ----------------------------------------------------------

    def get_or_create_upload(
        self, *, file_sha256: str, file_size: int, leaf_size: int,
        leaf_count: int, source_path: str | None = None,
        video_id: int | None = None, job_id: int | None = None,
        ciphertext_path: str | None = None,
        encryption_metadata_json: str | None = None,
        encryption_iv: str | None = None,
        original_hash: str | None = None,
        metadata_path: str | None = None,
        data_to_encrypt_hash: str | None = None,
    ) -> dict[str, Any]:
        """Load the checkpoint for *file_sha256* or create a fresh one.

        A checkpoint whose recorded size/leaf geometry does not match
        what the caller computed for the presented file is discarded
        whole (logged) and recreated: resuming across a geometry change
        would slice the file differently than the recorded leaves.
        """
        now = time.time()
        with self._lock:
            existing = self._uploads.get(file_sha256)
            if existing is not None and existing.get("state") == "abandoned":
                self._delete_upload_locked(file_sha256)
                existing = None
            if existing is not None and (
                    int(existing["file_size"]) != int(file_size)
                    or int(existing["leaf_size"]) != int(leaf_size)
                    or int(existing["leaf_count"]) != int(leaf_count)):
                logger.warning(
                    "FBL checkpoint %s discarded: recorded geometry "
                    "size=%s leaf_size=%s leaves=%s does not match "
                    "presented size=%s leaf_size=%s leaves=%s",
                    file_sha256[:12], existing["file_size"],
                    existing["leaf_size"], existing["leaf_count"],
                    file_size, leaf_size, leaf_count)
                self._delete_upload_locked(file_sha256)
                existing = None
            if existing is None:
                rec: dict[str, Any] = {
                    "file_sha256": file_sha256,
                    "file_size": int(file_size),
                    "leaf_size": int(leaf_size),
                    "leaf_count": int(leaf_count),
                    "source_path": source_path,
                    "video_id": video_id,
                    "job_id": job_id,
                    "state": "in_progress",
                    "root_cid": None,
                    "manifest_piece_cid": None,
                    "manifest_provider_id": None,
                    "manifest_data_set_id": None,
                    "last_error": None,
                    "last_error_class": None,
                    "created_at": now,
                    "updated_at": now,
                    "completed_at": None,
                    "ciphertext_path": ciphertext_path,
                    "encryption_metadata_json": encryption_metadata_json,
                    "encryption_iv": encryption_iv,
                    "original_hash": original_hash,
                    "metadata_path": metadata_path,
                    "data_to_encrypt_hash": data_to_encrypt_hash,
                }
                self._uploads[file_sha256] = rec
                cols = _UPLOAD_COLS
                self._persist(lambda c: c.execute(
                    f"INSERT INTO fbl_uploads ({','.join(cols)}) "
                    f"VALUES ({','.join('?' * len(cols))})",
                    tuple(rec[c] for c in cols)))
                return dict(rec)
            # Refresh provenance and encryption metadata opportunistically;
            # a finished upload re-presented (e.g. drain top-up) keeps its state.
            changed = False
            for key, value in (
                ("source_path", source_path),
                ("video_id", video_id),
                ("job_id", job_id),
                ("ciphertext_path", ciphertext_path),
                ("encryption_metadata_json", encryption_metadata_json),
                ("encryption_iv", encryption_iv),
                ("original_hash", original_hash),
                ("metadata_path", metadata_path),
                ("data_to_encrypt_hash", data_to_encrypt_hash),
            ):
                if value is not None and existing.get(key) != value:
                    existing[key] = value
                    changed = True
            if existing["state"] == "parked":
                existing["state"] = "in_progress"
                changed = True
            if changed:
                existing["updated_at"] = now
                rec_copy = dict(existing)
                self._persist(lambda c: c.execute(
                    "UPDATE fbl_uploads SET source_path=?, video_id=?, "
                    "job_id=?, state=?, updated_at=?, ciphertext_path=?, "
                    "encryption_metadata_json=?, encryption_iv=?, "
                    "original_hash=?, metadata_path=?, data_to_encrypt_hash=? "
                    "WHERE file_sha256=?",
                    (rec_copy["source_path"], rec_copy["video_id"],
                     rec_copy["job_id"], rec_copy["state"],
                     rec_copy["updated_at"], rec_copy["ciphertext_path"],
                     rec_copy["encryption_metadata_json"],
                     rec_copy["encryption_iv"], rec_copy["original_hash"],
                     rec_copy["metadata_path"],
                     rec_copy["data_to_encrypt_hash"], file_sha256)))
            return dict(existing)

    def get_upload(self, file_sha256: str) -> dict[str, Any] | None:
        with self._lock:
            rec = self._uploads.get(file_sha256)
            return dict(rec) if rec is not None else None

    def set_state(self, file_sha256: str, state: str, *,
                  error: Any = None, error_class: str | None = None) -> None:
        with self._lock:
            rec = self._uploads.get(file_sha256)
            if rec is None:
                return
            rec["state"] = state
            if error is not None:
                rec["last_error"] = str(error)
            if error_class is not None:
                rec["last_error_class"] = error_class
            rec["updated_at"] = time.time()
            if state == "completed" and rec.get("completed_at") is None:
                rec["completed_at"] = rec["updated_at"]
            snap = dict(rec)
            self._persist(lambda c: c.execute(
                "UPDATE fbl_uploads SET state=?, last_error=?, "
                "last_error_class=?, updated_at=?, completed_at=? "
                "WHERE file_sha256=?",
                (snap["state"], snap["last_error"], snap["last_error_class"],
                 snap["updated_at"], snap["completed_at"], file_sha256)))

    def record_manifest(self, file_sha256: str, *, root_cid: str,
                        manifest_piece_cid: str,
                        provider_id: int | None,
                        data_set_id: str | None) -> None:
        with self._lock:
            rec = self._uploads.get(file_sha256)
            if rec is None:
                return
            rec["root_cid"] = root_cid
            rec["manifest_piece_cid"] = manifest_piece_cid
            rec["manifest_provider_id"] = (
                int(provider_id) if provider_id is not None else None)
            rec["manifest_data_set_id"] = (
                str(data_set_id) if data_set_id is not None else None)
            rec["state"] = "manifest_uploaded"
            rec["updated_at"] = time.time()
            snap = dict(rec)
            self._persist(lambda c: c.execute(
                "UPDATE fbl_uploads SET root_cid=?, manifest_piece_cid=?, "
                "manifest_provider_id=?, manifest_data_set_id=?, state=?, "
                "updated_at=? WHERE file_sha256=?",
                (snap["root_cid"], snap["manifest_piece_cid"],
                 snap["manifest_provider_id"], snap["manifest_data_set_id"],
                 snap["state"], snap["updated_at"], file_sha256)))

    def clear_manifest(self, file_sha256: str) -> None:
        """Forget a recorded manifest proven not to have committed."""
        with self._lock:
            rec = self._uploads.get(file_sha256)
            if rec is None:
                return
            rec["manifest_piece_cid"] = None
            rec["manifest_provider_id"] = None
            rec["manifest_data_set_id"] = None
            if rec["state"] == "manifest_uploaded":
                rec["state"] = "leaves_complete"
            rec["updated_at"] = time.time()
            snap = dict(rec)
            self._persist(lambda c: c.execute(
                "UPDATE fbl_uploads SET manifest_piece_cid=NULL, "
                "manifest_provider_id=NULL, manifest_data_set_id=NULL, "
                "state=?, updated_at=? WHERE file_sha256=?",
                (snap["state"], snap["updated_at"], file_sha256)))

    def abandon_upload(
        self,
        file_sha256: str,
        *,
        reason: str,
        error_class: str = "ciphertext_mismatch",
    ) -> bool:
        """Mark a non-completed checkpoint as terminally abandoned.

        Used when the recorded ciphertext is missing or its SHA-256 no
        longer matches the checkpoint, so the row does not linger as a
        zombie ``in_progress``/``parked`` entry. Never abandons an
        already-``completed`` upload. Returns True if the checkpoint
        transitioned to ``abandoned``.
        """
        with self._lock:
            rec = self._uploads.get(file_sha256)
            if rec is None:
                return False
            if rec["state"] in ("completed", "abandoned"):
                return False
            now = time.time()
            rec["state"] = "abandoned"
            rec["last_error"] = str(reason)
            rec["last_error_class"] = error_class
            rec["updated_at"] = now
            snap = dict(rec)
            self._persist(lambda c: c.execute(
                "UPDATE fbl_uploads SET state=?, last_error=?, "
                "last_error_class=?, updated_at=? WHERE file_sha256=?",
                (snap["state"], snap["last_error"], snap["last_error_class"],
                 snap["updated_at"], file_sha256)))
            return True

    def all_uploads(self) -> list[dict[str, Any]]:
        """Every upload row in the store (all states)."""
        with self._lock:
            return [dict(r) for r in self._uploads.values()]

    def find_resumable_by_source_path(
        self, source_path: str
    ) -> list[dict[str, Any]]:
        """Resumable checkpoints recorded for *source_path*, newest first."""
        if not source_path:
            return []
        with self._lock:
            rows = [
                dict(r)
                for r in self._uploads.values()
                if r["state"] in RESUMABLE_STATES
                and r.get("source_path") == source_path
            ]
            rows.sort(
                key=lambda r: float(r.get("updated_at") or 0.0),
                reverse=True,
            )
            return rows

    def resumable_uploads(self) -> list[dict[str, Any]]:
        """Every parked/in-progress upload (the drain's requeue set)."""
        with self._lock:
            return [dict(r) for r in self._uploads.values()
                    if r["state"] in RESUMABLE_STATES]

    def uploads_needing_topup(self, target_copies: int) -> list[dict[str, Any]]:
        """Completed uploads with at least one leaf below *target_copies*."""
        if target_copies <= 1:
            return []
        with self._lock:
            out = []
            for rec in self._uploads.values():
                if rec["state"] != "completed":
                    continue
                counts = self._leaf_copy_counts_locked(rec["file_sha256"])
                if counts and min(counts.values()) < target_copies:
                    out.append(dict(rec))
            return out

    def prune_expired(self, *, max_age_seconds: float = MAX_CHECKPOINT_AGE_SECONDS,
                      now: float | None = None) -> int:
        """Drop checkpoints older than the cap. Returns rows dropped."""
        now = time.time() if now is None else now
        cutoff = now - max_age_seconds
        dropped = 0
        with self._lock:
            for sha, rec in list(self._uploads.items()):
                if float(rec["created_at"]) >= cutoff:
                    continue
                logger.warning(
                    "FBL checkpoint %s expired (age=%.1fd > 30d cap) "
                    "dropped at drain; file left as-is",
                    sha[:12], (now - float(rec["created_at"])) / 86400)
                self._delete_upload_locked(sha)
                dropped += 1
        return dropped

    def delete_upload(self, file_sha256: str) -> None:
        with self._lock:
            self._delete_upload_locked(file_sha256)

    def _delete_upload_locked(self, file_sha256: str) -> None:
        self._uploads.pop(file_sha256, None)
        for leaf_key in [k for k in self._leaves if k[0] == file_sha256]:
            del self._leaves[leaf_key]
        for copy_key in [k for k in self._copies if k[0] == file_sha256]:
            del self._copies[copy_key]
        self._persist(lambda c: (
            c.execute("DELETE FROM fbl_leaves WHERE file_sha256=?",
                      (file_sha256,)),
            c.execute("DELETE FROM fbl_leaf_copies WHERE file_sha256=?",
                      (file_sha256,)),
            c.execute("DELETE FROM fbl_uploads WHERE file_sha256=?",
                      (file_sha256,))))

    # -- leaves -----------------------------------------------------------

    def record_leaf_attempt(self, file_sha256: str, leaf_index: int) -> int:
        """Count one upload attempt for a leaf; returns the new total."""
        with self._lock:
            rec = self._leaves.get((file_sha256, int(leaf_index)))
            if rec is None:
                return 0
            rec["attempts"] = int(rec["attempts"]) + 1
            rec["updated_at"] = time.time()
            attempts = int(rec["attempts"])
            self._persist(lambda c: c.execute(
                "UPDATE fbl_leaves SET attempts=?, updated_at=? "
                "WHERE file_sha256=? AND leaf_index=?",
                (attempts, rec["updated_at"], file_sha256, int(leaf_index))))
            return attempts

    def record_leaf_committed(
        self, file_sha256: str, leaf_index: int, *, leaf_cid: str,
        piece_cid: str, provider_id: int | None,
        data_set_id: str | None,
        leaf_offset: int = 0, leaf_length: int = 0,
        attempts: int | None = None,
    ) -> dict[str, Any]:
        """Persist a freshly committed leaf BEFORE the next leaf slices."""
        now = time.time()
        idx = int(leaf_index)
        with self._lock:
            existing = self._leaves.get((file_sha256, idx))
            rec: dict[str, Any] = {
                "file_sha256": file_sha256,
                "leaf_index": idx,
                "leaf_offset": int(leaf_offset),
                "leaf_length": int(leaf_length),
                "leaf_cid": leaf_cid,
                "piece_cid": piece_cid,
                "provider_id": (int(provider_id)
                                if provider_id is not None else None),
                "data_set_id": (str(data_set_id)
                                if data_set_id is not None else None),
                "state": "committed",
                "attempts": (int(attempts) if attempts is not None
                             else int(existing["attempts"]) if existing else 0),
                "strikes": int(existing["strikes"]) if existing else 0,
                "last_error": None,
                "last_error_class": None,
                "committed_at": now,
                "verified_at": existing["verified_at"] if existing else None,
                "updated_at": now,
            }
            self._leaves[(file_sha256, idx)] = rec
            cols = _LEAF_COLS
            self._persist(lambda c: c.execute(
                f"INSERT INTO fbl_leaves ({','.join(cols)}) "
                f"VALUES ({','.join('?' * len(cols))}) "
                "ON CONFLICT(file_sha256,leaf_index) DO UPDATE SET "
                "leaf_offset=excluded.leaf_offset,"
                "leaf_length=excluded.leaf_length,leaf_cid=excluded.leaf_cid,"
                "piece_cid=excluded.piece_cid,provider_id=excluded.provider_id,"
                "data_set_id=excluded.data_set_id,state=excluded.state,"
                "attempts=excluded.attempts,last_error=NULL,"
                "last_error_class=NULL,committed_at=excluded.committed_at,"
                "updated_at=excluded.updated_at",
                tuple(rec[c] for c in cols)))
            return dict(rec)

    def record_leaf_verified(self, file_sha256: str, leaf_index: int) -> None:
        with self._lock:
            rec = self._leaves.get((file_sha256, int(leaf_index)))
            if rec is None:
                return
            now = time.time()
            rec["state"] = "verified"
            rec["verified_at"] = now
            rec["updated_at"] = now
            self._persist(lambda c: c.execute(
                "UPDATE fbl_leaves SET state='verified', verified_at=?, "
                "updated_at=? WHERE file_sha256=? AND leaf_index=?",
                (now, now, file_sha256, int(leaf_index))))
            self._mark_copy_verified_locked(file_sha256, int(leaf_index), now)

    def record_leaf_pending_verification(self, file_sha256: str,
                                         leaf_index: int) -> None:
        """Committed but not yet proven retrievable; never re-uploaded
        while a probe can still find the piece."""
        with self._lock:
            rec = self._leaves.get((file_sha256, int(leaf_index)))
            if rec is None:
                return
            rec["state"] = "pending_verification"
            rec["updated_at"] = time.time()
            now = rec["updated_at"]
            self._persist(lambda c: c.execute(
                "UPDATE fbl_leaves SET state='pending_verification', "
                "updated_at=? WHERE file_sha256=? AND leaf_index=?",
                (now, file_sha256, int(leaf_index))))

    def record_leaf_failure(
        self, file_sha256: str, leaf_index: int, *, error: Any,
        error_class: str, strike: bool = False,
        leaf_offset: int = 0, leaf_length: int = 0, leaf_cid: str = "",
    ) -> None:
        """Record a failed leaf attempt. ``strike`` providers (store
        rejections) increment the leaf's strike count; transport/payment/
        disk failures pass strike=False and consume nothing."""
        now = time.time()
        idx = int(leaf_index)
        with self._lock:
            rec = self._leaves.get((file_sha256, idx))
            if rec is None:
                rec = {
                    "file_sha256": file_sha256, "leaf_index": idx,
                    "leaf_offset": int(leaf_offset),
                    "leaf_length": int(leaf_length), "leaf_cid": leaf_cid,
                    "piece_cid": None, "provider_id": None,
                    "data_set_id": None, "state": "pending", "attempts": 0,
                    "strikes": 0, "last_error": None, "last_error_class": None,
                    "committed_at": None, "verified_at": None,
                    "updated_at": now,
                }
                self._leaves[(file_sha256, idx)] = rec
            rec["attempts"] = int(rec["attempts"]) + 1
            if strike:
                rec["strikes"] = int(rec["strikes"]) + 1
            rec["last_error"] = str(error)
            rec["last_error_class"] = error_class
            if rec["state"] not in ("committed", "verified",
                                    "pending_verification"):
                rec["state"] = "pending"
            rec["updated_at"] = now
            cols = _LEAF_COLS
            self._persist(lambda c: c.execute(
                f"INSERT INTO fbl_leaves ({','.join(cols)}) "
                f"VALUES ({','.join('?' * len(cols))}) "
                "ON CONFLICT(file_sha256,leaf_index) DO UPDATE SET "
                "attempts=excluded.attempts,strikes=excluded.strikes,"
                "last_error=excluded.last_error,"
                "last_error_class=excluded.last_error_class,"
                "updated_at=excluded.updated_at",
                tuple(rec[c] for c in cols)))

    def record_leaf_copy(
        self, file_sha256: str, leaf_index: int, *, piece_cid: str,
        provider_id: int, data_set_id: str | None,
        range_capable: bool | None = None,
        state: str | None = None,
    ) -> None:
        now = time.time()
        idx, pid = int(leaf_index), int(provider_id)
        with self._lock:
            if state is None:
                leaf = self._leaves.get((file_sha256, idx))
                state = ("verified" if leaf is not None
                         and leaf["state"] == "verified" else "committed")
            rec: dict[str, Any] = {
                "file_sha256": file_sha256,
                "leaf_index": idx,
                "piece_cid": piece_cid,
                "provider_id": pid,
                "data_set_id": (str(data_set_id)
                                if data_set_id is not None else None),
                "range_capable": (None if range_capable is None
                                  else int(bool(range_capable))),
                "state": state,
                "committed_at": now,
                "verified_at": (now if state == "verified" else None),
                "updated_at": now,
            }
            self._copies[(file_sha256, idx, pid)] = rec
            cols = _COPY_COLS
            self._persist(lambda c: c.execute(
                f"INSERT INTO fbl_leaf_copies ({','.join(cols)}) "
                f"VALUES ({','.join('?' * len(cols))}) "
                "ON CONFLICT(file_sha256,leaf_index,provider_id) DO UPDATE SET "
                "piece_cid=excluded.piece_cid,data_set_id=excluded.data_set_id,"
                "range_capable=excluded.range_capable,state=excluded.state,"
                "committed_at=excluded.committed_at,"
                "verified_at=excluded.verified_at,updated_at=excluded.updated_at",
                tuple(rec[c] for c in cols)))

    def _mark_copy_verified_locked(self, file_sha256: str, leaf_index: int,
                                   now: float) -> None:
        for (sha, idx, _pid), rec in self._copies.items():
            if sha == file_sha256 and idx == leaf_index:
                rec["state"] = "verified"
                rec["verified_at"] = now
                rec["updated_at"] = now
        self._persist(lambda c: c.execute(
            "UPDATE fbl_leaf_copies SET state='verified', verified_at=?, "
            "updated_at=? WHERE file_sha256=? AND leaf_index=?",
            (now, now, file_sha256, leaf_index)))

    def discard_leaf(self, file_sha256: str, leaf_index: int) -> None:
        """Drop a leaf commitment proven wrong (leaf-CID mismatch, or a
        definitive verification miss): the leaf returns to the work list
        and its copies are marked superseded, never silently reused."""
        idx = int(leaf_index)
        with self._lock:
            self._leaves.pop((file_sha256, idx), None)
            for (sha, li, _pid), rec in self._copies.items():
                if sha == file_sha256 and li == idx:
                    rec["state"] = "superseded"
                    rec["updated_at"] = time.time()
            self._persist(lambda c: (
                c.execute("DELETE FROM fbl_leaves WHERE file_sha256=? "
                          "AND leaf_index=?", (file_sha256, idx)),
                c.execute("UPDATE fbl_leaf_copies SET state='superseded', "
                          "updated_at=? WHERE file_sha256=? AND leaf_index=?",
                          (time.time(), file_sha256, idx))))

    # -- queries ------------------------------------------------------------

    def leaves(self, file_sha256: str) -> list[dict[str, Any]]:
        """All recorded leaves for a file, ordered by index."""
        with self._lock:
            rows = [dict(r) for (sha, _i), r in self._leaves.items()
                    if sha == file_sha256]
            rows.sort(key=lambda r: int(r["leaf_index"]))
            return rows

    def leaf_copies(self, file_sha256: str,
                    leaf_index: int | None = None) -> list[dict[str, Any]]:
        with self._lock:
            rows = [dict(r) for (sha, idx, _p), r in self._copies.items()
                    if sha == file_sha256
                    and (leaf_index is None or idx == int(leaf_index))]
            rows.sort(key=lambda r: (int(r["leaf_index"]),
                                     int(r["provider_id"])))
            return rows

    def _leaf_copy_counts_locked(self, file_sha256: str) -> dict[int, int]:
        counts: dict[int, int] = {}
        for (sha, idx, _pid), rec in self._copies.items():
            if sha == file_sha256 and rec["state"] in ("committed", "verified"):
                counts[idx] = counts.get(idx, 0) + 1
        return counts

    def leaf_copy_counts(self, file_sha256: str) -> dict[int, int]:
        with self._lock:
            return self._leaf_copy_counts_locked(file_sha256)

    def missing_leaf_indexes(self, file_sha256: str) -> list[int]:
        """Leaf indexes with no committed/verified record, in order.

        A ``pending_verification`` leaf is committed work, not missing:
        it is re-probed, never re-uploaded while a probe can find it.
        Ranges with only failure bookkeeping rows (no piece_cid) count
        as missing.
        """
        with self._lock:
            up = self._uploads.get(file_sha256)
            if up is None:
                return []
            have = {
                int(r["leaf_index"]) for (sha, _i), r in self._leaves.items()
                if sha == file_sha256
                and r["state"] in ("committed", "verified",
                                   "pending_verification")
                and r.get("piece_cid")
            }
            return [i for i in range(int(up["leaf_count"])) if i not in have]

    def unverified_leaf_indexes(self, file_sha256: str) -> list[int]:
        """Committed leaves not yet proven retrievable."""
        with self._lock:
            return sorted(
                int(r["leaf_index"])
                for (sha, _i), r in self._leaves.items()
                if sha == file_sha256
                and r["state"] in ("committed", "pending_verification"))

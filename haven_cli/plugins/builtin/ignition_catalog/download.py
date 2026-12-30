"""Fetch CDLC files for catalog entries by running riffgrep, one song at a time.

riffgrep (https://github.com/muradbu/riffgrep, GPL-3.0) is run as a separate
program; none of its code is copied here. It is given its own config directory,
because it deletes replaced files that its records point to and so must never
share the operator's profile.

Every attempt may add the song to the operator's Ignition collection.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import sqlite3
import subprocess
import time
from collections.abc import Mapping
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from typing import Any

DEFAULT_COOKIE_ENV = "HAVEN_IGNITION_REMEMBER_COOKIE"
MAX_ATTEMPTS = 3
RETRY_AFTER_SECONDS = 86_400
DAY_SECONDS = 86_400

#: Merged over the user's Haven pipeline settings when upload is turned off.
# Haven's process environment can hold wallet keys; the child gets only these.
_PASSED_ENV = {
    "PATH", "HOME", "USERPROFILE", "APPDATA", "LOCALAPPDATA", "SYSTEMROOT",
    "TEMP", "TMP", "TMPDIR", "LANG", "SSL_CERT_FILE", "SSL_CERT_DIR",
    "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY",
}  # fmt: skip

# riffgrep messages that come from Ignition itself and end the current run; the
# next run starts again. Anything else is one song's failure. "no download
# button" is one of those: a removed song and a dead MediaFire link both say it.
_HALTS = (
    ("human_check", re.compile(r"Ignition (asks for|wants) a (quick )?human check")),
    ("login", re.compile(r"not logged in to Ignition|cookie in what was given")),
    (
        "ignition_refused",
        re.compile(
            r"/cdlc/\d+: HTTP (401|403|429)|no download link \(HTTP (401|403|429)"
            r"|Ignition: "
        ),
    ),
)


class DownloadError(RuntimeError):
    pass


class DownloadHaltedError(DownloadError):
    pass


# Kept as an alias for the established plugin-facing name.
DownloadHalted = DownloadHaltedError


@dataclass(frozen=True)
class Candidate:
    cdlc_id: int
    release: str
    event_id: int = 0
    draft: Mapping[str, Any] | None = None

    @property
    def title(self) -> str:
        if not self.draft:
            return f"Ignition CDLC {self.cdlc_id}"
        song = self.draft["payload"]["x"]["guitar"]
        return f"{song['artist']} - {song['title']}"


def release_key(song: Mapping[str, Any]) -> str:
    """A new version or update date is a new file; other metadata edits are not."""
    return f"{song.get('version', '')}|{song.get('source_updated_at', '')}"


class Downloader:
    def __init__(
        self,
        *,
        download_dir: str | Path,
        riffgrep: str = "riffgrep",
        platform: str = "pc",
        daily_limit: int = 0,
        timeout_seconds: int = 1800,
        cookie_env: str = DEFAULT_COOKIE_ENV,
    ) -> None:
        if platform not in ("pc", "mac"):
            raise ValueError("platform must be pc or mac")
        if int(daily_limit) < 0:
            raise ValueError("daily_limit must be 0 (unlimited) or a positive integer")
        if int(timeout_seconds) < 1:
            raise ValueError("timeout_seconds must be positive")
        self.root = Path(download_dir).expanduser().resolve()
        self.files_dir = self.root / "files"
        self.profile_dir = self.root / ".riffgrep"
        self.state_path = self.root / "downloads.db"
        self.riffgrep = riffgrep
        self.platform = platform
        self.daily_limit = int(daily_limit)
        self.timeout = int(timeout_seconds)
        self.cookie_env = cookie_env
        for directory in (self.files_dir, self.profile_dir):
            directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        with closing(self._db()) as db:
            db.executescript(
                """
                CREATE TABLE IF NOT EXISTS attempts (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    cdlc_id INTEGER NOT NULL,
                    release TEXT NOT NULL,
                    status TEXT NOT NULL,
                    files_json TEXT NOT NULL DEFAULT '[]',
                    started_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS halt (
                    only INTEGER PRIMARY KEY CHECK (only = 1),
                    reason TEXT NOT NULL
                );
                """
            )

    def _db(self) -> sqlite3.Connection:
        # Autocommit, so that reservations can open their own transaction.
        return sqlite3.connect(self.state_path, timeout=30, isolation_level=None)

    def halted(self) -> str | None:
        with closing(self._db()) as db:
            row = db.execute("SELECT reason FROM halt").fetchone()
        return row[0] if row else None

    def stop(self, reason: str) -> None:
        if reason not in {key for key, _ in _HALTS}:
            raise ValueError("Unknown stop category")
        with closing(self._db()) as db:
            db.execute("INSERT OR IGNORE INTO halt VALUES (1, ?)", (reason,))

    def resume(self) -> str | None:
        reason = self.halted()
        with closing(self._db()) as db:
            db.execute("DELETE FROM halt")
        return reason

    def remaining_today(self) -> int | None:
        """Remaining downloads in the user's daily budget, or None if unlimited."""
        if self.daily_limit == 0:
            return None
        with closing(self._db()) as db:
            used = db.execute(
                "SELECT COUNT(*) FROM attempts WHERE started_at > ?",
                (time.time() - DAY_SECONDS,),
            ).fetchone()[0]
        return max(0, self.daily_limit - used)

    def _done_files(self, cdlc_id: int, release: str) -> list[Path]:
        with closing(self._db()) as db:
            row = db.execute(
                "SELECT files_json FROM attempts WHERE cdlc_id=? AND release=? "
                "AND status='done' ORDER BY id DESC LIMIT 1",
                (cdlc_id, release),
            ).fetchone()
        files = [Path(p) for p in json.loads(row[0])] if row else []
        return files if files and all(p.is_file() for p in files) else []

    def pending(
        self, catalog_db: str | Path, limit: int, ids: set[int] | None = None
    ) -> list[Candidate]:
        """Catalog songs still to fetch, oldest event first."""
        uri = Path(catalog_db).expanduser().resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as db:
            rows = db.execute(
                "SELECT id, source_id, payload_json FROM events "
                "WHERE source='ignition_catalog' ORDER BY id"
            ).fetchall()
        latest: dict[str, tuple[int, str]] = {}
        for event_id, source_id, raw in rows:
            if ids is not None and int(source_id) not in ids:
                continue
            latest[source_id] = (event_id, raw)
        found: list[Candidate] = []
        for source_id, (event_id, raw) in sorted(latest.items(), key=lambda kv: kv[1][0]):
            if len(found) >= limit:
                break
            draft = json.loads(raw)
            candidate = Candidate(
                int(source_id),
                release_key(draft["payload"]["x"]["guitar"]),
                event_id,
                draft,
            )
            # A finished release stays finished even if the user moved its file.
            with closing(self._db()) as state:
                done, failures, last = state.execute(
                    "SELECT COALESCE(SUM(status='done'),0), "
                    "COALESCE(SUM(status NOT IN ('done','halted')),0), MAX(started_at) "
                    "FROM attempts WHERE cdlc_id=? AND release=?",
                    (candidate.cdlc_id, candidate.release),
                ).fetchone()
            if done or failures >= MAX_ATTEMPTS:
                continue
            if last and time.time() - last < RETRY_AFTER_SECONDS:
                continue
            found.append(candidate)
        return found

    def _reserve(self, candidate: Candidate) -> int:
        with closing(self._db()) as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                row = db.execute("SELECT reason FROM halt").fetchone()
                if row:
                    raise DownloadHalted(
                        f"Downloads are stopped for this run ({row[0]})"
                    )
                now = time.time()
                if db.execute(
                    "SELECT 1 FROM attempts WHERE status='running' AND started_at > ?",
                    (now - self.timeout - 60,),
                ).fetchone():
                    raise DownloadError("Another download is already running")
                if self.daily_limit:
                    used = db.execute(
                        "SELECT COUNT(*) FROM attempts WHERE started_at > ?",
                        (now - DAY_SECONDS,),
                    ).fetchone()[0]
                    if used >= self.daily_limit:
                        raise DownloadError(f"Daily limit of {self.daily_limit} reached")
                cursor = db.execute(
                    "INSERT INTO attempts(cdlc_id,release,status,started_at) "
                    "VALUES (?,?,'running',?)",
                    (candidate.cdlc_id, candidate.release, now),
                )
                attempt = cursor.lastrowid
                if attempt is None:
                    raise DownloadError("Could not reserve the download attempt")
                db.execute("COMMIT")
            except BaseException:
                db.execute("ROLLBACK")
                raise
        return attempt

    def _finish(self, attempt: int, status: str, files: list[Path]) -> None:
        with closing(self._db()) as db:
            db.execute(
                "UPDATE attempts SET status=?, files_json=? WHERE id=?",
                (status, json.dumps([str(p) for p in files]), attempt),
            )

    def _environment(self) -> dict[str, str]:
        env = {k: v for k, v in os.environ.items() if k.upper() in _PASSED_ENV}
        env["RIFFGREP_CONFIG_DIR"] = str(self.profile_dir)
        cookie = os.environ.get(self.cookie_env, "")
        if cookie:
            if not re.fullmatch(r"remember_web_[A-Za-z0-9]+=[^;\s]+", cookie):
                raise ValueError(
                    f"{self.cookie_env} must hold one remember_web_<hash>=<value> pair"
                )
            env["RIFFGREP_COOKIE"] = cookie
        return env

    def fetch(self, candidate: Candidate) -> list[Path]:
        """Return the song's .psarc files, downloading them if necessary."""
        existing = self._done_files(candidate.cdlc_id, candidate.release)
        if existing:
            return existing
        program = shutil.which(self.riffgrep)
        if not program:
            raise DownloadError(f"riffgrep was not found: {self.riffgrep}")
        environment = self._environment()
        command = [
            program, "get", str(int(candidate.cdlc_id)),
            "--dest", str(self.files_dir),
            "--platform", self.platform,
            "--jobs", "1",
        ]  # fmt: skip
        attempt = self._reserve(candidate)
        status = "failed"
        files: list[Path] = []
        try:
            try:
                result = subprocess.run(
                    command,
                    env=environment,
                    stdin=subprocess.DEVNULL,
                    capture_output=True,
                    timeout=self.timeout,
                    check=False,
                )
            except subprocess.TimeoutExpired:
                raise DownloadError("riffgrep timed out") from None
            except OSError:
                raise DownloadError("riffgrep could not be started") from None
            # Raw output can carry signed links, so it is only classified.
            output = (result.stdout + result.stderr).decode("utf-8", "replace")
            if result.returncode != 0:
                for reason, pattern in _HALTS:
                    if pattern.search(output):
                        self.stop(reason)
                        # Not the song's fault: it keeps its retries.
                        status = "halted"
                        raise DownloadHalted(f"Downloads stopped: {reason}")
                raise DownloadError(
                    f"riffgrep could not download CDLC {candidate.cdlc_id} "
                    f"(exit {result.returncode})"
                )
            files = self._verified_files(candidate.cdlc_id)
            status = "done"
            return files
        finally:
            self._finish(attempt, status, files)

    def _verified_files(self, cdlc_id: int) -> list[Path]:
        try:
            record = json.loads((self.profile_dir / "library.json").read_text(encoding="utf-8"))
            if str(cdlc_id) in record.get("failed", {}):
                raise DownloadError("riffgrep recorded this song as failed")
            listed = record["cdlc"][str(cdlc_id)]["files"]
        except (OSError, ValueError, KeyError, TypeError):
            raise DownloadError("riffgrep left no record of the download") from None
        files = []
        for name in listed:
            path = Path(name).resolve()
            if not path.is_relative_to(self.files_dir):
                raise DownloadError("riffgrep reported a file outside its folder")
            if path.suffix.lower() != ".psarc" or not path.is_file():
                raise DownloadError(f"Not a downloaded .psarc file: {path.name}")
            with path.open("rb") as handle:
                if handle.read(4) != b"PSAR":
                    raise DownloadError(f"File is not a PSARC archive: {path.name}")
            files.append(path)
        if not files:
            raise DownloadError("riffgrep reported no files")
        return files

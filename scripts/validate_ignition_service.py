#!/usr/bin/env python
"""Check that an unattended Ignition feed is still behaving.

Reads Haven's own records, then verifies each newly published song against the
network: the Arkiv record, and a download + decrypt that must reproduce the
converted file byte for byte. Writes ``status.json`` in the data directory and
exits nonzero when anything is wrong.

Run it with the same environment as the daemon.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import subprocess
import sys
import tempfile
import zipfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

from haven_cli.config import load_config
from haven_cli.crypto.metadata import (
    arkiv_get_entity,
    arkiv_row_attributes,
    arkiv_row_payload,
)

PLUGIN = "IgnitionCatalogPlugin"
GROUP = "haven.guitar.full"
MAX_JOB_AGE = timedelta(minutes=75)  # hourly schedule plus slack
PUBLISH_GRACE = timedelta(minutes=30)


def rows(path: Path, sql: str, *args: object) -> list[sqlite3.Row]:
    db = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=30)
    db.row_factory = sqlite3.Row
    try:
        return db.execute(sql, args).fetchall()
    finally:
        db.close()


def utc(value: str) -> datetime:
    parsed = datetime.fromisoformat(value)
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def sha256(path: Path) -> str:
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def check_published(video: sqlite3.Row, rpc_url: str) -> list[str]:
    """Verify one song end to end against Arkiv and storage."""
    key = video["arkiv_entity_key"]
    row = arkiv_get_entity(rpc_url, key)
    if not row:
        return ["Arkiv record not found"]
    problems = []
    payload = arkiv_row_payload(row) or {}
    if not str(payload.get("name", "")).endswith(".feedpak"):
        problems.append(f"Arkiv name is not a feedpak: {payload.get('name')}")
    if payload.get("piece") != video["piece_cid"]:
        problems.append("Arkiv piece does not match the upload")
    if arkiv_row_attributes(row).get("grp") != GROUP:
        problems.append(f"Arkiv group is not {GROUP}")
    with tempfile.TemporaryDirectory() as tmp:
        out = Path(tmp) / "song.feedpak"
        done = subprocess.run(
            [sys.executable, "-m", "haven_cli.main", "download", "entity", key,
             "--decrypt", "--output", str(out), "--timeout", "300"],
            capture_output=True,
            text=True,
            timeout=900,
        )
        if done.returncode or not out.is_file():
            tail = " ".join((done.stdout + done.stderr).split())[-300:]
            problems.append(f"Download and decrypt failed: {tail}")
        elif sha256(out) != video["original_hash"]:
            problems.append("Decrypted download differs from the converted file")
    return problems


def main() -> int:
    config = load_config()
    data = config.data_dir
    settings = config.plugins.plugin_settings[PLUGIN]
    haven_db = data / "haven.db"
    state_db = Path(settings["download_dir"]) / "downloads.db"
    seen_file = data / "verified.json"
    verified = json.loads(seen_file.read_text()) if seen_file.exists() else {}
    now = datetime.now(timezone.utc)
    problems: list[str] = []

    try:
        pid = int((data / "haven.pid").read_text().split()[0])
        if not Path(f"/proc/{pid}").exists():
            raise ValueError
    except (OSError, ValueError, IndexError):
        problems.append("The daemon is not running")

    runs = rows(
        haven_db,
        "SELECT * FROM job_executions WHERE plugin_name=? ORDER BY id DESC LIMIT 1",
        PLUGIN,
    )
    if runs:
        last = runs[0]
        if not last["success"]:
            problems.append(f"Last job run failed: {last['error']}")
        if now - utc(last["started_at"]) > MAX_JOB_AGE:
            problems.append(f"No job run since {last['started_at']} UTC")
    else:
        problems.append("No job has run yet")

    attempts = rows(state_db, "SELECT * FROM attempts ORDER BY id") if state_db.exists() else []
    day_ago = (now - timedelta(days=1)).timestamp()
    recent = [a for a in attempts if a["started_at"] > day_ago]
    if len(recent) > int(settings.get("daily_limit", 5)):
        problems.append(f"{len(recent)} downloads in 24h exceeds the daily limit")

    published = 0
    for attempt in attempts:
        song = f"CDLC {attempt['cdlc_id']}"
        if attempt["status"] != "done":
            if attempt["status"] != "running" and attempt["started_at"] > day_ago:
                problems.append(f"{song}: download {attempt['status']}")
            continue
        settled = now.timestamp() - attempt["started_at"] > PUBLISH_GRACE.total_seconds()
        for psarc in map(Path, json.loads(attempt["files_json"])):
            packs = sorted(psarc.with_name(psarc.stem + ".feedpaks").glob("*.feedpak"))
            if not packs:
                if settled:
                    problems.append(f"{song}: never converted ({psarc.name})")
                continue
            for pack in packs:
                with zipfile.ZipFile(pack) as archive:
                    if "stems/full.ogg" not in archive.namelist():
                        problems.append(f"{song}: {pack.name} has no audio")
                found = rows(
                    haven_db,
                    "SELECT * FROM videos WHERE source_path=? ORDER BY id DESC LIMIT 1",
                    str(pack),
                )
                video = found[0] if found else None
                if not video or not (video["piece_cid"] and video["arkiv_entity_key"]):
                    if settled:
                        problems.append(f"{song}: {pack.name} was not published")
                    continue
                if not video["encrypted"]:
                    problems.append(f"{song}: {pack.name} was published unencrypted")
                published += 1
                key = video["arkiv_entity_key"]
                if verified.get(key) == video["piece_cid"]:
                    continue
                found_problems = check_published(video, config.blockchain.get_arkiv_rpc_url())
                problems += [f"{song}: {p}" for p in found_problems]
                if not found_problems:
                    verified[key] = video["piece_cid"]

    seen_file.write_text(json.dumps(verified, indent=2))
    status = {
        "checked_at": now.isoformat(timespec="seconds"),
        "ok": not problems,
        "job_last_run_utc": runs[0]["started_at"] if runs else None,
        "downloads_24h": len(recent),
        "published": published,
        "verified_end_to_end": len(verified),
        "problems": problems,
    }
    (data / "status.json").write_text(json.dumps(status, indent=2))
    print(json.dumps(status))
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())

"""Haven plugin: list catalog songs and, when enabled, download them.

``archive`` runs riffgrep for a song, converts the .psarc to feedpak and returns
those files the way other Haven archivers do. Encryption, upload, sync and
cleanup follow the user's Haven config; ``pipeline_options`` in the plugin settings overrides it for these files.
``max_sources_per_run`` defaults to one song. ``download_enabled = false`` only
lists catalog events.
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
import shutil
import sqlite3
import time
from contextlib import closing
from email.message import Message
from pathlib import Path
from typing import IO, Any, Never
from urllib.request import HTTPRedirectHandler, Request, build_opener

from haven_cli.plugins.base import (
    ArchiveResult,
    ArchiverPlugin,
    MediaSource,
    PluginCapability,
    PluginInfo,
)

from . import feedpak
from .catalog import CatalogTransport, IgnitionCatalogSource
from .core import (
    FeedAccessError,
    FeedError,
    FeedItem,
    HttpClient,
    RSPlaylistClient,
    Store,
)
from .download import (
    DEFAULT_COOKIE_ENV,
    Candidate,
    Downloader,
    DownloadError,
    release_key,
)

logger = logging.getLogger(__name__)

_SOURCE_ID = re.compile(r"ignition:(\d+):(\d+)")
_CDLC_URL = re.compile(r"https://ignition4\.customsforge\.com/cdlc/(\d+)/?")
_SETTING_KEYS = {
    "db",
    "search_query",
    "cdlc_id",
    "download_enabled",
    "max_sources_per_run",
    "pipeline_options",
    "download_dir",
    "riffgrep_path",
    "platform",
    "daily_limit",
    "timeout_seconds",
    "cookie_env",
    "feed",
}


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(
        self,
        req: Request,
        fp: IO[bytes],
        code: int,
        msg: str,
        headers: Message,
        newurl: str,
    ) -> Never:
        raise FeedAccessError("Unexpected provider redirect")


class IgnitionCatalogPlugin(ArchiverPlugin):
    @property
    def info(self) -> PluginInfo:
        return PluginInfo(
            name="IgnitionCatalogPlugin",
            display_name="Ignition CDLC catalog",
            version="0.6.1",
            media_types=["guitar"],
            description="Download CDLC and hand it to the Haven pipeline",
            capabilities=[
                PluginCapability.DISCOVER,
                PluginCapability.METADATA,
                PluginCapability.ARCHIVE,
                PluginCapability.HEALTH_CHECK,
            ],
            config_schema={
                "type": "object",
                "properties": {
                    "db": {"type": "string"},
                    "search_query": {"type": "string", "minLength": 1},
                    "cdlc_id": {"type": "integer", "minimum": 1},
                    "download_enabled": {"type": "boolean", "default": True},
                    "max_sources_per_run": {"type": "integer", "default": 1},
                    "pipeline_options": {"type": "object"},
                    "download_dir": {"type": "string"},
                    "riffgrep_path": {"type": "string", "default": "riffgrep"},
                    "platform": {"type": "string", "enum": ["pc", "mac"]},
                    "daily_limit": {"type": "integer", "minimum": 0, "default": 0},
                    "timeout_seconds": {"type": "integer", "default": 1800},
                    "cookie_env": {"type": "string"},
                    "feed": {"type": "string", "enum": ["rsplaylist", "newest"]},
                },
                "required": ["db"],
            },
        )

    def _settings(self) -> dict[str, Any]:
        """Resolve direct settings and Haven's wrapped plugin settings."""
        raw = self.config if isinstance(self.config, dict) else {}
        if any(key in raw for key in _SETTING_KEYS):
            return raw

        plugins = raw.get("plugins", raw)
        if hasattr(plugins, "plugin_settings"):
            table = plugins.plugin_settings
        elif isinstance(plugins, dict) and isinstance(plugins.get("plugin_settings"), dict):
            table = plugins["plugin_settings"]
        elif isinstance(raw.get("plugin_settings"), dict):
            table = raw["plugin_settings"]
        elif isinstance(plugins, dict):
            table = plugins
        else:
            table = {}
        if not isinstance(table, dict):
            return {}
        nested = table.get(self.info.name) or table.get("ignition_catalog")
        return nested if isinstance(nested, dict) else {}

    @classmethod
    def from_haven_config(cls) -> IgnitionCatalogPlugin:
        """Build the plugin from Haven's ``config.plugins`` section."""
        from haven_cli.config import get_config

        config = get_config()
        table = getattr(config.plugins, "plugin_settings", {})
        settings = {}
        if isinstance(table, dict):
            candidate = table.get("IgnitionCatalogPlugin") or table.get("ignition_catalog", {})
            if isinstance(candidate, dict):
                settings = candidate
        return cls(config=settings)

    @classmethod
    def validate_job_options(cls, options: dict[str, Any]) -> list[str]:
        """Validate the generic discovery options accepted by this plugin."""
        if not {"after_id", "limit"}.intersection(options):
            return []
        try:
            after = int(options.get("after_id", 0))
            limit = int(options.get("limit", 100))
            if after < 0 or not 1 <= limit <= 500:
                raise ValueError("Require after_id >= 0 and limit between 1 and 500")
        except (TypeError, ValueError):
            return ["Require after_id >= 0 and limit between 1 and 500"]
        return []

    def _db(self) -> Path:
        return Path(self._settings().get("db", "")).expanduser()

    def _downloading(self) -> bool:
        return self._settings().get("download_enabled", True) is True

    def _downloader(self) -> Downloader:
        settings = self._settings()
        return Downloader(
            download_dir=settings.get("download_dir", "downloads/ignition"),
            riffgrep=settings.get("riffgrep_path", "riffgrep"),
            platform=settings.get("platform", "pc"),
            daily_limit=settings.get("daily_limit", 0),
            timeout_seconds=settings.get("timeout_seconds", 1800),
            cookie_env=settings.get("cookie_env", DEFAULT_COOKIE_ENV),
        )

    def _pipeline_options(self) -> dict[str, Any]:
        """Let Haven accept the file type; everything else is the user's."""
        options = self._settings().get("pipeline_options") or {}
        if not isinstance(options, dict):
            raise TypeError("pipeline_options must be a table")
        return {"generic_files_enabled": True, **options}

    def _per_run(self) -> int:
        count = self._settings().get("max_sources_per_run", 1)
        if type(count) is not int or count < 1:
            raise ValueError("max_sources_per_run must be 1 or more")
        return count

    def _query(self) -> str | None:
        query = self._settings().get("search_query")
        target = self._settings().get("cdlc_id")
        if target is not None and (type(target) is not int or target < 1):
            raise ValueError("cdlc_id must be a positive integer")
        if query is not None and (not isinstance(query, str) or not query.strip()):
            raise ValueError("search_query must be a nonempty string")
        return query.strip() if query else None

    def _newest(self) -> bool:
        """Whether to follow Ignition's own newest list: the default without a search."""
        settings = self._settings()
        feed = settings.get("feed", "rsplaylist" if settings.get("search_query") else "newest")
        if feed not in ("rsplaylist", "newest"):
            raise ValueError("feed must be rsplaylist or newest")
        return feed == "newest"

    def _poll_newest(self) -> None:
        """Record songs added or updated since the last poll, using the user's login.

        The job schedule controls how often this runs. One invocation still only
        offers one song to the pipeline by default, so frequent polling does not
        turn into a bulk download.
        """
        fetch = CatalogTransport(
            approved=True,
            user_agent="HavenGuitarFeed/0.6.1",
            cookie_env=self._settings().get("cookie_env", DEFAULT_COOKIE_ENV),
        )
        with Store(self._db()) as store:
            store.kv_put("newest_poll", "started", {"at": time.time()})
            IgnitionCatalogSource(store=store, fetch=fetch).poll()

    def _refresh(self, query: str) -> set[int]:
        http = HttpClient(user_agent="HavenGuitarFeed/0.6.1", opener=build_opener(_NoRedirect()))
        with Store(self._db()) as store:
            try:
                result = RSPlaylistClient(http=http, store=store).search(query)
            except (FeedError, ValueError, TypeError, OverflowError):
                raise FeedAccessError(
                    "RSPlaylist discovery failed; the next run tries again"
                ) from None
            ids = set()
            for row in result.items:
                if (
                    row.official
                    or row.cdlc_id <= 0
                    or not row.artist.strip()
                    or not row.title.strip()
                    or row.cdlc_id in ids
                ):
                    continue
                ids.add(row.cdlc_id)
                store.record(
                    FeedItem(
                        source="ignition_catalog",
                        source_id=str(row.cdlc_id),
                        source_url=f"https://ignition4.customsforge.com/cdlc/{row.cdlc_id}",
                        artist=row.artist,
                        title=row.title,
                        creator=row.creator,
                        album=row.album,
                        tuning=row.tuning_name,
                        paths=row.paths,
                        source_updated_at=row.updated_at,
                        context={
                            "provider": "rsplaylist",
                            "rsplaylist_id": row.rsplaylist_id,
                        },
                    )
                )
            return ids

    def validate_config(self) -> list[str]:
        errors: list[str] = []
        try:
            query = self._query()
            newest = self._newest()
        except ValueError as exc:
            return [str(exc)]
        if (
            not self._settings().get("db")
            or self._db().is_dir()
            or (not self._db().is_file() and not ((query or newest) and self._downloading()))
        ):
            errors.append("Set db to an existing catalog SQLite file")
        if self._downloading():
            try:
                self._pipeline_options()
                self._per_run()
                downloader = self._downloader()
                if not shutil.which(downloader.riffgrep):
                    errors.append("riffgrep was not found; set riffgrep_path")
                if gone := feedpak.missing():
                    errors.append(f"Cannot convert to feedpak; missing: {', '.join(gone)}")
            except (PermissionError, TypeError, ValueError, OSError) as exc:
                errors.append(str(exc))
        return errors

    async def health_check(self) -> bool:
        problems = self.validate_config()
        for problem in problems:
            logger.warning("%s: %s", self.info.name, problem)
        return not problems

    async def discover_sources(self) -> list[MediaSource]:
        return await self.discover_sources_for({})

    async def discover_sources_for(self, options: dict[str, Any]) -> list[MediaSource]:
        after, limit = int(options.get("after_id", 0)), int(options.get("limit", 100))
        if after < 0 or not 1 <= limit <= 500:
            raise ValueError("Require after_id >= 0 and limit between 1 and 500")
        return await asyncio.to_thread(self._read, after, limit)

    def _read(self, after: int, limit: int) -> list[MediaSource]:
        query = self._query() if self._downloading() else None
        newest = self._downloading() and self._newest()
        if not (query or newest) and not self._db().is_file():
            raise ValueError("Missing catalog database")
        if self._downloading():
            # A scheduled job cannot advance after_id, so offer what is still
            # to be fetched. The default remains one song per run.
            downloader = self._downloader()
            downloader.resume()  # a stop lasts only for the run that hit it
            remaining = downloader.remaining_today()
            if remaining == 0:
                return []
            count = min(limit, self._per_run())
            if remaining is not None:
                count = min(count, remaining)
            if newest:
                self._poll_newest()
            ids = self._refresh(query) if query and not newest else None
            target = self._settings().get("cdlc_id")
            if target is not None:
                ids = {target} if ids is None else ids.intersection({target})
            return [self._source(c) for c in downloader.pending(self._db(), count, ids)]
        uri = self._db().resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as db:
            rows = db.execute(
                "SELECT source_id, id, payload_json FROM events "
                "WHERE source='ignition_catalog' AND id>? ORDER BY id LIMIT ?",
                (after, limit),
            ).fetchall()
        return [
            self._source(Candidate(int(song), "", event, json.loads(raw)))
            for song, event, raw in rows
        ]

    @staticmethod
    def _source(candidate: Candidate) -> MediaSource:
        if candidate.draft is None:
            raise ValueError("The catalog candidate has no metadata")
        return MediaSource(
            source_id=f"ignition:{candidate.cdlc_id}:{candidate.event_id}",
            media_type="guitar",
            uri=candidate.draft["payload"]["x"]["guitar"]["source_url"],
            title=candidate.title,
            metadata=dict(candidate.draft),
        )

    @staticmethod
    def _candidate(source: MediaSource) -> Candidate:
        url = _CDLC_URL.fullmatch(source.uri or "")
        known = _SOURCE_ID.fullmatch(source.source_id or "")
        if not url or (known and known[1] != url[1]):
            raise ValueError("Not an Ignition song URL")
        draft = source.metadata if "payload" in (source.metadata or {}) else None
        release = release_key(draft["payload"]["x"]["guitar"]) if draft else "manual"
        return Candidate(int(url[1]), release, int(known[2]) if known else 0, draft)

    async def archive(self, source: MediaSource) -> ArchiveResult:
        if not self._downloading():
            return ArchiveResult(
                success=False,
                error="Downloading is off; set download_enabled to turn it on",
            )
        try:
            options = self._pipeline_options()
            candidate = self._candidate(source)
            if gone := feedpak.missing():  # before spending a download
                raise feedpak.ConvertError(f"Cannot convert to feedpak; missing: {', '.join(gone)}")
            downloader = self._downloader()
            files = []
            for psarc in await asyncio.to_thread(downloader.fetch, candidate):
                packages = await asyncio.to_thread(feedpak.to_feedpak, psarc)
                files += packages
                if psarc not in packages:
                    psarc.unlink()  # only the feedpak is used from here on
        except (
            DownloadError,
            feedpak.ConvertError,
            PermissionError,
            TypeError,
            ValueError,
            OSError,
        ) as exc:
            return ArchiveResult(success=False, error=str(exc))
        paths = [str(path) for path in files]
        return ArchiveResult(
            success=True,
            output_path=paths[0],
            file_size=sum(path.stat().st_size for path in files),
            metadata={
                **(source.metadata or {}),
                "output_paths": paths,
                "output_titles": dict.fromkeys(paths, candidate.title),
                "pipeline_options": options,
            },
        )

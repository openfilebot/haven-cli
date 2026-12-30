# ruff: noqa: ANN401
"""Stateful, low-rate feed adapters for Haven guitar metadata.

The adapters use only Python's standard library so they can run independently
of the rest of the Haven pipeline.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
import sqlite3
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from html.parser import HTMLParser
from pathlib import Path
from typing import Any, overload

ARKIV_GROUP = "haven.guitar.full"
GUITAR_SCHEMA = "haven.guitar.full/0.1"
MAX_PAYLOAD_EXTRA_BYTES = 32 * 1024
RSPLAYLIST_RESULT_CAP = 20


def utcnow_iso() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def parse_iso_datetime(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def iso_from_unix(value: Any) -> str | None:
    if value is None:
        return None
    try:
        return datetime.fromtimestamp(int(value), UTC).isoformat(timespec="seconds")
    except (TypeError, ValueError, OverflowError, OSError):
        return None


@overload
def _drop_none(value: Mapping[str, Any]) -> dict[str, Any]: ...


@overload
def _drop_none(value: list[Any] | tuple[Any, ...]) -> list[Any]: ...


@overload
def _drop_none(value: Any) -> Any: ...


def _drop_none(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: _drop_none(v) for k, v in value.items() if v is not None}
    if isinstance(value, (list, tuple)):
        return [_drop_none(v) for v in value if v is not None]
    return value


@dataclass(frozen=True, slots=True)
class FeedItem:
    """A stable song identity plus volatile feed context.

    Only stable_dict() participates in update detection.  Re-appearing in a
    later Championship or gaining a few downloads must not emit a fake song
    update event.
    """

    source: str
    source_id: str
    artist: str
    title: str
    source_url: str
    creator: str | None = None
    album: str | None = None
    tuning: str | None = None
    paths: tuple[str, ...] = ()
    version: str | None = None
    source_updated_at: str | None = None
    feed_published_at: str | None = None
    observed_at: str = field(default_factory=utcnow_iso)
    context: Mapping[str, Any] = field(default_factory=dict)
    facts: Mapping[str, Any] = field(default_factory=dict)

    def stable_dict(self) -> dict[str, Any]:
        return _drop_none(
            {
                "schema": GUITAR_SCHEMA,
                "source": self.source,
                "source_id": self.source_id,
                "artist": self.artist,
                "title": self.title,
                "creator": self.creator,
                "album": self.album,
                "tuning": self.tuning,
                "paths": sorted(set(self.paths)),
                "version": self.version,
                "source_url": self.source_url,
                "source_updated_at": self.source_updated_at,
            }
        )

    @property
    def content_hash(self) -> str:
        return sha256_text(canonical_json(self.stable_dict()))

    def to_payload(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            **self.stable_dict(),
            "content_mode": "metadata_link",
            "observed_at": self.observed_at,
            "feed": {
                "published_at": self.feed_published_at,
                **dict(self.context),
            },
            "facts": dict(self.facts),
        }
        result: dict[str, Any] = _drop_none(payload)
        return result


def build_arkiv_draft(item: FeedItem) -> dict[str, Any]:
    """Build the payload.x.guitar draft written to the outbox.

    This is a metadata/link record.  It does not assert permission to mirror a
    CDLC file.  Actual file publication needs the separate access and creator
    authorization checks described in the research report.
    """

    payload = {"x": {"guitar": item.to_payload()}}
    size = len(json.dumps(payload, ensure_ascii=False).encode("utf-8"))
    if size > MAX_PAYLOAD_EXTRA_BYTES:
        raise ValueError(
            f"payload.x.guitar is {size} bytes; Haven limit is {MAX_PAYLOAD_EXTRA_BYTES} bytes"
        )
    return {"arkiv_grp": ARKIV_GROUP, "payload": payload}


class FeedError(RuntimeError):
    pass


class FeedAccessError(FeedError):
    pass


class FeedParseError(FeedError):
    pass


@dataclass(frozen=True, slots=True)
class FetchResult:
    body: bytes
    content_type: str
    final_url: str


class HttpClient:
    """Small HTTPS client with host allowlisting and low-rate requests."""

    def __init__(
        self,
        *,
        user_agent: str,
        timeout_seconds: float = 30.0,
        min_request_interval_seconds: float = 2.0,
        opener: Any | None = None,
    ) -> None:
        if (
            not math.isfinite(min_request_interval_seconds)
            or min_request_interval_seconds < 0
        ):
            raise ValueError("Request interval must be a finite, non-negative number")
        self.user_agent = user_agent
        self.timeout_seconds = timeout_seconds
        self.min_request_interval_seconds = min_request_interval_seconds
        self._opener = opener or urllib.request.build_opener()
        self._last_request_at = 0.0

    @staticmethod
    def validate_url(url: str, allowed_hosts: set[str]) -> str:
        parts = urllib.parse.urlsplit(url)
        host = (parts.hostname or "").lower()
        if parts.scheme != "https" or host not in allowed_hosts:
            raise FeedAccessError(f"URL is outside the HTTPS host allowlist: {url}")
        return url

    def get(
        self,
        url: str,
        *,
        allowed_hosts: set[str],
        max_bytes: int,
    ) -> FetchResult:
        self.validate_url(url, allowed_hosts)
        elapsed = time.monotonic() - self._last_request_at
        if elapsed < self.min_request_interval_seconds:
            time.sleep(self.min_request_interval_seconds - elapsed)
        request = urllib.request.Request(
            url,
            headers={
                "User-Agent": self.user_agent,
                "Accept": "application/xml,text/html,application/json;q=0.9,*/*;q=0.1",
            },
            method="GET",
        )
        try:
            response = self._opener.open(request, timeout=self.timeout_seconds)
            self._last_request_at = time.monotonic()
            final_url = self.validate_url(response.geturl(), allowed_hosts)
            body = response.read(max_bytes + 1)
            content_type = response.headers.get("Content-Type", "")
        except urllib.error.HTTPError as exc:
            self._last_request_at = time.monotonic()
            if exc.code in (401, 403, 429):
                raise FeedAccessError(
                    f"Access denied or rate-limited (HTTP {exc.code}) for {url}; "
                    "stopping rather than bypassing the control"
                ) from exc
            raise FeedError(f"HTTP {exc.code} for {url}") from exc
        except urllib.error.URLError as exc:
            self._last_request_at = time.monotonic()
            raise FeedError(f"Request failed for {url}: {exc.reason}") from exc
        if len(body) > max_bytes:
            raise FeedError(f"Response exceeded {max_bytes} bytes: {url}")
        return FetchResult(body=body, content_type=content_type, final_url=final_url)


@dataclass(frozen=True, slots=True)
class SitemapEntry:
    url: str
    lastmod: str | None = None

    @property
    def sort_key(self) -> datetime:
        return parse_iso_datetime(self.lastmod) or datetime.min.replace(tzinfo=UTC)


@dataclass(frozen=True, slots=True)
class SitemapDocument:
    entries: tuple[SitemapEntry, ...] = ()
    child_sitemaps: tuple[SitemapEntry, ...] = ()


def parse_sitemap(data: bytes | str) -> SitemapDocument:
    try:
        root = ET.fromstring(data)
    except ET.ParseError as exc:
        raise FeedParseError(f"Invalid sitemap XML: {exc}") from exc
    kind = root.tag.rsplit("}", 1)[-1]
    entries: list[SitemapEntry] = []
    children: list[SitemapEntry] = []
    if kind == "urlset":
        for node in root.findall("{*}url"):
            loc = node.findtext("{*}loc")
            if loc:
                entries.append(SitemapEntry(loc.strip(), node.findtext("{*}lastmod")))
    elif kind == "sitemapindex":
        for node in root.findall("{*}sitemap"):
            loc = node.findtext("{*}loc")
            if loc:
                children.append(SitemapEntry(loc.strip(), node.findtext("{*}lastmod")))
    else:
        raise FeedParseError(f"Unsupported sitemap root element: {kind}")
    return SitemapDocument(tuple(entries), tuple(children))


def championship_week_from_url(url: str) -> int | None:
    match = re.fullmatch(r"/championship/(\d+)/?", urllib.parse.urlsplit(url).path)
    return int(match.group(1)) if match else None


def filter_championship_entries(
    entries: Iterable[SitemapEntry], *, host: str
) -> list[SitemapEntry]:
    found: dict[str, SitemapEntry] = {}
    for entry in entries:
        parts = urllib.parse.urlsplit(entry.url)
        if parts.scheme != "https" or (parts.hostname or "").lower() != host.lower():
            continue
        if re.fullmatch(r"/championship(?:/\d+)?/?", parts.path):
            found[entry.url] = entry
    return list(found.values())


@dataclass(frozen=True, slots=True)
class ChampionshipSong:
    cdlc_id: str
    artist: str
    title: str
    source_url: str
    tuning: str | None
    picker: str | None
    difficulty: str | None
    difficulty_value: str | None
    paths: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class ChampionshipPage:
    week: int | None
    songs: tuple[ChampionshipSong, ...]


def _clean_text(parts: Iterable[str]) -> str:
    return re.sub(r"\s+", " ", " ".join(parts)).strip()


class _ChampionshipParser(HTMLParser):
    def __init__(self, page_url: str) -> None:
        super().__init__(convert_charrefs=True)
        self.page_url = page_url
        self.week: int | None = None
        self._in_title = False
        self._title_parts: list[str] = []
        self._ol_paths: list[str | None] = []
        self._span_modes: list[str | None] = []
        self._li_depth = 0
        self._current: dict[str, Any] | None = None
        self._current_li_depth: int | None = None
        self._anchor_active = False
        self._anchor_parts: list[str] = []
        self.songs: dict[str, ChampionshipSong] = {}

    def handle_starttag(self, tag: str, attrs_list: list[tuple[str, str | None]]) -> None:
        attrs = dict(attrs_list)
        if tag == "title":
            self._in_title = True
        elif tag == "ol":
            label = attrs.get("aria-label") or ""
            match = re.fullmatch(r"(.+?)\s+path", label, flags=re.IGNORECASE)
            self._ol_paths.append(match.group(1) if match else None)
        elif tag == "span":
            classes = attrs.get("class") or ""
            mode = None
            if "text-gray-400" in classes:
                mode = "info"
            elif "font-semibold" in classes:
                mode = "difficulty"
            self._span_modes.append(mode)
        elif tag == "li":
            self._li_depth += 1
            cdlc_id = attrs.get("data-cdlc-id")
            if cdlc_id and cdlc_id.isdigit() and self._current is None:
                self._current = {
                    "id": cdlc_id,
                    "paths": set(),
                    "info": [],
                    "difficulty": [],
                    "anchor": [],
                    "href": None,
                    "difficulty_value": attrs.get("data-difficulty"),
                }
                if self._ol_paths and self._ol_paths[-1]:
                    self._current["paths"].add(self._ol_paths[-1])
                self._current_li_depth = self._li_depth
        elif tag == "a" and self._current is not None:
            href = attrs.get("href") or ""
            if re.search(rf"/cdlc/{re.escape(self._current['id'])}(?:$|[?#])", href):
                self._anchor_active = True
                self._anchor_parts = []
                self._current["href"] = href

    def handle_data(self, data: str) -> None:
        if self._in_title:
            self._title_parts.append(data)
        if self._current is None:
            return
        if self._anchor_active:
            self._anchor_parts.append(data)
        modes = set(self._span_modes)
        if "info" in modes:
            self._current["info"].append(data)
        if "difficulty" in modes:
            self._current["difficulty"].append(data)

    def handle_endtag(self, tag: str) -> None:
        if tag == "title":
            self._in_title = False
            match = re.search(r"Championship\s+Week\s+(\d+)", _clean_text(self._title_parts), re.I)
            if match:
                self.week = int(match.group(1))
        elif tag == "ol":
            if self._ol_paths:
                self._ol_paths.pop()
        elif tag == "span":
            if self._span_modes:
                self._span_modes.pop()
        elif tag == "a" and self._anchor_active:
            self._anchor_active = False
            if self._current is not None:
                self._current["anchor"] = list(self._anchor_parts)
        elif tag == "li":
            if (
                self._current is not None
                and self._current_li_depth is not None
                and self._li_depth == self._current_li_depth
            ):
                self._finish_song()
                self._current = None
                self._current_li_depth = None
            self._li_depth = max(0, self._li_depth - 1)

    def _finish_song(self) -> None:
        assert self._current is not None
        current = self._current
        display_name = _clean_text(current["anchor"])
        if not display_name:
            return
        if " - " in display_name:
            artist, title = display_name.split(" - ", 1)
        else:
            artist, title = "", display_name
        artist, title = artist.strip(), title.strip()
        info = _clean_text(current["info"])
        tuning: str | None = info or None
        picker: str | None = None
        picked = re.fullmatch(r"(.*?)\s+-\s+picked by\s+(.+)", info, flags=re.I)
        if picked:
            tuning = picked.group(1).strip() or None
            picker = picked.group(2).strip() or None
        href = current["href"]
        source_url = (
            href
            if href and href.startswith("https://ignition4.customsforge.com/cdlc/")
            else f"https://ignition4.customsforge.com/cdlc/{current['id']}"
        )
        paths = tuple(sorted(current["paths"]))
        song = ChampionshipSong(
            cdlc_id=current["id"],
            artist=artist,
            title=title,
            source_url=source_url,
            tuning=tuning,
            picker=picker,
            difficulty=_clean_text(current["difficulty"]) or None,
            difficulty_value=current["difficulty_value"],
            paths=paths,
        )
        previous = self.songs.get(song.cdlc_id)
        if previous is None:
            self.songs[song.cdlc_id] = song
        else:
            self.songs[song.cdlc_id] = replace(
                previous,
                paths=tuple(sorted(set(previous.paths) | set(song.paths))),
                tuning=previous.tuning or song.tuning,
                picker=previous.picker or song.picker,
                difficulty=previous.difficulty or song.difficulty,
                difficulty_value=previous.difficulty_value or song.difficulty_value,
            )


def parse_championship_page(data: bytes | str, *, page_url: str) -> ChampionshipPage:
    parser = _ChampionshipParser(page_url)
    try:
        parser.feed(data.decode("utf-8", errors="replace") if isinstance(data, bytes) else data)
        parser.close()
    except Exception as exc:
        raise FeedParseError(f"Could not parse Championship page {page_url}: {exc}") from exc
    if not parser.songs:
        raise FeedParseError(
            f"No data-cdlc-id entries found on {page_url}; refusing to treat a "
            "layout change or challenge page as an empty feed"
        )
    return ChampionshipPage(week=parser.week, songs=tuple(parser.songs.values()))


class IgnitionChampionshipSource:
    """Poll the public sitemap for new/changed Championship pages.

    This is a continuous curated-song feed, not a complete new-upload feed.
    The first run imports only initial_limit newest pages to avoid backfilling
    the archive.  Subsequent runs use sitemap lastmod plus persistent page and
    week cursors.
    """

    def __init__(
        self,
        *,
        http: Any,
        store: Store,
        sitemap_url: str = "https://ignition4.customsforge.com/sitemap.xml",
        initial_limit: int = 1,
    ) -> None:
        if initial_limit < 1:
            raise ValueError("initial_limit must be >= 1")
        self.http = http
        self.store = store
        self.sitemap_url = sitemap_url
        self.initial_limit = initial_limit
        self.host = (urllib.parse.urlsplit(sitemap_url).hostname or "").lower()
        if self.host != "ignition4.customsforge.com":
            raise ValueError("This adapter only permits ignition4.customsforge.com")

    def _sitemap_entries(self) -> list[SitemapEntry]:
        result = self.http.get(self.sitemap_url, allowed_hosts={self.host}, max_bytes=2_000_000)
        document = parse_sitemap(result.body)
        entries = list(document.entries)
        for child in document.child_sitemaps[:10]:
            parts = urllib.parse.urlsplit(child.url)
            if parts.scheme != "https" or (parts.hostname or "").lower() != self.host:
                continue
            child_result = self.http.get(child.url, allowed_hosts={self.host}, max_bytes=2_000_000)
            entries.extend(parse_sitemap(child_result.body).entries)
        return filter_championship_entries(entries, host=self.host)

    @staticmethod
    def _lastmod_at_least(candidate: str | None, previous: str | None) -> bool:
        if candidate is None:
            return False
        candidate_dt = parse_iso_datetime(candidate)
        previous_dt = parse_iso_datetime(previous)
        if candidate_dt and previous_dt:
            return candidate_dt >= previous_dt
        return candidate == previous

    def _should_process(self, entry: SitemapEntry, baseline: Mapping[str, Any] | None) -> bool:
        page_state = self.store.kv_get("ignition_pages", entry.url)
        if page_state is not None:
            # Changed pages are eligible; unchanged pages are not.  This also
            # handles corrections to an already imported Championship.
            return bool(page_state.get("lastmod") != entry.lastmod)
        week = championship_week_from_url(entry.url)
        if week is not None:
            week_state = self.store.kv_get("ignition_weeks", str(week))
            if week_state is not None and self._lastmod_at_least(
                entry.lastmod, week_state.get("lastmod")
            ):
                return False
        if baseline is None:
            return True
        baseline_entries = baseline.get("entries", {})
        if entry.url in baseline_entries:
            # At initialization we deliberately imported only the newest N
            # pages.  Do not backfill the rest of the archive on poll two.
            return entry.url in set(baseline.get("initial_selection", []))
        # A newly appeared sitemap URL older than the initial high-water mark
        # is an archive backfill, not a new weekly feed item.
        newest_initial = parse_iso_datetime(baseline.get("max_lastmod"))
        return not (newest_initial is not None and entry.sort_key < newest_initial)

    def poll(self) -> Iterable[FeedItem]:
        entries = self._sitemap_entries()
        ranked = sorted(entries, key=lambda entry: (entry.sort_key, entry.url), reverse=True)
        baseline = self.store.kv_get("ignition_state", "baseline")
        first_run = baseline is None
        if first_run:
            selected = list(reversed(ranked[: self.initial_limit]))
            baseline = {
                "entries": {entry.url: entry.lastmod for entry in ranked},
                "max_lastmod": ranked[0].lastmod if ranked else None,
                "initial_selection": [entry.url for entry in selected],
                "created_at": utcnow_iso(),
            }
            self.store.kv_put("ignition_state", "baseline", baseline)
            candidates = selected
        else:
            candidates = [
                entry for entry in reversed(ranked) if self._should_process(entry, baseline)
            ]
        for entry in candidates:
            result = self.http.get(entry.url, allowed_hosts={self.host}, max_bytes=10_000_000)
            page = parse_championship_page(result.body, page_url=entry.url)
            week = page.week or championship_week_from_url(entry.url)
            for song in page.songs:
                yield FeedItem(
                    source="ignition",
                    source_id=song.cdlc_id,
                    artist=song.artist,
                    title=song.title,
                    source_url=song.source_url,
                    tuning=song.tuning,
                    paths=song.paths,
                    feed_published_at=entry.lastmod,
                    context={
                        "kind": "championship",
                        "championship_week": week,
                        "picker": song.picker,
                        "difficulty": song.difficulty,
                        "difficulty_value": song.difficulty_value,
                    },
                )
            self.store.kv_put(
                "ignition_pages",
                entry.url,
                {
                    "lastmod": entry.lastmod,
                    "content_sha256": sha256_text(result.body.decode("utf-8", errors="replace")),
                    "week": week,
                    "processed_at": utcnow_iso(),
                },
            )
            if week is not None:
                self.store.kv_put(
                    "ignition_weeks",
                    str(week),
                    {
                        "lastmod": entry.lastmod,
                        "url": entry.url,
                        "processed_at": utcnow_iso(),
                    },
                )


@dataclass(frozen=True, slots=True)
class RSPlaylistItem:
    rsplaylist_id: int
    cdlc_id: int
    artist: str
    title: str
    album: str | None
    creator: str | None
    tuning_name: str | None
    paths: tuple[str, ...]
    downloads: int
    official: int
    updated_at: str | None


@dataclass(frozen=True, slots=True)
class RSPlaylistSearchResult:
    query: str
    items: tuple[RSPlaylistItem, ...]
    raw_count: int
    from_cache: bool = False

    @property
    def possibly_truncated(self) -> bool:
        return self.raw_count >= RSPLAYLIST_RESULT_CAP


class RSPlaylistClient:
    """Exact-metadata lookups through RSPlaylist's public search endpoint.

    The endpoint is used by the third-party Slopsmith Find More plugin.  Broad
    searches are capped at 20 rows and ignore tested page/sort parameters, so
    this class is deliberately not a global new-upload crawler.
    """

    def __init__(
        self,
        *,
        http: Any,
        store: Store | None = None,
        base_url: str = "https://rsplaylist.com/api/search.php",
        cache_ttl_seconds: float = 86400.0,
    ) -> None:
        self.http = http
        self.store = store
        self.base_url = base_url
        self.cache_ttl_seconds = cache_ttl_seconds
        self.host = (urllib.parse.urlsplit(base_url).hostname or "").lower()
        if self.host != "rsplaylist.com":
            raise ValueError("This adapter only permits rsplaylist.com")

    @staticmethod
    def _normalise(row: Mapping[str, Any]) -> RSPlaylistItem:
        paths = tuple(
            part.strip() for part in str(row.get("paths_string") or "").split(",") if part.strip()
        )
        return RSPlaylistItem(
            rsplaylist_id=int(row.get("id") or 0),
            cdlc_id=int(row.get("cdlc_id") or 0),
            artist=str(row.get("artist") or ""),
            title=str(row.get("title") or ""),
            album=str(row["album"]) if row.get("album") is not None else None,
            creator=str(row["creator"]) if row.get("creator") is not None else None,
            tuning_name=(str(row["tuning_name"]) if row.get("tuning_name") is not None else None),
            paths=paths,
            downloads=int(row.get("downloads") or 0),
            official=int(row.get("official") or 0),
            updated_at=iso_from_unix(row.get("updated")),
        )

    def search(self, query: str) -> RSPlaylistSearchResult:
        query = query.strip()
        if not query:
            raise ValueError("RSPlaylist rejects an empty search query")
        cache_key = sha256_text(query.casefold())
        cached = self.store.kv_get("rsplaylist_search", cache_key) if self.store else None
        if cached is not None:
            cached_at = parse_iso_datetime(cached.get("cached_at"))
            age = (datetime.now(UTC) - cached_at).total_seconds() if cached_at is not None else None
            if age is None or age >= self.cache_ttl_seconds:
                cached = None
        from_cache = cached is not None
        if cached is None:
            url = self.base_url + "?" + urllib.parse.urlencode({"search": query})
            result = self.http.get(url, allowed_hosts={self.host}, max_bytes=5_000_000)
            try:
                raw = json.loads(result.body)
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise FeedParseError(f"RSPlaylist returned invalid JSON for {query!r}") from exc
            if isinstance(raw, dict):
                raise FeedError(f"RSPlaylist rejected {query!r}: {raw.get('message') or raw}")
            if not isinstance(raw, list):
                raise FeedParseError("RSPlaylist response was neither a list nor an error")
            if self.store:
                self.store.kv_put(
                    "rsplaylist_search",
                    cache_key,
                    {"query": query, "raw": raw, "cached_at": utcnow_iso()},
                )
        else:
            raw = cached["raw"]
        items = tuple(self._normalise(row) for row in raw if isinstance(row, Mapping))
        return RSPlaylistSearchResult(
            query=query, items=items, raw_count=len(raw), from_cache=from_cache
        )

    def find_for_item(self, item: FeedItem) -> RSPlaylistItem | None:
        result = self.search(f"{item.artist} {item.title}")
        exact = [
            row
            for row in result.items
            if row.artist.casefold() == item.artist.casefold()
            and row.title.casefold() == item.title.casefold()
            and row.official == 0
        ]
        by_id = [row for row in exact if str(row.cdlc_id) == item.source_id]
        if len(by_id) == 1:
            return by_id[0]
        if len(exact) == 1:
            return exact[0]
        return None

    def enrich(self, item: FeedItem) -> FeedItem:
        match = self.find_for_item(item)
        if match is None:
            return item
        return replace(
            item,
            creator=match.creator or item.creator,
            album=match.album or item.album,
            tuning=match.tuning_name or item.tuning,
            source_updated_at=match.updated_at or item.source_updated_at,
            facts={
                **dict(item.facts),
                "rsplaylist": {
                    "id": match.rsplaylist_id,
                    "downloads": match.downloads,
                    "official": match.official,
                    "paths": list(match.paths),
                },
            },
        )


class Store:
    """SQLite item state, cursors, lookup cache, and durable event outbox."""

    def __init__(self, path: str | Path) -> None:
        self.path = str(path)
        if self.path != ":memory:":
            Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(self.path)
        self.conn.row_factory = sqlite3.Row
        self.conn.executescript(
            """
            PRAGMA journal_mode = WAL;
            CREATE TABLE IF NOT EXISTS items (
                source TEXT NOT NULL,
                source_id TEXT NOT NULL,
                content_hash TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                first_seen_at TEXT NOT NULL,
                last_seen_at TEXT NOT NULL,
                PRIMARY KEY (source, source_id)
            );
            CREATE TABLE IF NOT EXISTS events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                source TEXT NOT NULL,
                source_id TEXT NOT NULL,
                event_type TEXT NOT NULL,
                content_hash TEXT NOT NULL,
                previous_content_hash TEXT,
                payload_json TEXT NOT NULL,
                created_at TEXT NOT NULL,
                exported_at TEXT
            );
            CREATE TABLE IF NOT EXISTS kv (
                namespace TEXT NOT NULL,
                key TEXT NOT NULL,
                value_json TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (namespace, key)
            );
            """
        )
        self.conn.commit()

    def close(self) -> None:
        self.conn.close()

    def __enter__(self) -> Store:
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    def kv_get(self, namespace: str, key: str) -> Any | None:
        row = self.conn.execute(
            "SELECT value_json FROM kv WHERE namespace = ? AND key = ?",
            (namespace, key),
        ).fetchone()
        return json.loads(row["value_json"]) if row else None

    def kv_put(self, namespace: str, key: str, value: Any) -> None:
        with self.conn:
            self.conn.execute(
                """
                INSERT INTO kv(namespace, key, value_json, updated_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(namespace, key) DO UPDATE SET
                    value_json = excluded.value_json,
                    updated_at = excluded.updated_at
                """,
                (namespace, key, canonical_json(value), utcnow_iso()),
            )

    def namespace_has(self, namespace: str) -> bool:
        row = self.conn.execute(
            "SELECT 1 FROM kv WHERE namespace = ? LIMIT 1", (namespace,)
        ).fetchone()
        return row is not None

    def record(self, item: FeedItem) -> dict[str, Any] | None:
        content_hash = item.content_hash
        now = utcnow_iso()
        draft = build_arkiv_draft(item)
        with self.conn:
            existing = self.conn.execute(
                "SELECT * FROM items WHERE source = ? AND source_id = ?",
                (item.source, item.source_id),
            ).fetchone()
            if existing is None:
                event_type = "new"
                previous_hash = None
                self.conn.execute(
                    """
                    INSERT INTO items(
                        source, source_id, content_hash, payload_json,
                        first_seen_at, last_seen_at
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        item.source,
                        item.source_id,
                        content_hash,
                        canonical_json(draft),
                        now,
                        now,
                    ),
                )
            elif existing["content_hash"] == content_hash:
                self.conn.execute(
                    """
                    UPDATE items SET payload_json = ?, last_seen_at = ?
                    WHERE source = ? AND source_id = ?
                    """,
                    (canonical_json(draft), now, item.source, item.source_id),
                )
                return None
            else:
                event_type = "updated"
                previous_hash = existing["content_hash"]
                self.conn.execute(
                    """
                    UPDATE items SET
                        content_hash = ?, payload_json = ?, last_seen_at = ?
                    WHERE source = ? AND source_id = ?
                    """,
                    (
                        content_hash,
                        canonical_json(draft),
                        now,
                        item.source,
                        item.source_id,
                    ),
                )
            cursor = self.conn.execute(
                """
                INSERT INTO events(
                    source, source_id, event_type, content_hash,
                    previous_content_hash, payload_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    item.source,
                    item.source_id,
                    event_type,
                    content_hash,
                    previous_hash,
                    canonical_json(draft),
                    now,
                ),
            )
            event_id = cursor.lastrowid
            if event_id is None:
                raise FeedError("Could not record the feed event")
            envelope = {
                **draft,
                "_event": {
                    "id": event_id,
                    "type": event_type,
                    "source": item.source,
                    "source_id": item.source_id,
                    "content_hash": content_hash,
                    "previous_content_hash": previous_hash,
                    "created_at": now,
                },
            }
            self.conn.execute(
                "UPDATE events SET payload_json = ? WHERE id = ?",
                (canonical_json(envelope), event_id),
            )
            return envelope

    def export_pending(self, outbox_dir: str | Path) -> int:
        outbox = Path(outbox_dir)
        outbox.mkdir(parents=True, exist_ok=True)
        rows = self.conn.execute(
            "SELECT id, payload_json FROM events WHERE exported_at IS NULL ORDER BY id"
        ).fetchall()
        exported = 0
        for row in rows:
            event_id = int(row["id"])
            final_path = outbox / f"{event_id:012d}.json"
            temporary_path = outbox / f".{event_id:012d}.tmp"
            envelope = json.loads(row["payload_json"])
            temporary_path.write_text(
                json.dumps(envelope, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
                encoding="utf-8",
            )
            os.replace(temporary_path, final_path)
            with self.conn:
                self.conn.execute(
                    "UPDATE events SET exported_at = ? WHERE id = ?",
                    (utcnow_iso(), event_id),
                )
            exported += 1
        return exported

    def events(self) -> list[dict[str, Any]]:
        rows = self.conn.execute("SELECT * FROM events ORDER BY id").fetchall()
        return [dict(row) for row in rows]

    def item_count(self) -> int:
        return int(self.conn.execute("SELECT COUNT(*) AS n FROM items").fetchone()["n"])

"""Read-only Ignition catalog. No login, redirects, action URLs or file access."""

from __future__ import annotations

import http.client
import math
import os
import re
import time
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import datetime
from html import unescape
from html.parser import HTMLParser
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlencode

from .core import (
    FeedAccessError,
    FeedError,
    FeedItem,
    FeedParseError,
    RSPlaylistClient,
    Store,
    sha256_text,
)

HOST = "ignition4.customsforge.com"
COOKIE_ENV = "HAVEN_IGNITION_REMEMBER_COOKIE"
MAX_BYTES = 8_000_000
MAX_PAGES = 100
NAMESPACE = "ignition_catalog"
FIELDS = {
    "add",
    "artist",
    "title",
    "album",
    "year",
    "tuning",
    "parts",
    "version",
    "member",
    "duration",
    "downloads",
    "added",
    "updated",
}
VOID = {
    "area",
    "base",
    "br",
    "col",
    "embed",
    "hr",
    "img",
    "input",
    "link",
    "meta",
    "param",
    "source",
    "track",
    "wbr",
}


@dataclass(frozen=True, slots=True)
class CatalogItem(FeedItem):
    def stable_dict(self) -> dict[str, Any]:
        # The inherited content hash is also the frontier fingerprint.
        return {
            **FeedItem.stable_dict(self),
            **{key: self.facts[key] for key in ("year", "duration", "host", "added")},
        }


@dataclass(frozen=True, slots=True)
class CatalogPage:
    rows: tuple[CatalogItem, ...]
    pages: int


def _item(identity: str, cells: dict[str, list[str]], host: str | None) -> CatalogItem:
    values = {key: " ".join(" ".join(parts).split()) for key, parts in cells.items()}
    if FIELDS - values.keys() or not all(
        values[k] for k in ("artist", "title", "member", "version")
    ):
        raise FeedParseError("Missing catalog metadata or changed cell layout")
    if values["updated"] == "-":  # the live list shows this until a first update
        values["updated"] = values["added"]
    for key in ("added", "updated"):
        try:
            values[key] = datetime.strptime(values[key], "%m/%d/%Y").date().isoformat()
        except ValueError:
            raise FeedParseError("Expected MM/DD/YYYY catalog dates") from None
    if values["added"] > values["updated"] or not re.fullmatch(
        r"[0-9]+(?:,[0-9]{3})*", values["downloads"]
    ):
        raise FeedParseError("Invalid catalog dates or download count")
    return CatalogItem(
        source="ignition_catalog",
        source_id=identity,
        artist=values["artist"],
        title=values["title"],
        album=values["album"],
        tuning=values["tuning"],
        creator=values["member"],
        version=values["version"],
        paths=tuple(filter(None, re.split(r"[,/|\s]+", values["parts"]))),
        source_url=f"https://{HOST}/cdlc/{identity}",
        source_updated_at=values["updated"],
        feed_published_at=values["added"],
        facts={
            "host": host,
            "year": values["year"],
            "duration": values["duration"],
            "added": values["added"],
            "downloads": int(values["downloads"].replace(",", "")),
        },
    )


class _Table(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.rows: list[CatalogItem] = []
        self.pages = 1
        self.stack: list[tuple[str, bool]] = []
        self.identity: str | None = None
        self.cell: str | None = None
        self.host: str | None = None
        self.cells: dict[str, list[str]] = {}
        self.visible: list[str] = []
        self.table: int | None = None
        self.catalog_table: int | None = None
        self.tables = 0
        self.unmarked: set[int] = set()

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        a = {k: v or "" for k, v in attrs}
        classes = a.get("class", "").split()
        parent_hidden = self.stack and self.stack[-1][1]
        if not parent_hidden:
            page = re.search(r"gotoPage\(\s*([0-9]+)\s*,", a.get("wire:click", ""))
            if page:
                self.pages = max(self.pages, int(page[1]))
            if a.get("type", "").lower() == "password" or any(
                token in (a.get("id", "") + " " + a.get("class", "")).lower()
                for token in (
                    "g-recaptcha",
                    "h-captcha",
                    "cf-turnstile",
                    "challenge-form",
                )
            ):
                raise FeedAccessError("Login or human check required")
        hidden = bool(
            parent_hidden
            or tag in {"script", "style", "template", "button", "noscript", "menu"}
            or "hidden" in a
            or "x-show" in a
            or a.get("role") == "menu"
            or a.get("aria-hidden") == "true"
            or {"sr-only", "hidden", "visually-hidden"}.intersection(classes)
            or re.search(
                r"display\s*:\s*none|visibility\s*:\s*hidden",
                a.get("style", ""),
                re.IGNORECASE,
            )
        )
        if tag not in VOID:
            self.stack.append((tag, hidden))
        if hidden:
            return
        if tag == "table":
            if self.identity:
                raise FeedParseError("Nested catalog table")
            self.tables += 1
            self.table = self.tables
        if tag == "tr":
            if self.identity:
                raise FeedParseError("Unclosed row")
            identity = a.get("data-cdlc-id", "")
            keyed = a.get("wire:key", "").startswith("cdlc-")
            if not identity and not keyed:
                return
            if not keyed or not re.fullmatch(r"[1-9][0-9]*", identity) or self.table is None:
                raise FeedParseError("Unexpected row identity")
            if self.catalog_table is not None and self.catalog_table != self.table:
                raise FeedParseError("Ambiguous catalog tables")
            self.identity, self.cells, self.host = identity, {}, None
            self.catalog_table = self.table
        elif tag == "td":
            key = classes[0] if classes else ""
            if not self.identity:
                if self.table is not None and (key in FIELDS or self.table == self.catalog_table):
                    self.unmarked.add(self.table)
                return
            if self.cell is not None or key in self.cells:
                raise FeedParseError("Duplicate or nested metadata cell")
            if key in FIELDS:
                self.cell = key
                self.cells[key] = []
        elif self.cell == "add" and tag == "a" and "add_collection" in classes:
            match = re.search(r"Hosted on (\S+)", a.get("title", ""))
            if match and not self.host:
                self.host = match[1]

    def handle_endtag(self, tag: str) -> None:
        if tag in VOID:
            return
        for i in range(len(self.stack) - 1, -1, -1):
            if self.stack[i][0] == tag:
                hidden = self.stack[i][1]
                if self.identity and any(t in ("td", "tr") for t, _ in self.stack[i + 1 :]):
                    raise FeedParseError("Truncated catalog cell")
                del self.stack[i:]
                if hidden:
                    return
                break
        else:
            return
        if tag == "td":
            self.cell = None
        elif tag == "tr" and self.identity:
            self.rows.append(_item(self.identity, self.cells, self.host))
            self.identity = None
        elif tag == "table":
            self.table = None

    def handle_data(self, data: str) -> None:
        if self.stack and self.stack[-1][1]:
            return
        if self.cell:
            self.cells[self.cell].append(data)
        elif not self.identity:
            self.visible.append(data)


def parse_catalog_page(data: bytes | str) -> CatalogPage:
    parser = _Table()
    try:
        parser.feed(data.decode() if isinstance(data, bytes) else data)
        parser.close()
    except (ValueError, AssertionError):
        raise FeedParseError("Invalid catalog encoding or markup") from None
    if re.search(
        r"captcha|verify (?:that )?you(?: are|'re) (?:a )?human|human check|"
        r"just a moment|sign in to continue|log ?in required|access denied",
        " ".join(parser.visible),
        re.IGNORECASE,
    ):
        raise FeedAccessError("Login or challenge page; stopped")
    if (
        not parser.rows
        or parser.identity
        or parser.table is not None
        or parser.catalog_table in parser.unmarked
    ):
        raise FeedParseError("Empty, incomplete or changed catalog table")
    return CatalogPage(tuple(parser.rows), parser.pages)


def catalog_path(query: str, page: int) -> str:
    if type(page) is not int or not 1 <= page <= MAX_PAGES:
        raise ValueError("Invalid page number")
    params = {"search": query, "search_type": "type"} if query else {}
    if page > 1:
        params["page"] = str(page)
    return "/?" + urlencode(params) if params else "/"


class CatalogTransport:
    """One fixed origin. http.client never follows redirects or consults netrc."""

    def __init__(
        self,
        *,
        approved: bool,
        user_agent: str,
        cookie_env: str = COOKIE_ENV,
        interval: float = 2.5,
    ) -> None:
        if approved is not True:
            raise FeedAccessError("Staff permission and --site-automation-approved required")
        if not math.isfinite(interval) or interval < 0:
            raise ValueError("Request interval must be a finite, non-negative number")
        if not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", cookie_env):
            raise ValueError("Invalid environment variable name")
        if not re.fullmatch(r"[ -~]+", user_agent):
            raise ValueError("Invalid user agent")
        self.env, self.ua, self.interval = cookie_env, user_agent, interval
        self.last: float | None = None

    def __call__(self, query: str, page: int) -> bytes:
        path = catalog_path(query, page)
        cookie = os.environ.get(self.env, "")
        if not re.fullmatch(r"remember_web_[A-Za-z0-9]+=[!#-+\--:<-\[\]-~]+", cookie):
            raise FeedAccessError("Expected one operator remember-me cookie in the environment")
        value = cookie.split("=", 1)[1]
        sensitive = (value, unquote(value))
        if any(s in query or s in self.ua for s in sensitive):
            raise FeedAccessError("Unsafe request metadata")
        if self.last is not None:
            time.sleep(max(0, self.interval - (time.monotonic() - self.last)))
        conn = http.client.HTTPSConnection(HOST, timeout=30)
        try:
            conn.request(
                "GET",
                path,
                headers={
                    "User-Agent": self.ua,
                    "Cookie": cookie,
                    "Accept": "text/html",
                },
            )
            response = conn.getresponse()
            if response.status != 200:
                raise FeedAccessError(
                    f"Catalog stopped at HTTP {response.status}; no redirects or retries"
                )
            if response.headers.get_content_type() != "text/html":
                raise FeedParseError("Expected catalog HTML")
            body = response.read(MAX_BYTES + 1)
            if len(body) > MAX_BYTES:
                raise FeedAccessError("Oversized catalog response")
            decoded = unescape(body.decode())
            if any(s in decoded or s.encode() in body for s in sensitive):
                raise FeedAccessError("Unsafe or oversized catalog response")
            return body
        except (OSError, http.client.HTTPException, ValueError):
            raise FeedAccessError("Catalog transport failed; stopped without retry") from None
        finally:
            conn.close()
            self.last = time.monotonic()


def fixtures(files: list[str]) -> Callable[[str, int], bytes]:
    def read(query: str, page: int) -> bytes:
        if page > len(files):
            raise FeedParseError("Missing offline page; repeat --catalog-file in order")
        with Path(files[page - 1]).open("rb") as f:
            body = f.read(MAX_BYTES + 1)
        if len(body) > MAX_BYTES:
            raise FeedParseError("Oversized fixture")
        return body

    return read


class IgnitionCatalogSource:
    def __init__(
        self,
        *,
        store: Store,
        fetch: Callable[[str, int], bytes],
        query: str = "",
        initial_pages: int = 1,
        max_pages: int = 20,
    ) -> None:
        if not 1 <= initial_pages <= max_pages <= MAX_PAGES:
            raise ValueError(f"Require 1 <= initial-pages <= max-pages <= {MAX_PAGES}")
        self.store, self.fetch = store, fetch
        self.query = query.strip()
        self.key = sha256_text(self.query)
        self.initial_pages, self.max_pages = initial_pages, max_pages

    def poll(self, enricher: RSPlaylistClient | None = None) -> tuple[int, list[dict[str, Any]]]:
        previous = self.store.kv_get(NAMESPACE, self.key)
        old = dict(previous["frontier"]) if previous else {}
        seen: dict[str, str] = {}
        candidates: list[CatalogItem] = []
        last: str | None = None
        boundary: str | None = None
        for number in range(1, self.max_pages + 1):
            page = parse_catalog_page(self.fetch(self.query, number))
            for item in page.rows:
                updated = item.source_updated_at
                if not updated:
                    raise FeedParseError("Catalog row has no update date")
                if item.source_id in seen or (last and updated > last):
                    raise FeedParseError("Repeated ID or reversed update order; cursor unchanged")
                last = updated
                seen[item.source_id] = item.content_hash
                if old.get(item.source_id) == item.content_hash:
                    boundary = boundary or last
                elif not boundary or item.source_id in old or last == boundary:
                    # Same-day ties can put a new song just after an unchanged row.
                    candidates.append(item)
            if boundary or (not previous and number >= self.initial_pages) or number >= page.pages:
                break
        if previous and not boundary:
            raise FeedError(
                "No unchanged frontier; review order, shorten polling interval "
                "or increase --max-pages"
            )
        # Preserve unvisited overlap. Never advance until every candidate is durable.
        frontier = list({**seen, **{k: v for k, v in old.items() if k not in seen}}.items())[:100]
        events = []
        for item in candidates:
            if enricher:
                # External enrichment must not replace authoritative catalog fields.
                item = replace(item, facts=enricher.enrich(item).facts)
            event = self.store.record(item)
            if event:
                events.append(event)
        self.store.kv_put(NAMESPACE, self.key, {"query": self.query, "frontier": frontier})
        return len(seen), events

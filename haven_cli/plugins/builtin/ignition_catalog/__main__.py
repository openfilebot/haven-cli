# ruff: noqa: ANN401
"""Maintenance commands for the Ignition catalog plugin."""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
import time
from dataclasses import asdict
from pathlib import Path
from typing import Any

from .catalog import COOKIE_ENV, CatalogTransport, IgnitionCatalogSource, fixtures
from .core import (
    FeedAccessError,
    FeedError,
    HttpClient,
    IgnitionChampionshipSource,
    RSPlaylistClient,
    Store,
)
from .download import (
    Candidate,
    Downloader,
    DownloadError,
    DownloadHalted,
)

DEFAULT_SITEMAP = "https://ignition4.customsforge.com/sitemap.xml"
DEFAULT_WATCH_INTERVAL_SECONDS = 3600
DEFAULT_UA = os.environ.get(
    "HAVEN_GUITAR_FEED_UA",
    "HavenGuitarFeed/0.6.1 (metadata research)",
)


class FixtureHttp:
    """Offline transport used by replay commands and tests."""

    def __init__(self, mapping: dict[str, bytes]) -> None:
        self.mapping = mapping
        self.requested: list[str] = []

    def get(self, url: str, *, allowed_hosts: set[str], max_bytes: int) -> Any:
        self.requested.append(url)
        if url not in self.mapping:
            raise AssertionError(f"Unexpected fixture URL: {url}")
        from .core import FetchResult

        return FetchResult(body=self.mapping[url], content_type="", final_url=url)


def _read(path: str) -> bytes:
    return Path(path).read_bytes()


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="haven guitar-feed",
        description=(
            "Inspect the persistent new/updated-song feed, download one "
            "CDLC, and manage downloader stops."
        ),
    )
    sub = parser.add_subparsers(dest="command", required=True)

    poll = sub.add_parser(
        "poll-championship",
        help="Poll Ignition's sitemap for new/changed weekly Championship pages",
    )
    poll.add_argument("--db", default="guitar-feed-state.db")
    poll.add_argument("--outbox", default="guitar-feed-outbox")
    poll.add_argument("--sitemap-url", default=DEFAULT_SITEMAP)
    poll.add_argument("--initial-limit", type=int, default=1)
    poll.add_argument("--enrich-rsplaylist", action="store_true")
    poll.add_argument("--request-interval", type=float, default=2.0)
    poll.add_argument("--user-agent", default=DEFAULT_UA)
    poll.add_argument("--watch", action="store_true")
    poll.add_argument(
        "--interval-seconds",
        type=int,
        default=DEFAULT_WATCH_INTERVAL_SECONDS,
        help="Watch interval in seconds (default: 3600, one hour)",
    )
    poll.add_argument(
        "--site-automation-approved",
        action="store_true",
        help=(
            "Assert that CustomsForge staff have approved this automated feed. "
            "Required for every live network mode."
        ),
    )
    poll.add_argument(
        "--sitemap-file",
        help="Replay a saved sitemap instead of fetching it (requires --page-file)",
    )
    poll.add_argument(
        "--page-file",
        help="Replay one saved Championship page for the selected sitemap URL",
    )

    catalog = sub.add_parser(
        "poll-catalog",
        allow_abbrev=False,
        help="Read approved catalog metadata or replay offline pages",
    )
    catalog.add_argument("--db", default="guitar-catalog-state.db")
    catalog.add_argument("--outbox", default="guitar-catalog-outbox")
    catalog.add_argument(
        "--catalog-file", action="append", help="Offline HTML; repeat in page order"
    )
    catalog.add_argument("--query", default="")
    catalog.add_argument("--initial-pages", type=int, default=1)
    catalog.add_argument("--max-pages", type=int, default=20)
    catalog.add_argument("--watch", action="store_true")
    catalog.add_argument(
        "--interval-seconds",
        type=int,
        default=DEFAULT_WATCH_INTERVAL_SECONDS,
        help="Watch interval in seconds (default: 3600, one hour)",
    )
    catalog.add_argument("--request-interval", type=float, default=2.5)
    catalog.add_argument("--cookie-env", default=COOKIE_ENV)
    catalog.add_argument("--user-agent", default=DEFAULT_UA)
    catalog.add_argument("--enrich-rsplaylist", action="store_true")
    catalog.add_argument(
        "--site-automation-approved",
        action="store_true",
        help="Assert prior CustomsForge staff approval; not proof of permission",
    )

    lookup = sub.add_parser(
        "rsplaylist-search",
        help="Run one public RSPlaylist search; broad results may be capped at 20",
    )
    lookup.add_argument("--query", required=True)
    lookup.add_argument("--db", default="guitar-feed-state.db")
    lookup.add_argument("--request-interval", type=float, default=2.0)
    lookup.add_argument("--user-agent", default=DEFAULT_UA)
    lookup.add_argument("--fixture", help="Read a saved JSON response instead of using the network")

    get = sub.add_parser(
        "download",
        allow_abbrev=False,
        help="Fetch one CDLC with riffgrep",
    )
    pick = get.add_mutually_exclusive_group(required=True)
    pick.add_argument("--id", type=int, help="One Ignition CDLC ID")
    pick.add_argument("--db", help="Catalog database: fetch songs still pending")
    get.add_argument("--download-dir", default="downloads/ignition")
    get.add_argument("--riffgrep", default="riffgrep")
    get.add_argument("--platform", choices=["pc", "mac"], default="pc")
    get.add_argument(
        "--daily-limit",
        type=int,
        default=0,
        help="Optional downloads-per-day budget; 0 means unlimited (default)",
    )
    get.add_argument("--cookie-env", default=COOKIE_ENV)

    resume = sub.add_parser(
        "download-resume", help="Clear a stop after you have resolved its cause"
    )
    resume.add_argument("--download-dir", default="downloads/ignition")

    events = sub.add_parser("events", help="Print the local event/outbox status")
    events.add_argument("--db", default="guitar-feed-state.db")
    events.add_argument("--outbox")

    return parser


def _poll_once(args: argparse.Namespace) -> dict[str, int]:
    offline = bool(args.sitemap_file or args.page_file)
    if offline and not (args.sitemap_file and args.page_file):
        raise ValueError("--sitemap-file and --page-file must be supplied together")
    if not offline and not args.site_automation_approved:
        raise PermissionError(
            "Live CustomsForge polling requires --site-automation-approved. "
            "CustomsForge requires staff approval for bots/scrapers; fixture "
            "replay needs no approval flag."
        )
    if args.watch and args.interval_seconds < 1:
        raise ValueError("Watch interval must be at least 1 second")

    with Store(args.db) as store:
        http: Any
        if offline:
            sitemap_bytes = _read(args.sitemap_file)
            from .core import parse_sitemap

            document = parse_sitemap(sitemap_bytes)
            entries = [
                entry
                for entry in document.entries
                if entry.url.rstrip("/").endswith("/championship")
            ]
            if not entries:
                raise ValueError("The fixture sitemap has no /championship entry")
            selected = max(entries, key=lambda entry: entry.sort_key)
            http = FixtureHttp(
                {
                    args.sitemap_url: sitemap_bytes,
                    selected.url: _read(args.page_file),
                }
            )
        else:
            http = HttpClient(
                user_agent=args.user_agent,
                min_request_interval_seconds=args.request_interval,
            )
        source = IgnitionChampionshipSource(
            http=http,
            store=store,
            sitemap_url=args.sitemap_url,
            initial_limit=args.initial_limit,
        )
        enricher = None
        if args.enrich_rsplaylist:
            if offline:
                raise ValueError("Fixture replay does not support live RSPlaylist enrichment")
            enricher = RSPlaylistClient(http=http, store=store)
        new_events = 0
        items_seen = 0
        for item in source.poll():
            if enricher is not None:
                item = enricher.enrich(item)
            items_seen += 1
            event = store.record(item)
            if event is not None:
                new_events += 1
                print(json.dumps(event, ensure_ascii=False, sort_keys=True))
        exported = store.export_pending(args.outbox)
        return {
            "items_seen": items_seen,
            "events": new_events,
            "exported": exported,
            "items_total": store.item_count(),
        }


def _rsplaylist_search(args: argparse.Namespace) -> int:
    with Store(args.db) as store:
        client: Any
        if args.fixture:
            raw = json.loads(Path(args.fixture).read_text(encoding="utf-8"))

            class FixtureSearch:
                def __init__(self, raw: Any) -> None:
                    self.raw = raw

                def search(self, query: str) -> Any:
                    from .core import RSPlaylistSearchResult

                    items = tuple(
                        RSPlaylistClient._normalise(row)
                        for row in self.raw
                        if isinstance(row, dict)
                    )
                    return RSPlaylistSearchResult(query=query, items=items, raw_count=len(self.raw))

            client = FixtureSearch(raw)
        else:
            http = HttpClient(
                user_agent=args.user_agent,
                min_request_interval_seconds=args.request_interval,
            )
            client = RSPlaylistClient(http=http, store=store)
        result = client.search(args.query)
        print(
            json.dumps(
                {
                    "query": result.query,
                    "raw_count": result.raw_count,
                    "possibly_truncated": result.possibly_truncated,
                    "from_cache": result.from_cache,
                    "items": [asdict(item) for item in result.items],
                },
                ensure_ascii=False,
                indent=2,
            )
        )
    return 0


def _catalog_once(args: argparse.Namespace) -> dict[str, int]:
    if args.catalog_file:
        if args.enrich_rsplaylist or args.watch:
            raise ValueError("Offline replay cannot watch or request live enrichment")
        fetch = fixtures(args.catalog_file)
    else:
        if args.watch and args.interval_seconds < 1:
            raise ValueError("Watch interval must be at least 1 second")
        fetch = CatalogTransport(
            approved=args.site_automation_approved,
            user_agent=args.user_agent,
            cookie_env=args.cookie_env,
            interval=args.request_interval,
        )
    with Store(args.db) as store:
        source = IgnitionCatalogSource(
            store=store,
            fetch=fetch,
            query=args.query,
            initial_pages=args.initial_pages,
            max_pages=args.max_pages,
        )
        enricher = None
        if args.enrich_rsplaylist:
            public = HttpClient(
                user_agent=args.user_agent,
                min_request_interval_seconds=args.request_interval,
            )
            enricher = RSPlaylistClient(http=public, store=store)
        seen, events = source.poll(enricher)
        exported = store.export_pending(args.outbox)
        for event in events:
            print(json.dumps(event, ensure_ascii=False, sort_keys=True))
        return {
            "items_seen": seen,
            "events": len(events),
            "exported": exported,
            "items_total": store.item_count(),
        }


def _download(args: argparse.Namespace) -> int:
    try:
        downloader = Downloader(
            download_dir=args.download_dir,
            riffgrep=args.riffgrep,
            platform=args.platform,
            daily_limit=args.daily_limit,
            cookie_env=args.cookie_env,
        )
        downloader.resume()  # a stop lasts only for the run that hit it
        if args.id is not None:
            if args.id < 1:
                raise ValueError("--id must be a positive number")
            candidates = [Candidate(args.id, "manual")]
        else:
            remaining = downloader.remaining_today()
            limit = 1 if remaining is None else min(1, remaining)
            candidates = downloader.pending(args.db, limit) if limit else []
    except (PermissionError, ValueError, OSError, sqlite3.Error) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    failed = 0
    for candidate in candidates:
        try:
            for path in downloader.fetch(candidate):
                print(path)
        except DownloadHalted as exc:
            print(f"stopped: {exc}", file=sys.stderr)
            return 3
        except (DownloadError, ValueError, OSError) as exc:
            print(f"failed: {exc}", file=sys.stderr)
            failed += 1
    return 4 if failed else 0


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    if args.command == "download":
        return _download(args)
    if args.command == "download-resume":
        reason = Downloader(download_dir=args.download_dir).resume()
        print(f"cleared: {reason}" if reason else "nothing was stopped")
        return 0
    if args.command == "rsplaylist-search":
        return _rsplaylist_search(args)
    if args.command == "events":
        with Store(args.db) as store:
            if args.outbox:
                count = store.export_pending(args.outbox)
                print(f"exported={count}")
            for event in store.events():
                print(
                    json.dumps(
                        {
                            "id": event["id"],
                            "type": event["event_type"],
                            "source": event["source"],
                            "source_id": event["source_id"],
                            "content_hash": event["content_hash"],
                            "created_at": event["created_at"],
                            "exported_at": event["exported_at"],
                        },
                        sort_keys=True,
                    )
                )
        return 0

    try:
        while True:
            summary = _catalog_once(args) if args.command == "poll-catalog" else _poll_once(args)
            print(json.dumps({"summary": summary}, sort_keys=True), file=sys.stderr)
            if not args.watch:
                return 0
            time.sleep(args.interval_seconds)
    except (PermissionError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    except FeedAccessError as exc:
        print(f"access stopped: {exc}", file=sys.stderr)
        return 3
    except (FeedError, OSError) as exc:
        print(f"poll stopped: {exc}", file=sys.stderr)
        return 4


if __name__ == "__main__":
    raise SystemExit(main())

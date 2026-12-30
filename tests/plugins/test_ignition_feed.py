from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
import urllib.parse
from dataclasses import replace
from pathlib import Path

from haven_cli.plugins.builtin.ignition_catalog.core import (
    ARKIV_GROUP,
    FeedError,
    FeedItem,
    FeedParseError,
    FetchResult,
    IgnitionChampionshipSource,
    RSPlaylistClient,
    Store,
    build_arkiv_draft,
    parse_championship_page,
    parse_sitemap,
)

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = Path(__file__).resolve().parent / "fixtures"
SITEMAP_URL = "https://ignition4.customsforge.com/sitemap.xml"
CHAMPIONSHIP_URL = "https://ignition4.customsforge.com/championship"


def fixture(name: str) -> bytes:
    """Read a synthetic fixture; tests never read live captures."""
    return (FIXTURES / name).read_bytes()


class FakeHttp:
    def __init__(self, mapping: dict[str, bytes]) -> None:
        self.mapping = mapping
        self.requested: list[str] = []

    def get(self, url: str, *, allowed_hosts: set[str], max_bytes: int) -> FetchResult:
        self.requested.append(url)
        if url not in self.mapping:
            raise AssertionError(f"Unexpected request: {url}")
        return FetchResult(body=self.mapping[url], content_type="", final_url=url)


def sample_item(**changes: object) -> FeedItem:
    item = FeedItem(
        source="ignition",
        source_id="101",
        artist="Example Artist",
        title="Synthetic Song One",
        source_url="https://ignition4.customsforge.com/cdlc/101",
        tuning="D Standard",
        paths=("Lead",),
        feed_published_at="2024-01-01T00:00:00+00:00",
        context={"kind": "championship", "championship_week": 7},
    )
    return replace(item, **changes) if changes else item


class ParserTests(unittest.TestCase):
    def test_sitemap_parses_and_ignores_non_championship_urls(self) -> None:
        document = parse_sitemap(fixture("sitemap.xml"))
        self.assertEqual(len(document.entries), 5)
        from haven_cli.plugins.builtin.ignition_catalog.core import filter_championship_entries

        filtered = filter_championship_entries(document.entries, host="ignition4.customsforge.com")
        self.assertEqual(
            [entry.url for entry in filtered],
            [
                CHAMPIONSHIP_URL,
                "https://ignition4.customsforge.com/championship/6",
                "https://ignition4.customsforge.com/championship/5",
            ],
        )

    def test_championship_parser_extracts_stable_ids_and_merges_paths(self) -> None:
        page = parse_championship_page(
            fixture("championship-synthetic.html"), page_url=CHAMPIONSHIP_URL
        )
        self.assertEqual(page.week, 7)
        self.assertEqual(len(page.songs), 2)
        first = page.songs[0]
        self.assertEqual(first.cdlc_id, "101")
        self.assertEqual(first.artist, "Example Artist")
        self.assertEqual(first.title, "Synthetic Song One")
        self.assertEqual(first.tuning, "D Standard")
        self.assertEqual(first.picker, "test_picker")
        self.assertEqual(first.difficulty, "Beginner")
        self.assertEqual(first.paths, ("Lead", "Rhythm"))
        self.assertEqual(page.songs[1].cdlc_id, "102")

    def test_empty_or_challenge_page_fails_closed(self) -> None:
        with self.assertRaises(FeedParseError):
            parse_championship_page(
                "<html><title>Just a moment...</title></html>",
                page_url=CHAMPIONSHIP_URL,
            )


class SourceTests(unittest.TestCase):
    def test_first_poll_then_no_duplicate_or_archive_backfill(self) -> None:
        http = FakeHttp(
            {
                SITEMAP_URL: fixture("sitemap.xml"),
                CHAMPIONSHIP_URL: fixture("championship-synthetic.html"),
            }
        )
        with (
            tempfile.TemporaryDirectory() as tmp,
            Store(Path(tmp) / "state.db") as store,
        ):
            source = IgnitionChampionshipSource(
                http=http, store=store, sitemap_url=SITEMAP_URL, initial_limit=1
            )
            first = list(source.poll())
            self.assertEqual([item.source_id for item in first], ["101", "102"])
            self.assertEqual(http.requested, [SITEMAP_URL, CHAMPIONSHIP_URL])
            for item in first:
                self.assertIsNotNone(store.record(item))
            self.assertEqual(store.export_pending(Path(tmp) / "outbox"), 2)

            second = list(source.poll())
            self.assertEqual(second, [])
            self.assertEqual(http.requested[-1], SITEMAP_URL)
            self.assertEqual(len(store.events()), 2)
            self.assertEqual(store.export_pending(Path(tmp) / "outbox"), 0)

    def test_new_weekly_root_lastmod_is_processed(self) -> None:
        new_sitemap = fixture("sitemap.xml").replace(
            b"2024-01-01T00:00:00+00:00", b"2024-01-08T00:00:00+00:00"
        )
        new_page = fixture("championship-synthetic.html").replace(b"Week 7", b"Week 8")
        http = FakeHttp(
            {
                SITEMAP_URL: fixture("sitemap.xml"),
                CHAMPIONSHIP_URL: fixture("championship-synthetic.html"),
            }
        )
        with (
            tempfile.TemporaryDirectory() as tmp,
            Store(Path(tmp) / "state.db") as store,
        ):
            source = IgnitionChampionshipSource(http=http, store=store)
            self.assertEqual(len(list(source.poll())), 2)
            http.mapping[SITEMAP_URL] = new_sitemap
            http.mapping[CHAMPIONSHIP_URL] = new_page
            second = list(source.poll())
            self.assertEqual(len(second), 2)
            self.assertTrue(all(item.context["championship_week"] == 8 for item in second))


class StoreTests(unittest.TestCase):
    def test_new_duplicate_and_updated_events(self) -> None:
        with (
            tempfile.TemporaryDirectory() as tmp,
            Store(Path(tmp) / "state.db") as store,
        ):
            item = sample_item()
            new_event = store.record(item)
            self.assertIsNotNone(new_event)
            self.assertEqual(new_event["_event"]["type"], "new")
            self.assertIsNone(store.record(item))

            changed = replace(item, version="2.0", source_updated_at="2024-01-02T00:00:00+00:00")
            updated_event = store.record(changed)
            self.assertIsNotNone(updated_event)
            self.assertEqual(updated_event["_event"]["type"], "updated")
            self.assertEqual(
                updated_event["_event"]["previous_content_hash"],
                new_event["_event"]["content_hash"],
            )

            # A -> B -> A must not violate a uniqueness constraint.
            reverted_event = store.record(item)
            self.assertIsNotNone(reverted_event)
            self.assertEqual(reverted_event["_event"]["type"], "updated")
            self.assertEqual(len(store.events()), 3)

            outbox = Path(tmp) / "outbox"
            self.assertEqual(store.export_pending(outbox), 3)
            self.assertEqual(store.export_pending(outbox), 0)
            self.assertEqual(len(list(outbox.glob("*.json"))), 3)

    def test_arkiv_draft_shape_and_payload_limit(self) -> None:
        draft = build_arkiv_draft(sample_item())
        self.assertEqual(draft["arkiv_grp"], ARKIV_GROUP)
        guitar = draft["payload"]["x"]["guitar"]
        self.assertEqual(guitar["schema"], "haven.guitar.full/0.1")
        self.assertEqual(guitar["source_id"], "101")
        self.assertEqual(guitar["content_mode"], "metadata_link")
        self.assertLess(
            len(json.dumps(draft["payload"], ensure_ascii=False).encode("utf-8")),
            32 * 1024,
        )


class RSPlaylistTests(unittest.TestCase):
    def test_exact_lookup_enriches_attribution(self) -> None:
        query = "Example Artist Synthetic Song One"
        url = "https://rsplaylist.com/api/search.php?" + urllib.parse.urlencode({"search": query})
        http = FakeHttp({url: fixture("rsplaylist-exact.json")})
        with (
            tempfile.TemporaryDirectory() as tmp,
            Store(Path(tmp) / "state.db") as store,
        ):
            client = RSPlaylistClient(http=http, store=store)
            result = client.search(query)
            self.assertFalse(result.possibly_truncated)
            self.assertFalse(result.from_cache)
            self.assertEqual(result.items[0].updated_at, "2023-11-14T22:13:20+00:00")
            enriched = client.enrich(sample_item())
            self.assertEqual(enriched.creator, "test_charter")
            self.assertEqual(enriched.album, "Synthetic Album")
            self.assertEqual(enriched.paths, ("Lead",))
            self.assertEqual(enriched.facts["rsplaylist"]["paths"], ["L", "R", "B", "V"])
            self.assertEqual(enriched.facts["rsplaylist"]["downloads"], 42)
            self.assertEqual(enriched.source_updated_at, "2023-11-14T22:13:20+00:00")

            cached = client.search(query)
            self.assertTrue(cached.from_cache)
            self.assertEqual(len(http.requested), 1)

    def test_broad_search_reports_possible_truncation(self) -> None:
        url = "https://rsplaylist.com/api/search.php?search=a"
        http = FakeHttp({url: fixture("rsplaylist-broad-20.json")})
        client = RSPlaylistClient(http=http)
        result = client.search("a")
        self.assertEqual(result.raw_count, 20)
        self.assertTrue(result.possibly_truncated)

    def test_expired_cache_is_refreshed(self) -> None:
        url = "https://rsplaylist.com/api/search.php?search=a"
        http = FakeHttp({url: fixture("rsplaylist-broad-20.json")})
        with (
            tempfile.TemporaryDirectory() as tmp,
            Store(Path(tmp) / "state.db") as store,
        ):
            client = RSPlaylistClient(http=http, store=store, cache_ttl_seconds=-1)
            self.assertFalse(client.search("a").from_cache)
            self.assertFalse(client.search("a").from_cache)
            self.assertEqual(len(http.requested), 2)

    def test_api_error_is_not_treated_as_an_empty_feed(self) -> None:
        url = "https://rsplaylist.com/api/search.php?search=recent"
        http = FakeHttp({url: b'{"result":"Error","message":"Invalid input","action":null}'})
        client = RSPlaylistClient(http=http)
        with self.assertRaises(FeedError):
            client.search("recent")


class CliTests(unittest.TestCase):
    def run_cli(self, *args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, str(Path(__file__).parent / "run_ignition_catalog_cli.py"), *args],
            cwd=ROOT,
            text=True,
            capture_output=True,
            check=False,
        )

    def test_offline_replay_is_continuous_and_idempotent(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            common = (
                "poll-championship",
                "--sitemap-file",
                str(FIXTURES / "sitemap.xml"),
                "--page-file",
                str(FIXTURES / "championship-synthetic.html"),
                "--db",
                str(Path(tmp) / "state.db"),
                "--outbox",
                str(Path(tmp) / "outbox"),
            )
            first = self.run_cli(*common)
            self.assertEqual(first.returncode, 0, first.stderr)
            self.assertEqual(len(first.stdout.strip().splitlines()), 2)
            second = self.run_cli(*common)
            self.assertEqual(second.returncode, 0, second.stderr)
            self.assertEqual(second.stdout, "")
            self.assertIn('"events": 0', second.stderr)
            self.assertEqual(len(list((Path(tmp) / "outbox").glob("*.json"))), 2)

    def test_live_mode_requires_explicit_approval_assertion(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            result = self.run_cli("poll-championship", "--db", str(Path(tmp) / "state.db"))
            self.assertEqual(result.returncode, 2)
            self.assertIn("staff approval", result.stderr)
            self.assertFalse((Path(tmp) / "state.db").exists())

    def test_rsplaylist_fixture_command(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            result = self.run_cli(
                "rsplaylist-search",
                "--query",
                "a",
                "--fixture",
                str(FIXTURES / "rsplaylist-broad-20.json"),
                "--db",
                str(Path(tmp) / "state.db"),
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            payload = json.loads(result.stdout)
            self.assertEqual(payload["raw_count"], 20)
            self.assertTrue(payload["possibly_truncated"])


if __name__ == "__main__":
    unittest.main()

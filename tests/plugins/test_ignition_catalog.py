# ruff: noqa: ANN001, ANN002, ANN003, ANN201, ANN202
"""Offline contract tests; no authenticated response or credential required."""

import asyncio
import io
import json
import os
import re
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

from haven_cli.plugins.builtin.ignition_catalog.__main__ import (
    main as catalog_main,
)
from haven_cli.plugins.builtin.ignition_catalog.catalog import (
    COOKIE_ENV,
    HOST,
    NAMESPACE,
    CatalogTransport,
    IgnitionCatalogSource,
    catalog_path,
    parse_catalog_page,
)
from haven_cli.plugins.builtin.ignition_catalog.core import FeedError, Store

FIX = Path(__file__).parent / "fixtures"
BASE = (FIX / "catalog-baseline.html").read_text()
DELTA = (FIX / "catalog-delta.html").read_text()
ROW = re.search(r"<tr .*?</tr>", BASE, re.DOTALL)[0]


def page(*ids):
    return (
        "<table>"
        + "".join(ROW.replace("42", str(i)) for i in ids)
        + "</table><button wire:click='gotoPage(300, 1)'>Next</button>"
    )


class CatalogTests(unittest.TestCase):
    def setUp(self) -> None:
        self.store = Store(":memory:")
        self.addCleanup(self.store.close)
        self.calls = []

    def poll(self, *pages, **kwargs):
        self.calls.clear()

        def fetch(query, n):
            self.calls.append(n)
            return pages[n - 1].encode()

        return IgnitionCatalogSource(store=self.store, fetch=fetch, **kwargs).poll()[1]

    def state(self):
        return self.store.conn.execute(
            "SELECT value_json FROM kv WHERE namespace=?", (NAMESPACE,)
        ).fetchall()

    def test_metadata_and_visibility(self) -> None:
        result = parse_catalog_page(BASE)
        self.assertEqual(result.pages, 317)
        a, b = result.rows
        self.assertEqual((a.source_id, b.source_id), ("42", "41"))
        self.assertEqual(
            (a.artist, a.title, a.album, a.creator, a.version, a.tuning, a.paths),
            (
                "Example Band",
                "Track 42",
                "Example Record",
                "TestCreator",
                "1.0",
                "E Standard",
                ("L", "R", "B"),
            ),
        )
        self.assertEqual(a.source_updated_at, "2024-12-29")
        self.assertEqual(
            a.facts,
            {
                "host": "Drive",
                "year": "2023",
                "duration": "04:21",
                "downloads": 1234,
                "added": "2024-01-02",
            },
        )
        self.assertEqual(a.source_url, f"https://{HOST}/cdlc/42")

    def test_invalid_pages(self) -> None:
        for body in (
            "",
            "<table></table>",
            "<input type=password>" + BASE,
            "Verify you are human" + BASE,
            "CAPTCHA" + BASE,
            BASE.replace('class="title"', 'class="unknown"', 1),
            BASE.replace("cdlc-42", "wrong"),
            BASE.replace('data-cdlc-id="42"', ""),
            BASE.replace("12/29/2024", "2024-12-29"),
            BASE.split("</tbody>")[0],
            BASE.replace("</td>", "", 1),
            BASE.replace("1,234", "unknown"),
        ):
            with self.subTest(body=body[:30]), self.assertRaises(FeedError):
                parse_catalog_page(body)

    def test_baseline_replay_and_delta(self) -> None:
        self.assertEqual(len(self.poll(BASE)), 2)
        self.assertEqual(self.calls, [1])
        self.assertEqual(self.poll(BASE), [])
        self.assertEqual(self.calls, [1])
        changes = self.poll(DELTA)
        self.assertEqual(
            [(e["_event"]["source_id"], e["_event"]["type"]) for e in changes],
            [("43", "new"), ("42", "updated")],
        )
        self.assertEqual(self.poll(DELTA), [])

    def test_initial_limit_and_tail_preservation(self) -> None:
        self.assertEqual(len(self.poll(page(5, 4), page(3, 2), initial_pages=2)), 4)
        self.assertEqual(self.poll(page(5, 4)), [])
        self.assertEqual(self.calls, [1])
        self.assertEqual(len(self.poll(page(7, 6), page(3, 2))), 2)
        self.assertEqual(self.calls, [1, 2])

    def test_fingerprint_and_changed_row_after_anchor(self) -> None:
        self.poll(BASE)
        self.assertEqual(self.poll(BASE.replace("1,234", "2,000")), [])
        data = BASE
        for old, new in (
            ("Drive", "Box"),
            ("2023", "2024"),
            ("04:21", "04:22"),
            ("01/02", "01/03"),
            ("Track 41", "Renamed"),
        ):
            data = data.replace(old, new, 1)
            self.assertEqual(self.poll(data)[0]["_event"]["type"], "updated")

    def test_realistic_page_sizes_and_compaction(self) -> None:
        pages = [page(*range(end, end - 25, -1)) for end in (150, 125, 100, 75, 50, 25)]
        self.poll(pages[-1])
        self.assertEqual(len(self.poll(*pages)), 125)
        self.assertEqual(len(json.loads(self.state()[0][0])["frontier"]), 100)
        self.assertEqual(self.poll(pages[0]), [])

    def test_failures_preserve_cursor_and_events(self) -> None:
        self.poll(BASE)
        before = self.state()
        for pages in [
            (page(80), page(79)),
            (page(80), ""),
            (page(80), page(80, 42)),
            (BASE.replace("12/29", "12/27"),),
            (page(80).replace("12/29", "12/27"), BASE),
        ]:
            with self.assertRaises(FeedError):
                self.poll(*pages, max_pages=2)
            self.assertEqual(self.state(), before)
            self.assertEqual(len(self.store.events()), 2)

    def test_interrupted_record_recovers(self) -> None:
        self.poll(BASE)
        before = self.state()
        with (
            patch.object(self.store, "record", side_effect=OSError),
            self.assertRaises(OSError),
        ):
            self.poll(DELTA)
        self.assertEqual(before, self.state())
        self.assertEqual(len(self.poll(DELTA)), 2)

    def test_query_isolation(self) -> None:
        self.poll(BASE)
        self.poll(page(99), query="a")
        self.assertEqual(len(self.state()), 2)
        self.assertEqual(self.poll(BASE), [])

    def test_same_day_insertion_after_anchor(self) -> None:
        self.poll(page(42, 41))
        changes = self.poll(page(42, 44, 41))
        self.assertEqual([e["_event"]["source_id"] for e in changes], ["44"])

    def test_no_archive_import_after_older_boundary(self) -> None:
        self.poll(page(42))
        self.assertEqual(self.poll(BASE), [])
        self.assertEqual(self.store.item_count(), 1)

    def test_page_caps(self) -> None:
        for initial, maximum in [(0, 1), (1, 101), (3, 2)]:
            with self.assertRaises(ValueError):
                self.poll(BASE, initial_pages=initial, max_pages=maximum)


class CommandTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.db = self.root / "state.db"
        self.args = [
            "poll-catalog",
            "--db",
            str(self.db),
            "--outbox",
            str(self.root / "out"),
        ]
        self.fixture = ["--catalog-file", str(FIX / "catalog-baseline.html")]
        self.output = io.StringIO()
        self.conn = self.enterContext(patch("http.client.HTTPSConnection"))
        self.response = self.conn.return_value.getresponse.return_value
        self.response.status = 200
        self.response.headers.get_content_type.return_value = "text/html"
        self.response.read.return_value = BASE.encode()
        self.marker = "SYNTHETIC_ONLY_987654"
        self.enterContext(patch.dict(os.environ, {COOKIE_ENV: "remember_web_abc=" + self.marker}))

    def cli(self, *args):
        with redirect_stdout(self.output), redirect_stderr(self.output):
            return catalog_main(self.args + list(args))

    def test_offline_never_connects(self) -> None:
        with (
            patch.dict(os.environ, {}, clear=True),
            patch("urllib.request.build_opener") as public,
        ):
            self.assertEqual(self.cli(*self.fixture), 0)
            self.assertEqual(self.cli(*self.fixture), 0)
            self.assertEqual(self.cli(*self.fixture, "--enrich-rsplaylist"), 2)
            self.assertEqual(self.cli(*self.fixture, "--watch"), 2)
            self.assertEqual(self.cli(*self.fixture, "--query", "b", "--initial-pages", "2"), 4)
            public.assert_not_called()
        self.conn.assert_not_called()
        self.assertEqual(len(list((self.root / "out").glob("*.json"))), 2)

    def test_gate_and_cookie_syntax(self) -> None:
        self.assertEqual(self.cli(), 3)
        for value in (
            "",
            "other=x",
            "remember_web_x=x; extra=y",
            "remember_web_x=x\r\nX: bad",
        ):
            with patch.dict(os.environ, {COOKIE_ENV: value}):
                self.assertEqual(self.cli("--site-automation-approved"), 3)
        for opt in (
            ["--request-interval", "nan"],
            ["--watch", "--interval-seconds", "0"],
        ):
            self.assertEqual(self.cli("--site-automation-approved", *opt), 2)
        self.conn.assert_not_called()

    def test_outbox_retry_after_commit(self) -> None:
        with patch.object(Store, "export_pending", side_effect=OSError):
            self.assertEqual(self.cli(*self.fixture), 4)
        self.assertEqual(self.cli(*self.fixture), 0)
        with Store(self.db) as store:
            self.assertEqual(len(store.events()), 2)
            self.assertTrue(all(e["exported_at"] for e in store.events()))
        self.assertEqual(len(list((self.root / "out").glob("*.json"))), 2)

    def test_mock_enrichment_is_separate(self) -> None:
        with patch(
            "haven_cli.plugins.builtin.ignition_catalog.__main__.RSPlaylistClient"
        ) as client:
            client.return_value.enrich.side_effect = lambda item: item
            self.assertEqual(self.cli("--site-automation-approved", "--enrich-rsplaylist"), 0)
            self.assertEqual(client.return_value.enrich.call_count, 2)
            self.assertNotIsInstance(client.call_args.kwargs["http"], CatalogTransport)

    def test_origin_and_parameters(self) -> None:
        self.assertEqual(catalog_path("", 1), "/")
        self.assertEqual(catalog_path("", 2), "/?page=2")
        for target in (
            "/api/",
            "/auth/",
            "/livewire",
            "/download",
            "https://invalid.test/?page=3&url=x",
        ):
            p = catalog_path(target, 2)
            self.assertTrue(p.startswith("/?search="))
            self.assertNotIn(target, p)
            self.assertTrue(p.endswith("&search_type=type&page=2"))

    def test_transport_and_secret_exclusion(self) -> None:
        self.assertEqual(self.cli("--site-automation-approved"), 0)
        self.conn.assert_called_once_with(HOST, timeout=30)
        request = self.conn.return_value.request
        self.assertEqual(request.call_args.args, ("GET", "/"))
        self.assertEqual(request.call_args.kwargs["headers"]["Cookie"], os.environ[COOKIE_ENV])
        self.response.read.return_value = BASE.replace("Example", self.marker).encode()
        self.assertEqual(self.cli("--site-automation-approved"), 3)
        self.conn.return_value.request.side_effect = OSError(self.marker)
        self.assertEqual(self.cli("--site-automation-approved"), 3)
        self.assertNotIn(self.marker, self.output.getvalue())
        for path in self.root.rglob("*"):
            if path.is_file():
                self.assertNotIn(self.marker.encode(), path.read_bytes())

    def test_no_redirect_or_retry(self) -> None:
        for code in (301, 302, 307, 308, 401, 403, 429, 500):
            self.response.status = code
            self.conn.reset_mock()
            self.assertEqual(self.cli("--site-automation-approved", "--watch"), 3)
            self.assertEqual(self.conn.return_value.request.call_count, 1)
            self.response.read.assert_not_called()

    def test_spacing(self) -> None:
        fetch = CatalogTransport(approved=True, user_agent="test")
        with patch("time.monotonic", return_value=10), patch("time.sleep") as sleep:
            fetch("", 1)
            fetch("", 2)
            sleep.assert_called_once_with(2.5)

        # The interval is a default, not a floor: the user may choose the pace.
        CatalogTransport(approved=True, user_agent="test", interval=0)

    def test_haven_registry_contract(self) -> None:
        from haven_cli.plugins.builtin.ignition_catalog.plugin import (
            IgnitionCatalogPlugin,
        )
        from haven_cli.plugins.registry import PluginRegistry

        self.assertEqual(self.cli(*self.fixture), 0)
        registry = PluginRegistry()
        self.assertIs(registry.load("IgnitionCatalogPlugin"), IgnitionCatalogPlugin)
        instance = IgnitionCatalogPlugin(
            {
                "plugins": {
                    "plugin_settings": {
                        "IgnitionCatalogPlugin": {
                            "db": str(self.db),
                            "download_enabled": False,
                        }
                    }
                }
            }
        )
        self.assertEqual(instance.validate_config(), [])
        songs = asyncio.run(instance.discover_sources())
        self.assertEqual(len(songs), 2)
        self.assertEqual(songs[0].media_type, "guitar")
        self.assertEqual(songs[0].metadata["arkiv_grp"], "haven.guitar.full")
        self.assertEqual(asyncio.run(instance.discover_sources_for({"after_id": 1})), songs[1:])
        self.assertFalse(asyncio.run(instance.archive(songs[0])).success)
        self.conn.assert_not_called()


LIVE_ROW = """<table><tr wire:key="cdlc-7" data-cdlc-id="7">
<td class="add"></td><td class="artist">A</td><td class="title">T</td>
<td class="album">B</td><td class="tuning">E Standard</td><td class="member">M</td>
<td class="added">12/30/2026</td><td class="updated">-</td><td class="parts">L R</td>
<td class="version">1</td><td class="year">2026</td><td class="duration">3:00</td>
<td class="downloads">1</td></tr></table>"""


def test_never_updated_song_is_dated_by_when_it_was_added() -> None:
    (row,) = parse_catalog_page(LIVE_ROW).rows
    assert row.source_updated_at == "2026-12-30"


def test_newest_feed_offers_new_songs_without_a_search(tmp_path, monkeypatch) -> None:
    from haven_cli.plugins.builtin.ignition_catalog import IgnitionCatalogPlugin
    from haven_cli.plugins.builtin.ignition_catalog import plugin as module

    monkeypatch.setattr(module, "CatalogTransport", lambda **_: lambda query, page: LIVE_ROW)
    instance = IgnitionCatalogPlugin(
        {"feed": "newest", "db": str(tmp_path / "c.db"), "download_dir": str(tmp_path / "d")}
    )

    (source,) = instance._read(0, 100)

    assert source.source_id.startswith("ignition:7:")


def test_newest_list_is_the_default_and_can_be_read_every_minute(
    tmp_path, monkeypatch
) -> None:
    from haven_cli.plugins.builtin.ignition_catalog import IgnitionCatalogPlugin
    from haven_cli.plugins.builtin.ignition_catalog import plugin as module

    reads = []
    monkeypatch.setattr(
        module, "CatalogTransport", lambda **_: lambda query, page: reads.append(page) or LIVE_ROW
    )
    instance = IgnitionCatalogPlugin(
        {"db": str(tmp_path / "c.db"), "download_dir": str(tmp_path / "d")}
    )
    clock = [1_000_000.0]
    monkeypatch.setattr(module.time, "time", lambda: clock[0])

    instance._poll_newest()
    clock[0] += 60
    instance._poll_newest()
    assert len(reads) == 2

    clock[0] += 3600
    instance._poll_newest()
    assert len(reads) == 3
    assert instance._newest()

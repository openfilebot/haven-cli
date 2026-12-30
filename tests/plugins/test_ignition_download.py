# ruff: noqa: ANN001, ANN002, ANN003, ANN201
"""Download tests with a stand-in riffgrep. Nothing here uses the network."""

from __future__ import annotations

import asyncio
import json
import os
import sys
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from haven_cli.plugins.builtin.ignition_catalog.core import FeedItem, Store
from haven_cli.plugins.builtin.ignition_catalog.download import (
    Candidate,
    Downloader,
    DownloadError,
    DownloadHalted,
)

STAND_IN = """#!{python}
import json, os, pathlib, sys, time
root = pathlib.Path(__file__).parent
mode = (root / "mode").read_text()
with (root / "calls").open("a") as log:
    log.write(json.dumps({{"argv": sys.argv[1:], "env": dict(os.environ)}}) + "\\n")
errors = {{
    "challenge": "riffgrep: Ignition asks for a human check before more downloads",
    "login": "riffgrep: not logged in to Ignition (run `riffgrep login`)",
    "refused": "riffgrep: /cdlc/42: HTTP 403 Forbidden",
    "toast": "[1/1] x: Ignition: download limit reached",
    "button": "riffgrep: CDLC 42: no download button on its page (removed?)",
    "host": "[1/1] x: Example Host: HTTP 403 https://files.example.test/private/song.psarc",
}}
if mode in errors:
    print(errors[mode], file=sys.stderr)
    raise SystemExit(1)
if mode == "slow":
    time.sleep(5)
if mode == "silent":
    raise SystemExit(0)
song = sys.argv[2]
dest = pathlib.Path(sys.argv[sys.argv.index("--dest") + 1])
if mode == "outside":
    dest = root
dest.mkdir(exist_ok=True)
path = dest / f"song{{song}}_p.psarc"
path.write_bytes(b"<html>" if mode == "html" else b"PSAR-test")
record = {{"cdlc": {{song: {{"files": [str(path)]}}}}, "failed": {{}}}}
(pathlib.Path(os.environ["RIFFGREP_CONFIG_DIR"]) / "library.json").write_text(
    json.dumps(record))
"""


def item(song="42", version="1.0", updated="2024-01-01", **changes):
    return FeedItem(
        source="ignition_catalog",
        source_id=song,
        artist="Example Band",
        title=f"Track {song}",
        source_url=f"https://ignition4.customsforge.com/cdlc/{song}",
        version=version,
        source_updated_at=updated,
        **changes,
    )


@unittest.skipIf(os.name == "nt", "the stand-in is a POSIX script")
class DownloadCase(unittest.TestCase):
    def setUp(self) -> None:
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.program = self.root / "riffgrep"
        self.program.write_text(STAND_IN.format(python=sys.executable))
        self.program.chmod(0o755)
        self.mode("ok")
        self.catalog = self.root / "catalog.db"
        self.record(item())

    def mode(self, value) -> None:
        (self.root / "mode").write_text(value)

    def record(self, *items) -> None:
        with Store(self.catalog) as store:
            for one in items:
                store.record(one)

    def calls(self):
        log = self.root / "calls"
        return [json.loads(x) for x in log.read_text().splitlines()] if log.exists() else []

    def downloader(self, **changes):
        settings = {
            "download_dir": self.root / "dl",
            "riffgrep": str(self.program),
        }
        return Downloader(**{**settings, **changes})


class DownloaderTests(DownloadCase):
    def test_downloads_once_and_reuses_the_file(self) -> None:
        d = self.downloader()
        [candidate] = d.pending(self.catalog, 10)
        [path] = d.fetch(candidate)
        self.assertEqual(path.read_bytes(), b"PSAR-test")
        self.assertEqual(d.fetch(candidate), [path])
        self.assertEqual(d.pending(self.catalog, 10), [])
        [call] = self.calls()
        self.assertEqual(call["argv"][:2], ["get", "42"])
        self.assertIn(str(d.files_dir), call["argv"])

    def test_child_environment_is_minimal_and_cookie_stays_off_argv(self) -> None:
        cookie = "remember_web_abc=secret-value"
        with patch.dict(
            os.environ,
            {
                "HAVEN_IGNITION_REMEMBER_COOKIE": cookie,
                "HAVEN_PRIVATE_KEY": "wallet-secret",
                "RIFFGREP_COOKIE": "remember_web_other=ambient",
            },
        ):
            d = self.downloader()
            d.fetch(Candidate(42, "manual"))
        [call] = self.calls()
        self.assertEqual(call["env"]["RIFFGREP_COOKIE"], cookie)
        self.assertEqual(call["env"]["RIFFGREP_CONFIG_DIR"], str(d.profile_dir))
        self.assertNotIn("HAVEN_PRIVATE_KEY", call["env"])
        self.assertNotIn("secret-value", " ".join(call["argv"]))
        self.assertNotIn(b"secret-value", d.state_path.read_bytes())

    def test_daily_limit_is_optional_and_has_no_artificial_ceiling(self) -> None:
        # The old hard ceiling was 25. Users may set any positive budget.
        self.assertEqual(self.downloader(daily_limit=26).remaining_today(), 26)
        # The default is unlimited; one-at-a-time execution still applies.
        self.assertIsNone(self.downloader().remaining_today())
        d = self.downloader(daily_limit=1)
        d.fetch(Candidate(1, "manual"))
        with self.assertRaisesRegex(DownloadError, "Daily limit"):
            d.fetch(Candidate(2, "manual"))
        self.assertEqual(len(self.calls()), 1)

    def test_ignition_refusals_stop_the_rest_of_the_run(self) -> None:
        for mode, reason in (
            ("challenge", "human_check"),
            ("login", "login"),
            ("refused", "ignition_refused"),
            ("toast", "ignition_refused"),
        ):
            with self.subTest(mode):
                self.mode(mode)
                d = self.downloader(daily_limit=25)
                with self.assertRaises(DownloadHalted):
                    d.fetch(Candidate(42, mode))
                before = len(self.calls())
                with self.assertRaises(DownloadHalted):
                    d.fetch(Candidate(43, mode))
                self.assertEqual(len(self.calls()), before)
                self.assertEqual(d.resume(), reason)
                self.assertIsNone(d.halted())

    def test_a_missing_download_button_is_one_songs_failure(self) -> None:
        self.mode("button")
        d = self.downloader()
        with self.assertRaises(DownloadError):
            d.fetch(Candidate(42, "manual"))
        self.assertIsNone(d.halted())

    def test_a_refusal_does_not_use_up_the_songs_retries(self) -> None:
        self.mode("login")
        d = self.downloader(daily_limit=25)
        for _ in range(4):
            [candidate] = d.pending(self.catalog, 10)
            with self.assertRaises(DownloadHalted):
                d.fetch(candidate)
            d.resume()
            with closing(d._db()) as db:
                db.execute("UPDATE attempts SET started_at = started_at - 90000")
        self.assertEqual([c.cdlc_id for c in d.pending(self.catalog, 10)], [42])

    def test_host_failure_backs_off_without_halting_or_leaking(self) -> None:
        self.mode("host")
        d = self.downloader()
        with self.assertRaises(DownloadError) as caught:
            d.fetch(d.pending(self.catalog, 10)[0])
        self.assertNotIn("files.example.test", str(caught.exception))
        self.assertIsNone(d.halted())
        self.assertEqual(d.pending(self.catalog, 10), [])

    def test_bad_results_are_rejected(self) -> None:
        d = self.downloader()
        for mode, message in (
            ("silent", "no record"),
            ("html", "not a PSARC"),
            ("outside", "outside"),
        ):
            with self.subTest(mode):
                self.mode(mode)
                with self.assertRaisesRegex(DownloadError, message):
                    d.fetch(Candidate(42, mode))
        self.mode("slow")
        with self.assertRaisesRegex(DownloadError, "timed out"):
            self.downloader(timeout_seconds=1).fetch(Candidate(42, "slow"))

    def test_only_a_new_release_is_downloaded_again(self) -> None:
        d = self.downloader()
        d.fetch(d.pending(self.catalog, 10)[0])
        self.record(item(album="Renamed album"))
        self.assertEqual(d.pending(self.catalog, 10), [])
        self.record(item(version="2.0"))
        self.assertEqual([c.cdlc_id for c in d.pending(self.catalog, 10)], [42])

    def test_concurrent_download_is_refused(self) -> None:
        d = self.downloader()
        d._reserve(Candidate(1, "manual"))
        with self.assertRaisesRegex(DownloadError, "already running"):
            d.fetch(Candidate(2, "manual"))


class PluginDownloadTests(DownloadCase):
    """Runs against the checkout's native plugin base classes."""

    def setUp(self) -> None:
        super().setUp()
        # The stand-in downloads are not real PSARCs; conversion has its own tests.
        for name, stub in (("missing", lambda: []), ("to_feedpak", lambda psarc: [psarc])):
            patcher = patch(
                f"haven_cli.plugins.builtin.ignition_catalog.feedpak.{name}", stub
            )
            patcher.start()
            self.addCleanup(patcher.stop)

    def plugin(self, **changes):
        from haven_cli.plugins.builtin.ignition_catalog.plugin import (
            IgnitionCatalogPlugin,
        )

        settings = {
            "feed": "rsplaylist",
            "db": str(self.catalog),
            "download_enabled": True,
            "download_dir": str(self.root / "dl"),
            "riffgrep_path": str(self.program),
            **changes,
        }
        return IgnitionCatalogPlugin({"IgnitionCatalogPlugin": settings})

    def test_leaves_pipeline_settings_to_the_user(self) -> None:
        plugin = self.plugin()
        [source] = asyncio.run(plugin.discover_sources())
        result = asyncio.run(plugin.archive(source))
        self.assertTrue(result.success, result.error)
        self.assertEqual(result.metadata["output_paths"], [result.output_path])
        self.assertEqual(result.metadata["pipeline_options"], {"generic_files_enabled": True})

    def test_removes_the_psarc_once_converted(self) -> None:
        def convert(psarc):
            package = psarc.with_suffix(".feedpak")
            package.write_bytes(b"feedpak")
            return [package]

        plugin = self.plugin()
        [source] = asyncio.run(plugin.discover_sources())
        with patch("haven_cli.plugins.builtin.ignition_catalog.feedpak.to_feedpak", convert):
            result = asyncio.run(plugin.archive(source))
        self.assertTrue(result.success, result.error)
        self.assertTrue(Path(result.output_path).is_file())
        self.assertEqual(list((self.root / "dl").rglob("*.psarc")), [])

    def test_passes_the_users_pipeline_options_through(self) -> None:
        mine = {"encrypt": False, "upload_enabled": True}
        plugin = self.plugin(pipeline_options=mine)
        [source] = asyncio.run(plugin.discover_sources())
        options = asyncio.run(plugin.archive(source)).metadata["pipeline_options"]
        self.assertEqual(options, {"generic_files_enabled": True, **mine})

    def test_bad_settings_stop_before_downloading(self) -> None:
        plugin = self.plugin(pipeline_options=["encrypt"])
        [source] = asyncio.run(plugin.discover_sources())
        self.assertFalse(asyncio.run(plugin.health_check()))
        self.assertFalse(asyncio.run(plugin.archive(source)).success)
        self.assertEqual(self.calls(), [])
        self.assertFalse(asyncio.run(self.plugin(max_sources_per_run=0).health_check()))

    def test_songs_per_run_is_the_users_choice(self) -> None:
        self.record(*(item(str(n)) for n in range(100, 103)))
        plugin = self.plugin(max_sources_per_run=3)
        self.assertEqual(len(asyncio.run(plugin.discover_sources())), 3)

    def test_one_song_per_run(self) -> None:
        self.record(*(item(str(n)) for n in range(100, 103)))
        plugin = self.plugin()
        seen = []
        for _ in range(4):
            [source] = asyncio.run(plugin.discover_sources())
            self.assertTrue(asyncio.run(plugin.archive(source)).success)
            seen.append(source.uri.rsplit("/", 1)[1])
        self.assertEqual(seen, ["42", "100", "101", "102"])
        self.assertEqual(asyncio.run(plugin.discover_sources()), [])

    def test_the_next_run_carries_on_after_a_stop(self) -> None:
        self.record(item("100"))
        self.mode("challenge")
        plugin = self.plugin()
        [source] = asyncio.run(plugin.discover_sources())
        self.assertFalse(asyncio.run(plugin.archive(source)).success)
        self.mode("ok")
        self.assertTrue(asyncio.run(plugin.health_check()))
        [following] = asyncio.run(plugin.discover_sources())
        self.assertNotEqual(following.uri, source.uri)
        self.assertTrue(asyncio.run(plugin.archive(following)).success)

    def test_download_can_be_turned_off_and_rejects_other_urls(self) -> None:
        off = self.plugin(download_enabled=False)
        [source] = asyncio.run(off.discover_sources())
        self.assertFalse(asyncio.run(off.archive(source)).success)
        source.uri = "https://invalid.test/cdlc/42"
        self.assertFalse(asyncio.run(self.plugin().archive(source)).success)
        self.assertEqual(self.calls(), [])


if __name__ == "__main__":
    unittest.main()

"""PSARC to feedpak conversion wrapper."""

from __future__ import annotations

import sys
import types
import zipfile
from pathlib import Path

import pytest

from haven_cli.plugins.builtin.ignition_catalog import feedpak


def fake_converter(monkeypatch: pytest.MonkeyPatch, members: list[str]) -> list[Path]:
    calls: list[Path] = []

    def convert(psarc: Path, *, out_dir: Path, log: object) -> list[Path]:
        calls.append(psarc)
        out = out_dir / "Artist - Title.feedpak"
        with zipfile.ZipFile(out, "w") as archive:
            for name in members:
                archive.writestr(name, "x")
        return [out]

    module = types.ModuleType("psarc2feedpak.convert")
    module.convert = convert  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "psarc2feedpak", types.ModuleType("psarc2feedpak"))
    monkeypatch.setitem(sys.modules, "psarc2feedpak.convert", module)
    monkeypatch.setattr(feedpak, "missing", lambda: [])
    return calls


def test_converts_once_and_reuses_the_result(tmp_path, monkeypatch):
    calls = fake_converter(monkeypatch, ["manifest.yaml", "stems/full.ogg"])
    psarc = tmp_path / "song_p.psarc"
    psarc.write_bytes(b"PSAR")

    first = feedpak.to_feedpak(psarc)

    assert first == [tmp_path / "song_p.feedpaks" / "Artist - Title.feedpak"]
    assert feedpak.to_feedpak(psarc) == first
    assert calls == [psarc]


def test_song_without_audio_fails_and_leaves_nothing(tmp_path, monkeypatch):
    fake_converter(monkeypatch, ["manifest.yaml"])
    psarc = tmp_path / "song_p.psarc"
    psarc.write_bytes(b"PSAR")

    with pytest.raises(feedpak.ConvertError, match="No audio"):
        feedpak.to_feedpak(psarc)

    assert list(tmp_path.iterdir()) == [psarc]


def test_missing_tools_are_named(tmp_path, monkeypatch):
    monkeypatch.setattr(feedpak, "missing", lambda: ["vgmstream-cli"])

    with pytest.raises(feedpak.ConvertError, match="vgmstream-cli"):
        feedpak.to_feedpak(tmp_path / "song_p.psarc")

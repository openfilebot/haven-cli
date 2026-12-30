"""Turn downloaded PSARC files into feedpak packages before they are published.

Players open feedpak without any keys. The conversion is psarc2feedpak's; its
Wwise audio needs ``vgmstream-cli`` and ``ffmpeg`` on PATH.
"""

from __future__ import annotations

import importlib.util
import shutil
import tempfile
import zipfile
from pathlib import Path

_TOOLS = ("vgmstream-cli", "ffmpeg")


class ConvertError(RuntimeError):
    pass


def missing() -> list[str]:
    """What has to be installed before anything can be converted."""
    gone = [tool for tool in _TOOLS if not shutil.which(tool)]
    if importlib.util.find_spec("psarc2feedpak") is None:
        gone.append("psarc2feedpak (pip install 'haven-cli[guitar]')")
    return gone


def to_feedpak(psarc: Path) -> list[Path]:
    """Return the feedpaks of one PSARC, converting it the first time only.

    A compilation yields one package per song. A finished result is reused, so
    a retried run publishes the same bytes.
    """
    target = psarc.with_name(psarc.stem + ".feedpaks")
    if done := sorted(target.glob("*.feedpak")):
        return done
    gone = missing()
    if gone:
        raise ConvertError(f"Cannot convert to feedpak; missing: {', '.join(gone)}")
    from psarc2feedpak.convert import convert

    with tempfile.TemporaryDirectory(dir=psarc.parent, prefix=".convert-") as work:
        built = Path(work) / "out"
        built.mkdir()
        try:
            written = [Path(p) for p in convert(psarc, out_dir=built, log=lambda _: None)]
            for package in written:
                with zipfile.ZipFile(package) as archive:
                    # psarc2feedpak only warns when a song has no audio.
                    if "stems/full.ogg" not in archive.namelist():
                        raise ConvertError(f"No audio in {psarc.name}")
        except ConvertError:
            raise
        except Exception as exc:  # a damaged archive can fail in many ways
            raise ConvertError(f"Could not convert {psarc.name}: {exc}") from exc
        shutil.rmtree(target, ignore_errors=True)
        built.replace(target)
    return sorted(target.glob("*.feedpak"))

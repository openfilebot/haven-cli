"""Native Haven integration tests for the Ignition catalog plugin."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

from typer.testing import CliRunner

from haven_cli.plugins.builtin.ignition_catalog import IgnitionCatalogPlugin
from haven_cli.plugins.builtin.ignition_catalog.core import Store
from haven_cli.plugins.manager import PluginManager


def test_manager_registers_builtin_and_resolves_haven_config(tmp_path: Path) -> None:
    db = tmp_path / "catalog.db"
    with Store(db):
        pass
    settings = {
        "db": str(db),
        "download_enabled": False,
    }
    manager = PluginManager(
        config={"plugins": {"plugin_settings": {"IgnitionCatalogPlugin": settings}}}
    )

    plugin = manager.get_plugin("IgnitionCatalogPlugin")

    assert isinstance(plugin, IgnitionCatalogPlugin)
    assert plugin._settings() == settings
    assert plugin.validate_config() == []


def test_settings_resolution_accepts_plugin_config_and_direct_settings(
    tmp_path: Path,
) -> None:
    db = tmp_path / "catalog.db"
    with Store(db):
        pass
    settings = {"db": str(db), "download_enabled": False}

    wrapped = IgnitionCatalogPlugin(
        {"plugins": SimpleNamespace(plugin_settings={"IgnitionCatalogPlugin": settings})}
    )
    direct = IgnitionCatalogPlugin(settings)

    assert wrapped._settings() == settings
    assert direct._settings() == settings


def test_other_plugin_settings_are_not_returned_as_ignition_settings() -> None:
    plugin = IgnitionCatalogPlugin(
        {"plugins": {"plugin_settings": {"OtherPlugin": {"db": "other.db"}}}}
    )

    assert plugin._settings() == {}


def test_guitar_feed_cli_passes_unknown_options_to_plugin(tmp_path: Path) -> None:
    from haven_cli.main import app

    result = CliRunner().invoke(
        app,
        ["guitar-feed", "download-resume", "--download-dir", str(tmp_path)],
    )

    assert result.exit_code == 0, result.output
    assert "nothing was stopped" in result.output


def test_guitar_feed_help_uses_plugin_parser() -> None:
    from haven_cli.main import app

    result = CliRunner().invoke(app, ["guitar-feed", "--help"])

    assert result.exit_code == 0, result.output
    assert "haven guitar-feed" in result.output
    assert "download-resume" in result.output

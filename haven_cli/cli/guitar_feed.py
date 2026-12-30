"""CLI passthrough for Ignition catalog maintenance commands."""

from __future__ import annotations

import typer


def guitar_feed_command(ctx: typer.Context) -> None:
    """Inspect the Ignition feed, download one CDLC, or resume downloads."""
    from haven_cli.plugins.builtin.ignition_catalog.__main__ import main

    raise typer.Exit(code=main(list(ctx.args)))

"""Ignition CDLC catalog discovery and riffgrep download plugin."""

from .catalog import CatalogPage, IgnitionCatalogSource, parse_catalog_page
from .core import (
    ARKIV_GROUP,
    GUITAR_SCHEMA,
    ChampionshipPage,
    ChampionshipSong,
    FeedAccessError,
    FeedError,
    FeedItem,
    FeedParseError,
    HttpClient,
    IgnitionChampionshipSource,
    RSPlaylistClient,
    RSPlaylistItem,
    RSPlaylistSearchResult,
    SitemapEntry,
    Store,
    build_arkiv_draft,
    parse_championship_page,
    parse_sitemap,
)
from .plugin import IgnitionCatalogPlugin

__all__ = [
    "ARKIV_GROUP",
    "GUITAR_SCHEMA",
    "CatalogPage",
    "ChampionshipPage",
    "ChampionshipSong",
    "FeedAccessError",
    "FeedError",
    "FeedItem",
    "FeedParseError",
    "HttpClient",
    "IgnitionCatalogPlugin",
    "IgnitionCatalogSource",
    "IgnitionChampionshipSource",
    "RSPlaylistClient",
    "RSPlaylistItem",
    "RSPlaylistSearchResult",
    "SitemapEntry",
    "Store",
    "build_arkiv_draft",
    "parse_catalog_page",
    "parse_championship_page",
    "parse_sitemap",
]

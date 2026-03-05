# Changelog

## [Unreleased]

### Added

- Post-search filter framework: configurable product filtering between search and download
- Built-in `sample_interval` filter: temporally subsample high-cadence collections to one product per N-hour bucket (e.g. MTG FCI every 10 min → one per 3 h)
- User-defined filters via `module:factory` syntax in YAML config, or `register()` API for programmatic use
- `PostSearchFilterFn` type alias and `register()` function exported from the top-level package
- `PostSearchFilterConfig` dataclass in `models.py`
- `filters.py` module with extensible registry and `build_filter()` function
- `docs/filters.md` — full documentation for the post-search filter system
- `.readthedocs.yaml` — Read the Docs v2 configuration for hosted documentation

## [1.0.0] - 2025-02-08

### Added

- Declarative YAML job configuration with environment variable interpolation
- Async parallel downloads with configurable concurrency
- Byte-range resume for interrupted downloads
- Exponential backoff retry for transient errors
- Per-product download timeout (default 300s)
- Disk space warning before download starts
- MD5 verification against EUMETSAT metadata
- Session management with deterministic session IDs and automatic resume
- Live session detection for open-ended date ranges
- Stale download recovery (DOWNLOADING -> PENDING on restart)
- Date bisection for >10,000 results (API limit workaround)
- Post-processing pipeline with pluggable `module:function` hooks
- SQLite state tracking (WAL mode, thread-safe)
- Rich terminal output with progress bars and tables
- CLI commands: `info`, `search`, `download`, `run`
- Sphinx documentation with Mermaid architecture diagrams
- MIT license

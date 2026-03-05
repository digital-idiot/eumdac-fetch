# eumdac-fetch: Bulk EUMETSAT Data Downloader

## Overview

CLI tool for bulk downloading EUMETSAT satellite data products using the EUMDAC library. Supports YAML-driven job configs, async parallel downloads with resume/MD5, and a daemon mode with producer-consumer pipeline. Supports a generic post-processing hook for plugging in custom processing functions.

## Dependencies

- Python >= 3.14
- EUMDAC (conda), Click, PyYAML, Rich
- Dev: pytest, pytest-asyncio, ruff

## Environment

Use `pixi` for environment management. Prefer conda packages over pypi.

```bash
pixi install
pixi run -e dev test
pixi run -e dev lint
```

## Key EUMDAC API Notes

- Product size is in **KB** (multiply by 1000 for bytes)
- `SearchResults.total_results` makes single API call (c=0), cached
- SearchResults is a lazy generator; pages fetched on-demand
- `collection.search_options` reveals available filter params per collection
- >10k results requires date bisection (API limit per query)

## Architecture

- `models.py` -- dataclasses for all config and state; `PostProcessorFn` type alias
- `config.py` -- YAML loading with `${ENV_VAR}` interpolation
- `auth.py` -- token creation from credentials
- `search.py` -- full filter search, >10k handling via date bisection
- `downloader.py` -- async parallel downloads, resume via byte-range, MD5
- `pipeline.py` -- asyncio producer-consumer daemon with optional post-processing hook
- `state.py` -- SQLite per-product status tracking
- `cli.py` -- Click CLI entry point

## Post-Processing Hook

The pipeline accepts a `PostProcessorFn` callable with signature `(Path, str) -> None` (download_path, product_id). Pass it via:

- **Python API**: `Pipeline(token, config, post_processor=my_func)`
- **CLI**: `eumdac-fetch run -c job.yaml --post-processor mymodule:my_func`

If `post_process.enabled` is True in YAML but no callable is provided, the pipeline logs a warning and downloads only.

## Testing

```bash
pixi run -e dev test
```

Use pytest with mocked eumdac objects. Tests in `tests/` directory.

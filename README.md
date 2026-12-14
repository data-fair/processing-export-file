# <img alt="Data FAIR logo" src="https://cdn.jsdelivr.net/gh/data-fair/data-fair@master/ui/public/assets/logo.svg" width="30"> @data-fair/processing-export-file

[data-fair/processings](https://github.com/data-fair/processings) plugin that exports dataset lines into one or several files attached as dataset metadata attachments. Supports 7 output formats: CSV, Parquet, XLSX, GeoJSON, PMTiles, Shapefile, GeoPackage.

## Features

- **Multi-format** — generates several formats at once from a single pass (csv, parquet, xlsx, geojson, pmtiles, shp, gpkg).
- **Filters** — restricts the export to a subset of lines with `in`, `interval` or `out` filters (translated into a `qs` query via `filters2qs`).
- **Column selection** — exports every non-calculated column by default, or a user-defined subset.
- **Geographic support** — automatically detects the `latitude`, `longitude`, `geometry` or `latLon` concepts and generates geographic formats through an intermediate OGR VRT layer. PMTiles is built from the resulting GeoJSON with tippecanoe, which thins dense low zooms evenly instead of dropping whole tile areas.
- **Configurable PMTiles** — the maximum zoom, the maximum tile size and the simplification are adjustable. When a tile exceeds the size limit, features are dropped from its densest areas and a warning is logged with tuning advice.
- **Streamed pagination** — reads the dataset in pages of 10 000 lines with proper backpressure, no full in-memory buffering.
  Pages are fetched as `format=compact-json`: data-fair throttles `/lines` on the bytes it sends, and compact-json names the columns once instead of on every line while keeping the JSON types (objects included). A data-fair without compact-json answers the plain JSON envelope, which is read as well.
- **Compressed Parquet** — columns are compressed with ZSTD (about 5 times smaller).
- **Attachment upload** — uploads each produced file on `/metadata-attachments` and patches the dataset attachments.
- **Graceful stop** — aborts cleanly between two pages when the platform requests a stop.

## System requirements

Geographic formats rely on external binaries:

| Format | Required binaries |
| --- | --- |
| `geojson`, `shp`, `gpkg` | `ogr2ogr` (package `gdal-bin` on Debian/Ubuntu) |
| `pmtiles` | `tippecanoe` (≥ 1.36) and `ogr2ogr` with PMTiles write support (`gdal-bin`, tested with GDAL 3.10) |

If a geographic format is requested without the matching binary available, the plugin emits an explicit error log.

The `csv`, `parquet` and `xlsx` formats do not require any external binary.

## Configuration

### Tab `Dataset`

| Field | Description |
| --- | --- |
| `dataset` | Source dataset to export |

### Tab `Parameters`

| Field | Description |
| --- | --- |
| `fields` | Columns to include (all non-calculated columns by default) |
| `format` | One or several formats among csv/parquet/xlsx/geojson/pmtiles/shp/gpkg |
| `pmtilesMaxZoom` | Highest zoom level of the PMTiles file, 0–16 (default 14, pmtiles format only) |
| `pmtilesMaxTileSize` | Maximum PMTiles tile size in KB, 100–10240 (default 500, pmtiles format only). Above it, the least important features are dropped from the densest areas |
| `pmtilesSimplification` | Simplification multiplier for polygon outlines, 0–10 (default 1, pmtiles format only); only low zooms are simplified |
| `filename` | Output file name without extension (default `export`) |
| `label` | Attachment label (default `Export`) |
| `filters` | Optional filters (restrict to values, value range, exclude values) |

## Development

```bash
nvm use            # Node 24
npm install
npm run build-types
npm run lint
npm run test
```

Tests are **100% local** thanks to [`nock`](https://github.com/nock/nock) which simulates a data-fair instance. Geographic tests (`test-it/run-geo.test.ts`) are automatically skipped when `ogr2ogr` or `tippecanoe` are missing.

To run against a real instance, duplicate `config/default.mjs` as `config/local-test.mjs` (gitignored) with a real `dataFairUrl` + `dataFairAPIKey`.

## Release

Publishing is handled automatically by CI: the plugin is pushed to the data-fair registry (`@data-fair/registry`), not to the public npm registry — there is no manual `npm publish`. A push to `main`/`master` publishes to the staging registry; pushing a `v*` tag publishes to production:

```bash
npm version minor       # version bump + v* tag
git push --follow-tags  # CI publishes to the production registry
```

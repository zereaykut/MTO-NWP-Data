# MTO-NWP-Data

**MTO-NWP-Data** is a modular Python tool to download and post-process Numerical Weather Prediction (NWP) GRIB2 data from major global and regional meteorological centers.

## Features

* **Multi-Model Support:** Unified access to **NOAA (GFS / GEFS / GFS-Wave / NAM / HRRR)**, **ECMWF (IFS / AIFS / WAM)**, **DWD (ICON-EU / ICON-Global)**, and **Météo-France (ARPEGE)**.
* **Resilient & Fast Downloads:** Shared HTTP retry/backoff session, atomic `.part` writes (no corrupted partial files), concurrent downloads (`ThreadPoolExecutor`), and streaming `.bz2` decompression for ICON.
* **Bandwidth Optimization:**
  * **GFS:** Supports NOMADS (`filter_gfs_0p25.pl` bbox/variable subsetting), AWS S3 archive, and `.idx` HTTP byte-range downloads.
  * **ECMWF:** Supports `.index` JSON-lines HTTP byte-range parameter filtering.
* **Smart Run Detection:** Estimates the latest available synoptic run and optionally verifies publication via `HEAD`/`Range` probing with automatic cycle fallback (`verify_run=True` / `--verify-run`).
* **Post-Processing (`xarray` + `cfgrib` + `netCDF4` + `pandas`):** Convert GRIB2 files into compressed NetCDF4 (with optional spatial `bbox` subsetting) or extract point forecast time series to CSV.
* **Unified CLI & TOML Pipelines:** Run ad-hoc commands or declarative multi-model pipelines via `uv run mto-nwp`.

## Installation (`uv`)

This project is managed exclusively with [uv](https://docs.astral.sh/uv/).

```bash
# Install all runtime and dev dependencies (including jupyterlab & pytest)
uv sync
```

## CLI Usage

```bash
# Download latest GFS 0.25° up to +12h with server verification
uv run mto-nwp download gfs --domain gfs025 --max-hour 12 --verify-run

# Download specific ECMWF IFS parameters via .index byte-range requests
uv run mto-nwp download ecmwf --domain ifs025 --max-hour 12 --variables 2t 10u 10v msl

# Download ICON-EU variables concurrently
uv run mto-nwp download icon --domain icon-eu --variables t_2m u_10m v_10m tot_prec pmsl --steps 0 1 2 3

# Download ARPEGE Europe SP1 and HP1 packages
uv run mto-nwp download arpege --domain arpege_europe --packages SP1 HP1 --max-hour 24

# Convert downloaded GRIB2 files to NetCDF4 (with optional bbox: min_lon max_lon max_lat min_lat)
uv run mto-nwp convert weather_data/gfs/*.pgrb2.0p25.f* --to-netcdf output.nc --bbox 25 46 43 35

# Extract a point forecast time series to CSV
uv run mto-nwp extract-point weather_data/gfs/*.pgrb2.0p25.f* --lat 41.01 --lon 28.97 --out istanbul.csv

# Run a declarative TOML pipeline
uv run mto-nwp run-config pipeline.toml
```

### Example `pipeline.toml`

```toml
output_dir = "weather_data"
max_workers = 4
verify_run = true

[[jobs]]
model = "gfs"
domain = "gfs025"
max_forecast_hour = 12
variables = ["TMP:2 m above ground", "UGRD:10 m above ground", "VGRD:10 m above ground"]
bbox = [25.0, 46.0, 43.0, 35.0]

[[jobs]]
model = "ecmwf"
domain = "ifs025"
max_forecast_hour = 12
variables = ["2t", "10u", "10v", "msl"]
```

## Running Examples & Tests

```bash
# Run the demo script
uv run python app.py

# Run the unit test suite
uv run pytest -v
```

## Directory Structure

```text
MTO-NWP-Data/
├── app.py                        # Multi-model demonstration script
├── main.py                       # CLI entry-point wrapper
├── pyproject.toml                # Project metadata, dependencies, and uv configuration
├── uv.lock                       # Locked dependency graph
├── README.md                     # Project documentation
├── src/
│   ├── __init__.py
│   ├── cli.py                    # Unified CLI (mto-nwp)
│   ├── config.py                 # TOML pipeline loader & runner
│   ├── logger.py                 # Non-side-effect logging configuration
│   ├── processing.py             # GRIB2 -> NetCDF4 & point timeseries utilities
│   └── components/
│       ├── __init__.py
│       ├── base.py               # Shared BaseDownloader (retries, atomic writes, concurrency)
│       ├── grib_index.py         # NOAA .idx and ECMWF .index byte-range parsers
│       ├── arpege.py             # Météo-France ARPEGE downloader
│       ├── arpage.py             # Backwards-compatible alias for arpege.py
│       ├── ecmwf.py              # ECMWF Open Data downloader
│       ├── gfs.py                # NOAA GFS/GEFS/Wave/NAM/HRRR downloader
│       └── icon.py               # DWD ICON-EU / ICON-Global downloader
└── tests/
    ├── test_models.py            # Downloader & resilience unit tests
    └── test_processing_and_cli.py# Index parsing, NetCDF4/CSV processing, config & CLI tests
```

# MTO-NWP-Data

**MTO-NWP-Data** is a modular Python CLI and library for downloading and post-processing Numerical Weather Prediction (NWP) and reanalysis datasets from major global and regional meteorological centers.

## Supported Providers & Models

Run `uv run mto-nwp list-models` at any time to inspect the full list of supported models:

| Provider | CLI Key | Supported Domains / Models | Format |
| :--- | :--- | :--- | :--- |
| **NOAA (NOMADS & AWS S3)** | `gfs` / `noaa` | `gfs025`, `gfs050`, `gfs100`, `gfs013`, `gfs025_ens`, `gfs05_ens`, `gfswave025`, `gfswave016`, `gfswave025_ens`, `gdas025`, `aigfs`, `graphcastgfs`, `nbm_conus`, `nbm_ak`, `nbm_hi`, `nbm_pr`, `nam_conus`, `rap_conus`, `hrrr_conus`, `hrrr_conus_15min`, `rrfs_conus`, `rrfs_ak`, `rrfs_hi` | GRIB2 |
| **ECMWF Open Data** | `ecmwf` | `ifs025`, `ifs025_ensemble`, `ifs04`, `ifs04_ensemble`, `aifs025_single`, `aifs025_ensemble`, `wam025`, `wam025_ensemble` | GRIB2 |
| **DWD Open Data** | `icon` / `dwd` | `icon-eu`, `icon`, `icon-d2`, `icon-eu-eps`, `icon-d2-eps`, `gwam`, `ewam` | GRIB2 (`.bz2` stream) |
| **Météo-France** | `arpege` / `arome` / `meteofrance` | `arpege_europe`, `arpege_world`, `arome_france_001`, `arome_france_0025` | GRIB2 |
| **ECCC (MSC Datamart)** | `eccc` | `gdps`, `rdps`, `hrdps`, `hrdps_north`, `geps` | GRIB2 |
| **MET Norway (THREDDS)** | `metno` | `meps`, `meps_archive`, `arome_arctic`, `arome_arctic_archive` | NetCDF4 (`fileServer` / `ncss`) |
| **JMA (RISH Archive)** | `jma` | `gsm`, `msm` | GRIB2 |
| **BOM (Australia)** | `bom` | `access_g` (Open-Meteo JSON or authenticated official URLs) | JSON / GRIB2 / NetCDF |
| **Copernicus CDS** | `era5` | `era5_single`, `era5_pressure`, `era5_land` (requires `~/.cdsapirc`) | NetCDF4 / GRIB |

## Features

* **Pure CLI-First Architecture:** Operate everything through `uv run mto-nwp` (download, list models, run TOML pipelines, convert GRIB2 to NetCDF4, extract point time series).
* **Resilient & Concurrent Downloads:** HTTP retry/backoff session, atomic `.part` writes (prevents corrupted partial files), `ThreadPoolExecutor` concurrency, and streaming `.bz2` decompression for DWD datasets.
* **Bandwidth Optimization:**
  * **NOAA GFS:** NOMADS `filter_gfs_*.pl` bounding-box & variable filtering, AWS S3 archive fallback, and `.idx` HTTP byte-range subsetting.
  * **ECMWF:** `.index` JSON-lines HTTP byte-range parameter filtering.
  * **MET Norway:** THREDDS NetCDF Subset Service (`ncss`) variable & `bbox` filtering.
* **Smart Run Detection:** Estimates the latest synoptic run and optionally verifies publication via `HEAD`/`Range` probing with automatic cycle fallback (`--verify-run`).
* **Post-Processing (`xarray` + `cfgrib` + `netCDF4` + `pandas`):** Combine GRIB2 files into compressed NetCDF4 (with `bbox` subsetting) or extract point forecast time series to CSV.

## Installation (`uv`)

This project is managed exclusively with [uv](https://docs.astral.sh/uv/).

```bash
# Install all runtime and dev dependencies (including cdsapi, jupyterlab, pytest)
uv sync
```

## CLI Usage

```bash
# List all supported providers and domains
uv run mto-nwp list-models

# NOAA GFS 0.25° with server verification and .idx variable subsetting
uv run mto-nwp download gfs --domain gfs025 --max-hour 12 --variables "TMP:2 m above ground" "UGRD:10 m above ground" --verify-run

# NOAA AIGFS or GraphCastGFS
uv run mto-nwp download gfs --domain aigfs --max-hour 24
uv run mto-nwp download gfs --domain graphcastgfs --max-hour 24 --aws

# ECMWF IFS / AIFS parameters via .index byte-range requests
uv run mto-nwp download ecmwf --domain ifs025 --max-hour 12 --variables 2t 10u 10v msl

# DWD ICON-D2 / GWAM wave model
uv run mto-nwp download icon --domain icon-d2 --variables t_2m tot_prec --steps 0 1 2 3
uv run mto-nwp download icon --domain gwam --variables mwd shww --steps 0 3 6

# Météo-France ARPEGE or AROME
uv run mto-nwp download arpege --domain arpege_europe --packages SP1 HP1 --max-hour 24
uv run mto-nwp download arome --domain arome_france_001 --max-hour 6

# ECCC GDPS / HRDPS
uv run mto-nwp download eccc --domain gdps --variables AirTemp:AGL-2m Precip:Sfc --max-hour 12

# MET Norway MEPS with NCSS spatial & variable subsetting
uv run mto-nwp download metno --domain meps --variables air_temperature_2m --bbox 5 12 62 58

# JMA MSM / GSM
uv run mto-nwp download jma --domain msm --level-group Lsurf --max-hour 15

# BOM ACCESS-G (via Open-Meteo endpoint)
uv run mto-nwp download bom --domain access_g --lat -33.87 --lon 151.21 --forecast-days 5

# Copernicus ERA5 (requires ~/.cdsapirc credentials)
uv run mto-nwp download era5 --domain era5_single --dates 2025-01-01 --bbox 25 46 43 35

# Convert downloaded GRIB2 files to NetCDF4 (bbox: min_lon max_lon max_lat min_lat)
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

[[jobs]]
model = "eccc"
domain = "gdps"
max_forecast_hour = 12
variables = ["AirTemp:AGL-2m", "WindSpeed:AGL-10m"]
```

## Running Tests

```bash
uv run pytest -v
```

## Directory Structure

```text
MTO-NWP-Data/
├── pyproject.toml                   # Project metadata, dependencies, CLI script, and uv config
├── uv.lock                          # Locked dependency graph
├── README.md                        # Project documentation
├── src/
│   ├── __init__.py
│   ├── cli.py                       # Unified CLI (mto-nwp)
│   ├── config.py                    # TOML pipeline loader & unified job executor
│   ├── logger.py                    # Non-side-effect logging configuration
│   ├── processing.py                # GRIB2 -> NetCDF4 & point timeseries utilities
│   └── components/
│       ├── __init__.py
│       ├── base.py                  # Shared BaseDownloader (retries, atomic writes, concurrency)
│       ├── grib_index.py            # NOAA .idx and ECMWF .index byte-range parsers
│       ├── arpege.py                # Météo-France ARPEGE & AROME downloader
│       ├── arpage.py                # Backwards-compatible alias for arpege.py
│       ├── bom.py                   # BOM ACCESS-G downloader (Open-Meteo & subscriber)
│       ├── eccc.py                  # ECCC MSC Datamart downloader (GDPS/RDPS/HRDPS/GEPS)
│       ├── ecmwf.py                 # ECMWF Open Data downloader (IFS/AIFS/WAM)
│       ├── era5.py                  # Copernicus ERA5 downloader (cdsapi)
│       ├── gfs.py                   # NOAA downloader (GFS/GEFS/Wave/GDAS/AIGFS/GraphCast/NBM/NAM/RAP/HRRR/RRFS)
│       ├── icon.py                  # DWD downloader (ICON/ICON-EU/ICON-D2/EPS/GWAM/EWAM)
│       ├── jma.py                   # JMA GSM & MSM downloader (RISH archive)
│       └── metno.py                 # MET Norway MEPS & AROME-Arctic downloader (THREDDS)
└── tests/
    ├── test_models.py               # Provider URL, resilience & validation unit tests
    └── test_processing_and_cli.py   # Index parsing, NetCDF4/CSV processing, config & CLI tests
```

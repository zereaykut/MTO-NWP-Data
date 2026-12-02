"""Command-line interface for MTO-NWP-Data."""

from __future__ import annotations

import argparse
import datetime as dt
import logging
from pathlib import Path
from typing import Dict, List, Optional, Sequence

from src.components.arpege import DOMAINS as METEOFRANCE_DOMAINS
from src.components.bom import BOM_DOMAINS
from src.components.eccc import ECCC_DOMAINS
from src.components.ecmwf import EcmwfDomain
from src.components.era5 import ERA5_DATASETS
from src.components.gfs import DOMAINS as NOAA_DOMAINS
from src.components.icon import ICON_DOMAINS
from src.components.jma import JMA_DOMAINS
from src.components.metno import METNO_DOMAINS
from src.config import JobConfig, PipelineConfig, execute_job, run_pipeline
from src.logger import configure_logging, get_logger
from src.processing import extract_point_timeseries, grib_to_netcdf, resolve_netcdf_output_path

logger = get_logger()

SUPPORTED_MODELS = (
    "gfs",
    "noaa",
    "ecmwf",
    "icon",
    "dwd",
    "arpege",
    "arome",
    "meteofrance",
    "eccc",
    "metno",
    "jma",
    "bom",
    "era5",
)


def get_model_catalog() -> Dict[str, List[str]]:
    """Return a catalog mapping each provider key to its supported domains."""
    return {
        "gfs / noaa": list(NOAA_DOMAINS),
        "ecmwf": list(EcmwfDomain.CONFIG.keys()),
        "icon / dwd": list(ICON_DOMAINS.keys()),
        "arpege / arome / meteofrance": list(METEOFRANCE_DOMAINS.keys()),
        "eccc": list(ECCC_DOMAINS.keys()),
        "metno": list(METNO_DOMAINS.keys()),
        "jma": list(JMA_DOMAINS.keys()),
        "bom": list(BOM_DOMAINS.keys()),
        "era5": list(ERA5_DATASETS.keys()),
    }


def _parse_run_arg(value: Optional[str]) -> Optional[dt.datetime]:
    if value is None:
        return None
    parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=dt.timezone.utc)
    return parsed.astimezone(dt.timezone.utc)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="mto-nwp",
        description="Unified NWP & Reanalysis downloader and post-processor CLI.",
    )
    parser.add_argument("--log-dir", type=Path, default=Path("./logs"), help="Directory for log files.")
    parser.add_argument("--no-log-file", action="store_true", help="Disable writing logs to disk.")
    parser.add_argument("-v", "--verbose", action="store_true", help="Enable debug logging.")

    subparsers = parser.add_subparsers(dest="command", required=True)

    # list-models subcommand
    subparsers.add_parser("list-models", help="List all supported providers and model domains.")

    # download subcommand
    dl = subparsers.add_parser("download", help="Download NWP or reanalysis data for a model.")
    dl.add_argument("model", choices=SUPPORTED_MODELS, help="Model provider.")
    dl.add_argument("--domain", type=str, default=None, help="Provider domain (run 'mto-nwp list-models' to see all).")
    dl.add_argument("--output-dir", type=Path, default=None, help="Output directory (defaults to weather_data/<model>).")
    dl.add_argument("--run", type=str, default=None, help="UTC run time in ISO-8601 format (e.g. 2026-12-02T00:00Z).")
    dl.add_argument("--max-hour", type=int, default=None, help="Maximum forecast hour/step.")
    dl.add_argument("--variables", nargs="+", default=None, help="Variables/parameters to select.")
    dl.add_argument("--steps", nargs="+", type=int, default=None, help="Explicit forecast steps (ICON, ECCC, JMA).")
    dl.add_argument("--packages", nargs="+", default=None, help="Météo-France ARPEGE/AROME packages (e.g. SP1 HP1).")
    dl.add_argument("--members", nargs="+", type=int, default=None, help="Ensemble member indices (NOAA GEFS).")
    dl.add_argument("--bbox", nargs=4, type=float, metavar=("MIN_LON", "MAX_LON", "MAX_LAT", "MIN_LAT"), default=None, help="Bounding box for NOMADS GFS, MET Norway NCSS, or ERA5.")
    dl.add_argument("--aws", action="store_true", help="Force AWS S3 archive source (NOAA).")
    dl.add_argument("--level-type", type=str, default="single-level", help="DWD ICON level type (default: single-level).")
    dl.add_argument("--level", type=int, default=None, help="Optional DWD ICON vertical level.")
    dl.add_argument("--level-group", type=str, default=None, help="Optional level group (NOAA AIGFS/RRFS/NBM or JMA MSM).")
    dl.add_argument("--lat", type=float, default=None, help="Target latitude (BOM Open-Meteo).")
    dl.add_argument("--lon", type=float, default=None, help="Target longitude (BOM Open-Meteo).")
    dl.add_argument("--forecast-days", type=int, default=7, help="Forecast days (BOM Open-Meteo, default: 7).")
    dl.add_argument("--source", type=str, default="open-meteo", help="Source backend (BOM: open-meteo or bom_official).")
    dl.add_argument("--dates", nargs="+", default=None, help="ISO dates YYYY-MM-DD (ERA5).")
    dl.add_argument("--hours", nargs="+", default=None, help="Hours HH:MM (ERA5).")
    dl.add_argument("--pressure-levels", nargs="+", default=None, help="Pressure levels in hPa (ERA5 pressure).")
    dl.add_argument("--data-format", choices=["netcdf", "grib"], default="netcdf", help="Output format for ERA5 (default: netcdf).")
    dl.add_argument("--netcdf", action="store_true", help="Convert downloaded data to a model-named, timestamped NetCDF4 file.")
    dl.add_argument("--netcdf-dir", type=Path, default=None, help="Directory for auto-named NetCDF4 output (implies --netcdf).")
    dl.add_argument("--to-netcdf", type=Path, default=None, help="Explicit NetCDF4 file path or directory for auto-named output.")
    dl.add_argument("--workers", type=int, default=4, help="Concurrent download workers (default: 4).")
    dl.add_argument("--overwrite", action="store_true", help="Overwrite existing files.")
    dl.add_argument("--verify-run", action="store_true", help="Probe server with HEAD to confirm latest run availability.")

    # run-config subcommand
    rc = subparsers.add_parser("run-config", help="Execute a TOML pipeline configuration file.")
    rc.add_argument("config_path", type=Path, help="Path to TOML configuration file.")

    # convert subcommand
    cv = subparsers.add_parser("convert", help="Convert GRIB2/NetCDF files into a spatially & temporally aligned NetCDF4 file.")
    cv.add_argument("inputs", nargs="+", type=Path, help="Input GRIB2 or NetCDF file paths.")
    cv.add_argument("--to-netcdf", type=Path, default=None, help="Output NetCDF4 file path or directory.")
    cv.add_argument("--out-dir", type=Path, default=None, help="Directory for auto-named NetCDF4 output when --model is set.")
    cv.add_argument("--model", type=str, default=None, help="Model name used for cross-platform timestamped naming (e.g. icon, gfs, ecmwf).")
    cv.add_argument("--domain", type=str, default=None, help="Optional model domain included in auto-generated filename (e.g. icon-eu, gfs025).")
    cv.add_argument("--bbox", nargs=4, type=float, metavar=("MIN_LON", "MAX_LON", "MAX_LAT", "MIN_LAT"), default=None, help="Optional spatial subset.")

    # extract-point subcommand
    ep = subparsers.add_parser("extract-point", help="Extract a point forecast time series to CSV.")
    ep.add_argument("inputs", nargs="+", type=Path, help="Input GRIB2 file paths.")
    ep.add_argument("--lat", type=float, required=True, help="Target latitude.")
    ep.add_argument("--lon", type=float, required=True, help="Target longitude.")
    ep.add_argument("--out", type=Path, required=True, help="Output CSV path.")
    ep.add_argument("--variables", nargs="+", default=None, help="Optional variable names to keep.")

    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    configure_logging(
        level=logging.DEBUG if args.verbose else logging.INFO,
        log_dir=None if args.no_log_file else args.log_dir,
        to_file=not args.no_log_file,
    )

    if args.command == "list-models":
        catalog = get_model_catalog()
        for provider, domains in catalog.items():
            print(f"{provider}: {', '.join(domains)}")
        return 0

    if args.command == "download":
        defaults = PipelineConfig(max_workers=args.workers, verify_run=args.verify_run)
        job = JobConfig(
            model=args.model,
            domain=args.domain,
            output_dir=args.output_dir,
            run=_parse_run_arg(args.run),
            max_forecast_hour=args.max_hour,
            variables=args.variables,
            steps=args.steps,
            packages=args.packages,
            members=args.members,
            use_aws=args.aws,
            bbox=tuple(args.bbox) if args.bbox else None,
            level_type=args.level_type,
            level=args.level,
            level_group=args.level_group,
            lat=args.lat,
            lon=args.lon,
            forecast_days=args.forecast_days,
            source=args.source,
            dates=args.dates,
            hours=args.hours,
            pressure_levels=args.pressure_levels,
            data_format=args.data_format,
            overwrite=args.overwrite,
            verify_run=args.verify_run,
            max_workers=args.workers,
            to_netcdf=args.to_netcdf,
            save_netcdf=args.netcdf,
            netcdf_dir=args.netcdf_dir,
        )
        summary = execute_job(job, defaults)
        logger.info(
            f"Completed: {len(summary.downloaded)} downloaded, "
            f"{len(summary.skipped)} skipped, {len(summary.failed)} failed."
        )
        return 0 if summary.ok else 1

    if args.command == "run-config":
        summaries = run_pipeline(args.config_path)
        return 0 if all(s.ok for s in summaries) else 1

    if args.command == "convert":
        if args.to_netcdf is None and args.model is None:
            parser.error("convert requires either --to-netcdf or --model")
        bbox = tuple(args.bbox) if args.bbox else None
        if args.model is not None:
            out_path = resolve_netcdf_output_path(
                target=args.to_netcdf if args.to_netcdf is not None else args.out_dir,
                model=args.model,
                domain=args.domain,
                default_dir=args.out_dir or Path("weather_data") / args.model,
            )
            grib_to_netcdf(args.inputs, out_path, bbox=bbox, model=args.model, domain=args.domain)
        else:
            grib_to_netcdf(args.inputs, args.to_netcdf, bbox=bbox)
        return 0

    if args.command == "extract-point":
        df = extract_point_timeseries(args.inputs, lat=args.lat, lon=args.lon, variables=args.variables)
        args.out.parent.mkdir(parents=True, exist_ok=True)
        df.to_csv(args.out, index=False)
        logger.info(f"Wrote point timeseries CSV: {args.out}")
        return 0

    return 1


if __name__ == "__main__":
    raise SystemExit(main())

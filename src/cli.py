"""Command-line interface for MTO-NWP-Data."""

from __future__ import annotations

import argparse
import datetime as dt
import logging
from pathlib import Path
from typing import List, Optional, Sequence

from src.components.arpege import ARPEGEDownloader
from src.components.ecmwf import ECMWFDownloader
from src.components.gfs import GFSDownloader
from src.components.icon import ICONDownloader
from src.config import run_pipeline
from src.logger import configure_logging, get_logger
from src.processing import extract_point_timeseries, grib_to_netcdf

logger = get_logger()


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
        description="Unified NWP GRIB2 downloader and post-processor (GFS, ECMWF, ICON, ARPEGE).",
    )
    parser.add_argument("--log-dir", type=Path, default=Path("./logs"), help="Directory for log files.")
    parser.add_argument("--no-log-file", action="store_true", help="Disable writing logs to disk.")
    parser.add_argument("-v", "--verbose", action="store_true", help="Enable debug logging.")

    subparsers = parser.add_subparsers(dest="command", required=True)

    # download subcommand
    dl = subparsers.add_parser("download", help="Download NWP GRIB2 data for a model.")
    dl.add_argument("model", choices=["gfs", "ecmwf", "icon", "arpege"], help="NWP model provider.")
    dl.add_argument("--domain", type=str, default=None, help="Model domain (e.g. gfs025, ifs025, icon-eu, arpege_world).")
    dl.add_argument("--output-dir", type=Path, default=None, help="Output directory (defaults to weather_data/<model>).")
    dl.add_argument("--run", type=str, default=None, help="UTC run time in ISO-8601 format (e.g. 2026-04-02T00:00Z).")
    dl.add_argument("--max-hour", type=int, default=None, help="Maximum forecast hour/step.")
    dl.add_argument("--variables", nargs="+", default=None, help="Variables to select (ICON names, GFS .idx patterns, or ECMWF params).")
    dl.add_argument("--steps", nargs="+", type=int, default=None, help="Explicit forecast steps (used by ICON).")
    dl.add_argument("--packages", nargs="+", default=["SP1"], help="ARPEGE packages (default: SP1).")
    dl.add_argument("--members", nargs="+", type=int, default=None, help="Ensemble member indices (GFS/GEFS).")
    dl.add_argument("--bbox", nargs=4, type=float, metavar=("MIN_LON", "MAX_LON", "MAX_LAT", "MIN_LAT"), default=None, help="Bounding box for NOMADS GFS subsetting.")
    dl.add_argument("--aws", action="store_true", help="Force AWS S3 archive source (GFS).")
    dl.add_argument("--level-type", type=str, default="single-level", help="ICON level type (default: single-level).")
    dl.add_argument("--level", type=int, default=None, help="Optional ICON vertical level.")
    dl.add_argument("--workers", type=int, default=4, help="Concurrent download workers (default: 4).")
    dl.add_argument("--overwrite", action="store_true", help="Overwrite existing files.")
    dl.add_argument("--verify-run", action="store_true", help="Probe server with HEAD to confirm latest run availability.")

    # run-config subcommand
    rc = subparsers.add_parser("run-config", help="Execute a TOML pipeline configuration file.")
    rc.add_argument("config_path", type=Path, help="Path to TOML configuration file.")

    # convert subcommand
    cv = subparsers.add_parser("convert", help="Convert GRIB2 files into compressed NetCDF4.")
    cv.add_argument("inputs", nargs="+", type=Path, help="Input GRIB2 file paths.")
    cv.add_argument("--to-netcdf", type=Path, required=True, help="Output NetCDF4 file path.")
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

    if args.command == "download":
        out_dir = args.output_dir or (Path("weather_data") / args.model)
        run_dt = _parse_run_arg(args.run)
        bbox = tuple(args.bbox) if args.bbox else None

        if args.model == "gfs":
            dl_gfs = GFSDownloader(domain=args.domain or "gfs025", output_dir=out_dir, max_workers=args.workers)
            summary = dl_gfs.download(
                run=run_dt,
                max_forecast_hour=args.max_hour,
                use_aws=args.aws,
                members=args.members,
                variables=args.variables,
                bbox=bbox,
                overwrite=args.overwrite,
                verify_run=args.verify_run,
            )
        elif args.model == "ecmwf":
            dl_ec = ECMWFDownloader(domain=args.domain or "ifs025", output_dir=out_dir, max_workers=args.workers)
            summary = dl_ec.download(
                run=run_dt,
                max_forecast_hour=args.max_hour,
                variables=args.variables,
                overwrite=args.overwrite,
                verify_run=args.verify_run,
            )
        elif args.model == "icon":
            dl_ic = ICONDownloader(output_dir=out_dir, domain=args.domain or "icon-eu", max_workers=args.workers)
            variables = args.variables or ["t_2m", "u_10m", "v_10m", "tot_prec", "pmsl"]
            steps = args.steps if args.steps is not None else [0, 1, 2, 3]
            summary = dl_ic.download(
                variables=variables,
                steps=steps,
                run=run_dt,
                level_type=args.level_type,
                level=args.level,
                overwrite=args.overwrite,
                verify_run=args.verify_run,
            )
        else:
            dl_ar = ARPEGEDownloader(domain=args.domain or "arpege_world", output_dir=out_dir, max_workers=args.workers)
            summary = dl_ar.download(
                run=run_dt,
                max_forecast_hour=args.max_hour,
                packages=args.packages,
                overwrite=args.overwrite,
                verify_run=args.verify_run,
            )

        logger.info(
            f"Completed: {len(summary.downloaded)} downloaded, "
            f"{len(summary.skipped)} skipped, {len(summary.failed)} failed."
        )
        return 0 if summary.ok else 1

    if args.command == "run-config":
        summaries = run_pipeline(args.config_path)
        all_ok = all(s.ok for s in summaries)
        return 0 if all_ok else 1

    if args.command == "convert":
        bbox = tuple(args.bbox) if args.bbox else None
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

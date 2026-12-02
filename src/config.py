"""TOML configuration loader and unified job execution engine."""

from __future__ import annotations

from dataclasses import dataclass, field
import datetime as dt
from pathlib import Path
import tomllib
from typing import Any, Dict, List, Optional, Tuple

from src.components.arpege import ARPEGEDownloader
from src.components.base import DownloadSummary
from src.components.bom import BOMDownloader
from src.components.eccc import ECCCDownloader
from src.components.ecmwf import ECMWFDownloader
from src.components.era5 import ERA5Downloader
from src.components.gfs import GFSDownloader
from src.components.icon import ICON_DOMAINS, ICONDownloader
from src.components.jma import JMADownloader
from src.components.metno import MetNoDownloader
from src.logger import get_logger
from src.processing import grib_to_netcdf, resolve_netcdf_output_path

logger = get_logger()

BBox = Tuple[float, float, float, float]


@dataclass
class JobConfig:
    """Configuration for a single NWP or reanalysis download job."""

    model: str
    domain: Optional[str] = None
    output_dir: Optional[Path] = None
    run: Optional[dt.datetime] = None
    max_forecast_hour: Optional[int] = None
    variables: Optional[List[str]] = None
    steps: Optional[List[int]] = None
    packages: Optional[List[str]] = None
    members: Optional[List[int]] = None
    use_aws: bool = False
    bbox: Optional[BBox] = None
    level_type: str = "single-level"
    level: Optional[int] = None
    level_group: Optional[str] = None
    lat: Optional[float] = None
    lon: Optional[float] = None
    forecast_days: int = 7
    source: str = "open-meteo"
    dates: Optional[List[str]] = None
    hours: Optional[List[str]] = None
    pressure_levels: Optional[List[str]] = None
    data_format: str = "netcdf"
    overwrite: bool = False
    verify_run: Optional[bool] = None
    max_workers: Optional[int] = None
    to_netcdf: Optional[Path] = None
    save_netcdf: bool = False
    netcdf_dir: Optional[Path] = None


@dataclass
class PipelineConfig:
    """Top-level pipeline configuration parsed from a TOML file."""

    output_dir: Path = Path("weather_data")
    max_workers: int = 4
    verify_run: bool = False
    jobs: List[JobConfig] = field(default_factory=list)


def _parse_bbox(raw_bbox: Any) -> Optional[BBox]:
    if raw_bbox is None:
        return None
    if not isinstance(raw_bbox, (list, tuple)) or len(raw_bbox) != 4:
        raise ValueError(f"bbox must be [min_lon, max_lon, max_lat, min_lat], got: {raw_bbox}")
    return (float(raw_bbox[0]), float(raw_bbox[1]), float(raw_bbox[2]), float(raw_bbox[3]))


def _parse_run(raw_run: Any) -> Optional[dt.datetime]:
    if raw_run is None:
        return None
    if isinstance(raw_run, dt.datetime):
        return raw_run if raw_run.tzinfo else raw_run.replace(tzinfo=dt.timezone.utc)
    parsed = dt.datetime.fromisoformat(str(raw_run).replace("Z", "+00:00"))
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=dt.timezone.utc)


def load_config(config_path: Path | str) -> PipelineConfig:
    """Load and validate a TOML pipeline configuration file."""
    path = Path(config_path)
    with open(path, "rb") as handle:
        raw: Dict[str, Any] = tomllib.load(handle)

    base_out = Path(raw.get("output_dir", "weather_data"))
    default_workers = int(raw.get("max_workers", 4))
    default_verify = bool(raw.get("verify_run", False))

    jobs: List[JobConfig] = []
    for item in raw.get("jobs", []):
        if "model" not in item:
            raise ValueError("Each [[jobs]] entry must define a 'model' field")
        jobs.append(
            JobConfig(
                model=str(item["model"]).lower(),
                domain=item.get("domain"),
                output_dir=Path(item["output_dir"]) if item.get("output_dir") else None,
                run=_parse_run(item.get("run")),
                max_forecast_hour=item.get("max_forecast_hour"),
                variables=item.get("variables"),
                steps=item.get("steps"),
                packages=item.get("packages"),
                members=item.get("members"),
                use_aws=bool(item.get("use_aws", False)),
                bbox=_parse_bbox(item.get("bbox")),
                level_type=str(item.get("level_type", "single-level")),
                level=item.get("level"),
                level_group=item.get("level_group"),
                lat=item.get("lat"),
                lon=item.get("lon"),
                forecast_days=int(item.get("forecast_days", 7)),
                source=str(item.get("source", "open-meteo")),
                dates=item.get("dates"),
                hours=item.get("hours"),
                pressure_levels=[str(p) for p in item["pressure_levels"]] if item.get("pressure_levels") else None,
                data_format=str(item.get("data_format", "netcdf")),
                overwrite=bool(item.get("overwrite", False)),
                verify_run=item.get("verify_run"),
                max_workers=item.get("max_workers"),
                to_netcdf=Path(item["to_netcdf"]) if item.get("to_netcdf") else None,
                save_netcdf=bool(item.get("save_netcdf", False)),
                netcdf_dir=Path(item["netcdf_dir"]) if item.get("netcdf_dir") else None,
            )
        )

    return PipelineConfig(
        output_dir=base_out,
        max_workers=default_workers,
        verify_run=default_verify,
        jobs=jobs,
    )


def _effective_domain(model: str, domain: Optional[str]) -> Optional[str]:
    if domain:
        return domain
    defaults_map = {
        "gfs": "gfs025",
        "noaa": "gfs025",
        "ecmwf": "ifs025",
        "icon": "icon-eu",
        "dwd": "icon-eu",
        "arpege": "arpege_world",
        "arome": "arome_france_0025",
        "meteofrance": "arpege_world",
        "eccc": "gdps",
        "metno": "meps",
        "jma": "gsm",
        "bom": "access_g",
        "era5": "era5_single",
    }
    return defaults_map.get(model)


def execute_job(job: JobConfig, defaults: PipelineConfig) -> DownloadSummary:
    """Execute a single download job and optional model-aware NetCDF conversion."""
    model = job.model.lower()
    domain = _effective_domain(model, job.domain)
    target_dir = job.output_dir or (defaults.output_dir / model)
    workers = job.max_workers if job.max_workers is not None else defaults.max_workers
    verify = job.verify_run if job.verify_run is not None else defaults.verify_run

    if model in ("gfs", "noaa"):
        summary = GFSDownloader(
            domain=domain or "gfs025",
            output_dir=target_dir,
            max_workers=workers,
        ).download(
            run=job.run,
            max_forecast_hour=job.max_forecast_hour,
            use_aws=job.use_aws,
            members=job.members,
            variables=job.variables,
            bbox=job.bbox,
            level_group=job.level_group,
            overwrite=job.overwrite,
            verify_run=verify,
        )
    elif model == "ecmwf":
        summary = ECMWFDownloader(
            domain=domain or "ifs025",
            output_dir=target_dir,
            max_workers=workers,
        ).download(
            run=job.run,
            max_forecast_hour=job.max_forecast_hour,
            variables=job.variables,
            overwrite=job.overwrite,
            verify_run=verify,
        )
    elif model in ("icon", "dwd"):
        icon_domain = domain or "icon-eu"
        is_wave = ICON_DOMAINS.get(icon_domain, {}).get("kind") == "wave"
        default_vars = ["mwd", "shww"] if is_wave else ["t_2m", "u_10m", "v_10m", "tot_prec", "pmsl"]
        summary = ICONDownloader(
            output_dir=target_dir,
            domain=icon_domain,
            max_workers=workers,
        ).download(
            variables=job.variables or default_vars,
            steps=job.steps if job.steps is not None else [0, 1, 2, 3],
            run=job.run,
            level_type=job.level_type,
            level=job.level,
            overwrite=job.overwrite,
            verify_run=verify,
        )
    elif model in ("arpege", "arome", "meteofrance"):
        summary = ARPEGEDownloader(
            domain=domain or "arpege_world",
            output_dir=target_dir,
            max_workers=workers,
        ).download(
            run=job.run,
            max_forecast_hour=job.max_forecast_hour,
            packages=job.packages,
            overwrite=job.overwrite,
            verify_run=verify,
        )
    elif model == "eccc":
        summary = ECCCDownloader(
            domain=domain or "gdps",
            output_dir=target_dir,
            max_workers=workers,
        ).download(
            run=job.run,
            max_forecast_hour=job.max_forecast_hour,
            variables=job.variables,
            steps=job.steps,
            overwrite=job.overwrite,
            verify_run=verify,
        )
    elif model == "metno":
        summary = MetNoDownloader(
            domain=domain or "meps",
            output_dir=target_dir,
            max_workers=workers,
        ).download(
            run=job.run,
            variables=job.variables,
            bbox=job.bbox,
            overwrite=job.overwrite,
            verify_run=verify,
        )
    elif model == "jma":
        summary = JMADownloader(
            domain=domain or "gsm",
            output_dir=target_dir,
            max_workers=workers,
        ).download(
            run=job.run,
            max_forecast_hour=job.max_forecast_hour,
            steps=job.steps,
            level_group=job.level_group,
            overwrite=job.overwrite,
            verify_run=verify,
        )
    elif model == "bom":
        summary = BOMDownloader(
            domain=domain or "access_g",
            output_dir=target_dir,
            source=job.source,
            max_workers=workers,
        ).download(
            lat=-33.8688 if job.lat is None else job.lat,
            lon=151.2093 if job.lon is None else job.lon,
            variables=job.variables,
            forecast_days=job.forecast_days,
            run=job.run,
            overwrite=job.overwrite,
        )
    elif model == "era5":
        summary = ERA5Downloader(
            domain=domain or "era5_single",
            output_dir=target_dir,
        ).download(
            run=job.run,
            dates=job.dates,
            hours=job.hours,
            variables=job.variables,
            pressure_levels=job.pressure_levels,
            bbox=job.bbox,
            data_format=job.data_format,
            overwrite=job.overwrite,
        )
    else:
        raise ValueError(f"Unsupported model: {job.model}")

    should_export_nc = job.save_netcdf or job.netcdf_dir is not None or job.to_netcdf is not None
    if should_export_nc:
        gridded_files = [
            p for p in (summary.downloaded + summary.skipped)
            if p.suffix.lower() != ".json"
        ]
        if gridded_files:
            nc_target = resolve_netcdf_output_path(
                target=job.to_netcdf if job.to_netcdf is not None else job.netcdf_dir,
                model=model,
                domain=domain,
                default_dir=target_dir,
            )
            grib_to_netcdf(
                gridded_files,
                nc_target,
                bbox=job.bbox,
                model=model,
                domain=domain,
            )
        else:
            logger.warning(f"Skipping NetCDF conversion for {job.model}: no gridded files available.")

    return summary


def run_pipeline(config_path: Path | str) -> List[DownloadSummary]:
    """Load a TOML config file and run all configured jobs."""
    cfg = load_config(config_path)
    return [execute_job(job, cfg) for job in cfg.jobs]

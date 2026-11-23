"""TOML configuration loader and batch pipeline runner."""

from __future__ import annotations

from dataclasses import dataclass, field
import datetime as dt
from pathlib import Path
import tomllib
from typing import Any, Dict, List, Optional, Tuple

from src.components.arpege import ARPEGEDownloader
from src.components.base import DownloadSummary
from src.components.ecmwf import ECMWFDownloader
from src.components.gfs import GFSDownloader
from src.components.icon import ICONDownloader
from src.logger import get_logger
from src.processing import grib_to_netcdf

logger = get_logger()

BBox = Tuple[float, float, float, float]


@dataclass
class JobConfig:
    """Configuration for a single NWP download job."""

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
    overwrite: bool = False
    verify_run: Optional[bool] = None
    max_workers: Optional[int] = None
    to_netcdf: Optional[Path] = None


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
    if not isinstance(raw_bbox, list) or len(raw_bbox) != 4:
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
                overwrite=bool(item.get("overwrite", False)),
                verify_run=item.get("verify_run"),
                max_workers=item.get("max_workers"),
                to_netcdf=Path(item["to_netcdf"]) if item.get("to_netcdf") else None,
            )
        )

    return PipelineConfig(
        output_dir=base_out,
        max_workers=default_workers,
        verify_run=default_verify,
        jobs=jobs,
    )


def execute_job(job: JobConfig, defaults: PipelineConfig) -> DownloadSummary:
    """Execute a single configured download job and optional NetCDF conversion."""
    target_dir = job.output_dir or (defaults.output_dir / job.model)
    workers = job.max_workers if job.max_workers is not None else defaults.max_workers
    verify = job.verify_run if job.verify_run is not None else defaults.verify_run

    if job.model == "gfs":
        downloader = GFSDownloader(domain=job.domain or "gfs025", output_dir=target_dir, max_workers=workers)
        summary = downloader.download(
            run=job.run,
            max_forecast_hour=job.max_forecast_hour,
            use_aws=job.use_aws,
            members=job.members,
            variables=job.variables,
            bbox=job.bbox,
            overwrite=job.overwrite,
            verify_run=verify,
        )
    elif job.model == "ecmwf":
        downloader_ec = ECMWFDownloader(
            domain=job.domain or "ifs025",
            output_dir=target_dir,
            max_workers=workers,
        )
        summary = downloader_ec.download(
            run=job.run,
            max_forecast_hour=job.max_forecast_hour,
            variables=job.variables,
            overwrite=job.overwrite,
            verify_run=verify,
        )
    elif job.model == "icon":
        downloader_ic = ICONDownloader(
            output_dir=target_dir,
            domain=job.domain or "icon-eu",
            max_workers=workers,
        )
        summary = downloader_ic.download(
            variables=job.variables or ["t_2m", "u_10m", "v_10m", "tot_prec", "pmsl"],
            steps=job.steps if job.steps is not None else [0, 1, 2, 3],
            run=job.run,
            level_type=job.level_type,
            level=job.level,
            overwrite=job.overwrite,
            verify_run=verify,
        )
    elif job.model == "arpege":
        downloader_ar = ARPEGEDownloader(
            domain=job.domain or "arpege_world",
            output_dir=target_dir,
            max_workers=workers,
        )
        summary = downloader_ar.download(
            run=job.run,
            max_forecast_hour=job.max_forecast_hour,
            packages=tuple(job.packages) if job.packages else ("SP1",),
            overwrite=job.overwrite,
            verify_run=verify,
        )
    else:
        raise ValueError(f"Unsupported model in config: {job.model}")

    if job.to_netcdf is not None:
        grib_files = summary.downloaded + summary.skipped
        if grib_files:
            grib_to_netcdf(grib_files, job.to_netcdf, bbox=job.bbox)
        else:
            logger.warning(f"Skipping NetCDF conversion for {job.model}: no GRIB2 files available.")

    return summary


def run_pipeline(config_path: Path | str) -> List[DownloadSummary]:
    """Load a TOML config file and run all configured jobs."""
    cfg = load_config(config_path)
    return [execute_job(job, cfg) for job in cfg.jobs]

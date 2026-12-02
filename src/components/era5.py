#!/usr/bin/env python3
"""Copernicus Climate Data Store (CDS) ERA5 / ERA5-Land reanalysis downloader component."""

from __future__ import annotations

import datetime as dt
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

import cdsapi

from src.components.base import DownloadSummary, ensure_utc
from src.logger import get_logger

logger = get_logger()

BBox = Tuple[float, float, float, float]  # (min_lon, max_lon, max_lat, min_lat)

ERA5_DATASETS: Dict[str, str] = {
    "era5_single": "reanalysis-era5-single-levels",
    "era5_pressure": "reanalysis-era5-pressure-levels",
    "era5_land": "reanalysis-era5-land",
}

DEFAULT_ERA5_VARIABLES = (
    "2m_temperature",
    "10m_u_component_of_wind",
    "10m_v_component_of_wind",
    "mean_sea_level_pressure",
    "total_precipitation",
)


class ERA5Downloader:
    """
    Downloader for Copernicus ERA5 reanalysis datasets via ``cdsapi``.

    Requires CDS API credentials in ``~/.cdsapirc`` or ``CDSAPI_URL`` / ``CDSAPI_KEY`` env vars.
    """

    def __init__(
        self,
        domain: str = "era5_single",
        output_dir: Path | str = Path("weather_data/era5"),
        url: Optional[str] = None,
        key: Optional[str] = None,
    ) -> None:
        if domain not in ERA5_DATASETS:
            raise ValueError(f"Unknown ERA5 domain: {domain}. Valid options: {list(ERA5_DATASETS.keys())}")
        self.domain = domain
        self.dataset_name = ERA5_DATASETS[domain]
        self.output_dir = Path(output_dir)
        self.url = url
        self.key = key

    def _create_client(self) -> cdsapi.Client:
        kwargs: Dict[str, Any] = {}
        if self.url:
            kwargs["url"] = self.url
        if self.key:
            kwargs["key"] = self.key
        return cdsapi.Client(**kwargs)

    def build_request(
        self,
        run: Optional[dt.datetime] = None,
        dates: Optional[Sequence[str]] = None,
        hours: Optional[Sequence[str]] = None,
        variables: Optional[Sequence[str]] = None,
        pressure_levels: Optional[Sequence[str | int]] = None,
        bbox: Optional[BBox] = None,
        data_format: str = "netcdf",
    ) -> Dict[str, Any]:
        """Build a CDS API request dictionary for ERA5."""
        if data_format not in ("netcdf", "grib"):
            raise ValueError(f"Unsupported ERA5 data_format: {data_format}. Expected 'netcdf' or 'grib'.")

        if dates:
            parsed_dates = [dt.date.fromisoformat(d) for d in dates]
        elif run is not None:
            parsed_dates = [ensure_utc(run).date()]
        else:
            # ERA5 typically lags ~5 days behind real time
            parsed_dates = [(dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=6)).date()]

        years = sorted({f"{d.year:04d}" for d in parsed_dates})
        months = sorted({f"{d.month:02d}" for d in parsed_dates})
        days = sorted({f"{d.day:02d}" for d in parsed_dates})

        if hours:
            times = [h if ":" in h else f"{int(h):02d}:00" for h in hours]
        elif run is not None and not dates:
            times = [f"{ensure_utc(run).hour:02d}:00"]
        else:
            times = ["00:00", "06:00", "12:00", "18:00"]

        target_vars = list(variables) if variables else list(DEFAULT_ERA5_VARIABLES)

        request: Dict[str, Any] = {
            "variable": target_vars,
            "year": years,
            "month": months,
            "day": days,
            "time": times,
            "data_format": data_format,
        }
        if self.domain in ("era5_single", "era5_pressure"):
            request["product_type"] = ["reanalysis"]

        if self.domain == "era5_pressure":
            levels = [str(lvl) for lvl in (pressure_levels or ["850", "500"])]
            request["pressure_level"] = levels

        if bbox is not None:
            min_lon, max_lon, max_lat, min_lat = bbox
            # CDS area order: [North, West, South, East]
            request["area"] = [max_lat, min_lon, min_lat, max_lon]

        return request

    def download(
        self,
        run: Optional[dt.datetime] = None,
        dates: Optional[Sequence[str]] = None,
        hours: Optional[Sequence[str]] = None,
        variables: Optional[Sequence[str]] = None,
        pressure_levels: Optional[Sequence[str | int]] = None,
        bbox: Optional[BBox] = None,
        data_format: str = "netcdf",
        output_filename: Optional[str] = None,
        overwrite: bool = False,
    ) -> DownloadSummary:
        """Submit an ERA5 request via ``cdsapi`` and download the resulting NetCDF/GRIB file."""
        self.output_dir.mkdir(parents=True, exist_ok=True)
        summary = DownloadSummary()

        request = self.build_request(
            run=run,
            dates=dates,
            hours=hours,
            variables=variables,
            pressure_levels=pressure_levels,
            bbox=bbox,
            data_format=data_format,
        )

        ext = "nc" if data_format == "netcdf" else "grib"
        if output_filename:
            fname = output_filename
        else:
            tag = "_".join(request["year"] + request["month"] + request["day"][:1])
            fname = f"{self.domain}_{tag}.{ext}"

        out_path = self.output_dir / fname
        if not overwrite and out_path.exists() and out_path.stat().st_size > 0:
            logger.info(f"[SKIP] {out_path.name} already exists.")
            summary.skipped.append(out_path)
            return summary

        tmp_path = out_path.with_name(f"{out_path.name}.part")
        if tmp_path.exists():
            tmp_path.unlink()

        logger.info(f"[DOWN] Requesting {self.dataset_name} -> {out_path.name}")
        try:
            client = self._create_client()
            client.retrieve(self.dataset_name, request, str(tmp_path))
            tmp_path.replace(out_path)
            summary.downloaded.append(out_path)
        except Exception as exc:
            tmp_path.unlink(missing_ok=True)
            logger.error(f"[ERR] ERA5 download failed for {self.dataset_name}: {exc}")
            summary.failed.append((self.dataset_name, str(exc)))

        return summary

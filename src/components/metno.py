#!/usr/bin/env python3
"""MET Norway THREDDS downloader component (MEPS and AROME-Arctic NetCDF)."""

from __future__ import annotations

import datetime as dt
from pathlib import Path
from typing import Dict, Optional, Sequence, Tuple
from urllib.parse import urlencode

from src.components.base import BaseDownloader, DownloadSummary, DownloadTask, ensure_utc, floor_to_hours
from src.logger import get_logger

logger = get_logger()

BBox = Tuple[float, float, float, float]  # (min_lon, max_lon, max_lat, min_lat)

METNO_DOMAINS: Dict[str, dict] = {
    "meps": {
        "kind": "latest",
        "dataset_path": "mepslatest/meps_lagged_6_h_latest_2_5km_latest.nc",
        "cycle_hours": 6,
    },
    "meps_archive": {
        "kind": "archive",
        "base_path": "meps25epsarchive",
        "filename_template": "meps_lagged_6_h_subset_2_5km_{ymd}T{hh}Z.nc",
        "cycle_hours": 6,
    },
    "arome_arctic": {
        "kind": "latest",
        "dataset_path": "aromearcticlatest/arome_arctic_extracted_2_5km_latest.nc",
        "cycle_hours": 3,
    },
    "arome_arctic_archive": {
        "kind": "archive",
        "base_path": "aromearcticarchive",
        "filename_template": "arome_arctic_extracted_2_5km_{ymd}T{hh}Z.nc",
        "cycle_hours": 3,
    },
}


class MetNoDownloader(BaseDownloader):
    """Downloader for MET Norway MEPS and AROME-Arctic NetCDF datasets on thredds.met.no."""

    THREDDS_ROOT = "https://thredds.met.no/thredds"

    def __init__(
        self,
        domain: str = "meps",
        output_dir: Path | str = Path("weather_data/metno"),
        timeout: float = 60.0,
        max_retries: int = 3,
        max_workers: int = 2,
    ) -> None:
        if domain not in METNO_DOMAINS:
            raise ValueError(f"Unknown MET Norway domain: {domain}. Valid options: {list(METNO_DOMAINS.keys())}")
        super().__init__(
            output_dir=output_dir,
            timeout=timeout,
            max_retries=max_retries,
            max_workers=max_workers,
        )
        self.domain = domain

    def detect_latest_run(
        self,
        now: Optional[dt.datetime] = None,
        verify: bool = False,
    ) -> dt.datetime:
        """Estimate the latest MET Norway cycle and optionally probe THREDDS availability."""
        interval = METNO_DOMAINS[self.domain]["cycle_hours"]
        now_utc = ensure_utc(now) if now is not None else dt.datetime.now(dt.timezone.utc)
        latest = floor_to_hours(now_utc - dt.timedelta(hours=3), interval)
        if not verify:
            return latest

        candidates = [latest - dt.timedelta(hours=interval * i) for i in range(3)]
        return self._probe_run_availability(
            candidates,
            lambda run_dt: self._build_url(run_dt),
        )

    def _dataset_relpath(self, run_dt: Optional[dt.datetime]) -> str:
        meta = METNO_DOMAINS[self.domain]
        if meta["kind"] == "latest":
            return meta["dataset_path"]

        if run_dt is None:
            run_dt = self.detect_latest_run()
        run_utc = ensure_utc(run_dt)
        ymd = run_utc.strftime("%Y%m%d")
        hh = f"{run_utc.hour:02d}"
        filename = meta["filename_template"].format(ymd=ymd, hh=hh)
        return f"{meta['base_path']}/{run_utc:%Y/%m/%d}/{filename}"

    def _build_url(
        self,
        run_dt: Optional[dt.datetime] = None,
        variables: Optional[Sequence[str]] = None,
        bbox: Optional[BBox] = None,
    ) -> str:
        relpath = self._dataset_relpath(run_dt)
        if variables or bbox:
            params: list[tuple[str, str]] = [("accept", "netcdf4")]
            if variables:
                for var in variables:
                    params.append(("var", var))
            if bbox is not None:
                min_lon, max_lon, max_lat, min_lat = bbox
                params.extend(
                    [
                        ("west", str(min_lon)),
                        ("east", str(max_lon)),
                        ("north", str(max_lat)),
                        ("south", str(min_lat)),
                    ]
                )
            return f"{self.THREDDS_ROOT}/ncss/grid/{relpath}?{urlencode(params)}"

        return f"{self.THREDDS_ROOT}/fileServer/{relpath}"

    def download(
        self,
        run: Optional[dt.datetime] = None,
        variables: Optional[Sequence[str]] = None,
        bbox: Optional[BBox] = None,
        overwrite: bool = False,
        verify_run: bool = False,
    ) -> DownloadSummary:
        """
        Download MET Norway NetCDF data via THREDDS ``fileServer`` or ``ncss`` subsetting.
        """
        meta = METNO_DOMAINS[self.domain]
        if run is None and meta["kind"] == "archive":
            run_dt: Optional[dt.datetime] = self.detect_latest_run(verify=verify_run)
        elif run is not None:
            run_dt = ensure_utc(run)
        else:
            run_dt = None

        url = self._build_url(run_dt, variables=variables, bbox=bbox)
        relpath = self._dataset_relpath(run_dt)
        base_name = relpath.split("/")[-1]
        if variables or bbox:
            base_name = base_name.replace(".nc", ".subset.nc")

        logger.info(f"Starting MET Norway ({self.domain}) download <- {url}")
        task = DownloadTask(url=url, output_path=self.output_dir / base_name)
        return self._execute_tasks([task], overwrite=overwrite, max_workers=1)

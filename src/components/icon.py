#!/usr/bin/env python3
"""DWD Open Data downloader component (ICON-EU, ICON-Global, ICON-D2, ICON-EPS, GWAM, EWAM)."""

from __future__ import annotations

import datetime as dt
from pathlib import Path
from typing import Dict, List, Optional, Sequence

from src.components.base import BaseDownloader, DownloadSummary, DownloadTask, ensure_utc, floor_to_hours
from src.logger import get_logger

logger = get_logger()

ICON_DOMAINS: Dict[str, dict] = {
    "icon-eu": {
        "base_url": "https://opendata.dwd.de/weather/nwp/icon-eu/grib",
        "prefix": "icon-eu_europe_regular-lat-lon",
        "var_case": "upper",
        "cycle_hours": 6,
        "kind": "nwp",
    },
    "icon": {
        "base_url": "https://opendata.dwd.de/weather/nwp/icon/grib",
        "prefix": "icon_global_icosahedral",
        "var_case": "upper",
        "cycle_hours": 6,
        "kind": "nwp",
    },
    "icon-d2": {
        "base_url": "https://opendata.dwd.de/weather/nwp/icon-d2/grib",
        "prefix": "icon-d2_germany_icosahedral",
        "var_case": "lower",
        "cycle_hours": 3,
        "kind": "nwp",
    },
    "icon-eu-eps": {
        "base_url": "https://opendata.dwd.de/weather/nwp/icon-eu-eps/grib",
        "prefix": "icon-eu-eps_europe_icosahedral",
        "var_case": "lower",
        "cycle_hours": 6,
        "kind": "nwp",
    },
    "icon-d2-eps": {
        "base_url": "https://opendata.dwd.de/weather/nwp/icon-d2-eps/grib",
        "prefix": "icon-d2-eps_germany_icosahedral",
        "var_case": "lower",
        "cycle_hours": 3,
        "kind": "nwp",
    },
    "gwam": {
        "base_url": "https://opendata.dwd.de/weather/maritime/wave_models/gwam/grib",
        "prefix": "GWAM",
        "var_case": "upper",
        "cycle_hours": 12,
        "kind": "wave",
    },
    "ewam": {
        "base_url": "https://opendata.dwd.de/weather/maritime/wave_models/ewam/grib",
        "prefix": "EWAM",
        "var_case": "upper",
        "cycle_hours": 12,
        "kind": "wave",
    },
}

# Kept for backwards compatibility
BASE_URL = ICON_DOMAINS["icon-eu"]["base_url"]


class ICONDownloader(BaseDownloader):
    """Downloader for DWD atmospheric (ICON) and maritime wave (GWAM/EWAM) compressed GRIB2 files."""

    def __init__(
        self,
        output_dir: Path | str,
        domain: str = "icon-eu",
        timeout: float = 30.0,
        max_retries: int = 3,
        max_workers: int = 4,
    ) -> None:
        if domain not in ICON_DOMAINS:
            raise ValueError(f"Unknown DWD/ICON domain: {domain}. Valid options: {list(ICON_DOMAINS.keys())}")
        super().__init__(
            output_dir=output_dir,
            timeout=timeout,
            max_retries=max_retries,
            max_workers=max_workers,
        )
        self.domain = domain
        meta = ICON_DOMAINS[domain]
        self.base_url: str = meta["base_url"]
        self.prefix: str = meta["prefix"]
        self.var_case: str = meta["var_case"]
        self.cycle_hours: int = meta["cycle_hours"]
        self.kind: str = meta["kind"]

    def _get_latest_run(self, now: Optional[dt.datetime] = None) -> dt.datetime:
        now_utc = ensure_utc(now) if now is not None else dt.datetime.now(dt.timezone.utc)
        buffer_hours = 2 if self.cycle_hours == 3 else 4
        return floor_to_hours(now_utc - dt.timedelta(hours=buffer_hours), self.cycle_hours)

    def detect_latest_run(
        self,
        now: Optional[dt.datetime] = None,
        verify: bool = False,
        probe_var: Optional[str] = None,
        probe_step: int = 0,
        level_type: str = "single-level",
        level: Optional[int] = None,
    ) -> dt.datetime:
        """Estimate the latest DWD run and optionally verify availability via HTTP HEAD."""
        latest = self._get_latest_run(now)
        if not verify:
            return latest

        default_var = "mwd" if self.kind == "wave" else "t_2m"
        var_name = probe_var or default_var
        candidates = [latest - dt.timedelta(hours=self.cycle_hours * i) for i in range(3)]
        return self._probe_run_availability(
            candidates,
            lambda run_dt: self._build_dwd_url(run_dt, var_name, probe_step, level_type, level),
        )

    def _build_dwd_url(
        self,
        run: dt.datetime,
        var: str,
        step: int,
        level_type: str = "single-level",
        level: Optional[int] = None,
    ) -> str:
        run_utc = ensure_utc(run)
        run_hour = f"{run_utc.hour:02d}"
        var_lower = var.lower()
        var_file = var.upper() if self.var_case == "upper" else var_lower
        date_run = run_utc.strftime("%Y%m%d%H")
        step_str = f"{step:03d}"

        if self.kind == "wave":
            filename = f"{self.prefix}_{var_file}_{date_run}_{step_str}.grib2.bz2"
        elif level is not None:
            filename = f"{self.prefix}_{level_type}_{date_run}_{step_str}_{level}_{var_file}.grib2.bz2"
        else:
            filename = f"{self.prefix}_{level_type}_{date_run}_{step_str}_{var_file}.grib2.bz2"

        return f"{self.base_url}/{run_hour}/{var_lower}/{filename}"

    def download(
        self,
        variables: Sequence[str],
        steps: Sequence[int],
        run: Optional[dt.datetime] = None,
        level_type: str = "single-level",
        level: Optional[int] = None,
        overwrite: bool = False,
        verify_run: bool = False,
        max_workers: Optional[int] = None,
    ) -> DownloadSummary:
        """Download and stream-decompress DWD GRIB2.bz2 files."""
        if not variables:
            raise ValueError("variables must contain at least one DWD variable name")
        if not steps:
            raise ValueError("steps must contain at least one forecast step")

        if run is None:
            run_dt = self.detect_latest_run(
                verify=verify_run,
                probe_var=variables[0],
                probe_step=steps[0],
                level_type=level_type,
                level=level,
            )
        else:
            run_dt = ensure_utc(run)

        logger.info(
            f"Starting DWD ({self.domain}) download for run: {run_dt.isoformat()}, "
            f"variables: {list(variables)}"
        )

        tasks: List[DownloadTask] = []
        for step in steps:
            for var in variables:
                url = self._build_dwd_url(run_dt, var, step, level_type, level)
                filename_bz2 = url.split("/")[-1]
                filename_grib = filename_bz2[:-4] if filename_bz2.endswith(".bz2") else filename_bz2
                tasks.append(
                    DownloadTask(
                        url=url,
                        output_path=self.output_dir / filename_grib,
                        decompress_bz2=True,
                    )
                )

        return self._execute_tasks(tasks, overwrite=overwrite, max_workers=max_workers)

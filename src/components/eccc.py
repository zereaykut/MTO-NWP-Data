#!/usr/bin/env python3
"""Environment and Climate Change Canada (ECCC / MSC Datamart) downloader component."""

from __future__ import annotations

import datetime as dt
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple

from src.components.base import BaseDownloader, DownloadSummary, DownloadTask, ensure_utc, floor_to_hours
from src.logger import get_logger

logger = get_logger()

ECCC_DOMAINS: Dict[str, dict] = {
    "gdps": {
        "path_prefix": "today/model_gdps/15km",
        "model_tag": "GDPS",
        "grid_tag": "LatLon0.15",
        "cycle_hours": 12,
        "step_hours": 3,
        "min_hour": 0,
        "max_hour": 240,
    },
    "rdps": {
        "path_prefix": "today/model_rdps/10km",
        "model_tag": "RDPS",
        "grid_tag": "RLatLon0.09",
        "cycle_hours": 6,
        "step_hours": 1,
        "min_hour": 0,
        "max_hour": 84,
    },
    "hrdps": {
        "path_prefix": "today/model_hrdps/continental/2.5km",
        "model_tag": "HRDPS",
        "grid_tag": "RLatLon0.0225",
        "cycle_hours": 6,
        "step_hours": 1,
        "min_hour": 1,
        "max_hour": 48,
    },
    "hrdps_north": {
        "path_prefix": "today/model_hrdps/north/3km",
        "model_tag": "HRDPS-North",
        "grid_tag": "RLatLon0.03",
        "cycle_hours": 12,
        "step_hours": 1,
        "min_hour": 0,
        "max_hour": 48,
    },
    "geps": {
        "path_prefix": "today/ensemble/geps/grib2/raw",
        "model_tag": "GEPS",
        "grid_tag": "LatLon0.5",
        "cycle_hours": 12,
        "step_hours": 3,
        "min_hour": 0,
        "max_hour": 384,
    },
}

DEFAULT_ECCC_VARIABLES = ("AirTemp:AGL-2m", "WindSpeed:AGL-10m", "Precip:Sfc")


def _parse_var_level(spec: str) -> Tuple[str, str]:
    if ":" in spec:
        var, level = spec.split(":", 1)
        return var.strip(), level.strip()
    return spec.strip(), "Sfc"


class ECCCDownloader(BaseDownloader):
    """Downloader for ECCC MSC Datamart GRIB2 datasets (GDPS, RDPS, HRDPS, GEPS)."""

    BASE_URL = "https://dd.weather.gc.ca"

    def __init__(
        self,
        domain: str = "gdps",
        output_dir: Path | str = Path("weather_data/eccc"),
        timeout: float = 30.0,
        max_retries: int = 3,
        max_workers: int = 4,
    ) -> None:
        if domain not in ECCC_DOMAINS:
            raise ValueError(f"Unknown ECCC domain: {domain}. Valid options: {list(ECCC_DOMAINS.keys())}")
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
        probe_var: str = "AirTemp:AGL-2m",
    ) -> dt.datetime:
        """Estimate the latest ECCC model cycle and optionally probe MSC Datamart."""
        meta = ECCC_DOMAINS[self.domain]
        interval = meta["cycle_hours"]
        now_utc = ensure_utc(now) if now is not None else dt.datetime.now(dt.timezone.utc)
        latest = floor_to_hours(now_utc - dt.timedelta(hours=4), interval)
        if not verify:
            return latest

        candidates = [latest - dt.timedelta(hours=interval * i) for i in range(3)]
        probe_step = meta["min_hour"]
        return self._probe_run_availability(
            candidates,
            lambda run_dt: self._build_url(run_dt, probe_step, probe_var),
        )

    def _forecast_hours(self) -> List[int]:
        meta = ECCC_DOMAINS[self.domain]
        return list(range(meta["min_hour"], meta["max_hour"] + 1, meta["step_hours"]))

    def _build_url(self, run_dt: dt.datetime, step: int, var_spec: str) -> str:
        run_utc = ensure_utc(run_dt)
        meta = ECCC_DOMAINS[self.domain]
        yyyymmdd = run_utc.strftime("%Y%m%d")
        hh = f"{run_utc.hour:02d}"
        hhh = f"{step:03d}"
        var_name, level_name = _parse_var_level(var_spec)

        filename = (
            f"{yyyymmdd}T{hh}Z_MSC_{meta['model_tag']}_{var_name}_{level_name}_"
            f"{meta['grid_tag']}_PT{hhh}H.grib2"
        )
        return f"{self.BASE_URL}/{meta['path_prefix']}/{hh}/{hhh}/{filename}"

    def download(
        self,
        run: Optional[dt.datetime] = None,
        max_forecast_hour: Optional[int] = None,
        variables: Optional[Sequence[str]] = None,
        steps: Optional[Sequence[int]] = None,
        overwrite: bool = False,
        verify_run: bool = False,
        max_workers: Optional[int] = None,
    ) -> DownloadSummary:
        """Download ECCC GRIB2 files for the requested variables (``Var:Level``) and steps."""
        target_vars = tuple(variables) if variables else DEFAULT_ECCC_VARIABLES
        run_dt = (
            self.detect_latest_run(verify=verify_run, probe_var=target_vars[0])
            if run is None
            else ensure_utc(run)
        )

        target_steps = list(steps) if steps is not None else self._forecast_hours()
        if max_forecast_hour is not None:
            target_steps = [s for s in target_steps if s <= max_forecast_hour]

        logger.info(
            f"Starting ECCC ({self.domain}) download for run: {run_dt.isoformat()}, "
            f"variables: {list(target_vars)}"
        )

        tasks: List[DownloadTask] = []
        for step in target_steps:
            for var_spec in target_vars:
                url = self._build_url(run_dt, step, var_spec)
                fname = url.split("/")[-1]
                tasks.append(DownloadTask(url=url, output_path=self.output_dir / fname))

        return self._execute_tasks(tasks, overwrite=overwrite, max_workers=max_workers)

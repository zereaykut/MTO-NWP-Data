#!/usr/bin/env python3
"""Météo-France ARPEGE & AROME Open Data downloader component."""

from __future__ import annotations

import datetime as dt
from pathlib import Path
from typing import Dict, List, Optional, Sequence

from src.components.base import BaseDownloader, DownloadSummary, DownloadTask, ensure_utc, floor_to_hours
from src.logger import get_logger

logger = get_logger()

DOMAINS: Dict[str, dict] = {
    "arpege_europe": {
        "family": "arpege",
        "grid_api": "0.1",
        "grid_res": "01",
        "default_packages": ("SP1",),
        "package_times": [
            "000H012H",
            "013H024H",
            "025H036H",
            "037H048H",
            "049H060H",
            "061H072H",
            "073H084H",
            "085H096H",
            "097H102H",
        ],
        "update_interval_hours": 6,
    },
    "arpege_world": {
        "family": "arpege",
        "grid_api": "0.25",
        "grid_res": "025",
        "default_packages": ("SP1",),
        "package_times": [
            "000H024H",
            "025H048H",
            "049H072H",
            "073H102H",
        ],
        "update_interval_hours": 6,
    },
    "arome_france_001": {
        "family": "arome",
        "grid_api": "0.01",
        "grid_res": "001",
        "default_packages": ("HP1",),
        "package_times": [f"{h:02d}H" for h in range(0, 52)],
        "update_interval_hours": 3,
    },
    "arome_france_0025": {
        "family": "arome",
        "grid_api": "0.025",
        "grid_res": "025",
        "default_packages": ("HP1",),
        "package_times": [
            "00H06H",
            "07H12H",
            "13H18H",
            "19H24H",
            "25H30H",
            "31H36H",
            "37H42H",
            "43H48H",
            "49H51H",
        ],
        "update_interval_hours": 3,
    },
}


class ARPEGEDownloader(BaseDownloader):
    """Downloader for Météo-France ARPEGE and AROME GRIB2 forecast packages."""

    BASE_URL = "https://object.data.gouv.fr/meteofrance-pnt/pnt"

    def __init__(
        self,
        domain: str,
        output_dir: Path | str,
        timeout: float = 30.0,
        max_retries: int = 3,
        max_workers: int = 4,
    ) -> None:
        if domain not in DOMAINS:
            raise ValueError(f"Unknown Météo-France domain: {domain}. Valid options: {list(DOMAINS.keys())}")
        super().__init__(
            output_dir=output_dir,
            timeout=timeout,
            max_retries=max_retries,
            max_workers=max_workers,
        )
        self.domain = domain

    def _guess_last_run(self, now: Optional[dt.datetime] = None) -> dt.datetime:
        info = DOMAINS[self.domain]
        interval = info["update_interval_hours"]
        now_utc = ensure_utc(now) if now is not None else dt.datetime.now(dt.timezone.utc)
        return floor_to_hours(now_utc - dt.timedelta(hours=2), interval)

    def detect_latest_run(
        self,
        now: Optional[dt.datetime] = None,
        verify: bool = False,
        package: Optional[str] = None,
    ) -> dt.datetime:
        """Estimate the latest ARPEGE/AROME cycle and optionally verify package availability."""
        latest = self._guess_last_run(now)
        if not verify:
            return latest

        info = DOMAINS[self.domain]
        interval = info["update_interval_hours"]
        pkg = package or info["default_packages"][0]
        first_pkg_time = info["package_times"][0]
        candidates = [latest - dt.timedelta(hours=interval * i) for i in range(3)]
        return self._probe_run_availability(
            candidates,
            lambda run_dt: self._build_gov_url(run_dt, pkg, first_pkg_time),
        )

    def _build_gov_url(self, run: dt.datetime, package: str, package_time: str) -> str:
        run_utc = ensure_utc(run)
        info = DOMAINS[self.domain]
        family = info["family"]
        grid_res = info["grid_res"]
        run_iso_short = run_utc.strftime("%Y-%m-%dT%H:%M")

        path = (
            f"{run_iso_short}:00Z/{family}/{grid_res}/{package}/"
            f"{family}__{grid_res}__{package}__{package_time}__{run_iso_short}:00Z.grib2"
        )
        return f"{self.BASE_URL}/{path}"

    def download(
        self,
        run: Optional[dt.datetime] = None,
        max_forecast_hour: Optional[int] = None,
        packages: Optional[Sequence[str]] = None,
        overwrite: bool = False,
        verify_run: bool = False,
        max_workers: Optional[int] = None,
    ) -> DownloadSummary:
        """Download ARPEGE/AROME GRIB2 package files up to `max_forecast_hour`."""
        info = DOMAINS[self.domain]
        target_packages = tuple(packages) if packages else tuple(info["default_packages"])
        if not target_packages:
            raise ValueError("packages must contain at least one package name (e.g. 'SP1', 'HP1')")

        run_dt = (
            self.detect_latest_run(verify=verify_run, package=target_packages[0])
            if run is None
            else ensure_utc(run)
        )

        logger.info(
            f"Starting Météo-France download for domain: {self.domain}, "
            f"run: {run_dt.isoformat()}, packages: {list(target_packages)}"
        )

        tasks: List[DownloadTask] = []

        for p_time in info["package_times"]:
            start_hour = int(p_time.split("H", 1)[0])
            if max_forecast_hour is not None and start_hour > max_forecast_hour:
                break

            for pkg in target_packages:
                url = self._build_gov_url(run_dt, pkg, p_time)
                fname = f"{self.domain}_{run_dt.strftime('%Y%m%d%H')}_{pkg}_{p_time}.grib2"
                tasks.append(
                    DownloadTask(
                        url=url,
                        output_path=self.output_dir / fname,
                    )
                )

        return self._execute_tasks(tasks, overwrite=overwrite, max_workers=max_workers)


MeteoFranceDownloader = ARPEGEDownloader

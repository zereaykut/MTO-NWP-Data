#!/usr/bin/env python3
"""ECMWF Open Data downloader component (IFS, AIFS, WAM)."""

from __future__ import annotations

import datetime as dt
from pathlib import Path
from typing import List, Optional, Sequence

from src.components.base import BaseDownloader, DownloadSummary, DownloadTask, ensure_utc, floor_to_hours
from src.logger import get_logger

logger = get_logger()


class EcmwfDomain:
    """Domain configuration and URL builder for ECMWF Open Data."""

    CONFIG = {
        "aifs025_single": ("aifs-single", "0p25", "oper", "AIFS Deterministic"),
        "aifs025_ensemble": ("aifs-ens", "0p25", "enfo", "AIFS Ensemble"),
        "ifs025": ("ifs", "0p25", "oper", "IFS Deterministic"),
        "ifs025_ensemble": ("ifs", "0p25", "enfo", "IFS Ensemble"),
        "ifs04": ("", "0p4-beta", "oper", "IFS 0.4deg Historical/Beta Deterministic"),
        "ifs04_ensemble": ("", "0p4-beta", "enfo", "IFS 0.4deg Historical/Beta Ensemble"),
        "wam025": ("ifs", "0p25", "wave", "IFS Wave Deterministic"),
        "wam025_ensemble": ("ifs", "0p25", "waef", "IFS Wave Ensemble"),
    }

    def __init__(self, name: str) -> None:
        if name == "aifs025":
            name = "aifs025_single"
        if name == "ifs":
            name = "ifs025"

        if name not in self.CONFIG:
            raise ValueError(f"Unknown ECMWF domain: {name}. Valid options: {list(self.CONFIG.keys())}")

        self.name = name
        self.system, self.resolution, self.base_stream, self.desc = self.CONFIG[name]

    def get_download_forecast_steps(self, run_hour: int) -> List[int]:
        if "aifs" in self.name:
            return list(range(0, 361, 6))

        step_size = 3
        if run_hour in (0, 12):
            return list(range(0, 240 + step_size, step_size))
        if run_hour in (6, 18):
            return list(range(0, 90 + step_size, step_size))

        return []

    def get_urls(self, base_url: str, run_time: dt.datetime, step: int) -> List[str]:
        run_time = ensure_utc(run_time)
        yyyymmdd = run_time.strftime("%Y%m%d")
        hh = f"{run_time.hour:02d}"
        stream = self.base_stream

        # 06z and 18z use short cut-off streams for deterministic and wave
        if self.name in ("ifs025", "ifs04", "wam025") and run_time.hour in (6, 18):
            if stream == "oper":
                stream = "scda"
            elif stream == "wave":
                stream = "scwv"

        if stream in ("enfo", "waef"):
            ftype = "ef"
        else:
            ftype = "fc"

        filename = f"{yyyymmdd}{hh}0000-{step}h-{stream}-{ftype}.grib2"
        if self.system:
            return [f"{base_url}/{yyyymmdd}/{hh}z/{self.system}/{self.resolution}/{stream}/{filename}"]
        return [f"{base_url}/{yyyymmdd}/{hh}z/{self.resolution}/{stream}/{filename}"]


class ECMWFDownloader(BaseDownloader):
    """
    Downloader for ECMWF Open Data GRIB2 forecasts.

    REF: https://data.ecmwf.int/forecasts/YYYYMMDD/HHz/{system}/{res}/{stream}/
    """

    BASE_URL = "https://data.ecmwf.int/forecasts"

    def __init__(
        self,
        domain: str,
        output_dir: Path | str,
        timeout: float = 30.0,
        max_retries: int = 3,
        max_workers: int = 4,
    ) -> None:
        super().__init__(
            output_dir=output_dir,
            timeout=timeout,
            max_retries=max_retries,
            max_workers=max_workers,
        )
        self.domain = EcmwfDomain(domain)

    def _last_run(self, now: Optional[dt.datetime] = None) -> dt.datetime:
        now_utc = ensure_utc(now) if now is not None else dt.datetime.now(dt.timezone.utc)
        # ECMWF open data is typically published ~7 hours after synoptic cycle time
        return floor_to_hours(now_utc - dt.timedelta(hours=7), 6)

    def detect_latest_run(
        self,
        now: Optional[dt.datetime] = None,
        verify: bool = False,
    ) -> dt.datetime:
        """Estimate the latest ECMWF cycle and optionally probe step 0 on the server."""
        latest = self._last_run(now)
        if not verify:
            return latest

        candidates = [latest - dt.timedelta(hours=6 * i) for i in range(3)]
        return self._probe_run_availability(
            candidates,
            lambda run_dt: self.domain.get_urls(self.BASE_URL, run_dt, 0)[0],
        )

    def download(
        self,
        run: Optional[dt.datetime] = None,
        max_forecast_hour: Optional[int] = None,
        variables: Optional[Sequence[str]] = None,
        overwrite: bool = False,
        verify_run: bool = False,
        max_workers: Optional[int] = None,
    ) -> DownloadSummary:
        """
        Download ECMWF GRIB2 forecast files.

        When ``variables`` is specified (e.g., ``["2t", "10u", "10v", "msl"]``),
        only matching GRIB messages are fetched using the ``.index`` file and HTTP Range requests.
        """
        run_dt = self.detect_latest_run(verify=verify_run) if run is None else ensure_utc(run)

        logger.info(f"Starting ECMWF download for domain: {self.domain.name}, run: {run_dt.isoformat()}")

        steps = self.domain.get_download_forecast_steps(run_dt.hour)
        if max_forecast_hour is not None:
            steps = [s for s in steps if s <= max_forecast_hour]

        var_tuple = tuple(variables) if variables else None
        tasks: List[DownloadTask] = []

        for step in steps:
            for url in self.domain.get_urls(self.BASE_URL, run_dt, step):
                fname = url.split("/")[-1]
                if var_tuple:
                    fname = fname.replace(".grib2", ".subset.grib2")
                    index_url: Optional[str] = url.replace(".grib2", ".index")
                    index_kind: Optional[str] = "ecmwf_index"
                else:
                    index_url = None
                    index_kind = None

                tasks.append(
                    DownloadTask(
                        url=url,
                        output_path=self.output_dir / fname,
                        index_url=index_url,
                        index_kind=index_kind,
                        variables=var_tuple,
                    )
                )

        return self._execute_tasks(tasks, overwrite=overwrite, max_workers=max_workers)

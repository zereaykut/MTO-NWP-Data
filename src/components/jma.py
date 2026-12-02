#!/usr/bin/env python3
"""JMA (Japan Meteorological Agency) GSM & MSM GRIB2 downloader via RISH Kyoto open archive."""

from __future__ import annotations

import datetime as dt
from pathlib import Path
from typing import Dict, List, Optional, Sequence

from src.components.base import BaseDownloader, DownloadSummary, DownloadTask, ensure_utc, floor_to_hours
from src.logger import get_logger

logger = get_logger()

JMA_DOMAINS: Dict[str, dict] = {
    "gsm": {
        "cycle_hours": 6,
        "default_blocks": ["FD0000"],
        "max_hour": 264,
    },
    "msm": {
        "cycle_hours": 3,
        "default_blocks": ["FH00-15", "FH16-33", "FH34-39", "FH40-51", "FH52-78"],
        "default_level": "Lsurf",
    },
}


class JMADownloader(BaseDownloader):
    """Downloader for JMA Global Spectral Model (GSM) and Meso-Scale Model (MSM) GRIB2 files."""

    RISH_BASE_URL = "http://database.rish.kyoto-u.ac.jp/arch/jmadata/data/gpv/original"

    def __init__(
        self,
        domain: str = "gsm",
        output_dir: Path | str = Path("weather_data/jma"),
        timeout: float = 30.0,
        max_retries: int = 3,
        max_workers: int = 4,
    ) -> None:
        if domain not in JMA_DOMAINS:
            raise ValueError(f"Unknown JMA domain: {domain}. Valid options: {list(JMA_DOMAINS.keys())}")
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
        level_group: Optional[str] = None,
    ) -> dt.datetime:
        """Estimate the latest JMA cycle and optionally verify availability on RISH archive."""
        interval = JMA_DOMAINS[self.domain]["cycle_hours"]
        now_utc = ensure_utc(now) if now is not None else dt.datetime.now(dt.timezone.utc)
        latest = floor_to_hours(now_utc - dt.timedelta(hours=5), interval)
        if not verify:
            return latest

        first_block = JMA_DOMAINS[self.domain]["default_blocks"][0]
        candidates = [latest - dt.timedelta(hours=interval * i) for i in range(3)]
        return self._probe_run_availability(
            candidates,
            lambda run_dt: self._build_url(run_dt, first_block, level_group=level_group),
        )

    def _build_url(
        self,
        run_dt: dt.datetime,
        block_or_step: str,
        level_group: Optional[str] = None,
    ) -> str:
        run_utc = ensure_utc(run_dt)
        date_path = run_utc.strftime("%Y/%m/%d")
        ts = run_utc.strftime("%Y%m%d%H%M%S")

        if self.domain == "gsm":
            filename = f"Z__C_RJTD_{ts}_GSM_GPV_Rgl_{block_or_step}_grib2.bin"
        else:
            lvl = level_group or JMA_DOMAINS["msm"]["default_level"]
            filename = f"Z__C_RJTD_{ts}_MSM_GPV_Rjp_{lvl}_{block_or_step}_grib2.bin"

        return f"{self.RISH_BASE_URL}/{date_path}/{filename}"

    def download(
        self,
        run: Optional[dt.datetime] = None,
        max_forecast_hour: Optional[int] = None,
        steps: Optional[Sequence[int]] = None,
        level_group: Optional[str] = None,
        overwrite: bool = False,
        verify_run: bool = False,
        max_workers: Optional[int] = None,
    ) -> DownloadSummary:
        """Download JMA GSM or MSM GRIB2 binary archives."""
        run_dt = (
            self.detect_latest_run(verify=verify_run, level_group=level_group)
            if run is None
            else ensure_utc(run)
        )

        blocks: List[str] = []
        if self.domain == "gsm":
            if steps is not None:
                blocks = [f"FD{s:04d}" for s in steps]
            elif max_forecast_hour is not None:
                blocks = [f"FD{h:04d}" for h in range(0, max_forecast_hour + 1, 24)]
            else:
                blocks = list(JMA_DOMAINS["gsm"]["default_blocks"])
        else:
            for blk in JMA_DOMAINS["msm"]["default_blocks"]:
                start_h = int(blk.replace("FH", "").split("-")[0])
                if max_forecast_hour is not None and start_h > max_forecast_hour:
                    break
                blocks.append(blk)

        logger.info(f"Starting JMA ({self.domain}) download for run: {run_dt.isoformat()}")

        tasks = [
            DownloadTask(
                url=url,
                output_path=self.output_dir / url.split("/")[-1],
            )
            for url in (self._build_url(run_dt, b, level_group=level_group) for b in blocks)
        ]
        return self._execute_tasks(tasks, overwrite=overwrite, max_workers=max_workers)

#!/usr/bin/env python3
"""Australian Bureau of Meteorology (BOM) ACCESS-G downloader component."""

from __future__ import annotations

import datetime as dt
import os
from pathlib import Path
from typing import Dict, List, Optional, Sequence
from urllib.parse import urlencode

from src.components.base import BaseDownloader, DownloadSummary, DownloadTask, ensure_utc, floor_to_hours
from src.logger import get_logger

logger = get_logger()

BOM_DOMAINS: Dict[str, dict] = {
    "access_g": {
        "cycle_hours": 6,
        "description": "BOM ACCESS-G Global (~12-25 km)",
    },
}

DEFAULT_BOM_HOURLY_VARS = (
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "surface_pressure",
    "wind_speed_10m",
    "wind_direction_10m",
)


class BOMDownloader(BaseDownloader):
    """
    Downloader for BOM ACCESS-G.

    Supports:
      - ``source="open-meteo"`` (default): public Open-Meteo BOM ACCESS-G endpoint (JSON).
      - ``source="bom_official"``: direct URL template download for registered BoM subscribers
        using ``username``/``password`` (or ``BOM_USER``/``BOM_PASSWORD`` env vars).
    """

    OPEN_METEO_BOM_URL = "https://api.open-meteo.com/v1/bom"

    def __init__(
        self,
        domain: str = "access_g",
        output_dir: Path | str = Path("weather_data/bom"),
        source: str = "open-meteo",
        username: Optional[str] = None,
        password: Optional[str] = None,
        timeout: float = 30.0,
        max_retries: int = 3,
        max_workers: int = 2,
    ) -> None:
        if domain not in BOM_DOMAINS:
            raise ValueError(f"Unknown BOM domain: {domain}. Valid options: {list(BOM_DOMAINS.keys())}")
        if source not in ("open-meteo", "bom_official"):
            raise ValueError(f"Unknown BOM source: {source}. Expected 'open-meteo' or 'bom_official'.")
        super().__init__(
            output_dir=output_dir,
            timeout=timeout,
            max_retries=max_retries,
            max_workers=max_workers,
        )
        self.domain = domain
        self.source = source
        self.username = username or os.environ.get("BOM_USER")
        self.password = password or os.environ.get("BOM_PASSWORD")

    def _create_session(self):
        session = super()._create_session()
        if self.source == "bom_official" and self.username and self.password:
            session.auth = (self.username, self.password)
        return session

    def detect_latest_run(self, now: Optional[dt.datetime] = None) -> dt.datetime:
        """Estimate the latest 6-hourly BOM ACCESS-G cycle."""
        now_utc = ensure_utc(now) if now is not None else dt.datetime.now(dt.timezone.utc)
        return floor_to_hours(now_utc - dt.timedelta(hours=5), 6)

    def _build_open_meteo_url(
        self,
        lat: float,
        lon: float,
        variables: Sequence[str],
        forecast_days: int,
    ) -> str:
        params = {
            "latitude": f"{lat}",
            "longitude": f"{lon}",
            "hourly": ",".join(variables),
            "forecast_days": str(forecast_days),
            "timezone": "UTC",
        }
        return f"{self.OPEN_METEO_BOM_URL}?{urlencode(params)}"

    def download(
        self,
        lat: float = -33.8688,
        lon: float = 151.2093,
        variables: Optional[Sequence[str]] = None,
        forecast_days: int = 7,
        run: Optional[dt.datetime] = None,
        official_urls: Optional[Sequence[str]] = None,
        overwrite: bool = False,
    ) -> DownloadSummary:
        """
        Download BOM ACCESS-G forecast data.

        With ``source="open-meteo"``, fetches hourly forecast JSON for ``(lat, lon)``.
        With ``source="bom_official"``, downloads the provided authenticated ``official_urls``.
        """
        if self.source == "bom_official":
            if not official_urls:
                raise ValueError("official_urls must be provided when source='bom_official'")
            tasks = [
                DownloadTask(url=u, output_path=self.output_dir / u.split("/")[-1])
                for u in official_urls
            ]
            logger.info(f"Starting BOM official download ({len(tasks)} files)")
            return self._execute_tasks(tasks, overwrite=overwrite)

        target_vars = tuple(variables) if variables else DEFAULT_BOM_HOURLY_VARS
        run_dt = self.detect_latest_run() if run is None else ensure_utc(run)
        url = self._build_open_meteo_url(lat, lon, target_vars, forecast_days=forecast_days)
        fname = f"bom_{self.domain}_{run_dt.strftime('%Y%m%d%H')}_{lat:.2f}_{lon:.2f}.json"

        logger.info(f"Starting BOM ({self.domain}) Open-Meteo download <- {url}")
        tasks: List[DownloadTask] = [
            DownloadTask(url=url, output_path=self.output_dir / fname)
        ]
        return self._execute_tasks(tasks, overwrite=overwrite, max_workers=1)

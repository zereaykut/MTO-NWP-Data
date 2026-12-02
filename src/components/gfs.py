#!/usr/bin/env python3
"""NOAA NWP downloader component (GFS, GEFS, GFS-Wave, GDAS, AIGFS, GraphCastGFS, NBM, NAM, RAP, HRRR, RRFS)."""

from __future__ import annotations

import datetime as dt
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple
from urllib.parse import urlencode

from src.components.base import BaseDownloader, DownloadSummary, DownloadTask, ensure_utc, floor_to_hours
from src.logger import get_logger

logger = get_logger()

DOMAINS = [
    "gfs013",
    "gfs025",
    "gfs050",
    "gfs100",
    "gfs025_ens",
    "gfs05_ens",
    "gfswave025",
    "gfswave016",
    "gfswave025_ens",
    "gdas025",
    "aigfs",
    "graphcastgfs",
    "nbm_conus",
    "nbm_ak",
    "nbm_hi",
    "nbm_pr",
    "nam_conus",
    "rap_conus",
    "hrrr_conus",
    "hrrr_conus_15min",
    "rrfs_conus",
    "rrfs_ak",
    "rrfs_hi",
]

ENSEMBLE_MEMBER_COUNT: Dict[str, int] = {
    "gfs05_ens": 31,
    "gfs025_ens": 31,
    "gfswave025_ens": 31,
}

BBox = Tuple[float, float, float, float]  # (min_lon, max_lon, max_lat, min_lat)

AWS_BUCKETS = {
    "gfs": "https://noaa-gfs-bdp-pds.s3.amazonaws.com/",
    "gefs": "https://noaa-gefs-pds.s3.amazonaws.com/",
    "nam": "https://noaa-nam-pds.s3.amazonaws.com/",
    "rap": "https://noaa-rap-pds.s3.amazonaws.com/",
    "hrrr": "https://noaa-hrrr-bdp-pds.s3.amazonaws.com/",
    "nbm": "https://noaa-nbm-grib2-pds.s3.amazonaws.com/",
    "rrfs": "https://noaa-rrfs-ops-pds.s3.amazonaws.com/",
    "graphcastgfs": "https://noaa-nws-graphcastgfs-pds.s3.amazonaws.com/",
    "aigfs": "https://nomads.ncep.noaa.gov/pub/data/nccf/com/aigfs/prod/",
}

NOMADS_ROOTS = {
    "gfs": "https://nomads.ncep.noaa.gov/pub/data/nccf/com/gfs/prod/",
    "gefs": "https://nomads.ncep.noaa.gov/pub/data/nccf/com/gens/prod/",
    "nam": "https://nomads.ncep.noaa.gov/pub/data/nccf/com/nam/prod/",
    "rap": "https://nomads.ncep.noaa.gov/pub/data/nccf/com/rap/prod/",
    "hrrr": "https://nomads.ncep.noaa.gov/pub/data/nccf/com/hrrr/prod/",
    "nbm": "https://nomads.ncep.noaa.gov/pub/data/nccf/com/blend/prod/",
    "rrfs": "https://noaa-rrfs-ops-pds.s3.amazonaws.com/",
    "graphcastgfs": "https://noaa-nws-graphcastgfs-pds.s3.amazonaws.com/",
    "aigfs": "https://nomads.ncep.noaa.gov/pub/data/nccf/com/aigfs/prod/",
}

NBM_REGION_CODES = {
    "nbm_conus": "co",
    "nbm_ak": "ak",
    "nbm_hi": "hi",
    "nbm_pr": "pr",
}

RRFS_REGION_MAP = {
    "rrfs_conus": ("3km", "conus"),
    "rrfs_ak": ("3km", "ak"),
    "rrfs_hi": ("2p5km", "hi"),
}


def floor_to_6h(dt_utc: dt.datetime) -> dt.datetime:
    """Floor a datetime to the nearest 6-hour UTC synoptic cycle."""
    return floor_to_hours(dt_utc, 6)


def _format_member_code(member: int) -> str:
    if member == 0:
        return "c00"
    return f"p{member:02d}"


class GFSDownloader(BaseDownloader):
    """Downloader for NOAA NWP and AI models (GFS, GEFS, GFS-Wave, GDAS, AIGFS, GraphCastGFS, NBM, NAM, RAP, HRRR, RRFS)."""

    def __init__(
        self,
        domain: str,
        output_dir: Path | str,
        timeout: float = 30.0,
        max_retries: int = 3,
        max_workers: int = 4,
    ) -> None:
        if domain not in DOMAINS:
            raise ValueError(f"Unknown GFS/NOAA domain: {domain}. Valid options: {DOMAINS}")
        super().__init__(
            output_dir=output_dir,
            timeout=timeout,
            max_retries=max_retries,
            max_workers=max_workers,
        )
        self.domain = domain

    def _model_family(self) -> str:
        if self.domain in ("gfs025_ens", "gfs05_ens", "gfswave025_ens"):
            return "gefs"
        if self.domain == "nam_conus":
            return "nam"
        if self.domain == "rap_conus":
            return "rap"
        if self.domain in ("hrrr_conus", "hrrr_conus_15min"):
            return "hrrr"
        if self.domain in NBM_REGION_CODES:
            return "nbm"
        if self.domain in RRFS_REGION_MAP:
            return "rrfs"
        if self.domain == "graphcastgfs":
            return "graphcastgfs"
        if self.domain == "aigfs":
            return "aigfs"
        return "gfs"

    def _cycle_interval_hours(self) -> int:
        if self.domain in ("hrrr_conus", "hrrr_conus_15min", "rap_conus") or self.domain in NBM_REGION_CODES:
            return 1
        return 6

    def _last_run(self, now: Optional[dt.datetime] = None) -> dt.datetime:
        now_utc = ensure_utc(now) if now is not None else dt.datetime.now(dt.timezone.utc)

        if self.domain in (
            "gfs05_ens",
            "gfs025_ens",
            "gfswave025_ens",
            "gfs013",
            "gfs025",
            "gfs050",
            "gfs100",
            "gfswave025",
            "gfswave016",
            "gdas025",
            "aigfs",
            "graphcastgfs",
        ):
            return floor_to_6h(now_utc - dt.timedelta(hours=4))
        if self.domain == "nam_conus" or self.domain in RRFS_REGION_MAP:
            return floor_to_6h(now_utc - dt.timedelta(hours=2))
        if self.domain in ("hrrr_conus", "hrrr_conus_15min", "rap_conus") or self.domain in NBM_REGION_CODES:
            return (now_utc - dt.timedelta(hours=1)).replace(minute=0, second=0, microsecond=0)
        raise ValueError(f"Unknown domain for last_run: {self.domain}")

    def detect_latest_run(
        self,
        now: Optional[dt.datetime] = None,
        verify: bool = False,
        use_aws: bool = False,
    ) -> dt.datetime:
        """Estimate the latest available run and optionally verify it against the server."""
        latest = self._last_run(now)
        if not verify:
            return latest

        step_hours = self._cycle_interval_hours()
        candidates = [latest - dt.timedelta(hours=step_hours * i) for i in range(3)]
        return self._probe_run_availability(
            candidates,
            lambda run_dt: self._build_gfs_urls(run_dt, 0, 0, use_aws)[0],
        )

    def _forecast_hours(self, run_hour: int, second_flush: bool = False) -> List[int]:
        if self.domain == "gfs05_ens":
            if second_flush:
                return list(range(390, 841, 6))
            return list(range(0, 240, 3)) + list(range(240, 385, 6))

        if self.domain in ("gfs025_ens", "gfswave025_ens"):
            return list(range(0, 241, 3))

        if self.domain in ("gfs013", "gfs025", "gfs050", "gfs100", "gfswave025", "gfswave016"):
            return list(range(0, 120, 1)) + list(range(120, 385, 3))

        if self.domain == "gdas025":
            return list(range(0, 10, 3))

        if self.domain in ("aigfs", "graphcastgfs"):
            return list(range(0, 385, 6))

        if self.domain in NBM_REGION_CODES:
            return list(range(1, 37, 1)) + list(range(39, 193, 3)) + list(range(198, 265, 6))

        if self.domain == "nam_conus":
            return list(range(0, 61))

        if self.domain == "rap_conus":
            if run_hour % 6 == 3 or run_hour % 12 in (3, 9):
                return list(range(0, 52))
            return list(range(0, 22))

        if self.domain == "hrrr_conus":
            if run_hour % 6 == 0:
                return list(range(0, 49))
            return list(range(0, 19))

        if self.domain == "hrrr_conus_15min":
            return list(range(0, 19))

        if self.domain in RRFS_REGION_MAP:
            return list(range(0, 61))

        raise ValueError(f"Unknown domain for forecast_hours: {self.domain}")

    def _should_use_archive(self, run_dt: dt.datetime, use_aws: bool) -> bool:
        now = dt.datetime.now(dt.timezone.utc)
        age_sec = (now - ensure_utc(run_dt)).total_seconds()
        return use_aws or (age_sec > 36 * 3600)

    def _build_gfs_urls(
        self,
        run_dt: dt.datetime,
        forecast_hour: int,
        member: int = 0,
        use_aws: bool = False,
        bbox: Optional[BBox] = None,
        variables: Optional[Sequence[str]] = None,
        level_group: Optional[str] = None,
    ) -> List[str]:
        run_dt = ensure_utc(run_dt)
        yyyymmdd = run_dt.strftime("%Y%m%d")
        hh = run_dt.strftime("%H")
        fHHH = f"{forecast_hour:03d}"
        fHH = f"{forecast_hour:02d}"
        mem_code = _format_member_code(member)

        use_archive = self._should_use_archive(run_dt, use_aws)
        family = self._model_family()
        server = AWS_BUCKETS[family] if use_archive else NOMADS_ROOTS[family]

        if self.domain in ("gfs025", "gfs050", "gfs100") and bbox is not None and not use_archive:
            res_tag = {"gfs025": "0p25", "gfs050": "0p50", "gfs100": "1p00"}[self.domain]
            filter_script = f"filter_gfs_{res_tag}.pl"
            params: Dict[str, str] = {
                "file": f"gfs.t{hh}z.pgrb2.{res_tag}.f{fHHH}",
                "subregion": "",
                "leftlon": str(bbox[0]),
                "rightlon": str(bbox[1]),
                "toplat": str(bbox[2]),
                "bottomlat": str(bbox[3]),
                "dir": f"/gfs.{yyyymmdd}/{hh}/atmos",
            }
            if variables:
                params["all_lev"] = "on"
                for var in variables:
                    clean_var = var.split(":", 1)[0].strip()
                    if clean_var:
                        params[f"var_{clean_var}"] = "on"
            else:
                params["all_lev"] = "on"
                params["all_var"] = "on"
            return [f"https://nomads.ncep.noaa.gov/cgi-bin/{filter_script}?{urlencode(params)}"]

        path_map: Dict[str, str] = {
            "gfs025": f"gfs.{yyyymmdd}/{hh}/atmos/gfs.t{hh}z.pgrb2.0p25.f{fHHH}",
            "gfs050": f"gfs.{yyyymmdd}/{hh}/atmos/gfs.t{hh}z.pgrb2.0p50.f{fHHH}",
            "gfs100": f"gfs.{yyyymmdd}/{hh}/atmos/gfs.t{hh}z.pgrb2.1p00.f{fHHH}",
            "gfs013": f"gfs.{yyyymmdd}/{hh}/atmos/gfs.t{hh}z.sfluxgrbf{fHHH}.grib2",
            "gdas025": f"gdas.{yyyymmdd}/{hh}/atmos/gdas.t{hh}z.pgrb2.0p25.f{fHHH}",
            "gfs025_ens": f"gefs.{yyyymmdd}/{hh}/atmos/pgrb2sp25/ge{mem_code}.t{hh}z.pgrb2s.0p25.f{fHHH}",
            "gfs05_ens": f"gefs.{yyyymmdd}/{hh}/atmos/pgrb2ap5/ge{mem_code}.t{hh}z.pgrb2a.0p50.f{fHHH}",
            "gfswave025": f"gfs.{yyyymmdd}/{hh}/wave/gridded/gfswave.t{hh}z.global.0p25.f{fHHH}.grib2",
            "gfswave016": f"gfs.{yyyymmdd}/{hh}/wave/gridded/gfswave.t{hh}z.global.0p16.f{fHHH}.grib2",
            "gfswave025_ens": f"gefs.{yyyymmdd}/{hh}/wave/gridded/gefs.wave.t{hh}z.{mem_code}.global.0p25.f{fHHH}.grib2",
            "aigfs": f"aigfs.{yyyymmdd}/{hh}/model/atmos/grib2/aigfs.t{hh}z.{level_group or 'sfc'}.f{fHHH}.grib2",
            "graphcastgfs": f"graphcastgfs.{yyyymmdd}/{hh}/forecasts_13_levels/graphcastgfs.t{hh}z.pgrb2.0p25.f{fHHH}",
            "nam_conus": f"nam.{yyyymmdd}/nam.t{hh}z.awphys{fHH}.tm00.grib2",
            "rap_conus": f"rap.{yyyymmdd}/rap.t{hh}z.awp130pgrbf{fHH}.grib2",
            "hrrr_conus": f"hrrr.{yyyymmdd}/conus/hrrr.t{hh}z.wrfsfcf{fHH}.grib2",
            "hrrr_conus_15min": f"hrrr.{yyyymmdd}/conus/hrrr.t{hh}z.wrfsubhf{fHH}.grib2",
        }

        if self.domain in NBM_REGION_CODES:
            region = NBM_REGION_CODES[self.domain]
            nbm_group = level_group or "core"
            rel_path = f"blend.{yyyymmdd}/{hh}/{nbm_group}/blend.t{hh}z.{nbm_group}.f{fHHH}.{region}.grib2"
            return [f"{server}{rel_path}"]

        if self.domain in RRFS_REGION_MAP:
            res_tag, region = RRFS_REGION_MAP[self.domain]
            rrfs_group = level_group or "prslev"
            rel_path = f"rrfs.{yyyymmdd}/{hh}/rrfs.t{hh}z.{rrfs_group}.{res_tag}.f{fHHH}.{region}.grib2"
            return [f"{server}{rel_path}"]

        return [f"{server}{path_map[self.domain]}"]

    def download(
        self,
        run: Optional[dt.datetime] = None,
        max_forecast_hour: Optional[int] = None,
        use_aws: bool = False,
        members: Optional[Sequence[int]] = None,
        variables: Optional[Sequence[str]] = None,
        bbox: Optional[BBox] = None,
        level_group: Optional[str] = None,
        overwrite: bool = False,
        verify_run: bool = False,
        max_workers: Optional[int] = None,
    ) -> DownloadSummary:
        """
        Download GRIB2 files for the configured NOAA domain.

        For ensemble domains, defaults to the control member (``[0]``) unless ``members`` is given.
        When ``variables`` is supplied (and NOMADS bbox filter is not active), NOAA ``.idx``
        files are used for HTTP byte-range partial downloads.
        """
        run_dt = (
            self.detect_latest_run(verify=verify_run, use_aws=use_aws)
            if run is None
            else ensure_utc(run)
        )

        logger.info(f"Starting NOAA download for domain: {self.domain}, run: {run_dt.isoformat()}")

        fcst_hrs = self._forecast_hours(run_dt.hour, False)
        if max_forecast_hour is not None:
            fcst_hrs = [fh for fh in fcst_hrs if fh <= max_forecast_hour]

        if self.domain in ENSEMBLE_MEMBER_COUNT:
            max_members = ENSEMBLE_MEMBER_COUNT[self.domain]
            target_members = list(members) if members is not None else [0]
            for m in target_members:
                if m < 0 or m >= max_members:
                    raise ValueError(f"Invalid ensemble member {m} for {self.domain} (0..{max_members - 1})")
        else:
            target_members = [0]

        use_nomads_filter = (
            self.domain in ("gfs025", "gfs050", "gfs100")
            and bbox is not None
            and not self._should_use_archive(run_dt, use_aws)
        )
        var_tuple = tuple(variables) if variables else None

        tasks: List[DownloadTask] = []
        for fh in fcst_hrs:
            for member in target_members:
                urls = self._build_gfs_urls(
                    run_dt,
                    fh,
                    member=member,
                    use_aws=use_aws,
                    bbox=bbox if use_nomads_filter else None,
                    variables=variables if use_nomads_filter else None,
                    level_group=level_group,
                )
                for url in urls:
                    if use_nomads_filter:
                        res_tag = {"gfs025": "0p25", "gfs050": "0p50", "gfs100": "1p00"}[self.domain]
                        fname = f"gfs.t{run_dt.strftime('%H')}z.pgrb2.{res_tag}.f{fh:03d}.sub.grib2"
                        index_url = None
                        index_kind = None
                    else:
                        fname = url.split("/")[-1]
                        if var_tuple:
                            fname = f"{fname}.subset.grib2"
                        index_url = f"{url}.idx" if var_tuple else None
                        index_kind = "noaa_idx" if var_tuple else None

                    tasks.append(
                        DownloadTask(
                            url=url,
                            output_path=self.output_dir / fname,
                            index_url=index_url,
                            index_kind=index_kind,
                            variables=None if use_nomads_filter else var_tuple,
                        )
                    )

        return self._execute_tasks(tasks, overwrite=overwrite, max_workers=max_workers)

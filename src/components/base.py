"""Shared base downloader, HTTP retry session, atomic writes, and concurrency."""

from __future__ import annotations

import bz2
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
import datetime as dt
from pathlib import Path
import threading
from typing import Callable, List, Optional, Sequence, Tuple

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from src.components.grib_index import ByteRange, parse_ecmwf_index, parse_noaa_idx
from src.logger import get_logger

logger = get_logger()

DEFAULT_USER_AGENT = "MTO-NWP-Data/0.2.0"


def ensure_utc(dt_obj: dt.datetime) -> dt.datetime:
    """Normalize a datetime object to timezone-aware UTC."""
    if dt_obj.tzinfo is None:
        return dt_obj.replace(tzinfo=dt.timezone.utc)
    return dt_obj.astimezone(dt.timezone.utc)


def floor_to_hours(dt_utc: dt.datetime, interval_hours: int) -> dt.datetime:
    """Floor a UTC datetime down to the nearest multiple of `interval_hours`."""
    dt_utc = ensure_utc(dt_utc)
    hour = (dt_utc.hour // interval_hours) * interval_hours
    return dt_utc.replace(hour=hour, minute=0, second=0, microsecond=0)


@dataclass(frozen=True)
class DownloadTask:
    """Represents a single remote file download and optional decompression/filtering."""

    url: str
    output_path: Path
    decompress_bz2: bool = False
    index_url: Optional[str] = None
    index_kind: Optional[str] = None  # "noaa_idx" or "ecmwf_index"
    variables: Optional[Tuple[str, ...]] = None


@dataclass
class DownloadSummary:
    """Aggregated outcome of a download batch."""

    downloaded: List[Path] = field(default_factory=list)
    skipped: List[Path] = field(default_factory=list)
    failed: List[Tuple[str, str]] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return len(self.failed) == 0


class BaseDownloader:
    """Base class providing HTTP retries, atomic writes, bz2 streaming, and concurrency."""

    def __init__(
        self,
        output_dir: Path | str,
        timeout: float = 30.0,
        max_retries: int = 3,
        backoff_factor: float = 0.5,
        max_workers: int = 4,
    ) -> None:
        self.output_dir = Path(output_dir)
        self.timeout = timeout
        self.max_retries = max_retries
        self.backoff_factor = backoff_factor
        self.max_workers = max(1, max_workers)

    def _create_session(self) -> requests.Session:
        session = requests.Session()
        retry = Retry(
            total=self.max_retries,
            connect=self.max_retries,
            read=self.max_retries,
            status=self.max_retries,
            backoff_factor=self.backoff_factor,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=frozenset({"HEAD", "GET"}),
            raise_on_status=False,
        )
        adapter = HTTPAdapter(max_retries=retry)
        session.mount("https://", adapter)
        session.mount("http://", adapter)
        session.headers.update({"User-Agent": DEFAULT_USER_AGENT})
        return session

    def _probe_run_availability(
        self,
        candidate_runs: Sequence[dt.datetime],
        probe_url_fn: Callable[[dt.datetime], str],
    ) -> dt.datetime:
        """
        Return the newest candidate run whose probe URL responds with HTTP 200/206.

        Falls back to `candidate_runs[0]` if probing fails (e.g. offline environment).
        """
        if not candidate_runs:
            raise ValueError("candidate_runs must not be empty")

        with self._create_session() as session:
            for candidate in candidate_runs:
                probe_url = probe_url_fn(candidate)
                try:
                    resp = session.head(probe_url, timeout=self.timeout, allow_redirects=True)
                    if resp.status_code == 405:
                        with session.get(
                            probe_url,
                            headers={"Range": "bytes=0-0"},
                            stream=True,
                            timeout=self.timeout,
                        ) as get_resp:
                            if get_resp.status_code in (200, 206):
                                logger.info(f"Verified available run: {candidate.isoformat()}")
                                return candidate
                    elif resp.status_code in (200, 206):
                        logger.info(f"Verified available run: {candidate.isoformat()}")
                        return candidate
                except requests.RequestException as exc:
                    logger.warning(
                        f"Run verification failed for {probe_url} ({exc}); "
                        f"falling back to {candidate_runs[0].isoformat()}"
                    )
                    return candidate

        logger.warning(
            f"Could not verify any candidate run on server; "
            f"falling back to {candidate_runs[0].isoformat()}"
        )
        return candidate_runs[0]

    def _resolve_byte_ranges(self, session: requests.Session, task: DownloadTask) -> List[ByteRange]:
        if not task.index_url or not task.variables:
            return []

        resp = session.get(task.index_url, timeout=self.timeout)
        resp.raise_for_status()

        if task.index_kind == "noaa_idx":
            return parse_noaa_idx(resp.text, task.variables)
        if task.index_kind == "ecmwf_index":
            return parse_ecmwf_index(resp.text, task.variables)
        raise ValueError(f"Unsupported index_kind: {task.index_kind}")

    def _stream_to_file(
        self,
        session: requests.Session,
        url: str,
        tmp_path: Path,
        decompress_bz2: bool = False,
        headers: Optional[dict[str, str]] = None,
        append: bool = False,
    ) -> None:
        mode = "ab" if append else "wb"
        decompressor = bz2.BZ2Decompressor() if decompress_bz2 else None

        with session.get(url, stream=True, timeout=self.timeout, headers=headers) as response:
            response.raise_for_status()
            with open(tmp_path, mode) as handle:
                for chunk in response.iter_content(chunk_size=65536):
                    if not chunk:
                        continue
                    if decompressor is not None:
                        data = decompressor.decompress(chunk)
                        if data:
                            handle.write(data)
                    else:
                        handle.write(chunk)

                if decompressor is not None and not decompressor.eof:
                    raise EOFError(f"Incomplete bz2 stream from {url}")

    def _download_single(
        self,
        session: requests.Session,
        task: DownloadTask,
        overwrite: bool = False,
    ) -> Tuple[str, Path, Optional[str]]:
        out_path = task.output_path
        out_path.parent.mkdir(parents=True, exist_ok=True)

        if not overwrite and out_path.exists() and out_path.stat().st_size > 0:
            logger.info(f"[SKIP] {out_path.name} already exists.")
            return ("skipped", out_path, None)

        tmp_path = out_path.with_name(f"{out_path.name}.part")
        if tmp_path.exists():
            tmp_path.unlink()

        logger.info(f"[DOWN] Fetching {out_path.name} <- {task.url}")
        try:
            if task.index_url and task.variables:
                ranges = self._resolve_byte_ranges(session, task)
                if not ranges:
                    raise ValueError(
                        f"No variables matching {list(task.variables)} found in {task.index_url}"
                    )
                for idx, (start, end) in enumerate(ranges):
                    range_header = f"bytes={start}-{end}" if end is not None else f"bytes={start}-"
                    self._stream_to_file(
                        session,
                        task.url,
                        tmp_path,
                        decompress_bz2=False,
                        headers={"Range": range_header},
                        append=idx > 0,
                    )
            else:
                self._stream_to_file(
                    session,
                    task.url,
                    tmp_path,
                    decompress_bz2=task.decompress_bz2,
                )

            tmp_path.replace(out_path)
            return ("downloaded", out_path, None)
        except Exception as exc:
            if tmp_path.exists():
                tmp_path.unlink(missing_ok=True)
            logger.error(f"[ERR] Failed fetching {out_path.name}: {exc}")
            return ("failed", out_path, str(exc))

    def _execute_tasks(
        self,
        tasks: Sequence[DownloadTask],
        overwrite: bool = False,
        max_workers: Optional[int] = None,
    ) -> DownloadSummary:
        self.output_dir.mkdir(parents=True, exist_ok=True)
        summary = DownloadSummary()
        if not tasks:
            return summary

        workers = self.max_workers if max_workers is None else max(1, max_workers)

        if workers == 1 or len(tasks) == 1:
            with self._create_session() as session:
                for task in tasks:
                    status, path, err = self._download_single(session, task, overwrite=overwrite)
                    if status == "downloaded":
                        summary.downloaded.append(path)
                    elif status == "skipped":
                        summary.skipped.append(path)
                    else:
                        summary.failed.append((task.url, err or "unknown error"))
            return summary

        thread_local = threading.local()
        sessions: List[requests.Session] = []
        sessions_lock = threading.Lock()

        def get_thread_session() -> requests.Session:
            sess = getattr(thread_local, "session", None)
            if sess is None:
                sess = self._create_session()
                thread_local.session = sess
                with sessions_lock:
                    sessions.append(sess)
            return sess

        def worker(task: DownloadTask) -> Tuple[str, Path, str, Optional[str]]:
            sess = get_thread_session()
            status, path, err = self._download_single(sess, task, overwrite=overwrite)
            return status, path, task.url, err

        try:
            with ThreadPoolExecutor(max_workers=workers) as pool:
                futures = [pool.submit(worker, task) for task in tasks]
                for future in as_completed(futures):
                    status, path, url, err = future.result()
                    if status == "downloaded":
                        summary.downloaded.append(path)
                    elif status == "skipped":
                        summary.skipped.append(path)
                    else:
                        summary.failed.append((url, err or "unknown error"))
        finally:
            for sess in sessions:
                sess.close()

        return summary

import datetime as dt
import logging
from logging.handlers import RotatingFileHandler
from pathlib import Path
import sys
from typing import Optional

DEFAULT_LOGGER_NAME = "NWPDownloader"
DEFAULT_FORMAT = "%(asctime)s - %(levelname)s - [%(module)s] - %(message)s"
DEFAULT_DATEFMT = "%Y-%m-%d %H:%M:%S"


def get_logger(name: str = DEFAULT_LOGGER_NAME) -> logging.Logger:
    """Return a library logger without creating log files as an import side effect."""
    log = logging.getLogger(name)
    if not log.handlers:
        log.addHandler(logging.NullHandler())
    return log


def configure_logging(
    name: str = DEFAULT_LOGGER_NAME,
    level: int = logging.INFO,
    log_dir: Optional[Path] = Path("./logs"),
    to_file: bool = True,
    max_bytes: int = 10 * 1024 * 1024,
    backup_count: int = 5,
) -> logging.Logger:
    """Configure stream and rotating file handlers for CLI or application runs."""
    log = logging.getLogger(name)
    log.setLevel(level)
    log.propagate = False

    # Replace NullHandler or prior handlers cleanly to prevent duplicate lines
    for handler in list(log.handlers):
        log.removeHandler(handler)
        handler.close()

    formatter = logging.Formatter(DEFAULT_FORMAT, datefmt=DEFAULT_DATEFMT)

    stream_handler = logging.StreamHandler(sys.stdout)
    stream_handler.setLevel(level)
    stream_handler.setFormatter(formatter)
    log.addHandler(stream_handler)

    if to_file and log_dir is not None:
        log_dir = Path(log_dir)
        log_dir.mkdir(parents=True, exist_ok=True)
        runtime_str = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%d_%H%M%S")
        log_file = log_dir / f"{runtime_str}.log"

        file_handler = RotatingFileHandler(
            log_file,
            mode="a",
            maxBytes=max_bytes,
            backupCount=backup_count,
            encoding="utf-8",
        )
        file_handler.setLevel(level)
        file_handler.setFormatter(formatter)
        log.addHandler(file_handler)

    return log


def setup_logger(
    name: str = DEFAULT_LOGGER_NAME,
    level: int = logging.INFO,
    log_dir: Optional[Path] = Path("./logs"),
    to_file: bool = True,
) -> logging.Logger:
    """Backwards-compatible wrapper around configure_logging."""
    return configure_logging(name=name, level=level, log_dir=log_dir, to_file=to_file)


logger = get_logger()

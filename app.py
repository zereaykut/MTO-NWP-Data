"""Example runner script demonstrating all four NWP model downloaders."""

import datetime as dt
from pathlib import Path

from src.components.arpege import ARPEGEDownloader
from src.components.ecmwf import ECMWFDownloader
from src.components.gfs import GFSDownloader
from src.components.icon import ICONDownloader
from src.logger import configure_logging


def main() -> None:
    logger = configure_logging()
    base_dir = Path("weather_data")
    base_dir.mkdir(exist_ok=True)

    now = dt.datetime.now(dt.timezone.utc)
    logger.info("--- Starting Meteorological Data Downloader ---")
    logger.info(f"Reference Time (UTC): {now.isoformat()}")

    # 1. GFS Example
    logger.info(">>> Fetching GFS (0.25 Degree)...")
    try:
        gfs = GFSDownloader(domain="gfs025", output_dir=base_dir / "gfs")
        gfs.download(run=None, max_forecast_hour=3, use_aws=False, verify_run=True)
    except Exception as exc:
        logger.error(f"GFS Error: {exc}")

    # 2. ECMWF Example (auto-detects latest run)
    logger.info(">>> Fetching ECMWF (IFS 0.25°)...")
    try:
        ecmwf = ECMWFDownloader(domain="ifs025", output_dir=base_dir / "ecmwf")
        ecmwf.download(run=None, max_forecast_hour=12, verify_run=True)
    except Exception as exc:
        logger.error(f"ECMWF Error: {exc}")

    # 3. ICON-EU Example (auto-detects latest run)
    logger.info(">>> Fetching ICON-EU (Europe)...")
    try:
        icon = ICONDownloader(output_dir=base_dir / "icon" / "single-level", domain="icon-eu")
        icon.download(
            run=None,
            variables=["t_2m", "u_10m", "v_10m", "tot_prec", "pmsl"],
            steps=[0, 1, 2, 3],
            verify_run=True,
        )
    except Exception as exc:
        logger.error(f"ICON Error: {exc}")

    # 4. ARPEGE Example
    logger.info(">>> Fetching ARPEGE (World)...")
    try:
        arpege = ARPEGEDownloader(domain="arpege_world", output_dir=base_dir / "arpege")
        arpege.download(run=None, max_forecast_hour=12, verify_run=True)
    except Exception as exc:
        logger.error(f"ARPEGE Error: {exc}")


if __name__ == "__main__":
    main()

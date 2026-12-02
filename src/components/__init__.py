"""Downloader components for global, regional, wave, and reanalysis NWP models."""

from src.components.arpege import ARPEGEDownloader, MeteoFranceDownloader
from src.components.base import BaseDownloader, DownloadSummary, DownloadTask
from src.components.bom import BOMDownloader
from src.components.eccc import ECCCDownloader
from src.components.ecmwf import ECMWFDownloader, EcmwfDomain
from src.components.era5 import ERA5Downloader
from src.components.gfs import GFSDownloader
from src.components.icon import ICONDownloader
from src.components.jma import JMADownloader
from src.components.metno import MetNoDownloader

__all__ = [
    "ARPEGEDownloader",
    "BOMDownloader",
    "BaseDownloader",
    "DownloadSummary",
    "DownloadTask",
    "ECCCDownloader",
    "ECMWFDownloader",
    "ERA5Downloader",
    "EcmwfDomain",
    "GFSDownloader",
    "ICONDownloader",
    "JMADownloader",
    "MetNoDownloader",
    "MeteoFranceDownloader",
]

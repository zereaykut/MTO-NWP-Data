import datetime as dt
import json
from unittest.mock import patch

import numpy as np
import pandas as pd
import xarray as xr

from src.cli import main as cli_main
from src.components.base import DownloadSummary
from src.components.grib_index import merge_byte_ranges, parse_ecmwf_index, parse_noaa_idx
from src.config import load_config, run_pipeline
from src.processing import extract_point_timeseries, grib_to_netcdf, subset_bbox


def _synthetic_dataset() -> xr.Dataset:
    lats = np.array([45.0, 40.0, 35.0])
    lons = np.array([350.0, 10.0, 30.0])  # 0..360 convention
    steps = pd.to_timedelta([0, 3], unit="h")
    temp = np.arange(18, dtype=np.float32).reshape(2, 3, 3) + 273.15
    return xr.Dataset(
        {"t2m": (("step", "latitude", "longitude"), temp)},
        coords={"step": steps, "latitude": lats, "longitude": lons},
    )


class TestGribIndex:
    def test_merge_byte_ranges(self):
        merged = merge_byte_ranges([(100, 199), (0, 99), (300, 350), (340, 400)])
        assert merged == [(0, 199), (300, 400)]

    def test_parse_noaa_idx(self):
        idx = (
            "1:0:d=2025010100:PRMSL:mean sea level:anl:\n"
            "2:50:d=2025010100:TMP:2 m above ground:anl:\n"
            "3:120:d=2025010100:UGRD:10 m above ground:anl:\n"
        )
        assert parse_noaa_idx(idx, ["PRMSL", "TMP:2 m above ground"]) == [(0, 119)]

    def test_parse_ecmwf_index(self):
        text = "\n".join(
            [
                json.dumps({"param": "2t", "levtype": "sfc", "_offset": 10, "_length": 20}),
                json.dumps({"param": "t", "levtype": "pl", "levelist": "850", "_offset": 30, "_length": 40}),
                json.dumps({"param": "t", "levtype": "pl", "levelist": "500", "_offset": 200, "_length": 25}),
            ]
        )
        assert parse_ecmwf_index(text, ["2t", "t:pl:850"]) == [(10, 69)]


class TestProcessing:
    def test_subset_bbox_handles_360_longitudes(self):
        ds = _synthetic_dataset()
        sub = subset_bbox(ds, bbox=(-15.0, 35.0, 42.0, 34.0))
        assert list(sub.latitude.values) == [40.0, 35.0]
        assert list(sub.longitude.values) == [-10.0, 10.0, 30.0]

    @patch("src.processing.open_grib_dataset")
    def test_grib_to_netcdf_writes_valid_netcdf4(self, mock_open, tmp_path):
        mock_open.return_value = _synthetic_dataset()
        out_nc = tmp_path / "out.nc"

        result = grib_to_netcdf(["dummy.grib2"], out_nc, bbox=(-15.0, 35.0, 45.0, 35.0))
        assert result == out_nc
        assert out_nc.exists()

        with xr.open_dataset(out_nc, engine="netcdf4") as loaded:
            assert "t2m" in loaded.data_vars
            assert loaded.sizes["step"] == 2

    @patch("src.processing.open_grib_dataset")
    def test_extract_point_timeseries(self, mock_open):
        mock_open.return_value = _synthetic_dataset()
        df = extract_point_timeseries(["dummy.grib2"], lat=40.1, lon=29.8, variables=["t2m"])
        assert len(df) == 2
        assert "t2m" in df.columns


class TestConfigAndCLI:
    def test_load_and_run_toml_pipeline(self, tmp_path):
        cfg_file = tmp_path / "pipeline.toml"
        cfg_file.write_text(
            f"""
output_dir = "{tmp_path / 'data'}"
max_workers = 2
verify_run = false

[[jobs]]
model = "gfs"
domain = "gfs025"
max_forecast_hour = 3
use_aws = true

[[jobs]]
model = "eccc"
domain = "gdps"
max_forecast_hour = 6
""",
            encoding="utf-8",
        )
        cfg = load_config(cfg_file)
        assert len(cfg.jobs) == 2

        with (
            patch("src.config.GFSDownloader.download") as mock_gfs,
            patch("src.config.ECCCDownloader.download") as mock_eccc,
        ):
            mock_gfs.return_value = DownloadSummary(downloaded=[tmp_path / "f000"])
            mock_eccc.return_value = DownloadSummary(downloaded=[tmp_path / "gdps.grib2"])
            summaries = run_pipeline(cfg_file)
            assert len(summaries) == 2
            assert all(s.ok for s in summaries)
            mock_gfs.assert_called_once()
            mock_eccc.assert_called_once()

    def test_cli_list_models(self, capsys):
        exit_code = cli_main(["--no-log-file", "list-models"])
        assert exit_code == 0
        captured = capsys.readouterr().out
        assert "gfs025" in captured
        assert "icon-d2" in captured
        assert "arome_france_001" in captured
        assert "gdps" in captured
        assert "meps" in captured
        assert "era5_single" in captured

    @patch("src.config.GFSDownloader.download")
    def test_cli_download_gfs(self, mock_dl, tmp_path):
        mock_dl.return_value = DownloadSummary(downloaded=[tmp_path / "f000"])
        exit_code = cli_main(
            [
                "--no-log-file",
                "download",
                "gfs",
                "--domain",
                "gfs025",
                "--output-dir",
                str(tmp_path),
                "--run",
                "2025-01-01T00:00:00Z",
                "--max-hour",
                "0",
                "--aws",
            ]
        )
        assert exit_code == 0
        mock_dl.assert_called_once()
        kwargs = mock_dl.call_args.kwargs
        assert kwargs["run"] == dt.datetime(2025, 1, 1, 0, 0, 0, tzinfo=dt.timezone.utc)
        assert kwargs["use_aws"] is True

    @patch("src.config.ERA5Downloader.download")
    def test_cli_download_era5(self, mock_era5, tmp_path):
        mock_era5.return_value = DownloadSummary(downloaded=[tmp_path / "era5.nc"])
        exit_code = cli_main(
            [
                "--no-log-file",
                "download",
                "era5",
                "--domain",
                "era5_single",
                "--output-dir",
                str(tmp_path),
                "--dates",
                "2025-01-01",
                "--bbox",
                "25",
                "46",
                "43",
                "35",
            ]
        )
        assert exit_code == 0
        mock_era5.assert_called_once()

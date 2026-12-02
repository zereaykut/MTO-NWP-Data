import datetime as dt
import json
import re
from unittest.mock import patch

import numpy as np
import pandas as pd
import xarray as xr

from src.cli import main as cli_main
from src.components.base import DownloadSummary
from src.components.grib_index import merge_byte_ranges, parse_ecmwf_index, parse_noaa_idx
from src.config import load_config, run_pipeline
from src.processing import (
    build_netcdf_filename,
    extract_point_timeseries,
    grib_to_netcdf,
    merge_nwp_datasets,
    resolve_netcdf_output_path,
    sanitize_filename_component,
    subset_bbox,
)


def _synthetic_dataset() -> xr.Dataset:
    lats = np.array([45.0, 40.0, 35.0])
    lons = np.array([350.0, 10.0, 30.0])  # 0..360 convention
    steps = pd.to_timedelta([0, 3], unit="h")
    temp = np.arange(18, dtype=np.float32).reshape(2, 3, 3) + 273.15
    return xr.Dataset(
        {"t2m": (("step", "latitude", "longitude"), temp)},
        coords={"step": steps, "latitude": lats, "longitude": lons},
    )


def _make_tile_piece(
    var_name: str,
    lats: list[float],
    lons: list[float],
    step_hours: int,
    level_coord: tuple[str, float] | None = None,
    fill_value: float = 1.0,
) -> xr.Dataset:
    base_time = np.datetime64("2025-01-01T00:00:00")
    step_td = np.timedelta64(step_hours, "h")
    data = np.full((len(lats), len(lons)), fill_value, dtype=np.float32)
    coords = {
        "time": base_time,
        "step": step_td,
        "valid_time": base_time + step_td,
        "latitude": ("latitude", np.array(lats, dtype=np.float64)),
        "longitude": ("longitude", np.array(lons, dtype=np.float64)),
    }
    if level_coord is not None:
        coords[level_coord[0]] = level_coord[1]
    return xr.Dataset({var_name: (("latitude", "longitude"), data)}, coords=coords)


class TestCrossPlatformNaming:
    def test_sanitize_filename_component_cross_platform(self):
        assert sanitize_filename_component("icon:eu/v1*test?") == "icon_eu_v1_test"
        assert sanitize_filename_component("CON") == "_CON"
        assert sanitize_filename_component("  ...  ") == "nwp"

    def test_build_netcdf_filename_no_illegal_chars(self):
        ts = dt.datetime(2026, 12, 2, 17, 25, 52, tzinfo=dt.timezone(dt.timedelta(hours=3)))
        fname = build_netcdf_filename("icon", "icon-eu", converted_at=ts)
        assert fname == "icon_icon-eu_20261202T142552Z.nc"
        assert re.match(r"^[A-Za-z0-9._-]+$", fname)
        assert ":" not in fname

    def test_resolve_netcdf_output_path_dir_vs_file(self, tmp_path):
        ts = dt.datetime(2026, 12, 2, 12, 0, 0, tzinfo=dt.timezone.utc)
        dir_target = resolve_netcdf_output_path(tmp_path / "nc_out", model="gfs", domain="gfs025", converted_at=ts)
        assert dir_target == tmp_path / "nc_out" / "gfs_gfs025_20261202T120000Z.nc"

        file_target = resolve_netcdf_output_path(tmp_path / "custom.nc", model="gfs", domain="gfs025", converted_at=ts)
        assert file_target == tmp_path / "custom.nc"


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

    def test_subset_bbox_handles_unstructured_icosahedral_grid(self):
        ds = xr.Dataset(
            {"t2m": (("values",), np.array([280.0, 285.0, 290.0], dtype=np.float32))},
            coords={
                "latitude": ("values", np.array([36.0, 41.0, 52.0])),
                "longitude": ("values", np.array([350.0, 29.0, 10.0])),
            },
        )
        sub = subset_bbox(ds, bbox=(25.0, 45.0, 43.0, 35.0))
        assert sub.sizes["values"] == 1
        assert float(sub["t2m"].values[0]) == 285.0

    def test_merge_nwp_datasets_spatial_tiles_temporal_steps_and_levels(self):
        # Simulate ICON-like files split spatially (South/North tiles), temporally (0h, 3h),
        # and across variables with conflicting scalar level coords (2m vs 10m vs meanSea).
        pieces = [
            _make_tile_piece("t2m", [35.0, 37.0], [26.0, 28.0], step_hours=0, level_coord=("heightAboveGround", 2.0), fill_value=280.0),
            _make_tile_piece("t2m", [39.0, 41.0], [26.0, 28.0], step_hours=0, level_coord=("heightAboveGround", 2.0), fill_value=275.0),
            _make_tile_piece("t2m", [35.0, 37.0], [26.0, 28.0], step_hours=3, level_coord=("heightAboveGround", 2.0), fill_value=282.0),
            _make_tile_piece("t2m", [39.0, 41.0], [26.0, 28.0], step_hours=3, level_coord=("heightAboveGround", 2.0), fill_value=277.0),
            _make_tile_piece("u10", [35.0, 37.0], [26.0, 28.0], step_hours=0, level_coord=("heightAboveGround", 10.0), fill_value=5.0),
            _make_tile_piece("u10", [39.0, 41.0], [26.0, 28.0], step_hours=3, level_coord=("heightAboveGround", 10.0), fill_value=7.0),
            _make_tile_piece("pmsl", [35.0, 37.0, 39.0, 41.0], [26.0, 28.0], step_hours=0, level_coord=("meanSea", 0.0), fill_value=101325.0),
        ]

        merged = merge_nwp_datasets(pieces)
        assert set(merged.data_vars) == {"t2m", "u10", "pmsl"}
        assert list(merged.latitude.values) == [35.0, 37.0, 39.0, 41.0]
        assert list(merged.longitude.values) == [26.0, 28.0]
        assert merged.sizes["step"] == 2
        assert "valid_time" in merged.coords
        assert merged["t2m"].attrs["level_heightAboveGround"] == 2.0
        assert merged["u10"].attrs["level_heightAboveGround"] == 10.0
        # Check spatial & temporal alignment accuracy
        assert float(merged["t2m"].sel(latitude=35.0, longitude=26.0).isel(time=0, step=0)) == 280.0
        assert float(merged["t2m"].sel(latitude=41.0, longitude=28.0).isel(time=0, step=1)) == 277.0

    def test_merge_nwp_datasets_promotes_varying_pressure_levels(self):
        p850 = _make_tile_piece("t", [40.0], [30.0], step_hours=0, level_coord=("isobaricInhPa", 850.0), fill_value=278.0)
        p500 = _make_tile_piece("t", [40.0], [30.0], step_hours=0, level_coord=("isobaricInhPa", 500.0), fill_value=252.0)

        merged = merge_nwp_datasets([p850, p500])
        assert "isobaricInhPa" in merged.dims
        assert sorted(merged.isobaricInhPa.values.tolist()) == [500.0, 850.0]

    @patch("src.processing.open_grib_dataset")
    def test_grib_to_netcdf_writes_valid_netcdf4_with_model_filename(self, mock_open, tmp_path):
        mock_open.return_value = _synthetic_dataset()
        fixed_ts = dt.datetime(2026, 12, 2, 17, 25, 52, tzinfo=dt.timezone.utc)

        result = grib_to_netcdf(
            ["dummy.grib2"],
            tmp_path,
            bbox=(-15.0, 35.0, 45.0, 35.0),
            model="icon",
            domain="icon-eu",
            converted_at=fixed_ts,
        )
        assert result == tmp_path / "icon_icon-eu_20261202T172552Z.nc"
        assert result.exists()

        with xr.open_dataset(result, engine="netcdf4") as loaded:
            assert "t2m" in loaded.data_vars
            assert loaded.sizes["step"] == 2
            assert loaded.attrs["nwp_model"] == "icon"
            assert loaded.attrs["nwp_domain"] == "icon-eu"

    @patch("src.processing.open_grib_dataset")
    def test_extract_point_timeseries(self, mock_open):
        mock_open.return_value = _synthetic_dataset()
        df = extract_point_timeseries(["dummy.grib2"], lat=40.1, lon=29.8, variables=["t2m"])
        assert len(df) == 2
        assert "t2m" in df.columns


class TestConfigAndCLI:
    def test_load_and_run_toml_pipeline_with_save_netcdf(self, tmp_path):
        nc_dir = tmp_path / "netcdf_archive"
        cfg_file = tmp_path / "pipeline.toml"
        cfg_file.write_text(
            f"""
output_dir = "{tmp_path / 'data'}"
max_workers = 2
verify_run = false

[[jobs]]
model = "icon"
domain = "icon-eu"
steps = [0, 1]
save_netcdf = true
netcdf_dir = "{nc_dir}"
""",
            encoding="utf-8",
        )
        cfg = load_config(cfg_file)
        assert cfg.jobs[0].save_netcdf is True

        with (
            patch("src.config.ICONDownloader.download") as mock_icon,
            patch("src.config.grib_to_netcdf") as mock_to_nc,
        ):
            mock_icon.return_value = DownloadSummary(downloaded=[tmp_path / "icon_000.grib2"])
            summaries = run_pipeline(cfg_file)
            assert len(summaries) == 1
            assert summaries[0].ok
            mock_to_nc.assert_called_once()
            nc_out = mock_to_nc.call_args[0][1]
            assert nc_out.parent == nc_dir
            assert re.match(r"^icon_icon-eu_\d{8}T\d{6}Z\.nc$", nc_out.name)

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

    @patch("src.config.grib_to_netcdf")
    @patch("src.config.GFSDownloader.download")
    def test_cli_download_gfs_with_auto_netcdf(self, mock_dl, mock_to_nc, tmp_path):
        mock_dl.return_value = DownloadSummary(downloaded=[tmp_path / "f000"])
        nc_dir = tmp_path / "nc"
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
                "--netcdf",
                "--netcdf-dir",
                str(nc_dir),
            ]
        )
        assert exit_code == 0
        mock_dl.assert_called_once()
        mock_to_nc.assert_called_once()
        nc_out = mock_to_nc.call_args[0][1]
        assert nc_out.parent == nc_dir
        assert re.match(r"^gfs_gfs025_\d{8}T\d{6}Z\.nc$", nc_out.name)

    def test_cli_convert_real_netcdf_tiles_by_model(self, tmp_path):
        # Write two real spatially & temporally split NetCDF tile files and combine via `mto-nwp convert`
        p1 = tmp_path / "tile_south.nc"
        p2 = tmp_path / "tile_north.nc"
        _make_tile_piece("t2m", [36.0], [28.0], step_hours=0, level_coord=("heightAboveGround", 2.0), fill_value=281.0).to_netcdf(p1)
        _make_tile_piece("t2m", [40.0], [28.0], step_hours=3, level_coord=("heightAboveGround", 2.0), fill_value=276.0).to_netcdf(p2)

        out_dir = tmp_path / "converted"
        exit_code = cli_main(
            [
                "--no-log-file",
                "convert",
                str(p1),
                str(p2),
                "--model",
                "icon",
                "--domain",
                "icon-eu",
                "--out-dir",
                str(out_dir),
            ]
        )
        assert exit_code == 0
        created = list(out_dir.glob("icon_icon-eu_*.nc"))
        assert len(created) == 1
        with xr.open_dataset(created[0], engine="netcdf4") as ds:
            assert ds.sizes["latitude"] == 2
            assert ds.sizes["step"] == 2
            assert ds.attrs["nwp_model"] == "icon"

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

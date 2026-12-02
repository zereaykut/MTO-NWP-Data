import bz2
import datetime as dt
import json
from unittest.mock import MagicMock, patch

import pytest
import requests

from src.components.arpage import ARPEGEDownloader as LegacyARPEGEDownloader
from src.components.arpege import ARPEGEDownloader
from src.components.bom import BOMDownloader
from src.components.eccc import ECCCDownloader
from src.components.ecmwf import ECMWFDownloader
from src.components.era5 import ERA5Downloader
from src.components.gfs import DOMAINS as GFS_DOMAINS, GFSDownloader
from src.components.icon import ICONDownloader
from src.components.jma import JMADownloader
from src.components.metno import MetNoDownloader


FIXED_DATE = dt.datetime(2025, 1, 1, 0, 0, 0, tzinfo=dt.timezone.utc)


def _make_mock_response(content: bytes = b"grib-data", status_code: int = 200, text: str = ""):
    resp = MagicMock()
    resp.status_code = status_code
    resp.text = text
    resp.iter_content.return_value = [content]
    resp.raise_for_status.return_value = None
    resp.__enter__.return_value = resp
    resp.__exit__.return_value = False
    return resp


class TestGFSDownloader:
    @patch("src.components.base.requests.Session")
    def test_gfs_download_nomads_and_aws(self, mock_session_cls, tmp_path):
        session = mock_session_cls.return_value
        session.__enter__.return_value = session
        session.get.return_value = _make_mock_response(b"gfs-bytes")

        gfs = GFSDownloader(domain="gfs025", output_dir=tmp_path, max_workers=1)
        summary = gfs.download(run=FIXED_DATE, max_forecast_hour=0, use_aws=True)

        assert summary.ok
        assert len(summary.downloaded) == 1
        assert summary.downloaded[0].read_bytes() == b"gfs-bytes"
        url_used = session.get.call_args_list[0][0][0]
        assert url_used.startswith("https://noaa-gfs-bdp-pds.s3.amazonaws.com/")
        assert "gfs.20250101/00/atmos/gfs.t00z.pgrb2.0p25.f000" in url_used

    @pytest.mark.parametrize(
        "domain,expected_fragment",
        [
            ("gfs025", "gfs.20250101/00/atmos/gfs.t00z.pgrb2.0p25.f000"),
            ("gfs050", "gfs.20250101/00/atmos/gfs.t00z.pgrb2.0p50.f000"),
            ("gfs100", "gfs.20250101/00/atmos/gfs.t00z.pgrb2.1p00.f000"),
            ("gfs013", "gfs.20250101/00/atmos/gfs.t00z.sfluxgrbf000.grib2"),
            ("gdas025", "gdas.20250101/00/atmos/gdas.t00z.pgrb2.0p25.f000"),
            ("gfs025_ens", "gefs.20250101/00/atmos/pgrb2sp25/gec00.t00z.pgrb2s.0p25.f000"),
            ("gfs05_ens", "gefs.20250101/00/atmos/pgrb2ap5/gec00.t00z.pgrb2a.0p50.f000"),
            ("gfswave025", "gfs.20250101/00/wave/gridded/gfswave.t00z.global.0p25.f000.grib2"),
            ("gfswave016", "gfs.20250101/00/wave/gridded/gfswave.t00z.global.0p16.f000.grib2"),
            ("gfswave025_ens", "gefs.20250101/00/wave/gridded/gefs.wave.t00z.c00.global.0p25.f000.grib2"),
            ("aigfs", "aigfs.20250101/00/model/atmos/grib2/aigfs.t00z.sfc.f000.grib2"),
            ("graphcastgfs", "graphcastgfs.20250101/00/forecasts_13_levels/graphcastgfs.t00z.pgrb2.0p25.f000"),
            ("nbm_conus", "blend.20250101/00/core/blend.t00z.core.f000.co.grib2"),
            ("nbm_ak", "blend.20250101/00/core/blend.t00z.core.f000.ak.grib2"),
            ("nam_conus", "nam.20250101/nam.t00z.awphys00.tm00.grib2"),
            ("rap_conus", "rap.20250101/rap.t00z.awp130pgrbf00.grib2"),
            ("hrrr_conus", "hrrr.20250101/conus/hrrr.t00z.wrfsfcf00.grib2"),
            ("hrrr_conus_15min", "hrrr.20250101/conus/hrrr.t00z.wrfsubhf00.grib2"),
            ("rrfs_conus", "rrfs.20250101/00/rrfs.t00z.prslev.3km.f000.conus.grib2"),
            ("rrfs_hi", "rrfs.20250101/00/rrfs.t00z.prslev.2p5km.f000.hi.grib2"),
        ],
    )
    def test_all_gfs_domains_build_distinct_urls(self, domain, expected_fragment, tmp_path):
        assert domain in GFS_DOMAINS
        gfs = GFSDownloader(domain=domain, output_dir=tmp_path)
        url = gfs._build_gfs_urls(FIXED_DATE, forecast_hour=0, member=0, use_aws=True)[0]
        assert expected_fragment in url

    def test_gfs_ensemble_member_formatting(self, tmp_path):
        gfs = GFSDownloader(domain="gfs025_ens", output_dir=tmp_path)
        url_ctrl = gfs._build_gfs_urls(FIXED_DATE, 3, member=0, use_aws=True)[0]
        url_p05 = gfs._build_gfs_urls(FIXED_DATE, 3, member=5, use_aws=True)[0]
        assert "gec00.t00z" in url_ctrl
        assert "gep05.t00z" in url_p05

    def test_gfs_nomads_bbox_filter_url(self, tmp_path):
        gfs = GFSDownloader(domain="gfs025", output_dir=tmp_path)
        recent_run = dt.datetime.now(dt.timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
        url = gfs._build_gfs_urls(
            recent_run,
            forecast_hour=6,
            use_aws=False,
            bbox=(25.0, 46.0, 43.0, 35.0),
            variables=["TMP", "UGRD"],
        )[0]
        assert "filter_gfs_0p25.pl" in url
        assert "leftlon=25.0" in url
        assert "var_TMP=on" in url
        assert "var_UGRD=on" in url

    @patch("src.components.base.requests.Session")
    def test_gfs_idx_partial_range_download(self, mock_session_cls, tmp_path):
        idx_content = (
            "1:0:d=2025010100:PRMSL:mean sea level:anl:\n"
            "2:100:d=2025010100:TMP:2 m above ground:anl:\n"
            "3:250:d=2025010100:RH:2 m above ground:anl:\n"
        )
        session = mock_session_cls.return_value
        session.__enter__.return_value = session
        session.get.side_effect = [
            _make_mock_response(text=idx_content),
            _make_mock_response(b"TMP_SLICE"),
        ]

        gfs = GFSDownloader(domain="gfs025", output_dir=tmp_path, max_workers=1)
        summary = gfs.download(
            run=FIXED_DATE,
            max_forecast_hour=0,
            use_aws=True,
            variables=["TMP:2 m above ground"],
        )

        assert summary.ok
        assert len(summary.downloaded) == 1
        assert summary.downloaded[0].read_bytes() == b"TMP_SLICE"
        range_call_headers = session.get.call_args_list[1][1]["headers"]
        assert range_call_headers == {"Range": "bytes=100-249"}


class TestECMWFDownloader:
    @patch("src.components.base.requests.Session")
    def test_ecmwf_06z_uses_scda_and_auto_run(self, mock_session_cls, tmp_path):
        session = mock_session_cls.return_value
        session.__enter__.return_value = session
        session.get.return_value = _make_mock_response(b"ecmwf-bytes")

        ecmwf = ECMWFDownloader(domain="ifs025", output_dir=tmp_path, max_workers=1)
        run_06z = dt.datetime(2025, 1, 1, 6, 0, 0, tzinfo=dt.timezone.utc)
        summary = ecmwf.download(run=run_06z, max_forecast_hour=0)

        assert summary.ok
        url_used = session.get.call_args_list[0][0][0]
        assert "20250101/06z/ifs/0p25/scda/20250101060000-0h-scda-fc.grib2" in url_used

    def test_ecmwf_0p4_legacy_url(self, tmp_path):
        ecmwf = ECMWFDownloader(domain="ifs04", output_dir=tmp_path)
        url = ecmwf.domain.get_urls(ecmwf.BASE_URL, FIXED_DATE, 0)[0]
        assert "20250101/00z/0p4-beta/oper/20250101000000-0h-oper-fc.grib2" in url

    @patch("src.components.base.requests.Session")
    def test_ecmwf_run_none_auto_detects(self, mock_session_cls, tmp_path):
        session = mock_session_cls.return_value
        session.__enter__.return_value = session
        session.get.return_value = _make_mock_response(b"ecmwf-auto")

        ecmwf = ECMWFDownloader(domain="aifs025_single", output_dir=tmp_path, max_workers=1)
        summary = ecmwf.download(run=None, max_forecast_hour=0, verify_run=False)
        assert summary.ok
        assert len(summary.downloaded) == 1

    @patch("src.components.base.requests.Session")
    def test_ecmwf_index_range_download(self, mock_session_cls, tmp_path):
        index_lines = "\n".join(
            [
                json.dumps({"param": "2t", "levtype": "sfc", "_offset": 0, "_length": 50}),
                json.dumps({"param": "msl", "levtype": "sfc", "_offset": 200, "_length": 40}),
            ]
        )
        session = mock_session_cls.return_value
        session.__enter__.return_value = session
        session.get.side_effect = [
            _make_mock_response(text=index_lines),
            _make_mock_response(b"MSL_DATA"),
        ]

        ecmwf = ECMWFDownloader(domain="ifs025", output_dir=tmp_path, max_workers=1)
        summary = ecmwf.download(run=FIXED_DATE, max_forecast_hour=0, variables=["msl"])

        assert summary.ok
        assert summary.downloaded[0].read_bytes() == b"MSL_DATA"
        assert session.get.call_args_list[1][1]["headers"] == {"Range": "bytes=200-239"}


class TestDWDDownloader:
    @patch("src.components.base.requests.Session")
    def test_icon_eu_stream_bz2_decompression(self, mock_session_cls, tmp_path):
        raw_payload = b"GRIB2_DECOMPRESSED_ICON_PAYLOAD"
        compressed = bz2.compress(raw_payload)

        session = mock_session_cls.return_value
        session.__enter__.return_value = session
        session.get.return_value = _make_mock_response(compressed)

        icon = ICONDownloader(output_dir=tmp_path, domain="icon-eu", max_workers=1)
        summary = icon.download(variables=["t_2m"], steps=[0], run=FIXED_DATE)

        assert summary.ok
        assert len(summary.downloaded) == 1
        out_file = summary.downloaded[0]
        assert out_file.name == "icon-eu_europe_regular-lat-lon_single-level_2025010100_000_T_2M.grib2"
        assert out_file.read_bytes() == raw_payload

    @pytest.mark.parametrize(
        "domain,var,expected",
        [
            ("icon", "t", "opendata.dwd.de/weather/nwp/icon/grib/00/t/icon_global_icosahedral_single-level_2025010100_006_T.grib2.bz2"),
            ("icon-d2", "t_2m", "opendata.dwd.de/weather/nwp/icon-d2/grib/00/t_2m/icon-d2_germany_icosahedral_single-level_2025010100_006_t_2m.grib2.bz2"),
            ("icon-eu-eps", "u_10m", "opendata.dwd.de/weather/nwp/icon-eu-eps/grib/00/u_10m/icon-eu-eps_europe_icosahedral_single-level_2025010100_006_u_10m.grib2.bz2"),
            ("icon-d2-eps", "t_2m", "opendata.dwd.de/weather/nwp/icon-d2-eps/grib/00/t_2m/icon-d2-eps_germany_icosahedral_single-level_2025010100_006_t_2m.grib2.bz2"),
            ("gwam", "mwd", "opendata.dwd.de/weather/maritime/wave_models/gwam/grib/00/mwd/GWAM_MWD_2025010100_006.grib2.bz2"),
            ("ewam", "shww", "opendata.dwd.de/weather/maritime/wave_models/ewam/grib/00/shww/EWAM_SHWW_2025010100_006.grib2.bz2"),
        ],
    )
    def test_dwd_additional_domains_urls(self, domain, var, expected, tmp_path):
        dwd = ICONDownloader(output_dir=tmp_path, domain=domain)
        url = dwd._build_dwd_url(FIXED_DATE, var=var, step=6)
        assert expected in url


class TestMeteoFranceDownloader:
    @patch("src.components.base.requests.Session")
    def test_arpege_packages_and_legacy_alias(self, mock_session_cls, tmp_path):
        assert LegacyARPEGEDownloader is ARPEGEDownloader
        session = mock_session_cls.return_value
        session.__enter__.return_value = session
        session.get.return_value = _make_mock_response(b"arpege-bytes")

        arpege = ARPEGEDownloader(domain="arpege_world", output_dir=tmp_path, max_workers=1)
        summary = arpege.download(run=FIXED_DATE, max_forecast_hour=0, packages=["SP1", "HP1"])

        assert summary.ok
        assert len(summary.downloaded) == 2
        urls = [call[0][0] for call in session.get.call_args_list]
        assert any("arpege/025/SP1" in u and "000H024H" in u for u in urls)
        assert any("arpege/025/HP1" in u and "000H024H" in u for u in urls)

    @patch("src.components.base.requests.Session")
    def test_arome_001_and_0025(self, mock_session_cls, tmp_path):
        session = mock_session_cls.return_value
        session.__enter__.return_value = session
        session.get.return_value = _make_mock_response(b"arome-bytes")

        arome = ARPEGEDownloader(domain="arome_france_001", output_dir=tmp_path, max_workers=1)
        summary = arome.download(run=FIXED_DATE, max_forecast_hour=1)
        assert summary.ok
        assert len(summary.downloaded) == 2
        urls = [call[0][0] for call in session.get.call_args_list]
        assert "arome/001/HP1/arome__001__HP1__00H__2025-01-01T00:00:00Z.grib2" in urls[0]
        assert "arome/001/HP1/arome__001__HP1__01H__2025-01-01T00:00:00Z.grib2" in urls[1]


class TestAdditionalProviders:
    @pytest.mark.parametrize(
        "domain,expected",
        [
            ("gdps", "dd.weather.gc.ca/today/model_gdps/15km/00/000/20250101T00Z_MSC_GDPS_AirTemp_AGL-2m_LatLon0.15_PT000H.grib2"),
            ("rdps", "dd.weather.gc.ca/today/model_rdps/10km/00/000/20250101T00Z_MSC_RDPS_AirTemp_AGL-2m_RLatLon0.09_PT000H.grib2"),
            ("hrdps", "dd.weather.gc.ca/today/model_hrdps/continental/2.5km/00/001/20250101T00Z_MSC_HRDPS_AirTemp_AGL-2m_RLatLon0.0225_PT001H.grib2"),
            ("geps", "dd.weather.gc.ca/today/ensemble/geps/grib2/raw/00/000/20250101T00Z_MSC_GEPS_AirTemp_AGL-2m_LatLon0.5_PT000H.grib2"),
        ],
    )
    def test_eccc_url_generation(self, domain, expected, tmp_path):
        eccc = ECCCDownloader(domain=domain, output_dir=tmp_path)
        step = 1 if domain == "hrdps" else 0
        url = eccc._build_url(FIXED_DATE, step, "AirTemp:AGL-2m")
        assert expected in url

    @patch("src.components.base.requests.Session")
    def test_metno_ncss_subset_and_fileserver(self, mock_session_cls, tmp_path):
        session = mock_session_cls.return_value
        session.__enter__.return_value = session
        session.get.return_value = _make_mock_response(b"netcdf-bytes")

        metno = MetNoDownloader(domain="meps", output_dir=tmp_path)
        summary = metno.download(variables=["air_temperature_2m"], bbox=(5.0, 12.0, 62.0, 58.0))
        assert summary.ok
        url = session.get.call_args_list[0][0][0]
        assert "thredds.met.no/thredds/ncss/grid/mepslatest/" in url
        assert "var=air_temperature_2m" in url
        assert "north=62.0" in url

    @patch("src.components.base.requests.Session")
    def test_jma_gsm_and_msm_urls(self, mock_session_cls, tmp_path):
        session = mock_session_cls.return_value
        session.__enter__.return_value = session
        session.get.return_value = _make_mock_response(b"jma-bytes")

        msm = JMADownloader(domain="msm", output_dir=tmp_path, max_workers=1)
        summary = msm.download(run=FIXED_DATE, max_forecast_hour=0, level_group="Lsurf")
        assert summary.ok
        url = session.get.call_args_list[0][0][0]
        assert "database.rish.kyoto-u.ac.jp/arch/jmadata/data/gpv/original/2025/01/01/" in url
        assert "Z__C_RJTD_20250101000000_MSM_GPV_Rjp_Lsurf_FH00-15_grib2.bin" in url

    @patch("src.components.base.requests.Session")
    def test_bom_open_meteo_download(self, mock_session_cls, tmp_path):
        session = mock_session_cls.return_value
        session.__enter__.return_value = session
        session.get.return_value = _make_mock_response(b'{"hourly": {}}')

        bom = BOMDownloader(domain="access_g", output_dir=tmp_path)
        summary = bom.download(lat=-33.87, lon=151.21, run=FIXED_DATE)
        assert summary.ok
        url = session.get.call_args_list[0][0][0]
        assert "api.open-meteo.com/v1/bom" in url
        assert "latitude=-33.87" in url

    @patch("src.components.era5.cdsapi.Client")
    def test_era5_cdsapi_request(self, mock_client_cls, tmp_path):
        def fake_retrieve(dataset, request, target):
            with open(target, "wb") as f:
                f.write(b"ERA5_NETCDF")

        mock_client_cls.return_value.retrieve.side_effect = fake_retrieve

        era5 = ERA5Downloader(domain="era5_pressure", output_dir=tmp_path)
        summary = era5.download(
            dates=["2025-01-01"],
            hours=["00:00", "12:00"],
            pressure_levels=[850, 500],
            bbox=(25.0, 46.0, 43.0, 35.0),
        )
        assert summary.ok
        assert summary.downloaded[0].read_bytes() == b"ERA5_NETCDF"
        dataset_arg, req_arg, _ = mock_client_cls.return_value.retrieve.call_args[0]
        assert dataset_arg == "reanalysis-era5-pressure-levels"
        assert req_arg["area"] == [43.0, 25.0, 35.0, 46.0]
        assert req_arg["pressure_level"] == ["850", "500"]


class TestResilienceAndValidation:
    @patch("src.components.base.requests.Session")
    def test_atomic_write_removes_partial_on_error(self, mock_session_cls, tmp_path):
        session = mock_session_cls.return_value
        session.__enter__.return_value = session
        bad_resp = MagicMock()
        bad_resp.__enter__.return_value = bad_resp
        bad_resp.__exit__.return_value = False
        bad_resp.raise_for_status.return_value = None
        bad_resp.iter_content.side_effect = requests.ConnectionError("connection dropped")
        session.get.return_value = bad_resp

        gfs = GFSDownloader(domain="gfs025", output_dir=tmp_path, max_workers=1)
        summary = gfs.download(run=FIXED_DATE, max_forecast_hour=0, use_aws=True)

        assert not summary.ok
        assert len(summary.failed) == 1
        assert list(tmp_path.iterdir()) == []

    @patch("src.components.base.requests.Session")
    def test_skip_and_overwrite_existing(self, mock_session_cls, tmp_path):
        session = mock_session_cls.return_value
        session.__enter__.return_value = session
        session.get.return_value = _make_mock_response(b"fresh-data")

        gfs = GFSDownloader(domain="gfs025", output_dir=tmp_path, max_workers=1)
        existing = tmp_path / "gfs.t00z.pgrb2.0p25.f000"
        existing.write_bytes(b"old-data")

        skip_summary = gfs.download(run=FIXED_DATE, max_forecast_hour=0, use_aws=True, overwrite=False)
        assert len(skip_summary.skipped) == 1
        assert existing.read_bytes() == b"old-data"
        assert session.get.call_count == 0

        over_summary = gfs.download(run=FIXED_DATE, max_forecast_hour=0, use_aws=True, overwrite=True)
        assert len(over_summary.downloaded) == 1
        assert existing.read_bytes() == b"fresh-data"

    @patch("src.components.base.requests.Session")
    def test_smart_run_probe_falls_back_to_previous_cycle(self, mock_session_cls, tmp_path):
        session = mock_session_cls.return_value
        session.__enter__.return_value = session

        head_404 = MagicMock(status_code=404)
        head_200 = MagicMock(status_code=200)
        session.head.side_effect = [head_404, head_200]

        gfs = GFSDownloader(domain="gfs025", output_dir=tmp_path)
        fixed_now = dt.datetime(2025, 1, 1, 12, 0, 0, tzinfo=dt.timezone.utc)
        resolved = gfs.detect_latest_run(now=fixed_now, verify=True, use_aws=True)

        assert resolved == dt.datetime(2025, 1, 1, 0, 0, 0, tzinfo=dt.timezone.utc)

    def test_invalid_inputs_raise_value_error(self, tmp_path):
        with pytest.raises(ValueError):
            GFSDownloader(domain="fake_gfs", output_dir=tmp_path)
        with pytest.raises(ValueError):
            ECMWFDownloader(domain="fake_ecmwf", output_dir=tmp_path)
        with pytest.raises(ValueError):
            ICONDownloader(output_dir=tmp_path, domain="fake_icon")
        with pytest.raises(ValueError):
            ARPEGEDownloader(domain="fake_arpege", output_dir=tmp_path)
        with pytest.raises(ValueError):
            ECCCDownloader(domain="fake_eccc", output_dir=tmp_path)
        with pytest.raises(ValueError):
            MetNoDownloader(domain="fake_metno", output_dir=tmp_path)
        with pytest.raises(ValueError):
            JMADownloader(domain="fake_jma", output_dir=tmp_path)
        with pytest.raises(ValueError):
            BOMDownloader(domain="fake_bom", output_dir=tmp_path)
        with pytest.raises(ValueError):
            ERA5Downloader(domain="fake_era5", output_dir=tmp_path)

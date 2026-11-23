import bz2
import datetime as dt
import json
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
import requests

from src.components.arpage import ARPEGEDownloader as LegacyARPEGEDownloader
from src.components.arpege import ARPEGEDownloader
from src.components.ecmwf import ECMWFDownloader
from src.components.gfs import DOMAINS as GFS_DOMAINS, GFSDownloader
from src.components.icon import ICONDownloader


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
            ("gfs013", "gfs.20250101/00/atmos/gfs.t00z.sfluxgrbf000.grib2"),
            ("gfs025_ens", "gefs.20250101/00/atmos/pgrb2sp25/gec00.t00z.pgrb2s.0p25.f000"),
            ("gfs05_ens", "gefs.20250101/00/atmos/pgrb2ap5/gec00.t00z.pgrb2a.0p50.f000"),
            ("gfswave025", "gfs.20250101/00/wave/gridded/gfswave.t00z.global.0p25.f000.grib2"),
            ("gfswave016", "gfs.20250101/00/wave/gridded/gfswave.t00z.global.0p16.f000.grib2"),
            ("gfswave025_ens", "gefs.20250101/00/wave/gridded/gefs.wave.t00z.c00.global.0p25.f000.grib2"),
            ("nam_conus", "nam.20250101/nam.t00z.awphys00.tm00.grib2"),
            ("hrrr_conus", "hrrr.20250101/conus/hrrr.t00z.wrfsfcf00.grib2"),
            ("hrrr_conus_15min", "hrrr.20250101/conus/hrrr.t00z.wrfsubhf00.grib2"),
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


class TestICONDownloader:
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

    def test_icon_global_url_with_level(self, tmp_path):
        icon = ICONDownloader(output_dir=tmp_path, domain="icon")
        url = icon._build_dwd_url(FIXED_DATE, var="t", step=6, level_type="pressure-level", level=850)
        assert "opendata.dwd.de/weather/nwp/icon/grib/00/t/" in url
        assert "icon_global_icosahedral_pressure-level_2025010100_006_850_T.grib2.bz2" in url


class TestARPEGEDownloader:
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

        # 12:00 - 4h -> floored to 06:00 (404), falls back to 00:00 (200)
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

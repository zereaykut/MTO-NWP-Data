"""GRIB2 post-processing utilities powered by xarray, cfgrib, pandas, and NetCDF4."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

import numpy as np
import pandas as pd
import xarray as xr

from src.logger import get_logger

logger = get_logger()

BBox = Tuple[float, float, float, float]  # (min_lon, max_lon, max_lat, min_lat)


def _find_coord_names(ds: xr.Dataset) -> Tuple[str, str]:
    lat_name = "latitude" if "latitude" in ds.coords else "lat"
    lon_name = "longitude" if "longitude" in ds.coords else "lon"
    if lat_name not in ds.coords or lon_name not in ds.coords:
        raise ValueError(f"Dataset must contain latitude/longitude coordinates; found {list(ds.coords)}")
    return lat_name, lon_name


def _normalize_longitudes_to_180(ds: xr.Dataset, lon_name: str) -> xr.Dataset:
    lon_vals = ds.coords[lon_name].values
    if np.nanmax(lon_vals) > 180.0:
        ds = ds.assign_coords({lon_name: (((lon_vals + 180.0) % 360.0) - 180.0)})
        ds = ds.sortby(lon_name)
    return ds


def subset_bbox(ds: xr.Dataset, bbox: BBox) -> xr.Dataset:
    """
    Subset an xarray Dataset to ``bbox = (min_lon, max_lon, max_lat, min_lat)``.

    Automatically handles datasets with 0..360 longitudes and descending latitudes.
    """
    min_lon, max_lon, max_lat, min_lat = bbox
    lat_name, lon_name = _find_coord_names(ds)
    ds = _normalize_longitudes_to_180(ds, lon_name)

    lat_vals = ds.coords[lat_name].values
    lat_slice = slice(max_lat, min_lat) if lat_vals[0] > lat_vals[-1] else slice(min_lat, max_lat)
    lon_slice = slice(min_lon, max_lon)

    return ds.sel({lat_name: lat_slice, lon_name: lon_slice})


def open_grib_dataset(
    grib_paths: Sequence[Path | str] | Path | str,
    filter_by_keys: Optional[Dict[str, Any]] = None,
) -> xr.Dataset:
    """
    Open one or more GRIB2 files as a combined xarray Dataset via cfgrib.

    Disables persistent `.idx` sidecar files via ``indexpath=""``.
    """
    if isinstance(grib_paths, (Path, str)):
        paths = [Path(grib_paths)]
    else:
        paths = [Path(p) for p in grib_paths]

    if not paths:
        raise ValueError("grib_paths must not be empty")

    backend_kwargs: Dict[str, Any] = {"indexpath": ""}
    if filter_by_keys:
        backend_kwargs["filter_by_keys"] = dict(filter_by_keys)

    if len(paths) == 1:
        return xr.open_dataset(paths[0], engine="cfgrib", backend_kwargs=backend_kwargs)

    datasets: List[xr.Dataset] = []
    try:
        for path in sorted(paths):
            datasets.append(xr.open_dataset(path, engine="cfgrib", backend_kwargs=backend_kwargs))
        combined = xr.combine_by_coords(datasets, combine_attrs="override")
        if isinstance(combined, xr.Dataset):
            return combined.load()
        return combined
    finally:
        for ds in datasets:
            ds.close()


def grib_to_netcdf(
    grib_paths: Sequence[Path | str] | Path | str,
    output_nc: Path | str,
    bbox: Optional[BBox] = None,
    filter_by_keys: Optional[Dict[str, Any]] = None,
    complevel: int = 4,
) -> Path:
    """Convert one or more GRIB2 files into a compressed NetCDF4 file atomically."""
    out_path = Path(output_nc)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = out_path.with_name(f"{out_path.name}.part")

    ds = open_grib_dataset(grib_paths, filter_by_keys=filter_by_keys)
    try:
        if bbox is not None:
            ds = subset_bbox(ds, bbox)

        encoding = {
            var: {"zlib": True, "complevel": complevel}
            for var in ds.data_vars
        }
        ds.to_netcdf(tmp_path, format="NETCDF4", engine="netcdf4", encoding=encoding)
        tmp_path.replace(out_path)
        logger.info(f"Wrote NetCDF4 dataset: {out_path}")
        return out_path
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise
    finally:
        ds.close()


def extract_point_timeseries(
    grib_paths: Sequence[Path | str] | Path | str,
    lat: float,
    lon: float,
    variables: Optional[Sequence[str]] = None,
    method: str = "nearest",
    filter_by_keys: Optional[Dict[str, Any]] = None,
) -> pd.DataFrame:
    """
    Extract a tidy pandas DataFrame for a single geographic coordinate ``(lat, lon)``.
    """
    ds = open_grib_dataset(grib_paths, filter_by_keys=filter_by_keys)
    try:
        if variables:
            available = [v for v in variables if v in ds.data_vars]
            if not available:
                raise ValueError(
                    f"None of requested variables {list(variables)} exist in dataset: {list(ds.data_vars)}"
                )
            ds = ds[available]

        lat_name, lon_name = _find_coord_names(ds)
        ds = _normalize_longitudes_to_180(ds, lon_name)
        target_lon = ((lon + 180.0) % 360.0) - 180.0

        point_ds = ds.sel({lat_name: lat, lon_name: target_lon}, method=method)
        df = point_ds.to_dataframe().reset_index()
        return df
    finally:
        ds.close()

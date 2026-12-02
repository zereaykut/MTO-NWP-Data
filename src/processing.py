"""GRIB2/NetCDF post-processing, spatial-temporal merging, and cross-platform export utilities."""

from __future__ import annotations

import datetime as dt
from pathlib import Path
import re
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

import numpy as np
import pandas as pd
import xarray as xr

from src.logger import get_logger

logger = get_logger()

BBox = Tuple[float, float, float, float]  # (min_lon, max_lon, max_lat, min_lat)

_WINDOWS_RESERVED_NAMES = frozenset(
    {
        "CON",
        "PRN",
        "AUX",
        "NUL",
        *(f"COM{i}" for i in range(1, 10)),
        *(f"LPT{i}" for i in range(1, 10)),
    }
)

_LEVEL_METADATA_SKIP = frozenset({"latitude", "longitude", "lat", "lon", "step", "time", "valid_time", "number"})


def sanitize_filename_component(value: str) -> str:
    """
    Sanitize a string for safe filenames across Linux, macOS, and Windows.

    Replaces colons, slashes, whitespace, and OS-restricted characters with ``_``
    and guards against Windows reserved device names.
    """
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", value.strip())
    cleaned = re.sub(r"_+", "_", cleaned).strip("._-")
    if not cleaned:
        cleaned = "nwp"
    if cleaned.upper() in _WINDOWS_RESERVED_NAMES:
        cleaned = f"_{cleaned}"
    return cleaned


def build_netcdf_filename(
    model: str,
    domain: Optional[str] = None,
    converted_at: Optional[dt.datetime] = None,
    suffix: str = ".nc",
) -> str:
    """
    Build a cross-platform NetCDF filename embedding model, domain, and UTC conversion time.

    Uses ``YYYYMMDDTHHMMSSZ`` (no colons) so the name is valid on Linux, Windows, and macOS.
    """
    ts = converted_at or dt.datetime.now(dt.timezone.utc)
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=dt.timezone.utc)
    else:
        ts = ts.astimezone(dt.timezone.utc)

    ts_str = ts.strftime("%Y%m%dT%H%M%SZ")
    parts = [sanitize_filename_component(model.lower())]
    if domain:
        parts.append(sanitize_filename_component(domain.lower()))
    parts.append(ts_str)

    ext = suffix if suffix.startswith(".") else f".{suffix}"
    return f"{'_'.join(parts)}{ext}"


def resolve_netcdf_output_path(
    target: Optional[Path | str],
    model: str,
    domain: Optional[str] = None,
    default_dir: Optional[Path | str] = None,
    converted_at: Optional[dt.datetime] = None,
) -> Path:
    """
    Resolve a NetCDF output path.

    If ``target`` is omitted or points to a directory (no ``.nc``/``.nc4`` extension),
    generates a model- and timestamp-tagged filename inside that directory.
    """
    filename = build_netcdf_filename(model=model, domain=domain, converted_at=converted_at)
    if target is None:
        base_dir = Path(default_dir) if default_dir is not None else Path("weather_data") / sanitize_filename_component(model.lower())
        return base_dir / filename

    target_path = Path(target)
    if target_path.exists() and target_path.is_dir():
        return target_path / filename
    if target_path.suffix.lower() not in (".nc", ".nc4"):
        return target_path / filename

    safe_name = sanitize_filename_component(target_path.stem) + target_path.suffix.lower()
    return target_path.with_name(safe_name)


def _find_coord_names(ds: xr.Dataset) -> Tuple[str, str]:
    lat_name = "latitude" if "latitude" in ds.coords else "lat"
    lon_name = "longitude" if "longitude" in ds.coords else "lon"
    if lat_name not in ds.coords or lon_name not in ds.coords:
        raise ValueError(f"Dataset must contain latitude/longitude coordinates; found {list(ds.coords)}")
    return lat_name, lon_name


def _normalize_longitudes_to_180(ds: xr.Dataset, lon_name: str) -> xr.Dataset:
    lon_vals = ds.coords[lon_name].values
    if np.nanmax(lon_vals) > 180.0:
        lon_dims = ds.coords[lon_name].dims
        normalized = ((lon_vals + 180.0) % 360.0) - 180.0
        ds = ds.assign_coords({lon_name: (lon_dims, normalized)})
        if lon_name in ds.dims:
            ds = ds.sortby(lon_name)
    return ds


def _normalize_spatial_coords(ds: xr.Dataset) -> xr.Dataset:
    if ("latitude" not in ds.coords and "lat" not in ds.coords) or (
        "longitude" not in ds.coords and "lon" not in ds.coords
    ):
        return ds

    lat_name, lon_name = _find_coord_names(ds)
    ds = _normalize_longitudes_to_180(ds, lon_name)
    if lat_name in ds.dims:
        lat_vals = ds.coords[lat_name].values
        if len(lat_vals) > 1 and lat_vals[0] > lat_vals[-1]:
            ds = ds.sortby(lat_name)
    if lon_name in ds.dims:
        lon_vals = ds.coords[lon_name].values
        if len(lon_vals) > 1 and lon_vals[0] > lon_vals[-1]:
            ds = ds.sortby(lon_name)
    return ds


def subset_bbox(ds: xr.Dataset, bbox: BBox) -> xr.Dataset:
    """
    Subset an xarray Dataset to ``bbox = (min_lon, max_lon, max_lat, min_lat)``.

    Supports both regular lat/lon grids and unstructured icosahedral grids (e.g. ICON/ICON-D2).
    """
    min_lon, max_lon, max_lat, min_lat = bbox
    lat_name, lon_name = _find_coord_names(ds)
    ds = _normalize_longitudes_to_180(ds, lon_name)

    if lat_name in ds.dims and lon_name in ds.dims:
        lat_vals = ds.coords[lat_name].values
        lat_slice = slice(max_lat, min_lat) if len(lat_vals) > 1 and lat_vals[0] > lat_vals[-1] else slice(min_lat, max_lat)
        lon_slice = slice(min_lon, max_lon)
        return ds.sel({lat_name: lat_slice, lon_name: lon_slice})

    # Unstructured grids (e.g. ICON/ICON-D2 icosahedral `values` dimension)
    lat_da = ds.coords[lat_name]
    lon_da = ds.coords[lon_name]
    mask = (lat_da >= min_lat) & (lat_da <= max_lat) & (lon_da >= min_lon) & (lon_da <= max_lon)
    return ds.where(mask, drop=True)


def _scalar_value_key(arr: np.ndarray) -> Any:
    val = arr.item() if arr.ndim == 0 else arr.tolist()
    return str(val)


def _detect_varying_scalar_coords(datasets: Sequence[xr.Dataset]) -> Set[str]:
    """Find non-dimension scalar coords that take multiple values for the same variable."""
    seen_per_var_coord: Dict[Tuple[str, str], Set[Any]] = {}
    for ds in datasets:
        for var in ds.data_vars:
            for cname, coord in ds.coords.items():
                if cname in ds.dims or coord.ndim != 0 or cname in _LEVEL_METADATA_SKIP:
                    continue
                key = (str(var), str(cname))
                seen_per_var_coord.setdefault(key, set()).add(_scalar_value_key(coord.values))

    varying: Set[str] = set()
    for (_, cname), values in seen_per_var_coord.items():
        if len(values) > 1:
            varying.add(cname)
    return varying


def _prepare_dataset_for_merge(ds: xr.Dataset, varying_level_coords: Set[str]) -> xr.Dataset:
    ds = _normalize_spatial_coords(ds)

    # Promote temporal/ensemble scalar coordinates to 1-element dimensions so concat/merge aligns cleanly
    for dim_coord in ("time", "step", "number"):
        if dim_coord in ds.coords and dim_coord not in ds.dims and ds.coords[dim_coord].ndim == 0:
            ds = ds.expand_dims([dim_coord])

    # Promote varying vertical coordinates (e.g. isobaricInhPa across pressure levels of same var)
    for lvl_coord in sorted(varying_level_coords):
        if lvl_coord in ds.coords and lvl_coord not in ds.dims and ds.coords[lvl_coord].ndim == 0:
            ds = ds.expand_dims([lvl_coord])

    # Align valid_time along step dimension if both exist
    if "valid_time" in ds.coords and "valid_time" not in ds.dims and ds.coords["valid_time"].ndim == 0:
        if "step" in ds.dims and ds.sizes["step"] == 1:
            vt_val = ds.coords["valid_time"].values
            ds = ds.assign_coords(valid_time=("step", [vt_val]))

    # Move remaining non-dimension scalar level metadata (e.g. heightAboveGround=2 vs 10) into variable attrs
    drop_coords: List[str] = []
    for cname, coord in ds.coords.items():
        if cname in ds.dims or coord.ndim != 0 or cname in _LEVEL_METADATA_SKIP:
            continue
        val = coord.values.item() if coord.values.ndim == 0 else coord.values.tolist()
        for var in ds.data_vars:
            ds[var].attrs.setdefault(f"level_{cname}", val)
        drop_coords.append(str(cname))

    if drop_coords:
        ds = ds.drop_vars(drop_coords)

    return ds


def _combine_variable_pieces(pieces: Sequence[xr.Dataset]) -> xr.Dataset:
    if len(pieces) == 1:
        return pieces[0]
    try:
        combined = xr.combine_by_coords(pieces, combine_attrs="override", join="outer")
        if isinstance(combined, xr.Dataset):
            return combined
    except Exception:
        pass

    # Fallback for spatially split unstructured grids or non-monotonic tile fragments
    for spatial_dim in ("values", "ncells", "x", "y"):
        if all(spatial_dim in p.dims for p in pieces):
            try:
                return xr.concat(pieces, dim=spatial_dim, combine_attrs="override", join="outer")
            except Exception:
                continue

    return xr.merge(pieces, join="outer", compat="override", combine_attrs="override")


def merge_nwp_datasets(datasets: Sequence[xr.Dataset]) -> xr.Dataset:
    """
    Align and merge multiple NWP sub-datasets across spatial tiles, variables, and time steps.

    Handles:
      - Spatially split tiles (normalizes 0..360 longitudes & descending latitudes before stitching)
      - Temporally split files (promotes scalar ``step``/``time`` to dimensions and aligns ``valid_time``)
      - Multi-level variables (promotes varying pressure levels and stores conflicting scalar level metadata in attrs)
    """
    if not datasets:
        raise ValueError("datasets must not be empty")
    if len(datasets) == 1:
        return _normalize_spatial_coords(datasets[0])

    varying_levels = _detect_varying_scalar_coords(datasets)
    prepared = [_prepare_dataset_for_merge(ds, varying_levels) for ds in datasets]

    var_names: List[str] = []
    seen_vars: Set[str] = set()
    for ds in prepared:
        for var in ds.data_vars:
            var_str = str(var)
            if var_str not in seen_vars:
                seen_vars.add(var_str)
                var_names.append(var_str)

    per_variable: List[xr.Dataset] = []
    for var_name in var_names:
        pieces = [ds[[var_name]] for ds in prepared if var_name in ds.data_vars]
        per_variable.append(_combine_variable_pieces(pieces))

    merged = xr.merge(per_variable, join="outer", compat="override", combine_attrs="override")
    return merged


def _open_single_path(path: Path, filter_by_keys: Optional[Dict[str, Any]] = None) -> List[xr.Dataset]:
    if path.suffix.lower() in (".nc", ".nc4"):
        return [xr.open_dataset(path, engine="netcdf4")]

    backend_kwargs: Dict[str, Any] = {"indexpath": ""}
    if filter_by_keys:
        backend_kwargs["filter_by_keys"] = dict(filter_by_keys)
        return [xr.open_dataset(path, engine="cfgrib", backend_kwargs=backend_kwargs)]

    # Use cfgrib.open_datasets so multi-level GRIB2 files split cleanly instead of failing
    try:
        import cfgrib  # type: ignore

        opened = cfgrib.open_datasets(str(path), backend_kwargs=backend_kwargs)
        if opened:
            return opened
    except ImportError:
        pass

    return [xr.open_dataset(path, engine="cfgrib", backend_kwargs=backend_kwargs)]


def open_grib_dataset(
    grib_paths: Sequence[Path | str] | Path | str,
    filter_by_keys: Optional[Dict[str, Any]] = None,
) -> xr.Dataset:
    """
    Open one or more GRIB2/NetCDF files as a spatially and temporally aligned xarray Dataset.

    Disables persistent `.idx` sidecar files via ``indexpath=""``.
    """
    if isinstance(grib_paths, (Path, str)):
        paths = [Path(grib_paths)]
    else:
        paths = [Path(p) for p in grib_paths]

    if not paths:
        raise ValueError("grib_paths must not be empty")

    datasets: List[xr.Dataset] = []
    try:
        for path in sorted(paths):
            datasets.extend(_open_single_path(path, filter_by_keys=filter_by_keys))
        merged = merge_nwp_datasets(datasets)
        return merged.load()
    finally:
        for ds in datasets:
            ds.close()


def grib_to_netcdf(
    grib_paths: Sequence[Path | str] | Path | str,
    output_nc: Path | str,
    bbox: Optional[BBox] = None,
    filter_by_keys: Optional[Dict[str, Any]] = None,
    complevel: int = 4,
    model: Optional[str] = None,
    domain: Optional[str] = None,
    converted_at: Optional[dt.datetime] = None,
) -> Path:
    """
    Convert one or more GRIB2/NetCDF files into a compressed NetCDF4 file atomically.

    If ``model`` is given and ``output_nc`` points to a directory (no ``.nc`` suffix),
    writes a cross-platform timestamped filename via ``resolve_netcdf_output_path``.
    """
    if model is not None:
        out_path = resolve_netcdf_output_path(
            target=output_nc,
            model=model,
            domain=domain,
            converted_at=converted_at,
        )
    else:
        out_path = Path(output_nc)

    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = out_path.with_name(f"{out_path.name}.part")

    ds = open_grib_dataset(grib_paths, filter_by_keys=filter_by_keys)
    try:
        if bbox is not None:
            ds = subset_bbox(ds, bbox)

        ts_iso = (converted_at or dt.datetime.now(dt.timezone.utc)).astimezone(dt.timezone.utc).isoformat()
        ds.attrs.setdefault("converted_at_utc", ts_iso)
        if model:
            ds.attrs.setdefault("nwp_model", model)
        if domain:
            ds.attrs.setdefault("nwp_domain", domain)

        encoding: Dict[str, Any] = {
            str(var): {"zlib": True, "complevel": complevel}
            for var in ds.data_vars
        }
        if "step" in ds.coords and np.issubdtype(ds["step"].dtype, np.timedelta64):
            encoding["step"] = {"units": "hours"}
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

"""Utilities for partial GRIB2 downloads using NOAA .idx and ECMWF .index files."""

from __future__ import annotations

import json
from typing import Iterable, List, Optional, Sequence, Tuple


ByteRange = Tuple[int, Optional[int]]


def merge_byte_ranges(ranges: Iterable[ByteRange]) -> List[ByteRange]:
    """Sort and merge adjacent or overlapping byte ranges."""
    sorted_ranges = sorted(ranges, key=lambda r: (r[0], float("inf") if r[1] is None else r[1]))
    if not sorted_ranges:
        return []

    merged: List[ByteRange] = [sorted_ranges[0]]
    for start, end in sorted_ranges[1:]:
        prev_start, prev_end = merged[-1]
        if prev_end is None:
            # Already open-ended to EOF
            continue
        if start <= prev_end + 1:
            new_end = None if end is None else max(prev_end, end)
            merged[-1] = (prev_start, new_end)
        else:
            merged.append((start, end))
    return merged


def parse_noaa_idx(idx_text: str, patterns: Sequence[str]) -> List[ByteRange]:
    """
    Parse a NOAA GRIB2 .idx file and return merged byte ranges matching `patterns`.

    Each pattern is matched case-insensitively against the variable/level metadata
    (e.g., ``"TMP:2 m above ground"`` or ``"PRMSL"``).
    """
    if not patterns:
        return []

    entries: List[Tuple[int, str]] = []
    for raw_line in idx_text.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        parts = line.split(":")
        if len(parts) < 4:
            continue
        try:
            offset = int(parts[1])
        except ValueError:
            continue
        descriptor = ":".join(parts[3:])
        entries.append((offset, descriptor))

    if not entries:
        return []

    lowered_patterns = [p.strip().lower() for p in patterns if p.strip()]
    matched: List[ByteRange] = []
    for idx, (offset, descriptor) in enumerate(entries):
        desc_lower = descriptor.lower()
        var_name = descriptor.split(":", 1)[0].strip().lower()
        if any(pat == var_name or pat in desc_lower for pat in lowered_patterns):
            end_offset = entries[idx + 1][0] - 1 if idx + 1 < len(entries) else None
            matched.append((offset, end_offset))

    return merge_byte_ranges(matched)


def parse_ecmwf_index(index_text: str, params: Sequence[str]) -> List[ByteRange]:
    """
    Parse an ECMWF Open Data .index (JSON-lines) file and return merged byte ranges.

    Each entry in `params` may be a shortName (e.g., ``"2t"``), ``"param:levtype"``
    (e.g., ``"t:pl"``), or ``"param:levtype:levelist"`` (e.g., ``"t:pl:850"``).
    """
    if not params:
        return []

    lowered_params = [p.strip().lower() for p in params if p.strip()]
    matched: List[ByteRange] = []

    for raw_line in index_text.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        try:
            record = json.loads(line)
        except json.JSONDecodeError:
            continue

        offset = record.get("_offset")
        length = record.get("_length")
        if offset is None or length is None or int(length) <= 0:
            continue

        param = str(record.get("param", "")).lower()
        levtype = str(record.get("levtype", "")).lower()
        levelist = str(record.get("levelist", "")).lower()

        candidates = {param}
        if levtype:
            candidates.add(f"{param}:{levtype}")
            if levelist:
                candidates.add(f"{param}:{levtype}:{levelist}")

        if any(p in candidates for p in lowered_params):
            start = int(offset)
            end = start + int(length) - 1
            matched.append((start, end))

    return merge_byte_ranges(matched)

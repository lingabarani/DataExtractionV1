"""Pure, bounded geographic grid planning (no checkpoint, storage or network I/O)."""
import math
from typing import Any, Mapping


def generate_state_chunks(
    state_name: str,
    bounding_boxes: Mapping[str, tuple[float, float, float, float]],
    step: float,
) -> list[dict[str, Any]]:
    if not math.isfinite(step) or step <= 0:
        raise ValueError("OSM chunk size must be positive and finite")
    if state_name not in bounding_boxes:
        raise ValueError(f"State {state_name!r} not found in bounding box registry")
    min_lat, min_lon, max_lat, max_lon = bounding_boxes[state_name]
    chunks = []
    chunk_num = 1
    curr_lat = min_lat
    while curr_lat < max_lat:
        next_lat = min(curr_lat + step, max_lat)
        curr_lon = min_lon
        while curr_lon < max_lon:
            next_lon = min(curr_lon + step, max_lon)
            if next_lat <= curr_lat or next_lon <= curr_lon:
                raise ValueError("OSM chunk size is too small for coordinate precision")
            chunks.append({
                "chunk_id": f"chunk_{chunk_num:04d}", "index": chunk_num,
                "bbox": tuple(round(c, 4) for c in (curr_lat, curr_lon, next_lat, next_lon)),
            })
            chunk_num += 1
            curr_lon = next_lon
        curr_lat = next_lat
    return chunks

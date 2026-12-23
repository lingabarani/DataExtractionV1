"""Bounded, one-shot acquisition of named Mexico business POIs from OpenStreetMap."""

import argparse
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

import requests

from .config.settings import settings

DEFAULT_ENDPOINT = "https://overpass.private.coffee/api/interpreter"
FALLBACK_ENDPOINT = "https://overpass-api.de/api/interpreter"
ALLOWED_ENDPOINTS = {DEFAULT_ENDPOINT, FALLBACK_ENDPOINT}
MAX_RESPONSE_BYTES = 5_000_000
MAX_RECORDS = 1_000


def build_query(bbox: tuple[float, float, float, float], limit: int) -> str:
    south, west, north, east = bbox
    if not (-90 <= south < north <= 90 and -180 <= west < east <= 180):
        raise ValueError("Invalid bounding box")
    if not 1 <= limit <= MAX_RECORDS:
        raise ValueError(f"limit must be between 1 and {MAX_RECORDS}")
    box = f"{south},{west},{north},{east}"
    return (
        "[out:json][timeout:60][maxsize:134217728];"
        f'(nwr["name"]["shop"]({box});nwr["name"]["office"]({box}););'
        f"out center {limit};"
    )


def collect(
    bbox: tuple[float, float, float, float],
    limit: int,
    output_dir: Path,
    endpoint: str = DEFAULT_ENDPOINT,
) -> tuple[Path, Path, int]:
    if endpoint not in ALLOWED_ENDPOINTS:
        raise ValueError("Only the reviewed Overpass endpoint is allowed")
    query = build_query(bbox, limit)
    response = requests.post(
        endpoint,
        data={"data": query},
        headers={"User-Agent": "DataExtraction-Mexico-Directory/1.0 (https://github.com/lingabarani/DataExtraction)"},
        timeout=(10, 75),
        allow_redirects=False,
        stream=True,
    )
    try:
        if response.is_redirect:
            raise RuntimeError("Overpass unexpectedly redirected")
        response.raise_for_status()
        body = bytearray()
        for chunk in response.iter_content(chunk_size=65536):
            body.extend(chunk)
            if len(body) > MAX_RESPONSE_BYTES:
                raise ValueError("Overpass response exceeded the size limit")
        try:
            payload = json.loads(body)
        except json.JSONDecodeError as exc:
            raise ValueError("Overpass returned a non-JSON error response") from exc
    finally:
        response.close()

    elements = payload.get("elements")
    if not isinstance(elements, list):
        raise ValueError("Overpass returned an invalid element list")
    observed_at = datetime.now(timezone.utc).isoformat()
    records = []
    seen = set()
    for element in elements:
        if not isinstance(element, dict):
            continue
        kind, osm_id, tags = element.get("type"), element.get("id"), element.get("tags")
        if kind not in {"node", "way", "relation"} or not isinstance(osm_id, int) or not isinstance(tags, dict):
            continue
        if not isinstance(tags.get("name"), str) or not tags["name"].strip():
            continue
        key = (kind, osm_id)
        if key in seen:
            continue
        seen.add(key)
        center = element.get("center") if kind != "node" else element
        records.append(
            {
                "source": "openstreetmap",
                "source_record_id": f"{kind}/{osm_id}",
                "source_url": f"https://www.openstreetmap.org/{kind}/{osm_id}",
                "observed_at": observed_at,
                "name": tags["name"],
                "category": tags.get("shop") or tags.get("office"),
                "latitude": center.get("lat") if isinstance(center, dict) else None,
                "longitude": center.get("lon") if isinstance(center, dict) else None,
                "address": {k: v for k, v in tags.items() if k.startswith("addr:") and isinstance(v, str)},
                "website": tags.get("website") if isinstance(tags.get("website"), str) else None,
            }
        )
        if len(records) >= limit:
            break

    if not records:
        raise ValueError("Overpass returned no named business records")
    output_dir.mkdir(parents=True, exist_ok=True)
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    data_path = output_dir / f"osm_mexico_businesses_{run_id}.jsonl"
    manifest_path = output_dir / f"osm_mexico_businesses_{run_id}.manifest.json"
    content = "".join(json.dumps(record, ensure_ascii=False, sort_keys=True) + "\n" for record in records).encode(
        "utf-8"
    )
    temporary = data_path.with_suffix(".tmp")
    temporary.write_bytes(content)
    temporary.replace(data_path)
    manifest = {
        "source": "OpenStreetMap contributors",
        "license": "ODbL 1.0",
        "license_url": "https://www.openstreetmap.org/copyright",
        "endpoint": endpoint,
        "bbox": bbox,
        "query": query,
        "retrieved_at": observed_at,
        "record_count": len(records),
        "sha256": hashlib.sha256(content).hexdigest(),
        "data_file": data_path.name,
    }
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return data_path, manifest_path, len(records)


def main() -> None:
    parser = argparse.ArgumentParser(description="Collect a bounded Mexico OSM business sample")
    parser.add_argument("--bbox", nargs=4, type=float, required=True, metavar=("SOUTH", "WEST", "NORTH", "EAST"))
    parser.add_argument("--limit", type=int, default=500)
    parser.add_argument("--output-dir", type=Path, default=settings.RAW_DATA_DIR / "mexico_osm")
    parser.add_argument("--endpoint", choices=sorted(ALLOWED_ENDPOINTS), default=DEFAULT_ENDPOINT)
    args = parser.parse_args()
    try:
        data_path, manifest_path, count = collect(tuple(args.bbox), args.limit, args.output_dir, args.endpoint)
    except requests.RequestException:
        parser.exit(1, "Collection failed: Overpass request failed\n")
    except (ValueError, RuntimeError) as exc:
        parser.exit(1, f"Collection failed: {exc}\n")
    print(f"Collected {count} records: {data_path}")
    print(f"Provenance manifest: {manifest_path}")


if __name__ == "__main__":
    main()

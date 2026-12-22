"""Canonical US (50 states) & Mexico (32 entities) boundary definitions and point-in-polygon helpers.

Consolidated from the verified pure subset of `roshan/geography.py` with zero
SQLAlchemy or parallel-schema dependencies.
"""

from __future__ import annotations

import math
from dataclasses import dataclass

LonLat = tuple[float, float]


@dataclass(frozen=True)
class StateBoundarySpec:
    """Verified geographic boundary definition for a US state or Mexican federal entity."""

    country_code: str
    state_code: str
    state_name: str
    min_lat: float
    max_lat: float
    min_lon: float
    max_lon: float
    polygons: tuple[tuple[LonLat, ...], ...] = ()


def _rect_poly(min_lon: float, min_lat: float, max_lon: float, max_lat: float) -> tuple[LonLat, ...]:
    return (
        (min_lon, min_lat),
        (max_lon, min_lat),
        (max_lon, max_lat),
        (min_lon, max_lat),
        (min_lon, min_lat),
    )


_IRREGULAR_POLYGONS: dict[tuple[str, str], tuple[tuple[LonLat, ...], ...]] = {
    ("US", "TX"): (
        (
            (-106.64, 31.78), (-103.06, 32.00), (-103.00, 36.50), (-100.00, 36.50),
            (-100.00, 34.56), (-94.04, 33.55), (-93.51, 29.72), (-97.14, 25.84),
            (-99.10, 26.40), (-102.30, 29.75), (-106.64, 31.78),
        ),
    ),
    ("US", "CA"): (
        (
            (-124.41, 42.00), (-120.00, 42.00), (-120.00, 39.00), (-114.63, 35.00),
            (-114.13, 32.72), (-117.12, 32.53), (-120.65, 34.45), (-122.51, 37.75),
            (-124.21, 40.44), (-124.41, 42.00),
        ),
    ),
    ("US", "FL"): (
        (
            (-87.63, 30.99), (-85.00, 31.00), (-82.00, 30.80), (-80.03, 27.00),
            (-80.12, 25.12), (-81.10, 24.55), (-81.80, 26.20), (-82.75, 28.00),
            (-84.30, 29.95), (-87.63, 30.28), (-87.63, 30.99),
        ),
    ),
    ("US", "AK"): (
        (
            (-168.00, 54.50), (-166.00, 60.00), (-166.50, 68.90), (-156.50, 71.35),
            (-141.00, 69.65), (-141.00, 60.30), (-130.00, 54.70), (-151.00, 59.00),
            (-168.00, 54.50),
        ),
    ),
    ("US", "MI"): (
        ((-90.42, 46.50), (-84.30, 46.50), (-83.50, 45.80), (-87.80, 45.10), (-90.42, 46.50)),
        ((-86.80, 45.75), (-83.40, 45.40), (-82.42, 43.00), (-83.45, 41.70), (-86.82, 41.76), (-86.80, 45.75)),
    ),
    ("MX", "BCN"): (
        ((-117.12, 32.53), (-114.72, 32.72), (-112.80, 28.00), (-114.08, 28.00), (-117.12, 32.53)),
    ),
    ("MX", "YUC"): (
        ((-90.40, 20.85), (-88.15, 21.60), (-87.53, 21.45), (-87.95, 19.55), (-89.90, 19.75), (-90.40, 20.85)),
    ),
}

_RAW_STATES: tuple[tuple[str, str, str, float, float, float, float], ...] = (
    ("US", "AL", "Alabama", 30.22, 35.01, -88.47, -84.89),
    ("US", "AK", "Alaska", 51.21, 71.39, -179.15, -129.97),
    ("US", "AZ", "Arizona", 31.33, 37.00, -114.81, -109.04),
    ("US", "AR", "Arkansas", 33.00, 36.50, -94.62, -89.64),
    ("US", "CA", "California", 32.53, 42.01, -124.41, -114.13),
    ("US", "CO", "Colorado", 36.99, 41.00, -109.06, -102.04),
    ("US", "CT", "Connecticut", 40.98, 42.05, -73.73, -71.79),
    ("US", "DE", "Delaware", 38.45, 39.84, -75.79, -75.05),
    ("US", "FL", "Florida", 24.52, 31.00, -87.63, -80.03),
    ("US", "GA", "Georgia", 30.36, 35.00, -85.61, -80.84),
    ("US", "HI", "Hawaii", 18.91, 22.24, -160.25, -154.81),
    ("US", "ID", "Idaho", 41.99, 49.00, -117.24, -111.04),
    ("US", "IL", "Illinois", 36.97, 42.51, -91.51, -87.02),
    ("US", "IN", "Indiana", 37.77, 41.76, -88.10, -84.78),
    ("US", "IA", "Iowa", 40.38, 43.50, -96.64, -90.14),
    ("US", "KS", "Kansas", 36.99, 40.00, -102.05, -94.59),
    ("US", "KY", "Kentucky", 36.50, 39.15, -89.57, -81.96),
    ("US", "LA", "Louisiana", 28.93, 33.02, -94.04, -88.82),
    ("US", "ME", "Maine", 43.06, 47.46, -71.08, -66.95),
    ("US", "MD", "Maryland", 37.91, 39.72, -79.49, -75.05),
    ("US", "MA", "Massachusetts", 41.24, 42.89, -73.51, -69.93),
    ("US", "MI", "Michigan", 41.70, 48.24, -90.42, -82.41),
    ("US", "MN", "Minnesota", 43.50, 49.38, -97.24, -89.49),
    ("US", "MS", "Mississippi", 30.17, 35.00, -91.66, -88.10),
    ("US", "MO", "Missouri", 35.99, 40.61, -95.77, -89.10),
    ("US", "MT", "Montana", 44.36, 49.00, -116.05, -104.04),
    ("US", "NE", "Nebraska", 40.00, 43.00, -104.05, -95.31),
    ("US", "NV", "Nevada", 35.00, 42.00, -120.01, -114.04),
    ("US", "NH", "New Hampshire", 42.70, 45.31, -72.56, -70.61),
    ("US", "NJ", "New Jersey", 38.93, 41.36, -75.56, -73.89),
    ("US", "NM", "New Mexico", 31.33, 37.00, -109.05, -103.00),
    ("US", "NY", "New York", 40.50, 45.02, -79.76, -71.86),
    ("US", "NC", "North Carolina", 33.84, 36.59, -84.32, -75.46),
    ("US", "ND", "North Dakota", 45.94, 49.00, -104.05, -96.55),
    ("US", "OH", "Ohio", 38.40, 42.00, -84.82, -80.52),
    ("US", "OK", "Oklahoma", 33.62, 37.00, -103.00, -94.43),
    ("US", "OR", "Oregon", 41.99, 46.29, -124.57, -116.46),
    ("US", "PA", "Pennsylvania", 39.72, 42.27, -80.52, -74.69),
    ("US", "RI", "Rhode Island", 41.15, 42.02, -71.86, -71.12),
    ("US", "SC", "South Carolina", 32.03, 35.22, -83.35, -78.54),
    ("US", "SD", "South Dakota", 42.48, 45.95, -104.06, -96.44),
    ("US", "TN", "Tennessee", 34.98, 36.68, -90.31, -81.65),
    ("US", "TX", "Texas", 25.84, 36.50, -106.65, -93.51),
    ("US", "UT", "Utah", 37.00, 42.00, -114.05, -109.04),
    ("US", "VT", "Vermont", 42.73, 45.02, -73.44, -71.46),
    ("US", "VA", "Virginia", 36.54, 39.47, -83.68, -75.24),
    ("US", "WA", "Washington", 45.54, 49.00, -124.76, -116.92),
    ("US", "WV", "West Virginia", 37.20, 40.64, -82.64, -77.72),
    ("US", "WI", "Wisconsin", 42.49, 47.08, -92.89, -86.25),
    ("US", "WY", "Wyoming", 40.99, 45.01, -111.06, -104.05),
    ("MX", "AGU", "Aguascalientes", 21.62, 22.46, -102.87, -101.84),
    ("MX", "BCN", "Baja California", 28.00, 32.72, -117.12, -112.80),
    ("MX", "BCS", "Baja California Sur", 22.87, 28.00, -115.05, -109.41),
    ("MX", "CAM", "Campeche", 17.81, 20.85, -92.47, -89.12),
    ("MX", "CHP", "Chiapas", 14.53, 17.99, -94.14, -90.37),
    ("MX", "CHH", "Chihuahua", 25.56, 31.78, -109.08, -103.31),
    ("MX", "CMX", "Ciudad de Mexico", 19.05, 19.59, -99.36, -98.94),
    ("MX", "COA", "Coahuila", 24.54, 29.88, -103.96, -99.84),
    ("MX", "COL", "Colima", 18.65, 19.51, -104.69, -103.49),
    ("MX", "DUR", "Durango", 22.34, 26.84, -107.21, -102.47),
    ("MX", "GUA", "Guanajuato", 19.91, 21.84, -102.10, -99.67),
    ("MX", "GRO", "Guerrero", 16.32, 18.89, -102.18, -98.01),
    ("MX", "HID", "Hidalgo", 19.60, 21.40, -99.86, -97.98),
    ("MX", "JAL", "Jalisco", 18.93, 22.75, -105.70, -101.51),
    ("MX", "MEX", "Estado de Mexico", 18.37, 20.29, -100.61, -98.60),
    ("MX", "MIC", "Michoacan", 17.91, 20.39, -103.74, -100.06),
    ("MX", "MOR", "Morelos", 18.33, 19.13, -99.49, -98.63),
    ("MX", "NAY", "Nayarit", 20.60, 23.08, -105.76, -103.72),
    ("MX", "NLE", "Nuevo Leon", 23.16, 27.80, -101.21, -98.42),
    ("MX", "OAX", "Oaxaca", 15.66, 18.67, -98.55, -93.87),
    ("MX", "PUE", "Puebla", 17.86, 20.84, -99.07, -96.72),
    ("MX", "QUE", "Queretaro", 20.01, 21.67, -100.60, -99.04),
    ("MX", "ROO", "Quintana Roo", 17.89, 21.61, -89.30, -86.71),
    ("MX", "SLP", "San Luis Potosi", 21.16, 24.49, -102.29, -98.33),
    ("MX", "SIN", "Sinaloa", 22.47, 27.04, -109.45, -105.39),
    ("MX", "SON", "Sonora", 26.30, 32.49, -115.05, -108.42),
    ("MX", "TAB", "Tabasco", 17.25, 18.65, -94.13, -90.99),
    ("MX", "TAM", "Tamaulipas", 22.21, 27.68, -100.14, -97.14),
    ("MX", "TLA", "Tlaxcala", 19.10, 19.73, -98.71, -97.63),
    ("MX", "VER", "Veracruz", 17.14, 22.47, -98.68, -93.61),
    ("MX", "YUC", "Yucatan", 19.55, 21.62, -90.41, -87.53),
    ("MX", "ZAC", "Zacatecas", 21.04, 25.13, -104.35, -100.74),
)

STATE_BOUNDARIES: dict[tuple[str, str], StateBoundarySpec] = {
    (cc, code): StateBoundarySpec(
        country_code=cc,
        state_code=code,
        state_name=name,
        min_lat=min_lat,
        max_lat=max_lat,
        min_lon=min_lon,
        max_lon=max_lon,
        polygons=_IRREGULAR_POLYGONS.get(
            (cc, code), (_rect_poly(min_lon, min_lat, max_lon, max_lat),)
        ),
    )
    for cc, code, name, min_lat, max_lat, min_lon, max_lon in _RAW_STATES
}


def list_states_for_country(country_code: str) -> list[StateBoundarySpec]:
    """Return deterministically ordered US 50 states or Mexico 32 federal entities."""
    cc = country_code.strip().upper()
    return sorted(
        [spec for (c, _), spec in STATE_BOUNDARIES.items() if c == cc],
        key=lambda s: s.state_code,
    )


def resolve_state_boundary(country_code: str, state_code: str) -> StateBoundarySpec:
    """Resolve official boundary definition for a US state or Mexican federal entity."""
    key = (country_code.strip().upper(), state_code.strip().upper())
    spec = STATE_BOUNDARIES.get(key)
    if spec is None:
        raise ValueError(f"Unsupported country/state code pair: {key}")
    return spec


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    earth_km = 6371.0
    d_lat = math.radians(lat2 - lat1)
    d_lon = math.radians(lon2 - lon1)
    a = (
        math.sin(d_lat / 2) ** 2
        + math.cos(math.radians(lat1)) * math.cos(math.radians(lat2)) * math.sin(d_lon / 2) ** 2
    )
    return 2.0 * earth_km * math.asin(min(1.0, math.sqrt(a)))


def _point_in_ring(lon: float, lat: float, ring: tuple[LonLat, ...]) -> bool:
    inside = False
    n = len(ring)
    if n < 3:
        return False
    j = n - 1
    for i in range(n):
        xi, yi = ring[i]
        xj, yj = ring[j]
        if ((yi > lat) != (yj > lat)) and (
            lon < (xj - xi) * (lat - yi) / ((yj - yi) or 1e-12) + xi
        ):
            inside = not inside
        j = i
    return inside


def point_in_state_boundary(spec: StateBoundarySpec, lat: float, lon: float) -> bool:
    """Test whether (lat, lon) lies inside any polygon loop of the resolved state boundary."""
    return any(_point_in_ring(lon, lat, ring) for ring in spec.polygons)


__all__ = [
    "LonLat",
    "StateBoundarySpec",
    "STATE_BOUNDARIES",
    "list_states_for_country",
    "resolve_state_boundary",
    "haversine_km",
    "point_in_state_boundary",
]

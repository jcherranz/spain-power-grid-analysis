"""Geographic utilities: Haversine distance, coordinate extraction, bbox math."""

from __future__ import annotations

import math
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from power_grid.models import BBox, Coordinates


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Calculate great-circle distance between two points in kilometers."""
    R = 6371  # Earth radius in km

    lat1_r, lon1_r = math.radians(lat1), math.radians(lon1)
    lat2_r, lon2_r = math.radians(lat2), math.radians(lon2)

    dlat = lat2_r - lat1_r
    dlon = lon2_r - lon1_r

    a = math.sin(dlat / 2) ** 2 + math.cos(lat1_r) * math.cos(lat2_r) * math.sin(dlon / 2) ** 2
    c = 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))

    return R * c


def extract_coordinates(element: dict) -> "Coordinates | None":
    """Extract coordinates from an OSM element (node, way, or relation).

    Nodes have direct lat/lon. Ways and relations use 'center' from `out center;`.
    """
    from power_grid.models import Coordinates

    if element.get("type") == "node":
        lat = element.get("lat")
        lon = element.get("lon")
        if lat is not None and lon is not None:
            return Coordinates(lat=lat, lon=lon)
    elif "center" in element:
        center = element["center"]
        lat = center.get("lat")
        lon = center.get("lon")
        if lat is not None and lon is not None:
            return Coordinates(lat=lat, lon=lon)
    return None


def center_of_nodes(nodes: list[dict]) -> "Coordinates | None":
    """Calculate centroid from a list of node dicts with lat/lon."""
    from power_grid.models import Coordinates

    lats = [n["lat"] for n in nodes if "lat" in n]
    lons = [n["lon"] for n in nodes if "lon" in n]
    if not lats or not lons:
        return None
    return Coordinates(lat=sum(lats) / len(lats), lon=sum(lons) / len(lons))


def bbox_from_coords(coords: list["Coordinates"], buffer: float = 0.0) -> "BBox":
    """Build a BBox from a list of Coordinates with optional buffer in degrees."""
    from power_grid.models import BBox

    if not coords:
        raise ValueError("Cannot build BBox from empty coordinate list")
    lats = [c.lat for c in coords]
    lons = [c.lon for c in coords]
    return BBox(
        south=min(lats) - buffer,
        west=min(lons) - buffer,
        north=max(lats) + buffer,
        east=max(lons) + buffer,
    )

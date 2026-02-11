"""Region-based power grid analyzer.

Scans a bounding box for plants and substations, then classifies
connections by proximity distance (replaces simple_power_analyzer.py).
"""

from __future__ import annotations

import logging

from power_grid.geo import haversine_km
from power_grid.models import BBox, Connection, Plant, Substation
from power_grid.overpass import OverpassClient

logger = logging.getLogger("power_grid")

NAMED_REGIONS: dict[str, BBox] = {
    "madrid": BBox(south=40.3, west=-3.8, north=40.5, east=-3.6),
    "barcelona": BBox(south=41.3, west=2.0, north=41.5, east=2.3),
    "spain": BBox(south=36.0, west=-9.3, north=43.8, east=3.3),
}


def scan_region(
    client: OverpassClient, bbox: BBox
) -> tuple[list[Plant], list[Substation]]:
    """Query a bounding box for all operational power plants and substations."""
    query = f"""
    [out:json][timeout:180];
    (
      node["power"="plant"][!"proposed"][!"construction"]({bbox});
      way["power"="plant"][!"proposed"][!"construction"]({bbox});
      relation["power"="plant"][!"proposed"][!"construction"]({bbox});

      node["power"="substation"][!"proposed"][!"construction"]({bbox});
      way["power"="substation"][!"proposed"][!"construction"]({bbox});
      relation["power"="substation"][!"proposed"][!"construction"]({bbox});
    );
    out center;
    """

    data = client.query(query)
    if not data:
        return [], []

    plants: list[Plant] = []
    substations: list[Substation] = []

    for elem in data.get("elements", []):
        tags = elem.get("tags", {})
        power = tags.get("power")
        if power == "plant":
            plants.append(Plant.from_osm_element(elem))
        elif power == "substation":
            substations.append(Substation.from_osm_element(elem))

    logger.info("Found %d plants and %d substations in region", len(plants), len(substations))
    return plants, substations


def analyze_proximity_connections(
    plants: list[Plant],
    substations: list[Substation],
    likely_km: float = 10.0,
    maybe_km: float = 25.0,
) -> list[Connection]:
    """Classify plant-substation pairs by distance.

    <likely_km  -> "Yes"
    <maybe_km   -> "Maybe"
    otherwise   -> "Unlikely"
    """
    connections: list[Connection] = []

    for plant in plants:
        if not plant.coords:
            continue
        for sub in substations:
            if not sub.coords:
                continue

            dist = haversine_km(
                plant.coords.lat, plant.coords.lon,
                sub.coords.lat, sub.coords.lon,
            )

            if dist < likely_km:
                likelihood = "Yes"
            elif dist < maybe_km:
                likelihood = "Maybe"
            else:
                likelihood = "Unlikely"

            connections.append(
                Connection(
                    plant=plant,
                    substation=sub,
                    distance_km=round(dist, 2),
                    method="proximity",
                    likelihood=likelihood,
                )
            )

    logger.info(
        "Proximity analysis: %d connections (%d likely, %d maybe)",
        len(connections),
        sum(1 for c in connections if c.likelihood == "Yes"),
        sum(1 for c in connections if c.likelihood == "Maybe"),
    )
    return connections

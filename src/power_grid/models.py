"""Data models for power grid analysis."""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class Coordinates:
    lat: float
    lon: float


@dataclass
class BBox:
    """Bounding box in Overpass format: south, west, north, east."""

    south: float
    west: float
    north: float
    east: float

    def __str__(self) -> str:
        return f"{self.south},{self.west},{self.north},{self.east}"

    def expand(self, degrees: float) -> BBox:
        return BBox(
            south=self.south - degrees,
            west=self.west - degrees,
            north=self.north + degrees,
            east=self.east + degrees,
        )

    @classmethod
    def from_string(cls, s: str) -> BBox:
        parts = [float(x.strip()) for x in s.split(",")]
        if len(parts) != 4:
            raise ValueError(f"BBox requires 4 values, got {len(parts)}")
        return cls(south=parts[0], west=parts[1], north=parts[2], east=parts[3])


@dataclass
class Plant:
    osm_id: int
    osm_type: str  # node, way, relation
    name: str = "Unnamed Plant"
    operator: str = ""
    source: str = ""
    output: str = ""
    voltage: str = ""
    coords: Coordinates | None = None
    capacity_mw: float | None = None
    registry_id: str = ""
    registry_source: str = ""  # electra, ppm, osm_only

    @classmethod
    def from_osm_element(cls, element: dict) -> Plant:
        from power_grid.geo import extract_coordinates

        tags = element.get("tags", {})
        coords = extract_coordinates(element)
        return cls(
            osm_id=element["id"],
            osm_type=element["type"],
            name=tags.get("name", "Unnamed Plant"),
            operator=tags.get("operator", ""),
            source=tags.get("plant:source", tags.get("generator:source", "")),
            output=tags.get(
                "plant:output:electricity",
                tags.get("generator:output:electricity", ""),
            ),
            voltage=tags.get("voltage", ""),
            coords=coords,
        )


@dataclass
class Substation:
    osm_id: int
    osm_type: str
    name: str = "Unnamed Substation"
    operator: str = ""
    voltage: str = ""
    substation_type: str = ""
    coords: Coordinates | None = None

    @classmethod
    def from_osm_element(cls, element: dict) -> Substation:
        from power_grid.geo import extract_coordinates

        tags = element.get("tags", {})
        coords = extract_coordinates(element)
        return cls(
            osm_id=element["id"],
            osm_type=element["type"],
            name=tags.get("name", "Unnamed Substation"),
            operator=tags.get("operator", ""),
            voltage=tags.get("voltage", ""),
            substation_type=tags.get("substation", ""),
            coords=coords,
        )


@dataclass
class Connection:
    plant: Plant
    substation: Substation
    distance_km: float
    method: str  # proximity, substation_member, line_trace, network_bfs
    likelihood: str = ""  # Yes, Maybe, Unlikely (for proximity)
    trace_depth: int | None = None
    details: str = ""
    connecting_line_id: int | None = None
    member_role: str = ""
    confidence_tier: str = ""  # A, B, C, D


@dataclass
class RegistryPlant:
    """A plant record from an official registry (Electra, PPM, etc.)."""

    registry_id: str
    name: str
    capacity_mw: float
    fuel_type: str  # wind, solar, hydro, gas, etc.
    source: str  # "electra", "ppm"
    autonomous_community: str = ""
    province: str = ""
    lat: float | None = None
    lon: float | None = None

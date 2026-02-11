"""Entity resolution: match OSM plants to registry plants.

Strategy:
1. Normalize names (lowercase, strip common prefixes/suffixes)
2. Match by name similarity (>=0.8 token overlap) AND geographic proximity (<5km)
3. If match found: enrich OSM Plant with registry capacity_mw + registry_id
4. If no match: keep OSM Plant as-is, flag as "osm_only"
5. Store match confidence: exact_name_match, fuzzy_match, location_only, unmatched
"""

from __future__ import annotations

import logging
import re

from rapidfuzz import fuzz

from power_grid.geo import haversine_km
from power_grid.models import Connection, Plant, RegistryPlant

logger = logging.getLogger("power_grid")

# Common Spanish power plant name prefixes/suffixes to strip for matching
STRIP_PATTERNS = [
    r"\bcentral\b",
    r"\bplanta\b",
    r"\bparque\s+eólico\b",
    r"\bparque\s+eolico\b",
    r"\bparque\s+solar\b",
    r"\bparque\s+fotovoltaico\b",
    r"\bp\.e\.\b",
    r"\bp\.s\.\b",
    r"\bp\.f\.\b",
    r"\bs\.a\.\b",
    r"\bs\.l\.\b",
    r"\bc\.t\.\b",  # central térmica
    r"\bc\.n\.\b",  # central nuclear
    r"\bc\.h\.\b",  # central hidráulica
    r"\bset\b",     # subestación
]

PROXIMITY_THRESHOLD_KM = 5.0
NAME_SIMILARITY_THRESHOLD = 80  # rapidfuzz score out of 100


def normalize_name(name: str) -> str:
    """Normalize a plant name for matching."""
    text = name.lower().strip()
    for pattern in STRIP_PATTERNS:
        text = re.sub(pattern, "", text, flags=re.IGNORECASE)
    # Collapse whitespace
    text = re.sub(r"\s+", " ", text).strip()
    # Remove common punctuation
    text = re.sub(r"[\"'()\[\]{}]", "", text)
    return text


def match_name_score(name_a: str, name_b: str) -> float:
    """Return fuzzy match score (0-100) between two normalized names."""
    norm_a = normalize_name(name_a)
    norm_b = normalize_name(name_b)
    if not norm_a or not norm_b:
        return 0.0
    # Use token_sort_ratio for word-order-independent matching
    return fuzz.token_sort_ratio(norm_a, norm_b)


def match_plants(
    osm_plants: list[Plant],
    registry_plants: list[RegistryPlant],
    proximity_km: float = PROXIMITY_THRESHOLD_KM,
    name_threshold: float = NAME_SIMILARITY_THRESHOLD,
) -> list[Plant]:
    """Match OSM plants to registry plants and return enriched copies.

    Returns a new list of Plant objects with capacity_mw, registry_id,
    and registry_source filled in where matches were found.
    """
    enriched: list[Plant] = []
    matched_registry_ids: set[str] = set()

    for plant in osm_plants:
        best_match: RegistryPlant | None = None
        best_score = 0.0
        match_type = "unmatched"

        for reg in registry_plants:
            if reg.registry_id in matched_registry_ids:
                continue

            # Name similarity
            name_score = match_name_score(plant.name, reg.name)

            # Geographic proximity
            dist = _plant_registry_distance(plant, reg)

            if name_score >= 95 and (dist is None or dist < proximity_km):
                # Exact name match
                if name_score > best_score:
                    best_match = reg
                    best_score = name_score
                    match_type = "exact_name_match"
            elif name_score >= name_threshold and dist is not None and dist < proximity_km:
                # Fuzzy match with location confirmation
                if name_score > best_score:
                    best_match = reg
                    best_score = name_score
                    match_type = "fuzzy_match"
            elif dist is not None and dist < 1.0 and _fuel_types_compatible(plant.source, reg.fuel_type):
                # Very close + same fuel type
                if best_match is None or match_type == "unmatched":
                    best_match = reg
                    best_score = name_score
                    match_type = "location_only"

        if best_match:
            matched_registry_ids.add(best_match.registry_id)
            enriched_plant = Plant(
                osm_id=plant.osm_id,
                osm_type=plant.osm_type,
                name=plant.name,
                operator=plant.operator,
                source=plant.source or best_match.fuel_type,
                output=plant.output,
                voltage=plant.voltage,
                coords=plant.coords,
                capacity_mw=best_match.capacity_mw,
                registry_id=best_match.registry_id,
                registry_source=best_match.source,
            )
            logger.debug(
                "Matched: %s -> %s (score=%.0f, type=%s)",
                plant.name, best_match.name, best_score, match_type,
            )
        else:
            enriched_plant = Plant(
                osm_id=plant.osm_id,
                osm_type=plant.osm_type,
                name=plant.name,
                operator=plant.operator,
                source=plant.source,
                output=plant.output,
                voltage=plant.voltage,
                coords=plant.coords,
                capacity_mw=plant.capacity_mw,
                registry_id=plant.registry_id,
                registry_source="osm_only",
            )

        enriched.append(enriched_plant)

    matched = sum(1 for p in enriched if p.registry_source != "osm_only")
    logger.info(
        "Entity resolution: %d/%d plants matched to registry",
        matched, len(enriched),
    )
    return enriched


def enrich_connections(
    connections: list[Connection],
    registry_plants: list[RegistryPlant],
    proximity_km: float = PROXIMITY_THRESHOLD_KM,
    name_threshold: float = NAME_SIMILARITY_THRESHOLD,
) -> list[Connection]:
    """Enrich connections with registry data by matching their plants."""
    osm_plants = [c.plant for c in connections]
    # Deduplicate plants by (osm_id, osm_type) for matching
    seen: dict[tuple[int, str], int] = {}
    unique_plants: list[Plant] = []
    for p in osm_plants:
        key = (p.osm_id, p.osm_type)
        if key not in seen:
            seen[key] = len(unique_plants)
            unique_plants.append(p)

    enriched_plants = match_plants(unique_plants, registry_plants, proximity_km, name_threshold)
    enriched_map = {
        (p.osm_id, p.osm_type): p for p in enriched_plants
    }

    enriched_conns: list[Connection] = []
    for c in connections:
        key = (c.plant.osm_id, c.plant.osm_type)
        enriched_plant = enriched_map.get(key, c.plant)
        enriched_conns.append(
            Connection(
                plant=enriched_plant,
                substation=c.substation,
                distance_km=c.distance_km,
                method=c.method,
                likelihood=c.likelihood,
                trace_depth=c.trace_depth,
                details=c.details,
                connecting_line_id=c.connecting_line_id,
                member_role=c.member_role,
                confidence_tier=c.confidence_tier,
            )
        )

    return enriched_conns


def _plant_registry_distance(plant: Plant, reg: RegistryPlant) -> float | None:
    """Calculate distance between OSM plant and registry plant, if both have coords."""
    if plant.coords and reg.lat is not None and reg.lon is not None:
        return haversine_km(
            plant.coords.lat, plant.coords.lon,
            reg.lat, reg.lon,
        )
    return None


def _fuel_types_compatible(osm_source: str, reg_fuel: str) -> bool:
    """Check if OSM source and registry fuel type are compatible."""
    if not osm_source or not reg_fuel:
        return False
    osm_lower = osm_source.lower()
    reg_lower = reg_fuel.lower()
    if osm_lower == reg_lower:
        return True
    # Common equivalences
    equivalences = {
        "solar": {"solar", "photovoltaic", "pv"},
        "wind": {"wind", "eolica"},
        "hydro": {"hydro", "water", "hydraulic"},
        "gas": {"gas", "natural gas"},
    }
    for _key, group in equivalences.items():
        if osm_lower in group and reg_lower in group:
            return True
    return False

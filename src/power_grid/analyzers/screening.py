"""Regional screening and ranking for data center suitability.

Scans a region for substations and ranks them by composite signals:
- Total connected MW
- Renewable MW ratio
- Voltage level
- Connection confidence (number of high-confidence methods)
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field

from power_grid.analyzers.region import scan_region
from power_grid.analyzers.substation import analyze_substation
from power_grid.models import BBox, Connection, Substation
from power_grid.overpass import OverpassClient

logger = logging.getLogger("power_grid")

RENEWABLE_SOURCES = {"wind", "solar", "hydro", "biomass", "geothermal", "marine"}

# Default ranking weights
DEFAULT_WEIGHTS = {
    "total_mw": 0.3,
    "renewable_ratio": 0.25,
    "voltage_score": 0.25,
    "confidence_score": 0.2,
}


@dataclass
class SubstationScore:
    """Screening result for a single substation."""

    substation: Substation
    connections: list[Connection] = field(default_factory=list)
    total_mw: float = 0.0
    renewable_mw: float = 0.0
    renewable_ratio: float = 0.0
    max_voltage_kv: float = 0.0
    connection_methods: int = 0
    composite_score: float = 0.0
    rank: int = 0


def parse_voltage_kv(voltage_str: str) -> float:
    """Parse voltage string to max kV value."""
    if not voltage_str:
        return 0.0
    max_v = 0.0
    for part in voltage_str.replace(";", ",").split(","):
        part = part.strip()
        try:
            v = float(part)
            if v > max_v:
                max_v = v
        except ValueError:
            continue
    # Convert V to kV if > 1000
    if max_v > 1000:
        return max_v / 1000.0
    return max_v


def voltage_score(kv: float) -> float:
    """Score a voltage level for data center suitability (0-1)."""
    if kv >= 400:
        return 1.0
    elif kv >= 220:
        return 0.7
    elif kv >= 132:
        return 0.4
    elif kv >= 66:
        return 0.2
    return 0.0


def filter_substations_by_voltage(
    substations: list[Substation],
    min_voltage: float = 220000,
) -> list[Substation]:
    """Filter substations to those with at least min_voltage (in volts)."""
    min_kv = min_voltage / 1000.0 if min_voltage > 1000 else min_voltage
    result = []
    for sub in substations:
        kv = parse_voltage_kv(sub.voltage)
        if kv >= min_kv:
            result.append(sub)
    return result


def score_substation(
    substation: Substation,
    connections: list[Connection],
    weights: dict[str, float] | None = None,
) -> SubstationScore:
    """Calculate screening score for a substation with its connections."""
    w = weights or DEFAULT_WEIGHTS

    total_mw = 0.0
    renewable_mw = 0.0
    methods_used: set[str] = set()

    for c in connections:
        cap = c.plant.capacity_mw or 0.0
        total_mw += cap
        fuel = (c.plant.source or "").lower()
        if fuel in RENEWABLE_SOURCES:
            renewable_mw += cap
        methods_used.add(c.method)

    renewable_ratio = renewable_mw / total_mw if total_mw > 0 else 0.0
    max_kv = parse_voltage_kv(substation.voltage)
    v_score = voltage_score(max_kv)
    confidence = min(len(methods_used) / 4.0, 1.0)  # 4 methods = max confidence

    # Normalize total_mw to 0-1 range (cap at 2000 MW)
    mw_score = min(total_mw / 2000.0, 1.0)

    composite = (
        w.get("total_mw", 0.3) * mw_score
        + w.get("renewable_ratio", 0.25) * renewable_ratio
        + w.get("voltage_score", 0.25) * v_score
        + w.get("confidence_score", 0.2) * confidence
    )

    return SubstationScore(
        substation=substation,
        connections=connections,
        total_mw=round(total_mw, 1),
        renewable_mw=round(renewable_mw, 1),
        renewable_ratio=round(renewable_ratio, 3),
        max_voltage_kv=max_kv,
        connection_methods=len(methods_used),
        composite_score=round(composite, 4),
    )


def screen_region(
    client: OverpassClient,
    bbox: BBox,
    min_voltage: float = 220000,
    max_substations: int = 50,
    weights: dict[str, float] | None = None,
) -> list[SubstationScore]:
    """Screen a region for substations ranked by DC suitability.

    1. Scan region for all substations
    2. Filter by minimum voltage
    3. For each qualifying substation, analyze connections
    4. Score and rank
    """
    _plants, substations = scan_region(client, bbox)
    logger.info("Found %d substations in region", len(substations))

    # Filter by voltage
    qualifying = filter_substations_by_voltage(substations, min_voltage)
    logger.info(
        "%d substations meet voltage threshold (>= %.0f kV)",
        len(qualifying),
        min_voltage / 1000.0 if min_voltage > 1000 else min_voltage,
    )

    # Limit to avoid excessive API calls
    if len(qualifying) > max_substations:
        logger.warning(
            "Limiting to %d substations (of %d qualifying)",
            max_substations,
            len(qualifying),
        )
        qualifying = qualifying[:max_substations]

    # Analyze each substation
    scores: list[SubstationScore] = []
    for i, sub in enumerate(qualifying):
        logger.info(
            "Screening substation %d/%d: %s (ID: %d)",
            i + 1, len(qualifying), sub.name, sub.osm_id,
        )
        try:
            connections = analyze_substation(
                client,
                sub.osm_id,
                max_depth=5,  # Shallower for screening speed
                proximity_radius_km=5.0,
            )
            score = score_substation(sub, connections, weights)
            scores.append(score)
        except Exception as e:
            logger.warning("Failed to analyze %s: %s", sub.name, e)

    # Sort by composite score descending and assign ranks
    scores.sort(key=lambda s: s.composite_score, reverse=True)
    for i, s in enumerate(scores):
        s.rank = i + 1

    logger.info("Screening complete: %d substations scored", len(scores))
    return scores


def scores_to_rows(scores: list[SubstationScore]) -> list[dict]:
    """Convert screening scores to flat dicts for export."""
    rows = []
    for s in scores:
        row = {
            "rank": s.rank,
            "substation_name": s.substation.name,
            "osm_id": s.substation.osm_id,
            "operator": s.substation.operator,
            "max_voltage_kv": s.max_voltage_kv,
            "total_connected_mw": s.total_mw,
            "renewable_mw": s.renewable_mw,
            "renewable_ratio": s.renewable_ratio,
            "connection_methods": s.connection_methods,
            "connected_plants": len(s.connections),
            "composite_score": s.composite_score,
        }
        if s.substation.coords:
            row["lat"] = s.substation.coords.lat
            row["lon"] = s.substation.coords.lon
        rows.append(row)
    return rows

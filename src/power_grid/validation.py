"""Validation and confidence calibration.

Cross-checks our data (Electra + OSM) against REE aggregate statistics.
Assigns confidence tiers to connections based on data source agreement.
"""

from __future__ import annotations

import logging
from collections import Counter
from dataclasses import dataclass, field

from power_grid.models import Connection, RegistryPlant

logger = logging.getLogger("power_grid")

RENEWABLE_FUELS = {"wind", "solar", "hydro", "biomass", "geothermal", "marine"}


@dataclass
class CoverageReport:
    """Coverage comparison: our data vs REE aggregates."""

    region: str
    our_capacity: dict[str, float] = field(default_factory=dict)
    ree_capacity: dict[str, float] = field(default_factory=dict)
    coverage_ratio: dict[str, float] = field(default_factory=dict)
    total_our_mw: float = 0.0
    total_ree_mw: float = 0.0
    total_coverage: float = 0.0


def assign_confidence_tier(connection: Connection) -> str:
    """Assign a confidence tier to a connection.

    Tier A (high): Plant matched in registry + connection via membership or line trace
    Tier B (medium): Plant matched in one source + connection via BFS or close proximity
    Tier C (low): Plant in OSM only + connection by proximity only
    Tier D (unverified): Unmatched or contradictory data
    """
    has_registry = connection.plant.registry_source not in ("", "osm_only")
    method = connection.method

    if has_registry and method in ("substation_member", "line_trace"):
        return "A"
    elif has_registry and method in ("network_bfs", "proximity"):
        return "B"
    elif not has_registry and method in ("substation_member", "line_trace"):
        return "B"
    elif not has_registry and method in ("network_bfs",):
        return "C"
    elif not has_registry and method == "proximity":
        return "C"
    else:
        return "D"


def assign_confidence_tiers(connections: list[Connection]) -> list[Connection]:
    """Assign confidence tiers to all connections, returning new list."""
    result: list[Connection] = []
    for c in connections:
        tier = assign_confidence_tier(c)
        result.append(
            Connection(
                plant=c.plant,
                substation=c.substation,
                distance_km=c.distance_km,
                method=c.method,
                likelihood=c.likelihood,
                trace_depth=c.trace_depth,
                details=c.details,
                connecting_line_id=c.connecting_line_id,
                member_role=c.member_role,
                confidence_tier=tier,
            )
        )
    return result


def calculate_coverage(
    registry_plants: list[RegistryPlant],
    ree_capacity: dict[str, float],
    region: str = "spain",
) -> CoverageReport:
    """Compare our registry data against REE aggregate capacity.

    Args:
        registry_plants: Plants from Electra/PPM
        ree_capacity: Dict from redata.get_installed_capacity()
        region: Region label

    Returns:
        CoverageReport with per-fuel-type coverage ratios
    """
    # Aggregate our data by fuel type
    our_capacity: Counter[str] = Counter()
    for plant in registry_plants:
        if plant.capacity_mw and plant.capacity_mw > 0:
            our_capacity[plant.fuel_type] += plant.capacity_mw

    # Calculate coverage ratios
    coverage_ratio: dict[str, float] = {}
    for fuel, ree_mw in ree_capacity.items():
        our_mw = our_capacity.get(fuel, 0.0)
        if ree_mw > 0:
            coverage_ratio[fuel] = round(our_mw / ree_mw, 4)
        else:
            coverage_ratio[fuel] = 0.0

    total_our = sum(our_capacity.values())
    total_ree = sum(ree_capacity.values())
    total_coverage = total_our / total_ree if total_ree > 0 else 0.0

    report = CoverageReport(
        region=region,
        our_capacity=dict(our_capacity),
        ree_capacity=dict(ree_capacity),
        coverage_ratio=coverage_ratio,
        total_our_mw=round(total_our, 1),
        total_ree_mw=round(total_ree, 1),
        total_coverage=round(total_coverage, 4),
    )

    logger.info(
        "Coverage for %s: %.1f MW / %.1f MW = %.1f%%",
        region, total_our, total_ree, total_coverage * 100,
    )

    return report


def render_coverage_markdown(report: CoverageReport) -> str:
    """Render a coverage report as markdown."""
    lines: list[str] = []

    lines.append(f"# Data Coverage Report: {report.region}")
    lines.append("")
    lines.append(f"## Overall Coverage")
    lines.append("")
    lines.append(f"- **Our data:** {report.total_our_mw:,.1f} MW")
    lines.append(f"- **REE reference:** {report.total_ree_mw:,.1f} MW")
    lines.append(f"- **Coverage ratio:** {report.total_coverage * 100:.1f}%")
    lines.append("")

    lines.append("## Coverage by Fuel Type")
    lines.append("")
    lines.append("| Fuel Type | Our Data (MW) | REE Reference (MW) | Coverage |")
    lines.append("|-----------|--------------|--------------------:|----------|")

    # All fuel types from both sources
    all_fuels = sorted(set(list(report.our_capacity.keys()) + list(report.ree_capacity.keys())))
    for fuel in all_fuels:
        our = report.our_capacity.get(fuel, 0.0)
        ree = report.ree_capacity.get(fuel, 0.0)
        ratio = report.coverage_ratio.get(fuel, 0.0)
        pct = f"{ratio * 100:.1f}%" if ree > 0 else "N/A"
        lines.append(f"| {fuel} | {our:,.1f} | {ree:,.1f} | {pct} |")

    lines.append("")

    # Flag low coverage areas
    low_coverage = [
        (fuel, ratio)
        for fuel, ratio in report.coverage_ratio.items()
        if 0 < ratio < 0.5
    ]
    if low_coverage:
        lines.append("## Low Coverage Warnings")
        lines.append("")
        for fuel, ratio in sorted(low_coverage, key=lambda x: x[1]):
            lines.append(
                f"- **{fuel}**: only {ratio * 100:.1f}% coverage "
                f"— connection claims in this category have lower confidence"
            )
        lines.append("")

    return "\n".join(lines)

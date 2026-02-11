"""Per-substation investment report generation.

Generates structured reports for investment analysis:
- Substation summary (name, voltage, operator, coords)
- Connected plants table (name, MW, fuel type, connection method, confidence)
- Capacity aggregates (total MW, by fuel type)
- Data quality flags
- Source citations
"""

from __future__ import annotations

import json
import logging
import os
from collections import Counter
from datetime import datetime

import pandas as pd

from power_grid.models import Connection, Substation

logger = logging.getLogger("power_grid")


def generate_report_data(
    substation: Substation,
    connections: list[Connection],
) -> dict:
    """Build structured report data from substation + connections."""
    # Capacity aggregates by fuel type
    capacity_by_fuel: Counter[str] = Counter()
    total_mw = 0.0
    plants_with_capacity = 0
    plants_without_capacity = 0

    for c in connections:
        cap = c.plant.capacity_mw
        fuel = c.plant.source or "unknown"
        if cap and cap > 0:
            capacity_by_fuel[fuel] += cap
            total_mw += cap
            plants_with_capacity += 1
        else:
            plants_without_capacity += 1

    # Connection method counts
    method_counts: Counter[str] = Counter()
    for c in connections:
        method_counts[c.method] += 1

    # Confidence tier counts
    tier_counts: Counter[str] = Counter()
    for c in connections:
        tier = c.confidence_tier or "unrated"
        tier_counts[tier] += 1

    # Registry source counts
    source_counts: Counter[str] = Counter()
    for c in connections:
        src = c.plant.registry_source or "osm_only"
        source_counts[src] += 1

    # Voltage levels from substation
    voltage_levels = []
    if substation.voltage:
        for v in substation.voltage.replace(";", ",").split(","):
            v = v.strip()
            if v:
                try:
                    voltage_levels.append(int(v))
                except ValueError:
                    voltage_levels.append(v)

    return {
        "substation": {
            "osm_id": substation.osm_id,
            "name": substation.name,
            "operator": substation.operator,
            "voltage": substation.voltage,
            "voltage_levels": sorted(voltage_levels, reverse=True) if voltage_levels else [],
            "substation_type": substation.substation_type,
            "lat": substation.coords.lat if substation.coords else None,
            "lon": substation.coords.lon if substation.coords else None,
        },
        "capacity": {
            "total_mw": round(total_mw, 1),
            "by_fuel_type": dict(capacity_by_fuel),
            "renewable_mw": round(
                sum(
                    v for k, v in capacity_by_fuel.items()
                    if k in ("wind", "solar", "hydro", "biomass", "geothermal", "marine")
                ),
                1,
            ),
        },
        "plants": {
            "total": len(connections),
            "with_capacity": plants_with_capacity,
            "without_capacity": plants_without_capacity,
        },
        "connections": {
            "by_method": dict(method_counts),
        },
        "confidence": {
            "by_tier": dict(tier_counts),
        },
        "data_sources": {
            "by_registry": dict(source_counts),
        },
        "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }


def render_markdown(
    substation: Substation,
    connections: list[Connection],
    report_data: dict | None = None,
) -> str:
    """Render a human-readable markdown report for investment memos."""
    if report_data is None:
        report_data = generate_report_data(substation, connections)

    lines: list[str] = []
    sub = report_data["substation"]
    cap = report_data["capacity"]

    # Header
    lines.append(f"# Substation Report: {sub['name']}")
    lines.append("")
    lines.append(f"**Generated:** {report_data['generated_at']}")
    lines.append("")

    # Substation summary
    lines.append("## Substation Summary")
    lines.append("")
    lines.append(f"| Field | Value |")
    lines.append(f"|-------|-------|")
    lines.append(f"| OSM ID | {sub['osm_id']} |")
    lines.append(f"| Name | {sub['name']} |")
    lines.append(f"| Operator | {sub['operator'] or 'Unknown'} |")
    lines.append(f"| Voltage | {sub['voltage'] or 'Unknown'} |")
    lines.append(f"| Type | {sub['substation_type'] or 'Unknown'} |")
    if sub["lat"] and sub["lon"]:
        lines.append(f"| Coordinates | {sub['lat']:.6f}, {sub['lon']:.6f} |")
    lines.append("")

    # Capacity summary
    lines.append("## Capacity Summary")
    lines.append("")
    lines.append(f"- **Total Connected:** {cap['total_mw']} MW")
    lines.append(f"- **Renewable:** {cap['renewable_mw']} MW")
    if cap["total_mw"] > 0:
        ratio = cap["renewable_mw"] / cap["total_mw"] * 100
        lines.append(f"- **Renewable Ratio:** {ratio:.0f}%")
    lines.append("")

    if cap["by_fuel_type"]:
        lines.append("### Capacity by Fuel Type")
        lines.append("")
        lines.append("| Fuel Type | Capacity (MW) |")
        lines.append("|-----------|--------------|")
        for fuel, mw in sorted(cap["by_fuel_type"].items(), key=lambda x: -x[1]):
            lines.append(f"| {fuel} | {mw:.1f} |")
        lines.append("")

    # Connected plants table
    lines.append("## Connected Plants")
    lines.append("")
    if connections:
        lines.append("| Plant | Capacity (MW) | Source | Connection | Registry | Confidence |")
        lines.append("|-------|--------------|--------|------------|----------|------------|")
        for c in sorted(connections, key=lambda x: -(x.plant.capacity_mw or 0)):
            cap_str = f"{c.plant.capacity_mw:.1f}" if c.plant.capacity_mw else "N/A"
            lines.append(
                f"| {c.plant.name} | {cap_str} | {c.plant.source or 'unknown'} "
                f"| {c.method} | {c.plant.registry_source or 'osm'} "
                f"| {c.confidence_tier or 'unrated'} |"
            )
        lines.append("")
    else:
        lines.append("*No connected plants found.*")
        lines.append("")

    # Data quality
    plants_info = report_data["plants"]
    lines.append("## Data Quality")
    lines.append("")
    lines.append(f"- Plants with official capacity data: {plants_info['with_capacity']}/{plants_info['total']}")
    lines.append(f"- Plants without capacity data: {plants_info['without_capacity']}")
    lines.append("")

    sources = report_data["data_sources"]["by_registry"]
    if sources:
        lines.append("### Data Sources")
        lines.append("")
        for src, count in sorted(sources.items()):
            lines.append(f"- **{src}**: {count} plants")
        lines.append("")

    connections_info = report_data["connections"]["by_method"]
    if connections_info:
        lines.append("### Connection Methods")
        lines.append("")
        for method, count in sorted(connections_info.items()):
            lines.append(f"- **{method}**: {count} connections")
        lines.append("")

    return "\n".join(lines)


def save_report_excel(
    substation: Substation,
    connections: list[Connection],
    path: str,
    report_data: dict | None = None,
) -> str:
    """Save multi-sheet Excel investment report."""
    if report_data is None:
        report_data = generate_report_data(substation, connections)

    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)

    with pd.ExcelWriter(path) as writer:
        # Summary sheet
        sub = report_data["substation"]
        cap = report_data["capacity"]
        summary = {
            "Field": [
                "Substation Name", "OSM ID", "Operator", "Voltage",
                "Total Connected MW", "Renewable MW", "Total Plants",
                "Generated At",
            ],
            "Value": [
                sub["name"], sub["osm_id"], sub["operator"], sub["voltage"],
                cap["total_mw"], cap["renewable_mw"],
                report_data["plants"]["total"],
                report_data["generated_at"],
            ],
        }
        pd.DataFrame(summary).to_excel(writer, sheet_name="Summary", index=False)

        # Plants sheet
        plant_rows = []
        for c in connections:
            plant_rows.append({
                "Plant Name": c.plant.name,
                "OSM ID": c.plant.osm_id,
                "Capacity (MW)": c.plant.capacity_mw,
                "Fuel Type": c.plant.source,
                "Operator": c.plant.operator,
                "Connection Method": c.method,
                "Distance (km)": round(c.distance_km, 2),
                "Registry ID": c.plant.registry_id,
                "Registry Source": c.plant.registry_source,
                "Confidence Tier": c.confidence_tier,
                "Likelihood": c.likelihood,
            })
        if plant_rows:
            pd.DataFrame(plant_rows).to_excel(
                writer, sheet_name="Plants", index=False
            )

        # Capacity by fuel type sheet
        if cap["by_fuel_type"]:
            fuel_df = pd.DataFrame(
                [{"Fuel Type": k, "Capacity (MW)": v} for k, v in cap["by_fuel_type"].items()]
            )
            fuel_df.to_excel(writer, sheet_name="Capacity by Fuel", index=False)

        # Data quality sheet
        quality_rows = []
        for c in connections:
            issues = []
            if not c.plant.capacity_mw:
                issues.append("missing_capacity")
            if c.plant.registry_source == "osm_only":
                issues.append("no_registry_match")
            if not c.confidence_tier:
                issues.append("unrated_confidence")
            if issues:
                quality_rows.append({
                    "Plant Name": c.plant.name,
                    "OSM ID": c.plant.osm_id,
                    "Issues": ", ".join(issues),
                })
        if quality_rows:
            pd.DataFrame(quality_rows).to_excel(
                writer, sheet_name="Data Quality", index=False
            )

    logger.info("Investment report saved: %s", path)
    return path


def save_report_markdown(
    substation: Substation,
    connections: list[Connection],
    path: str,
) -> str:
    """Save markdown investment report."""
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    content = render_markdown(substation, connections)
    with open(path, "w") as f:
        f.write(content)
    logger.info("Markdown report saved: %s", path)
    return path

"""Export connections to Excel, CSV, and GeoJSON."""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime

import pandas as pd

from power_grid.models import Connection

logger = logging.getLogger("power_grid")


def connections_to_rows(connections: list[Connection]) -> list[dict]:
    """Convert Connection objects to flat dicts for DataFrame export."""
    rows = []
    for c in connections:
        row = {
            "plant_id": c.plant.osm_id,
            "plant_type": c.plant.osm_type,
            "plant_name": c.plant.name,
            "plant_operator": c.plant.operator,
            "plant_source": c.plant.source,
            "plant_output": c.plant.output,
            "capacity_mw": c.plant.capacity_mw,
            "registry_id": c.plant.registry_id,
            "registry_source": c.plant.registry_source,
            "substation_id": c.substation.osm_id,
            "substation_type": c.substation.osm_type,
            "substation_name": c.substation.name,
            "substation_operator": c.substation.operator,
            "substation_voltage": c.substation.voltage,
            "distance_km": round(c.distance_km, 2),
            "connection_method": c.method,
            "likelihood": c.likelihood,
            "confidence_tier": c.confidence_tier,
        }
        if c.plant.coords:
            row["plant_lat"] = c.plant.coords.lat
            row["plant_lon"] = c.plant.coords.lon
        if c.substation.coords:
            row["substation_lat"] = c.substation.coords.lat
            row["substation_lon"] = c.substation.coords.lon
        if c.trace_depth is not None:
            row["trace_depth"] = c.trace_depth
        if c.details:
            row["details"] = c.details
        rows.append(row)
    return rows


def save_excel(
    connections: list[Connection], path: str, summary: dict | None = None
) -> str:
    """Save connections to an Excel file with multiple sheets."""
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    rows = connections_to_rows(connections)
    df = pd.DataFrame(rows) if rows else pd.DataFrame()

    with pd.ExcelWriter(path) as writer:
        if not df.empty:
            df.to_excel(writer, sheet_name="Connections", index=False)
        if summary:
            summary_df = pd.DataFrame([summary])
            summary_df.to_excel(writer, sheet_name="Summary", index=False)

    logger.info("Excel saved: %s", path)
    return path


def save_csv(connections: list[Connection], path: str) -> str:
    """Save connections to a CSV file."""
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    rows = connections_to_rows(connections)
    df = pd.DataFrame(rows) if rows else pd.DataFrame()
    df.to_csv(path, index=False)
    logger.info("CSV saved: %s", path)
    return path


def save_geojson(connections: list[Connection], path: str) -> str:
    """Save connections as GeoJSON LineString features (plant -> substation)."""
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    features = []
    for c in connections:
        if c.plant.coords and c.substation.coords:
            feature = {
                "type": "Feature",
                "geometry": {
                    "type": "LineString",
                    "coordinates": [
                        [c.plant.coords.lon, c.plant.coords.lat],
                        [c.substation.coords.lon, c.substation.coords.lat],
                    ],
                },
                "properties": {
                    "plant_name": c.plant.name,
                    "plant_source": c.plant.source,
                    "capacity_mw": c.plant.capacity_mw,
                    "registry_source": c.plant.registry_source,
                    "substation_name": c.substation.name,
                    "distance_km": round(c.distance_km, 2),
                    "method": c.method,
                    "likelihood": c.likelihood,
                    "confidence_tier": c.confidence_tier,
                },
            }
            features.append(feature)

    geojson = {"type": "FeatureCollection", "features": features}
    with open(path, "w") as f:
        json.dump(geojson, f, indent=2)
    logger.info("GeoJSON saved: %s", path)
    return path


def save_all(
    connections: list[Connection],
    output_dir: str,
    prefix: str,
    summary: dict | None = None,
) -> list[str]:
    """Save in all formats. Returns list of paths written."""
    os.makedirs(output_dir, exist_ok=True)
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    base = f"{prefix}_{timestamp}"
    paths = [
        save_excel(connections, os.path.join(output_dir, f"{base}.xlsx"), summary),
        save_csv(connections, os.path.join(output_dir, f"{base}.csv")),
        save_geojson(connections, os.path.join(output_dir, f"{base}.geojson")),
    ]
    return paths

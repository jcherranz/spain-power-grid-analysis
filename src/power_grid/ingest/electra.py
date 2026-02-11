"""Electra/MITECO Spanish plant registry ingestion.

Downloads and parses the official Spanish generation facility registry
from energia.serviciosmin.gob.es (Electra/PRETOR system).
"""

from __future__ import annotations

import csv
import io
import logging
import os
from pathlib import Path

import requests

from power_grid.models import RegistryPlant

logger = logging.getLogger("power_grid")

ELECTRA_URL = "https://energia.serviciosmin.gob.es/Electra/descargarCSVProduccion.aspx"

# Map Electra technology codes to normalized fuel types
FUEL_TYPE_MAP: dict[str, str] = {
    "eólica": "wind",
    "eolica": "wind",
    "solar fotovoltaica": "solar",
    "solar termica": "solar",
    "solar térmica": "solar",
    "fotovoltaica": "solar",
    "hidráulica": "hydro",
    "hydraulica": "hydro",
    "hidroeléctrica": "hydro",
    "hidroelectrica": "hydro",
    "nuclear": "nuclear",
    "gas natural": "gas",
    "ciclo combinado": "gas",
    "carbón": "coal",
    "carbon": "coal",
    "fuel-gas": "gas",
    "fuel": "oil",
    "fuelóleo": "oil",
    "biomasa": "biomass",
    "biogás": "biogas",
    "biogas": "biogas",
    "residuos": "waste",
    "cogeneración": "cogeneration",
    "cogeneracion": "cogeneration",
    "térmica no renovable": "thermal",
    "termica no renovable": "thermal",
    "térmica renovable": "biomass",
    "termica renovable": "biomass",
    "marina": "marine",
    "geotérmica": "geothermal",
    "geotermica": "geothermal",
}


def normalize_fuel_type(raw: str) -> str:
    """Normalize a Spanish fuel type string to a standard English label."""
    key = raw.strip().lower()
    return FUEL_TYPE_MAP.get(key, key)


def download_electra_csv(cache_dir: str | None = None) -> str:
    """Download the Electra CSV and return the file path.

    If cache_dir is set, saves there; otherwise uses a temp location.
    If the file already exists in cache, returns it without re-downloading.
    """
    if cache_dir:
        os.makedirs(cache_dir, exist_ok=True)
        path = os.path.join(cache_dir, "electra_produccion.csv")
        if os.path.exists(path):
            logger.info("Using cached Electra CSV: %s", path)
            return path
    else:
        path = os.path.join("cache", "electra_produccion.csv")
        os.makedirs(os.path.dirname(path), exist_ok=True)

    logger.info("Downloading Electra registry from %s", ELECTRA_URL)
    resp = requests.get(ELECTRA_URL, timeout=120)
    resp.raise_for_status()

    with open(path, "wb") as f:
        f.write(resp.content)

    logger.info("Electra CSV saved to %s (%d bytes)", path, len(resp.content))
    return path


def parse_electra_csv(path: str) -> list[RegistryPlant]:
    """Parse an Electra CSV file into RegistryPlant records.

    The Electra CSV typically has columns like:
    - Nombre/Name of the installation
    - Potencia (MW) / Capacity
    - Tecnología / Technology (fuel type)
    - Comunidad Autónoma / Autonomous community
    - Provincia / Province
    - Código / Registry code

    Column names may vary; we detect them by partial match.
    """
    plants: list[RegistryPlant] = []

    with open(path, encoding="utf-8", errors="replace") as f:
        content = f.read()

    # Try common delimiters
    for delimiter in [";", ",", "\t"]:
        try:
            reader = csv.DictReader(io.StringIO(content), delimiter=delimiter)
            fieldnames = reader.fieldnames or []
            if len(fieldnames) < 3:
                continue

            col_map = _detect_columns(fieldnames)
            if not col_map.get("name"):
                continue

            for row in reader:
                plant = _parse_row(row, col_map)
                if plant:
                    plants.append(plant)

            if plants:
                break
        except Exception:
            continue

    logger.info("Parsed %d plants from Electra CSV", len(plants))
    return plants


def _detect_columns(fieldnames: list[str]) -> dict[str, str]:
    """Map logical column names to actual CSV column headers."""
    col_map: dict[str, str] = {}
    lower_fields = {f.lower().strip(): f for f in fieldnames}

    # Name column
    for pattern in ["nombre", "name", "instalación", "instalacion", "denominación"]:
        for key, orig in lower_fields.items():
            if pattern in key:
                col_map["name"] = orig
                break
        if "name" in col_map:
            break

    # Capacity column
    for pattern in ["potencia", "capacity", "mw", "pot"]:
        for key, orig in lower_fields.items():
            if pattern in key:
                col_map["capacity"] = orig
                break
        if "capacity" in col_map:
            break

    # Technology / fuel type
    for pattern in ["tecnología", "tecnologia", "technology", "tipo", "fuente"]:
        for key, orig in lower_fields.items():
            if pattern in key:
                col_map["fuel_type"] = orig
                break
        if "fuel_type" in col_map:
            break

    # Autonomous community
    for pattern in ["comunidad", "community", "ccaa"]:
        for key, orig in lower_fields.items():
            if pattern in key:
                col_map["community"] = orig
                break
        if "community" in col_map:
            break

    # Province
    for pattern in ["provincia", "province"]:
        for key, orig in lower_fields.items():
            if pattern in key:
                col_map["province"] = orig
                break
        if "province" in col_map:
            break

    # Registry code
    for pattern in ["código", "codigo", "code", "registro", "cil", "pretor"]:
        for key, orig in lower_fields.items():
            if pattern in key:
                col_map["registry_id"] = orig
                break
        if "registry_id" in col_map:
            break

    return col_map


def _parse_row(row: dict, col_map: dict[str, str]) -> RegistryPlant | None:
    """Parse a single CSV row into a RegistryPlant."""
    name = row.get(col_map.get("name", ""), "").strip()
    if not name:
        return None

    # Parse capacity
    capacity_raw = row.get(col_map.get("capacity", ""), "").strip()
    capacity_mw = _parse_capacity(capacity_raw)

    fuel_raw = row.get(col_map.get("fuel_type", ""), "").strip()
    fuel_type = normalize_fuel_type(fuel_raw) if fuel_raw else ""

    registry_id = row.get(col_map.get("registry_id", ""), "").strip()
    community = row.get(col_map.get("community", ""), "").strip()
    province = row.get(col_map.get("province", ""), "").strip()

    return RegistryPlant(
        registry_id=registry_id or f"electra-{name[:30]}",
        name=name,
        capacity_mw=capacity_mw,
        fuel_type=fuel_type,
        source="electra",
        autonomous_community=community,
        province=province,
    )


def _parse_capacity(raw: str) -> float:
    """Parse a capacity string to float MW. Handles comma decimals."""
    if not raw:
        return 0.0
    cleaned = raw.replace(",", ".").replace(" ", "")
    # Remove units suffix
    for suffix in ["mw", "kw", "w", "mva"]:
        if cleaned.lower().endswith(suffix):
            cleaned = cleaned[: -len(suffix)].strip()
            if suffix == "kw":
                try:
                    return float(cleaned) / 1000.0
                except ValueError:
                    return 0.0
            break
    try:
        return float(cleaned)
    except ValueError:
        return 0.0


def load_electra_registry(cache_dir: str | None = None) -> list[RegistryPlant]:
    """Download (if needed) and parse the Electra registry."""
    path = download_electra_csv(cache_dir)
    return parse_electra_csv(path)

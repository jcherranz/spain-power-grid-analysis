"""REData API client for REE (Red Eléctrica de España) aggregate data.

REData provides aggregate installed capacity and generation statistics
by technology and region, useful for validation/reconciliation.

API docs: https://www.ree.es/en/apidatos
"""

from __future__ import annotations

import logging
from datetime import datetime

import requests

from power_grid.models import RegistryPlant

logger = logging.getLogger("power_grid")

REDATA_BASE_URL = "https://apidatos.ree.es"

# Map REData technology slugs to our normalized fuel types
REDATA_FUEL_MAP: dict[str, str] = {
    "wind": "wind",
    "eolica": "wind",
    "solar-photovoltaic": "solar",
    "solar-fotovoltaica": "solar",
    "solar-thermal": "solar",
    "hydro": "hydro",
    "hidroelectrica": "hydro",
    "nuclear": "nuclear",
    "combined-cycle": "gas",
    "ciclo-combinado": "gas",
    "coal": "coal",
    "carbon": "coal",
    "fuel-gas": "gas",
    "cogeneration": "cogeneration",
    "cogeneracion": "cogeneration",
    "biomass": "biomass",
    "biomasa": "biomass",
    "waste": "waste",
    "residuos": "waste",
    "other-renewables": "other_renewable",
    "other-non-renewables": "other_nonrenewable",
}


def normalize_redata_fuel(raw: str) -> str:
    """Normalize a REData technology name."""
    key = raw.strip().lower().replace(" ", "-")
    return REDATA_FUEL_MAP.get(key, key)


def get_installed_capacity(
    year: int | None = None,
    geo_id: str | None = None,
) -> dict[str, float]:
    """Get installed capacity by technology from REData API.

    Args:
        year: Year to query (defaults to current year)
        geo_id: Geographic scope (None = national, or CCAA code)

    Returns:
        Dict mapping fuel type to installed capacity in MW
    """
    if year is None:
        year = datetime.now().year

    start_date = f"{year}-01-01T00:00"
    end_date = f"{year}-12-31T23:59"

    url = f"{REDATA_BASE_URL}/en/datos/generacion/potencia-instalada"
    params = {
        "start_date": start_date,
        "end_date": end_date,
        "time_trunc": "year",
    }
    if geo_id:
        params["geo_id"] = geo_id

    headers = {
        "Accept": "application/json",
        "User-Agent": "power-grid-analysis/2.0",
    }

    logger.info("Querying REData installed capacity for %d", year)
    try:
        resp = requests.get(url, params=params, headers=headers, timeout=30)
        resp.raise_for_status()
        data = resp.json()
    except requests.RequestException as e:
        logger.error("REData API error: %s", e)
        return {}

    capacity: dict[str, float] = {}
    try:
        included = data.get("included", [])
        for item in included:
            attrs = item.get("attributes", {})
            tech_type = attrs.get("type", "")
            fuel = normalize_redata_fuel(tech_type)

            values = attrs.get("values", [])
            if values:
                mw = values[0].get("value", 0)
                if mw and mw > 0:
                    capacity[fuel] = float(mw)
    except (KeyError, IndexError, TypeError) as e:
        logger.warning("Failed to parse REData response: %s", e)

    logger.info("REData capacity: %s", capacity)
    return capacity


def get_installed_capacity_by_region(
    year: int | None = None,
) -> dict[str, dict[str, float]]:
    """Get installed capacity by region and technology.

    Returns:
        Dict mapping region name to {fuel_type: capacity_mw}
    """
    if year is None:
        year = datetime.now().year

    start_date = f"{year}-01-01T00:00"
    end_date = f"{year}-12-31T23:59"

    url = f"{REDATA_BASE_URL}/en/datos/generacion/potencia-instalada"
    params = {
        "start_date": start_date,
        "end_date": end_date,
        "time_trunc": "year",
        "geo_trunc": "electric_system",
    }

    headers = {
        "Accept": "application/json",
        "User-Agent": "power-grid-analysis/2.0",
    }

    logger.info("Querying REData capacity by region for %d", year)
    try:
        resp = requests.get(url, params=params, headers=headers, timeout=30)
        resp.raise_for_status()
        data = resp.json()
    except requests.RequestException as e:
        logger.error("REData API error: %s", e)
        return {}

    regions: dict[str, dict[str, float]] = {}
    try:
        included = data.get("included", [])
        for item in included:
            attrs = item.get("attributes", {})
            tech_type = attrs.get("type", "")
            fuel = normalize_redata_fuel(tech_type)

            content = attrs.get("content", [])
            for region_data in content:
                region_attrs = region_data.get("attributes", {})
                region_name = region_attrs.get("title", "unknown")

                values = region_attrs.get("values", [])
                if values:
                    mw = values[0].get("value", 0)
                    if mw and mw > 0:
                        if region_name not in regions:
                            regions[region_name] = {}
                        regions[region_name][fuel] = float(mw)
    except (KeyError, IndexError, TypeError) as e:
        logger.warning("Failed to parse REData regional response: %s", e)

    logger.info("REData: got capacity for %d regions", len(regions))
    return regions

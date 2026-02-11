"""Wrapper around the powerplantmatching library.

powerplantmatching cross-references ENTSO-E, OPSD, GPD, IRENA, JRC
into a deduplicated plant list with name, capacity MW, fuel type, lat/lon.
"""

from __future__ import annotations

import logging

from power_grid.models import RegistryPlant

logger = logging.getLogger("power_grid")

# Map PPM fuel types to our normalized types
PPM_FUEL_MAP: dict[str, str] = {
    "Wind": "wind",
    "Onshore": "wind",
    "Offshore": "wind",
    "Solar": "solar",
    "Bioenergy": "biomass",
    "Geothermal": "geothermal",
    "Hydro": "hydro",
    "Natural Gas": "gas",
    "Hard Coal": "coal",
    "Lignite": "coal",
    "Oil": "oil",
    "Nuclear": "nuclear",
    "Other": "other",
    "Waste": "waste",
}


def normalize_ppm_fuel(raw: str) -> str:
    """Normalize powerplantmatching fuel type."""
    return PPM_FUEL_MAP.get(raw, raw.lower())


def load_ppm_spain(cache_dir: str | None = None) -> list[RegistryPlant]:
    """Load Spain plants from powerplantmatching library.

    Requires `pip install powerplantmatching`. If not installed,
    returns an empty list with a warning.
    """
    try:
        import powerplantmatching as pm
    except ImportError:
        logger.warning(
            "powerplantmatching not installed. Run: pip install powerplantmatching"
        )
        return []

    logger.info("Loading powerplantmatching dataset for Spain...")
    try:
        df = pm.powerplants(from_url=True)
    except Exception:
        logger.warning("Failed to load from URL, trying local cache")
        try:
            df = pm.powerplants()
        except Exception as e:
            logger.error("Failed to load powerplantmatching data: %s", e)
            return []

    # Filter to Spain
    spain = df[df["Country"] == "Spain"].copy()
    logger.info("Found %d Spain plants in powerplantmatching", len(spain))

    plants: list[RegistryPlant] = []
    for _, row in spain.iterrows():
        name = str(row.get("Name", "")).strip()
        if not name:
            continue

        capacity = float(row.get("Capacity", 0) or 0)
        fuel_type = normalize_ppm_fuel(str(row.get("Fueltype", "")))

        lat = row.get("lat")
        lon = row.get("lon")
        if lat is not None and lon is not None:
            try:
                lat = float(lat)
                lon = float(lon)
            except (ValueError, TypeError):
                lat = None
                lon = None

        plants.append(
            RegistryPlant(
                registry_id=f"ppm-{row.get('id', name[:30])}",
                name=name,
                capacity_mw=capacity,
                fuel_type=fuel_type,
                source="ppm",
                lat=lat,
                lon=lon,
            )
        )

    logger.info("Loaded %d Spain plants from powerplantmatching", len(plants))
    return plants

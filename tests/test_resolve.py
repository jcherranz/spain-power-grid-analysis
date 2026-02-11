"""Tests for power_grid.resolve."""

import pytest

from power_grid.models import Connection, Coordinates, Plant, RegistryPlant, Substation
from power_grid.resolve import (
    _fuel_types_compatible,
    enrich_connections,
    match_name_score,
    match_plants,
    normalize_name,
)


class TestNormalizeName:
    def test_strip_parque_eolico(self):
        assert "los vientos" in normalize_name("Parque Eólico Los Vientos")

    def test_strip_central(self):
        assert "central" not in normalize_name("Central Solar Valdecaballeros")

    def test_strip_planta(self):
        assert "planta" not in normalize_name("Planta Solar Mula")

    def test_lowercase(self):
        assert normalize_name("ABC DEF") == "abc def"

    def test_collapse_whitespace(self):
        result = normalize_name("Parque  Eólico   Los   Vientos")
        assert "  " not in result


class TestMatchNameScore:
    def test_identical_names(self):
        score = match_name_score("Los Vientos", "Los Vientos")
        assert score >= 95

    def test_similar_names(self):
        score = match_name_score(
            "Parque Eólico Los Vientos",
            "P.E. Los Vientos",
        )
        assert score >= 70

    def test_different_names(self):
        score = match_name_score("Solar Farm Alpha", "Wind Park Beta")
        assert score < 50

    def test_empty_name(self):
        assert match_name_score("", "Los Vientos") == 0.0


class TestFuelTypesCompatible:
    def test_exact_match(self):
        assert _fuel_types_compatible("wind", "wind") is True

    def test_solar_variants(self):
        assert _fuel_types_compatible("solar", "pv") is True

    def test_incompatible(self):
        assert _fuel_types_compatible("wind", "solar") is False

    def test_empty_source(self):
        assert _fuel_types_compatible("", "wind") is False


class TestMatchPlants:
    def test_exact_name_match(self):
        osm = [
            Plant(
                osm_id=1, osm_type="way",
                name="Los Vientos",
                source="wind",
                coords=Coordinates(42.0, -3.0),
            )
        ]
        registry = [
            RegistryPlant(
                registry_id="PRETOR-001",
                name="Los Vientos",
                capacity_mw=48.5,
                fuel_type="wind",
                source="electra",
                lat=42.001,
                lon=-3.001,
            )
        ]
        enriched = match_plants(osm, registry)
        assert len(enriched) == 1
        assert enriched[0].capacity_mw == 48.5
        assert enriched[0].registry_id == "PRETOR-001"
        assert enriched[0].registry_source == "electra"

    def test_fuzzy_match_with_proximity(self):
        osm = [
            Plant(
                osm_id=1, osm_type="way",
                name="Parque Eólico Los Vientos",
                source="wind",
                coords=Coordinates(42.0, -3.0),
            )
        ]
        registry = [
            RegistryPlant(
                registry_id="PRETOR-001",
                name="P.E. Los Vientos",
                capacity_mw=48.5,
                fuel_type="wind",
                source="electra",
                lat=42.002,
                lon=-3.002,
            )
        ]
        enriched = match_plants(osm, registry)
        assert enriched[0].capacity_mw == 48.5

    def test_no_match(self):
        osm = [
            Plant(
                osm_id=1, osm_type="way",
                name="Completely Different Plant",
                source="solar",
                coords=Coordinates(42.0, -3.0),
            )
        ]
        registry = [
            RegistryPlant(
                registry_id="PRETOR-001",
                name="Los Vientos",
                capacity_mw=48.5,
                fuel_type="wind",
                source="electra",
                lat=38.0,
                lon=-1.0,
            )
        ]
        enriched = match_plants(osm, registry)
        assert enriched[0].capacity_mw is None
        assert enriched[0].registry_source == "osm_only"

    def test_location_only_match(self):
        osm = [
            Plant(
                osm_id=1, osm_type="way",
                name="Unnamed Plant",
                source="wind",
                coords=Coordinates(42.0, -3.0),
            )
        ]
        registry = [
            RegistryPlant(
                registry_id="PRETOR-001",
                name="Different Name Entirely",
                capacity_mw=48.5,
                fuel_type="wind",
                source="electra",
                lat=42.0001,
                lon=-3.0001,
            )
        ]
        enriched = match_plants(osm, registry)
        assert enriched[0].capacity_mw == 48.5
        assert enriched[0].registry_source == "electra"

    def test_empty_registry(self):
        osm = [Plant(osm_id=1, osm_type="way", name="Test")]
        enriched = match_plants(osm, [])
        assert len(enriched) == 1
        assert enriched[0].registry_source == "osm_only"


class TestEnrichConnections:
    def test_enriches_connection_plants(self):
        plant = Plant(
            osm_id=1, osm_type="way",
            name="Los Vientos",
            source="wind",
            coords=Coordinates(42.0, -3.0),
        )
        sub = Substation(
            osm_id=2, osm_type="way",
            name="SET Test",
            coords=Coordinates(42.01, -3.01),
        )
        conn = Connection(
            plant=plant, substation=sub,
            distance_km=1.0, method="substation_member",
        )
        registry = [
            RegistryPlant(
                registry_id="PRETOR-001",
                name="Los Vientos",
                capacity_mw=48.5,
                fuel_type="wind",
                source="electra",
                lat=42.001,
                lon=-3.001,
            )
        ]
        enriched = enrich_connections([conn], registry)
        assert len(enriched) == 1
        assert enriched[0].plant.capacity_mw == 48.5
        assert enriched[0].method == "substation_member"

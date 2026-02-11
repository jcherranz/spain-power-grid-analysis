"""Tests for power_grid.ingest.electra."""

import os
import tempfile

import pytest

from power_grid.ingest.electra import (
    _detect_columns,
    _parse_capacity,
    normalize_fuel_type,
    parse_electra_csv,
)

FIXTURES_DIR = os.path.join(os.path.dirname(__file__), "fixtures")


class TestNormalizeFuelType:
    def test_wind(self):
        assert normalize_fuel_type("Eólica") == "wind"
        assert normalize_fuel_type("eolica") == "wind"

    def test_solar(self):
        assert normalize_fuel_type("Solar Fotovoltaica") == "solar"
        assert normalize_fuel_type("solar térmica") == "solar"

    def test_hydro(self):
        assert normalize_fuel_type("Hidráulica") == "hydro"

    def test_gas(self):
        assert normalize_fuel_type("Ciclo Combinado") == "gas"
        assert normalize_fuel_type("Gas Natural") == "gas"

    def test_nuclear(self):
        assert normalize_fuel_type("Nuclear") == "nuclear"

    def test_biomass(self):
        assert normalize_fuel_type("Biomasa") == "biomass"

    def test_unknown_passthrough(self):
        assert normalize_fuel_type("something unknown") == "something unknown"


class TestParseCapacity:
    def test_simple_number(self):
        assert _parse_capacity("48.5") == 48.5

    def test_comma_decimal(self):
        assert _parse_capacity("48,5") == 48.5

    def test_with_mw_suffix(self):
        assert _parse_capacity("100 MW") == 100.0

    def test_kw_conversion(self):
        assert _parse_capacity("5000 kw") == 5.0

    def test_empty(self):
        assert _parse_capacity("") == 0.0

    def test_invalid(self):
        assert _parse_capacity("N/A") == 0.0


class TestDetectColumns:
    def test_spanish_headers(self):
        headers = ["Código", "Nombre", "Potencia (MW)", "Tecnología", "Comunidad Autónoma", "Provincia"]
        col_map = _detect_columns(headers)
        assert col_map["name"] == "Nombre"
        assert col_map["capacity"] == "Potencia (MW)"
        assert col_map["fuel_type"] == "Tecnología"
        assert col_map["community"] == "Comunidad Autónoma"
        assert col_map["province"] == "Provincia"
        assert col_map["registry_id"] == "Código"

    def test_english_headers(self):
        headers = ["Code", "Name", "Capacity (MW)", "Technology", "Province"]
        col_map = _detect_columns(headers)
        assert col_map["name"] == "Name"
        assert col_map["capacity"] == "Capacity (MW)"


class TestParseElectraCsv:
    def test_sample_csv(self):
        path = os.path.join(FIXTURES_DIR, "electra_sample.csv")
        plants = parse_electra_csv(path)
        assert len(plants) == 10

        # First plant: wind farm
        p0 = plants[0]
        assert p0.name == "Parque Eólico Los Vientos"
        assert p0.capacity_mw == 48.5
        assert p0.fuel_type == "wind"
        assert p0.registry_id == "PRETOR-001"
        assert p0.source == "electra"
        assert p0.autonomous_community == "Castilla y León"

    def test_solar_plant(self):
        path = os.path.join(FIXTURES_DIR, "electra_sample.csv")
        plants = parse_electra_csv(path)
        solar = [p for p in plants if p.fuel_type == "solar"]
        assert len(solar) == 2
        assert solar[0].capacity_mw == 100.0

    def test_hydro_plant(self):
        path = os.path.join(FIXTURES_DIR, "electra_sample.csv")
        plants = parse_electra_csv(path)
        hydro = [p for p in plants if p.fuel_type == "hydro"]
        assert len(hydro) == 1
        assert hydro[0].capacity_mw == 1139.2

    def test_empty_csv(self):
        with tempfile.NamedTemporaryFile(mode="w", suffix=".csv", delete=False) as f:
            f.write("Código;Nombre;Potencia (MW);Tecnología\n")
            path = f.name
        try:
            plants = parse_electra_csv(path)
            assert plants == []
        finally:
            os.unlink(path)

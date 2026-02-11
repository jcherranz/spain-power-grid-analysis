"""Tests for power_grid.report."""

import json
import os
import tempfile

import pandas as pd
import pytest

from power_grid.models import Connection, Coordinates, Plant, Substation
from power_grid.report import (
    generate_report_data,
    render_markdown,
    save_report_excel,
    save_report_markdown,
)


def _make_substation():
    return Substation(
        osm_id=170140947,
        osm_type="way",
        name="SET Los Vientos",
        operator="Red Eléctrica",
        voltage="400000;220000",
        substation_type="transmission",
        coords=Coordinates(42.0, -3.0),
    )


def _make_connections():
    sub = _make_substation()
    return [
        Connection(
            plant=Plant(
                osm_id=1, osm_type="relation",
                name="Parque Eólico Los Vientos",
                source="wind", capacity_mw=48.5,
                registry_id="PRETOR-001", registry_source="electra",
                coords=Coordinates(42.01, -3.01),
            ),
            substation=sub,
            distance_km=1.2,
            method="substation_member",
            confidence_tier="A",
        ),
        Connection(
            plant=Plant(
                osm_id=2, osm_type="way",
                name="Solar Park Beta",
                source="solar", capacity_mw=100.0,
                registry_id="PRETOR-002", registry_source="electra",
                coords=Coordinates(42.02, -2.98),
            ),
            substation=sub,
            distance_km=2.5,
            method="line_trace",
            confidence_tier="A",
        ),
        Connection(
            plant=Plant(
                osm_id=3, osm_type="way",
                name="Unknown Plant",
                source="",
                coords=Coordinates(42.05, -3.05),
            ),
            substation=sub,
            distance_km=5.0,
            method="proximity",
            confidence_tier="C",
        ),
    ]


class TestGenerateReportData:
    def test_basic_report_data(self):
        sub = _make_substation()
        conns = _make_connections()
        data = generate_report_data(sub, conns)

        assert data["substation"]["name"] == "SET Los Vientos"
        assert data["substation"]["osm_id"] == 170140947
        assert data["capacity"]["total_mw"] == 148.5
        assert data["capacity"]["renewable_mw"] == 148.5
        assert data["plants"]["total"] == 3
        assert data["plants"]["with_capacity"] == 2
        assert data["plants"]["without_capacity"] == 1

    def test_capacity_by_fuel(self):
        sub = _make_substation()
        conns = _make_connections()
        data = generate_report_data(sub, conns)

        by_fuel = data["capacity"]["by_fuel_type"]
        assert by_fuel["wind"] == 48.5
        assert by_fuel["solar"] == 100.0

    def test_connection_methods(self):
        sub = _make_substation()
        conns = _make_connections()
        data = generate_report_data(sub, conns)

        methods = data["connections"]["by_method"]
        assert methods["substation_member"] == 1
        assert methods["line_trace"] == 1
        assert methods["proximity"] == 1

    def test_empty_connections(self):
        sub = _make_substation()
        data = generate_report_data(sub, [])

        assert data["capacity"]["total_mw"] == 0.0
        assert data["plants"]["total"] == 0

    def test_voltage_levels_parsed(self):
        sub = _make_substation()
        data = generate_report_data(sub, [])
        assert 400000 in data["substation"]["voltage_levels"]
        assert 220000 in data["substation"]["voltage_levels"]


class TestRenderMarkdown:
    def test_contains_substation_name(self):
        sub = _make_substation()
        conns = _make_connections()
        md = render_markdown(sub, conns)

        assert "SET Los Vientos" in md
        assert "170140947" in md

    def test_contains_capacity(self):
        sub = _make_substation()
        conns = _make_connections()
        md = render_markdown(sub, conns)

        assert "148.5 MW" in md

    def test_contains_plant_names(self):
        sub = _make_substation()
        conns = _make_connections()
        md = render_markdown(sub, conns)

        assert "Parque Eólico Los Vientos" in md
        assert "Solar Park Beta" in md

    def test_empty_connections(self):
        sub = _make_substation()
        md = render_markdown(sub, [])
        assert "No connected plants found" in md


class TestSaveReportExcel:
    def test_creates_file(self):
        sub = _make_substation()
        conns = _make_connections()
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "report.xlsx")
            save_report_excel(sub, conns, path)

            assert os.path.exists(path)
            xls = pd.ExcelFile(path)
            assert "Summary" in xls.sheet_names
            assert "Plants" in xls.sheet_names

    def test_plants_sheet_content(self):
        sub = _make_substation()
        conns = _make_connections()
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "report.xlsx")
            save_report_excel(sub, conns, path)

            df = pd.read_excel(path, sheet_name="Plants")
            assert len(df) == 3
            assert "Capacity (MW)" in df.columns


class TestSaveReportMarkdown:
    def test_creates_file(self):
        sub = _make_substation()
        conns = _make_connections()
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "report.md")
            save_report_markdown(sub, conns, path)

            assert os.path.exists(path)
            with open(path) as f:
                content = f.read()
            assert "SET Los Vientos" in content

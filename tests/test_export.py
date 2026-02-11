"""Tests for power_grid.export."""

import json
import os
import tempfile

import pandas as pd
import pytest

from power_grid.export import (
    connections_to_rows,
    save_csv,
    save_excel,
    save_geojson,
)
from power_grid.models import Connection, Coordinates, Plant, Substation


def _make_connection(dist=5.0, method="proximity", likelihood="Yes"):
    plant = Plant(
        osm_id=1,
        osm_type="node",
        name="Test Plant",
        source="solar",
        coords=Coordinates(40.4, -3.7),
    )
    sub = Substation(
        osm_id=2,
        osm_type="way",
        name="Test Sub",
        voltage="400000",
        coords=Coordinates(40.45, -3.65),
    )
    return Connection(
        plant=plant,
        substation=sub,
        distance_km=dist,
        method=method,
        likelihood=likelihood,
    )


class TestConnectionsToRows:
    def test_basic(self):
        rows = connections_to_rows([_make_connection()])
        assert len(rows) == 1
        row = rows[0]
        assert row["plant_name"] == "Test Plant"
        assert row["substation_name"] == "Test Sub"
        assert row["distance_km"] == 5.0
        assert row["plant_lat"] == 40.4
        assert row["substation_lon"] == -3.65

    def test_empty(self):
        assert connections_to_rows([]) == []


class TestSaveExcel:
    def test_creates_file(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "test.xlsx")
            save_excel([_make_connection()], path)
            assert os.path.exists(path)
            df = pd.read_excel(path, sheet_name="Connections")
            assert len(df) == 1
            assert df["plant_name"][0] == "Test Plant"

    def test_with_summary(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "test.xlsx")
            save_excel(
                [_make_connection()],
                path,
                summary={"total_plants": 1, "region": "Madrid"},
            )
            summary = pd.read_excel(path, sheet_name="Summary")
            assert summary["total_plants"][0] == 1

    def test_empty_connections(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "empty.xlsx")
            save_excel([], path, summary={"status": "empty"})
            assert os.path.exists(path)


class TestSaveCsv:
    def test_creates_file(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "test.csv")
            save_csv([_make_connection()], path)
            assert os.path.exists(path)
            df = pd.read_csv(path)
            assert len(df) == 1


class TestSaveGeoJson:
    def test_creates_valid_geojson(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "test.geojson")
            save_geojson([_make_connection()], path)

            with open(path) as f:
                data = json.load(f)

            assert data["type"] == "FeatureCollection"
            assert len(data["features"]) == 1
            feat = data["features"][0]
            assert feat["geometry"]["type"] == "LineString"
            coords = feat["geometry"]["coordinates"]
            assert coords[0] == [-3.7, 40.4]  # plant (lon, lat per GeoJSON spec)
            assert coords[1] == [-3.65, 40.45]  # substation

    def test_skips_missing_coords(self):
        plant = Plant(osm_id=1, osm_type="node", coords=None)
        sub = Substation(osm_id=2, osm_type="way", coords=Coordinates(40.0, -3.0))
        conn = Connection(plant=plant, substation=sub, distance_km=0, method="test")

        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "test.geojson")
            save_geojson([conn], path)

            with open(path) as f:
                data = json.load(f)
            assert len(data["features"]) == 0

    def test_empty(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "empty.geojson")
            save_geojson([], path)

            with open(path) as f:
                data = json.load(f)
            assert data["features"] == []

"""Tests for power_grid.analyzers.region."""

import json
import os
from unittest.mock import MagicMock

import pytest

from power_grid.analyzers.region import (
    NAMED_REGIONS,
    analyze_proximity_connections,
    scan_region,
)
from power_grid.models import BBox, Coordinates, Plant, Substation


FIXTURES_DIR = os.path.join(os.path.dirname(__file__), "fixtures")


def _load_fixture(name: str) -> dict:
    with open(os.path.join(FIXTURES_DIR, name)) as f:
        return json.load(f)


class TestScanRegion:
    def test_parses_plants_and_substations(self):
        data = _load_fixture("region_response.json")
        client = MagicMock()
        client.query.return_value = data

        plants, substations = scan_region(client, NAMED_REGIONS["madrid"])

        assert len(plants) == 2  # node plant + relation plant
        assert len(substations) == 1
        assert plants[0].name == "Solar Madrid"
        assert plants[1].name == "Wind Farm East"
        assert substations[0].name == "SET Norte"

    def test_empty_response(self):
        client = MagicMock()
        client.query.return_value = {"elements": []}

        plants, substations = scan_region(client, NAMED_REGIONS["madrid"])
        assert plants == []
        assert substations == []

    def test_none_response(self):
        client = MagicMock()
        client.query.return_value = None

        plants, substations = scan_region(client, NAMED_REGIONS["madrid"])
        assert plants == []
        assert substations == []

    def test_query_uses_bbox(self):
        client = MagicMock()
        client.query.return_value = {"elements": []}
        bbox = BBox(south=40.0, west=-4.0, north=41.0, east=-3.0)

        scan_region(client, bbox)

        query_arg = client.query.call_args[0][0]
        assert "40.0,-4.0,41.0,-3.0" in query_arg


class TestAnalyzeProximityConnections:
    def _make_plant(self, lat, lon, name="P"):
        return Plant(osm_id=1, osm_type="node", name=name, coords=Coordinates(lat, lon))

    def _make_sub(self, lat, lon, name="S"):
        return Substation(osm_id=2, osm_type="way", name=name, coords=Coordinates(lat, lon))

    def test_likely_connection(self):
        # ~1 km apart
        plant = self._make_plant(40.4, -3.7)
        sub = self._make_sub(40.409, -3.7)
        conns = analyze_proximity_connections([plant], [sub])
        assert len(conns) == 1
        assert conns[0].likelihood == "Yes"
        assert conns[0].distance_km < 10

    def test_maybe_connection(self):
        # ~15 km apart
        plant = self._make_plant(40.4, -3.7)
        sub = self._make_sub(40.535, -3.7)
        conns = analyze_proximity_connections([plant], [sub])
        assert conns[0].likelihood == "Maybe"

    def test_unlikely_connection(self):
        # ~50 km apart
        plant = self._make_plant(40.4, -3.7)
        sub = self._make_sub(40.85, -3.7)
        conns = analyze_proximity_connections([plant], [sub])
        assert conns[0].likelihood == "Unlikely"

    def test_skips_missing_coords(self):
        plant = Plant(osm_id=1, osm_type="node", coords=None)
        sub = self._make_sub(40.4, -3.7)
        conns = analyze_proximity_connections([plant], [sub])
        assert len(conns) == 0

    def test_cartesian_product(self):
        plants = [self._make_plant(40.4, -3.7), self._make_plant(40.41, -3.71)]
        subs = [self._make_sub(40.42, -3.72), self._make_sub(40.43, -3.73)]
        conns = analyze_proximity_connections(plants, subs)
        assert len(conns) == 4  # 2 plants * 2 substations

    def test_custom_thresholds(self):
        plant = self._make_plant(40.4, -3.7)
        sub = self._make_sub(40.409, -3.7)  # ~1 km
        conns = analyze_proximity_connections([plant], [sub], likely_km=0.5, maybe_km=0.8)
        assert conns[0].likelihood == "Unlikely"

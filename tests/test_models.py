"""Tests for power_grid.models."""

import pytest

from power_grid.models import BBox, Connection, Coordinates, Plant, Substation


class TestCoordinates:
    def test_basic(self):
        c = Coordinates(lat=40.4, lon=-3.7)
        assert c.lat == 40.4
        assert c.lon == -3.7


class TestBBox:
    def test_str(self, madrid_bbox):
        assert str(madrid_bbox) == "40.3,-3.8,40.5,-3.6"

    def test_from_string(self):
        bbox = BBox.from_string("40.3,-3.8,40.5,-3.6")
        assert bbox.south == 40.3
        assert bbox.west == -3.8
        assert bbox.north == 40.5
        assert bbox.east == -3.6

    def test_from_string_bad_count(self):
        with pytest.raises(ValueError, match="4 values"):
            BBox.from_string("40.3,-3.8,40.5")

    def test_expand(self, madrid_bbox):
        expanded = madrid_bbox.expand(0.1)
        assert expanded.south == pytest.approx(40.2)
        assert expanded.west == pytest.approx(-3.9)
        assert expanded.north == pytest.approx(40.6)
        assert expanded.east == pytest.approx(-3.5)

    def test_roundtrip(self):
        original = "40.3,-3.8,40.5,-3.6"
        bbox = BBox.from_string(original)
        assert str(bbox) == original


class TestPlant:
    def test_from_node(self, sample_node_element):
        p = Plant.from_osm_element(sample_node_element)
        assert p.osm_id == 12345
        assert p.osm_type == "node"
        assert p.name == "Test Plant"
        assert p.operator == "TestCorp"
        assert p.source == "solar"
        assert p.output == "50 MW"
        assert p.voltage == "220000"
        assert p.coords.lat == 40.4
        assert p.coords.lon == -3.7

    def test_from_relation(self, sample_relation_element):
        p = Plant.from_osm_element(sample_relation_element)
        assert p.osm_id == 99999
        assert p.osm_type == "relation"
        assert p.source == "wind"
        assert p.coords.lat == 40.35

    def test_defaults(self):
        elem = {"type": "node", "id": 1, "lat": 0.0, "lon": 0.0, "tags": {}}
        p = Plant.from_osm_element(elem)
        assert p.name == "Unnamed Plant"
        assert p.operator == ""
        assert p.source == ""


class TestSubstation:
    def test_from_way(self, sample_way_element):
        s = Substation.from_osm_element(sample_way_element)
        assert s.osm_id == 67890
        assert s.osm_type == "way"
        assert s.name == "Test Substation"
        assert s.voltage == "400000"
        assert s.substation_type == "transmission"
        assert s.coords.lat == 40.45

    def test_no_center(self):
        elem = {"type": "way", "id": 2, "tags": {"power": "substation"}}
        s = Substation.from_osm_element(elem)
        assert s.coords is None


class TestConnection:
    def test_basic(self, sample_plant, sample_substation):
        c = Connection(
            plant=sample_plant,
            substation=sample_substation,
            distance_km=5.2,
            method="proximity",
            likelihood="Yes",
        )
        assert c.distance_km == 5.2
        assert c.method == "proximity"
        assert c.likelihood == "Yes"

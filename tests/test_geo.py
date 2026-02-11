"""Tests for power_grid.geo."""

import pytest

from power_grid.geo import (
    bbox_from_coords,
    center_of_nodes,
    extract_coordinates,
    haversine_km,
)
from power_grid.models import BBox, Coordinates


class TestHaversine:
    def test_same_point(self):
        assert haversine_km(40.4, -3.7, 40.4, -3.7) == 0.0

    def test_known_distance(self):
        # Madrid (40.4168, -3.7038) to Barcelona (41.3851, 2.1734) ~ 504 km
        dist = haversine_km(40.4168, -3.7038, 41.3851, 2.1734)
        assert 500 < dist < 510

    def test_short_distance(self):
        # Two points ~1km apart (roughly 0.009 degrees latitude)
        dist = haversine_km(40.4, -3.7, 40.409, -3.7)
        assert 0.9 < dist < 1.1

    def test_symmetry(self):
        d1 = haversine_km(40.4, -3.7, 41.4, -2.7)
        d2 = haversine_km(41.4, -2.7, 40.4, -3.7)
        assert d1 == pytest.approx(d2)

    def test_antipodal(self):
        # Roughly opposite points on Earth ~ 20,000 km
        dist = haversine_km(0, 0, 0, 180)
        assert 20000 < dist < 20100


class TestExtractCoordinates:
    def test_node(self, sample_node_element):
        coords = extract_coordinates(sample_node_element)
        assert coords.lat == 40.4
        assert coords.lon == -3.7

    def test_way_with_center(self, sample_way_element):
        coords = extract_coordinates(sample_way_element)
        assert coords.lat == 40.45
        assert coords.lon == -3.65

    def test_relation_with_center(self, sample_relation_element):
        coords = extract_coordinates(sample_relation_element)
        assert coords.lat == 40.35

    def test_way_without_center(self):
        elem = {"type": "way", "id": 1}
        assert extract_coordinates(elem) is None

    def test_node_missing_coords(self):
        elem = {"type": "node", "id": 1}
        assert extract_coordinates(elem) is None


class TestCenterOfNodes:
    def test_basic(self):
        nodes = [
            {"lat": 40.0, "lon": -3.0},
            {"lat": 40.2, "lon": -3.2},
        ]
        center = center_of_nodes(nodes)
        assert center.lat == pytest.approx(40.1)
        assert center.lon == pytest.approx(-3.1)

    def test_empty(self):
        assert center_of_nodes([]) is None

    def test_partial_data(self):
        nodes = [{"lat": 40.0, "lon": -3.0}, {"id": 2}]
        center = center_of_nodes(nodes)
        assert center.lat == pytest.approx(40.0)


class TestBBoxFromCoords:
    def test_basic(self):
        coords = [Coordinates(40.0, -3.0), Coordinates(40.2, -3.2)]
        bbox = bbox_from_coords(coords)
        assert bbox.south == 40.0
        assert bbox.west == -3.2
        assert bbox.north == 40.2
        assert bbox.east == -3.0

    def test_with_buffer(self):
        coords = [Coordinates(40.0, -3.0)]
        bbox = bbox_from_coords(coords, buffer=0.1)
        assert bbox.south == pytest.approx(39.9)
        assert bbox.east == pytest.approx(-2.9)

    def test_empty_raises(self):
        with pytest.raises(ValueError, match="empty"):
            bbox_from_coords([])

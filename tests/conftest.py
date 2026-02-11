"""Shared fixtures for power_grid tests."""

import pytest

from power_grid.models import BBox, Coordinates, Plant, Substation


@pytest.fixture
def madrid_bbox():
    return BBox(south=40.3, west=-3.8, north=40.5, east=-3.6)


@pytest.fixture
def sample_node_element():
    return {
        "type": "node",
        "id": 12345,
        "lat": 40.4,
        "lon": -3.7,
        "tags": {
            "power": "plant",
            "name": "Test Plant",
            "operator": "TestCorp",
            "plant:source": "solar",
            "plant:output:electricity": "50 MW",
            "voltage": "220000",
        },
    }


@pytest.fixture
def sample_way_element():
    return {
        "type": "way",
        "id": 67890,
        "center": {"lat": 40.45, "lon": -3.65},
        "tags": {
            "power": "substation",
            "name": "Test Substation",
            "operator": "GridCorp",
            "voltage": "400000",
            "substation": "transmission",
        },
    }


@pytest.fixture
def sample_relation_element():
    return {
        "type": "relation",
        "id": 99999,
        "center": {"lat": 40.35, "lon": -3.75},
        "tags": {
            "power": "plant",
            "name": "Wind Farm Alpha",
            "operator": "WindCo",
            "plant:source": "wind",
            "plant:output:electricity": "100 MW",
        },
        "members": [
            {"type": "way", "ref": 67890, "role": "substation"},
        ],
    }


@pytest.fixture
def sample_plant(sample_node_element):
    return Plant.from_osm_element(sample_node_element)


@pytest.fixture
def sample_substation(sample_way_element):
    return Substation.from_osm_element(sample_way_element)

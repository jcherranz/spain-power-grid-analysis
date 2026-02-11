"""Tests for power_grid.analyzers.substation."""

from unittest.mock import MagicMock, patch

import pytest

from power_grid.analyzers.substation import (
    METHOD_PRIORITY,
    _deduplicate,
    _distance_or_zero,
    _find_connected_lines,
    _find_member_plants,
    _find_nearby_plants,
    _get_substation_details,
    _min_distance_to_nodes,
    analyze_substation,
)
from power_grid.models import Connection, Coordinates, Plant, Substation


# ── Fixtures ──────────────────────────────────────────────────────────

def _mock_sub_details_response():
    """Mimics Overpass response for a substation way with nodes."""
    return {
        "elements": [
            {"type": "node", "id": 100, "lat": 40.0, "lon": -3.0},
            {"type": "node", "id": 101, "lat": 40.001, "lon": -3.001},
            {"type": "node", "id": 102, "lat": 40.001, "lon": -3.0},
            {"type": "node", "id": 103, "lat": 40.0, "lon": -3.001},
            {
                "type": "way",
                "id": 999,
                "nodes": [100, 101, 102, 103, 100],
                "tags": {
                    "power": "substation",
                    "name": "Test Substation",
                    "operator": "TestOp",
                    "voltage": "400000",
                    "substation": "transmission",
                },
            },
        ]
    }


def _mock_member_response(sub_id=999):
    return {
        "elements": [
            {
                "type": "relation",
                "id": 5001,
                "tags": {"power": "plant", "name": "Wind Farm A", "plant:source": "wind"},
                "members": [
                    {"type": "way", "ref": sub_id, "role": "substation"},
                    {"type": "way", "ref": 7001, "role": ""},
                ],
                "center": {"lat": 40.01, "lon": -3.01},
            },
        ]
    }


def _mock_line_search_response():
    """Lines in area around substation."""
    return {
        "elements": [
            {"type": "node", "id": 100, "lat": 40.0, "lon": -3.0},
            {"type": "node", "id": 200, "lat": 40.1, "lon": -3.1},
            {"type": "node", "id": 300, "lat": 40.2, "lon": -3.2},
            {
                "type": "way",
                "id": 8001,
                "nodes": [100, 200],
                "tags": {"power": "line", "voltage": "400000"},
            },
            {
                "type": "way",
                "id": 8002,
                "nodes": [300, 200],
                "tags": {"power": "line", "voltage": "220000"},
            },
        ]
    }


def _mock_bfs_response():
    """BFS trace response with a plant."""
    return {
        "elements": [
            {
                "type": "relation",
                "id": 6001,
                "tags": {"power": "plant", "name": "Solar Park B", "plant:source": "solar"},
                "center": {"lat": 40.05, "lon": -3.05},
            },
        ]
    }


def _mock_nearby_response():
    return {
        "elements": [
            {
                "type": "way",
                "id": 7001,
                "tags": {"power": "plant", "name": "Thermal C", "plant:source": "gas"},
                "center": {"lat": 40.02, "lon": -3.02},
            },
        ]
    }


# ── Tests ─────────────────────────────────────────────────────────────

class TestGetSubstationDetails:
    def test_parses_substation(self):
        client = MagicMock()
        client.query.return_value = _mock_sub_details_response()

        info = _get_substation_details(client, 999)

        assert info is not None
        assert info["substation"].name == "Test Substation"
        assert info["substation"].voltage == "400000"
        assert len(info["node_coords"]) == 5  # closed polygon repeats first node
        assert info["center"] is not None

    def test_not_found(self):
        client = MagicMock()
        client.query.return_value = {"elements": []}

        assert _get_substation_details(client, 999) is None

    def test_query_failure(self):
        client = MagicMock()
        client.query.return_value = None

        assert _get_substation_details(client, 999) is None


class TestFindMemberPlants:
    def test_finds_member(self):
        client = MagicMock()
        client.query.return_value = _mock_member_response(999)
        sub = Substation(osm_id=999, osm_type="way", coords=Coordinates(40.0, -3.0))

        conns = _find_member_plants(client, 999, sub)

        assert len(conns) == 1
        assert conns[0].method == "substation_member"
        assert conns[0].plant.name == "Wind Farm A"
        assert conns[0].member_role == "substation"

    def test_no_members(self):
        client = MagicMock()
        client.query.return_value = {"elements": []}
        sub = Substation(osm_id=999, osm_type="way")

        assert _find_member_plants(client, 999, sub) == []


class TestFindConnectedLines:
    def test_direct_node_match(self):
        client = MagicMock()
        client.query.return_value = _mock_line_search_response()

        sub_info = {
            "node_coords": [
                {"id": 100, "lat": 40.0, "lon": -3.0},
            ],
            "node_ids": {100},
        }

        lines = _find_connected_lines(client, sub_info)
        assert 8001 in lines  # shares node 100


class TestFindNearbyPlants:
    def test_finds_nearby(self):
        client = MagicMock()
        client.query.return_value = _mock_nearby_response()
        sub = Substation(osm_id=999, osm_type="way", coords=Coordinates(40.0, -3.0))
        sub_info = {"center": Coordinates(40.0, -3.0)}

        conns = _find_nearby_plants(client, sub_info, sub, radius_km=10)

        assert len(conns) == 1
        assert conns[0].method == "proximity"
        assert conns[0].plant.name == "Thermal C"

    def test_no_center(self):
        client = MagicMock()
        sub = Substation(osm_id=999, osm_type="way")
        sub_info = {"center": None}

        assert _find_nearby_plants(client, sub_info, sub, 10) == []


class TestDeduplicate:
    def _conn(self, plant_id, method, trace_depth=None):
        plant = Plant(osm_id=plant_id, osm_type="way", name=f"Plant {plant_id}")
        sub = Substation(osm_id=1, osm_type="way")
        return Connection(
            plant=plant,
            substation=sub,
            distance_km=5.0,
            method=method,
            trace_depth=trace_depth,
        )

    def test_keeps_highest_priority(self):
        conns = [
            self._conn(1, "proximity"),
            self._conn(1, "substation_member"),
            self._conn(1, "line_trace"),
        ]
        result = _deduplicate(conns)
        assert len(result) == 1
        assert result[0].method == "substation_member"

    def test_keeps_shorter_trace_depth(self):
        conns = [
            self._conn(1, "network_bfs", trace_depth=5),
            self._conn(1, "network_bfs", trace_depth=2),
        ]
        result = _deduplicate(conns)
        assert len(result) == 1
        assert result[0].trace_depth == 2

    def test_different_plants_kept(self):
        conns = [
            self._conn(1, "proximity"),
            self._conn(2, "proximity"),
        ]
        result = _deduplicate(conns)
        assert len(result) == 2

    def test_empty(self):
        assert _deduplicate([]) == []


class TestMinDistanceToNodes:
    def test_basic(self):
        node = {"lat": 40.0, "lon": -3.0}
        targets = [
            {"lat": 40.001, "lon": -3.001},
            {"lat": 40.01, "lon": -3.01},
        ]
        dist = _min_distance_to_nodes(node, targets)
        assert dist < 0.2  # Less than 200m

    def test_missing_lat(self):
        node = {"id": 1}
        targets = [{"lat": 40.0, "lon": -3.0}]
        assert _min_distance_to_nodes(node, targets) == float("inf")


class TestDistanceOrZero:
    def test_with_coords(self):
        p = Plant(osm_id=1, osm_type="node", coords=Coordinates(40.0, -3.0))
        s = Substation(osm_id=2, osm_type="way", coords=Coordinates(40.01, -3.01))
        d = _distance_or_zero(p, s)
        assert d > 0

    def test_without_coords(self):
        p = Plant(osm_id=1, osm_type="node", coords=None)
        s = Substation(osm_id=2, osm_type="way", coords=Coordinates(40.0, -3.0))
        assert _distance_or_zero(p, s) == 0.0


class TestAnalyzeSubstation:
    def test_integration_not_found(self):
        client = MagicMock()
        client.query.return_value = {"elements": []}

        result = analyze_substation(client, 999)
        assert result == []

    def test_integration_full_flow(self):
        """Mock all queries to test the full pipeline."""
        call_count = 0

        def mock_query(q):
            nonlocal call_count
            call_count += 1
            if "node(w)" in q and "way(999)" in q:
                return _mock_sub_details_response()
            elif "bw:999" in q:
                return _mock_member_response(999)
            elif "line|minor_line|cable" in q and "node(w)" in q and "way(bn)" not in q:
                return _mock_line_search_response()
            elif "way(bn)" in q:
                return _mock_bfs_response()
            elif "around:" in q:
                return _mock_nearby_response()
            return {"elements": []}

        client = MagicMock()
        client.query.side_effect = mock_query

        with patch("power_grid.analyzers.substation.time.sleep"):
            result = analyze_substation(client, 999)

        assert len(result) >= 1
        methods = {c.method for c in result}
        assert "substation_member" in methods

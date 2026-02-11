"""Tests for power_grid.validation."""

import pytest

from power_grid.models import Connection, Coordinates, Plant, RegistryPlant, Substation
from power_grid.validation import (
    assign_confidence_tier,
    assign_confidence_tiers,
    calculate_coverage,
    render_coverage_markdown,
)


def _make_conn(registry_source="electra", method="substation_member"):
    plant = Plant(
        osm_id=1, osm_type="way",
        name="Test Plant", source="wind",
        capacity_mw=50.0,
        registry_source=registry_source,
    )
    sub = Substation(osm_id=2, osm_type="way", name="Test Sub")
    return Connection(
        plant=plant, substation=sub,
        distance_km=1.0, method=method,
    )


class TestAssignConfidenceTier:
    def test_tier_a_registry_membership(self):
        conn = _make_conn("electra", "substation_member")
        assert assign_confidence_tier(conn) == "A"

    def test_tier_a_registry_line_trace(self):
        conn = _make_conn("electra", "line_trace")
        assert assign_confidence_tier(conn) == "A"

    def test_tier_b_registry_bfs(self):
        conn = _make_conn("electra", "network_bfs")
        assert assign_confidence_tier(conn) == "B"

    def test_tier_b_registry_proximity(self):
        conn = _make_conn("electra", "proximity")
        assert assign_confidence_tier(conn) == "B"

    def test_tier_b_osm_only_membership(self):
        conn = _make_conn("osm_only", "substation_member")
        assert assign_confidence_tier(conn) == "B"

    def test_tier_c_osm_only_bfs(self):
        conn = _make_conn("osm_only", "network_bfs")
        assert assign_confidence_tier(conn) == "C"

    def test_tier_c_osm_only_proximity(self):
        conn = _make_conn("osm_only", "proximity")
        assert assign_confidence_tier(conn) == "C"


class TestAssignConfidenceTiers:
    def test_assigns_to_all(self):
        conns = [
            _make_conn("electra", "substation_member"),
            _make_conn("osm_only", "proximity"),
        ]
        result = assign_confidence_tiers(conns)
        assert len(result) == 2
        assert result[0].confidence_tier == "A"
        assert result[1].confidence_tier == "C"

    def test_preserves_connection_data(self):
        conns = [_make_conn("electra", "line_trace")]
        result = assign_confidence_tiers(conns)
        assert result[0].method == "line_trace"
        assert result[0].plant.name == "Test Plant"
        assert result[0].distance_km == 1.0


class TestCalculateCoverage:
    def test_full_coverage(self):
        registry = [
            RegistryPlant(
                registry_id="R1", name="Wind Farm",
                capacity_mw=100.0, fuel_type="wind", source="electra",
            ),
        ]
        ree = {"wind": 100.0}
        report = calculate_coverage(registry, ree)

        assert report.total_our_mw == 100.0
        assert report.total_ree_mw == 100.0
        assert report.total_coverage == 1.0
        assert report.coverage_ratio["wind"] == 1.0

    def test_partial_coverage(self):
        registry = [
            RegistryPlant(
                registry_id="R1", name="Wind Farm",
                capacity_mw=50.0, fuel_type="wind", source="electra",
            ),
        ]
        ree = {"wind": 100.0}
        report = calculate_coverage(registry, ree)

        assert report.coverage_ratio["wind"] == 0.5
        assert report.total_coverage == 0.5

    def test_zero_ree(self):
        registry = [
            RegistryPlant(
                registry_id="R1", name="Wind Farm",
                capacity_mw=50.0, fuel_type="wind", source="electra",
            ),
        ]
        report = calculate_coverage(registry, {})

        assert report.total_ree_mw == 0.0
        assert report.total_coverage == 0.0

    def test_empty_registry(self):
        ree = {"wind": 100.0, "solar": 200.0}
        report = calculate_coverage([], ree)

        assert report.total_our_mw == 0.0
        assert report.coverage_ratio["wind"] == 0.0
        assert report.coverage_ratio["solar"] == 0.0

    def test_multiple_fuel_types(self):
        registry = [
            RegistryPlant(
                registry_id="R1", name="Wind Farm",
                capacity_mw=80.0, fuel_type="wind", source="electra",
            ),
            RegistryPlant(
                registry_id="R2", name="Solar Park",
                capacity_mw=150.0, fuel_type="solar", source="electra",
            ),
        ]
        ree = {"wind": 100.0, "solar": 200.0}
        report = calculate_coverage(registry, ree)

        assert report.coverage_ratio["wind"] == 0.8
        assert report.coverage_ratio["solar"] == 0.75


class TestRenderCoverageMarkdown:
    def test_contains_header(self):
        registry = [
            RegistryPlant(
                registry_id="R1", name="Wind Farm",
                capacity_mw=80.0, fuel_type="wind", source="electra",
            ),
        ]
        ree = {"wind": 100.0}
        report = calculate_coverage(registry, ree, region="Castilla y León")
        md = render_coverage_markdown(report)

        assert "Castilla y León" in md
        assert "80.0%" in md

    def test_low_coverage_warning(self):
        registry = [
            RegistryPlant(
                registry_id="R1", name="Wind Farm",
                capacity_mw=30.0, fuel_type="wind", source="electra",
            ),
        ]
        ree = {"wind": 100.0}
        report = calculate_coverage(registry, ree)
        md = render_coverage_markdown(report)

        assert "Low Coverage Warnings" in md
        assert "30.0%" in md

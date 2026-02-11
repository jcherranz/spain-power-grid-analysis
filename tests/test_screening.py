"""Tests for power_grid.analyzers.screening."""

import pytest

from power_grid.analyzers.screening import (
    SubstationScore,
    filter_substations_by_voltage,
    parse_voltage_kv,
    score_substation,
    scores_to_rows,
    voltage_score,
)
from power_grid.models import Connection, Coordinates, Plant, Substation


def _make_sub(voltage="400000", name="Test Sub", osm_id=1):
    return Substation(
        osm_id=osm_id, osm_type="way",
        name=name, voltage=voltage,
        coords=Coordinates(40.4, -3.7),
    )


def _make_conn(capacity=50.0, source="wind", method="substation_member"):
    plant = Plant(
        osm_id=100, osm_type="way",
        name="Test Plant", source=source,
        capacity_mw=capacity,
        coords=Coordinates(40.41, -3.71),
    )
    sub = _make_sub()
    return Connection(
        plant=plant, substation=sub,
        distance_km=1.0, method=method,
    )


class TestParseVoltageKv:
    def test_single_voltage(self):
        assert parse_voltage_kv("400000") == 400.0

    def test_multiple_voltages(self):
        assert parse_voltage_kv("400000;220000") == 400.0

    def test_comma_separated(self):
        assert parse_voltage_kv("400000,220000") == 400.0

    def test_empty(self):
        assert parse_voltage_kv("") == 0.0

    def test_invalid(self):
        assert parse_voltage_kv("unknown") == 0.0

    def test_already_kv(self):
        assert parse_voltage_kv("400") == 400.0


class TestVoltageScore:
    def test_400kv(self):
        assert voltage_score(400) == 1.0

    def test_220kv(self):
        assert voltage_score(220) == 0.7

    def test_132kv(self):
        assert voltage_score(132) == 0.4

    def test_low_voltage(self):
        assert voltage_score(20) == 0.0


class TestFilterSubstationsByVoltage:
    def test_filters_below_threshold(self):
        subs = [
            _make_sub("400000", "High Voltage", 1),
            _make_sub("66000", "Low Voltage", 2),
            _make_sub("220000", "Medium Voltage", 3),
        ]
        result = filter_substations_by_voltage(subs, 220000)
        assert len(result) == 2
        names = [s.name for s in result]
        assert "High Voltage" in names
        assert "Medium Voltage" in names

    def test_all_pass(self):
        subs = [_make_sub("400000")]
        result = filter_substations_by_voltage(subs, 220000)
        assert len(result) == 1

    def test_none_pass(self):
        subs = [_make_sub("66000")]
        result = filter_substations_by_voltage(subs, 220000)
        assert len(result) == 0


class TestScoreSubstation:
    def test_basic_score(self):
        sub = _make_sub("400000")
        conns = [_make_conn(100.0, "wind", "substation_member")]
        score = score_substation(sub, conns)

        assert score.total_mw == 100.0
        assert score.renewable_mw == 100.0
        assert score.renewable_ratio == 1.0
        assert score.max_voltage_kv == 400.0
        assert score.composite_score > 0

    def test_mixed_renewables(self):
        sub = _make_sub("400000")
        conns = [
            _make_conn(100.0, "wind", "line_trace"),
            _make_conn(200.0, "gas", "proximity"),
        ]
        # Both have same plant osm_id so let's fix that
        conns[1].plant = Plant(
            osm_id=101, osm_type="way",
            name="Gas Plant", source="gas",
            capacity_mw=200.0,
        )
        score = score_substation(sub, conns)

        assert score.total_mw == 300.0
        assert score.renewable_mw == 100.0
        assert round(score.renewable_ratio, 3) == round(100.0 / 300.0, 3)

    def test_no_connections(self):
        sub = _make_sub("400000")
        score = score_substation(sub, [])

        assert score.total_mw == 0.0
        assert score.composite_score >= 0  # Voltage still contributes

    def test_custom_weights(self):
        sub = _make_sub("400000")
        conns = [_make_conn(100.0, "wind")]
        score_default = score_substation(sub, conns)
        score_mw_heavy = score_substation(
            sub, conns,
            weights={"total_mw": 0.9, "renewable_ratio": 0.0, "voltage_score": 0.1, "confidence_score": 0.0},
        )
        # MW-heavy weights should produce different score
        assert score_default.composite_score != score_mw_heavy.composite_score


class TestScoresToRows:
    def test_basic_conversion(self):
        sub = _make_sub()
        score = SubstationScore(
            substation=sub,
            total_mw=100.0,
            renewable_mw=80.0,
            renewable_ratio=0.8,
            max_voltage_kv=400.0,
            composite_score=0.75,
            rank=1,
        )
        rows = scores_to_rows([score])
        assert len(rows) == 1
        assert rows[0]["rank"] == 1
        assert rows[0]["total_connected_mw"] == 100.0
        assert rows[0]["lat"] == 40.4

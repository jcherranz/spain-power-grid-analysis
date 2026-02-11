"""Tests for power_grid.ingest.redata."""

from unittest.mock import MagicMock, patch

import pytest

from power_grid.ingest.redata import (
    get_installed_capacity,
    normalize_redata_fuel,
)


class TestNormalizeRedataFuel:
    def test_wind(self):
        assert normalize_redata_fuel("wind") == "wind"
        assert normalize_redata_fuel("eolica") == "wind"

    def test_solar(self):
        assert normalize_redata_fuel("solar-photovoltaic") == "solar"

    def test_gas(self):
        assert normalize_redata_fuel("combined-cycle") == "gas"

    def test_nuclear(self):
        assert normalize_redata_fuel("nuclear") == "nuclear"

    def test_unknown_passthrough(self):
        result = normalize_redata_fuel("some-new-type")
        assert result == "some-new-type"


class TestGetInstalledCapacity:
    @patch("power_grid.ingest.redata.requests.get")
    def test_successful_response(self, mock_get):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {
            "included": [
                {
                    "attributes": {
                        "type": "wind",
                        "values": [{"value": 28000.0}],
                    }
                },
                {
                    "attributes": {
                        "type": "solar-photovoltaic",
                        "values": [{"value": 19000.0}],
                    }
                },
                {
                    "attributes": {
                        "type": "nuclear",
                        "values": [{"value": 7100.0}],
                    }
                },
            ]
        }
        mock_resp.raise_for_status = MagicMock()
        mock_get.return_value = mock_resp

        result = get_installed_capacity(year=2024)

        assert result["wind"] == 28000.0
        assert result["solar"] == 19000.0
        assert result["nuclear"] == 7100.0

    @patch("power_grid.ingest.redata.requests.get")
    def test_empty_response(self, mock_get):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {"included": []}
        mock_resp.raise_for_status = MagicMock()
        mock_get.return_value = mock_resp

        result = get_installed_capacity(year=2024)
        assert result == {}

    @patch("power_grid.ingest.redata.requests.get")
    def test_api_error(self, mock_get):
        import requests
        mock_get.side_effect = requests.RequestException("Connection error")

        result = get_installed_capacity(year=2024)
        assert result == {}

    @patch("power_grid.ingest.redata.requests.get")
    def test_with_geo_id(self, mock_get):
        mock_resp = MagicMock()
        mock_resp.json.return_value = {"included": []}
        mock_resp.raise_for_status = MagicMock()
        mock_get.return_value = mock_resp

        get_installed_capacity(year=2024, geo_id="8741")

        call_args = mock_get.call_args
        assert call_args[1]["params"]["geo_id"] == "8741"

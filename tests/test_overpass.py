"""Tests for power_grid.overpass."""

import json
import os
import tempfile
from unittest.mock import MagicMock, patch

import pytest
import requests

from power_grid.overpass import OverpassClient


class TestOverpassClient:
    def test_successful_query(self):
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.json.return_value = {"elements": []}
        mock_resp.raise_for_status = MagicMock()

        with patch("power_grid.overpass.requests.post", return_value=mock_resp):
            client = OverpassClient(min_interval=0)
            result = client.query("[out:json];node(1);out;")

        assert result == {"elements": []}

    def test_retry_on_timeout(self):
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.json.return_value = {"elements": []}
        mock_resp.raise_for_status = MagicMock()

        with patch(
            "power_grid.overpass.requests.post",
            side_effect=[requests.exceptions.Timeout("timeout"), mock_resp],
        ):
            with patch("power_grid.overpass.time.sleep"):
                client = OverpassClient(min_interval=0, max_retries=3)
                result = client.query("test")

        assert result == {"elements": []}

    def test_all_retries_fail(self):
        with patch(
            "power_grid.overpass.requests.post",
            side_effect=requests.exceptions.Timeout("timeout"),
        ):
            with patch("power_grid.overpass.time.sleep"):
                client = OverpassClient(min_interval=0, max_retries=2)
                result = client.query("test")

        assert result is None

    def test_429_rate_limit(self):
        rate_limited = MagicMock()
        rate_limited.status_code = 429
        rate_limited.headers = {"Retry-After": "1"}

        ok_resp = MagicMock()
        ok_resp.status_code = 200
        ok_resp.json.return_value = {"elements": []}
        ok_resp.raise_for_status = MagicMock()

        with patch(
            "power_grid.overpass.requests.post",
            side_effect=[rate_limited, ok_resp],
        ):
            with patch("power_grid.overpass.time.sleep"):
                client = OverpassClient(min_interval=0, max_retries=3)
                result = client.query("test")

        assert result == {"elements": []}

    def test_cache_hit(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            client = OverpassClient(cache_dir=tmpdir, min_interval=0)
            query = "test query"

            # Pre-populate cache
            key = client._cache_key(query)
            path = os.path.join(tmpdir, f"{key}.json")
            with open(path, "w") as f:
                json.dump({"elements": [{"cached": True}]}, f)

            result = client.query(query)
            assert result["elements"][0]["cached"] is True

    def test_cache_miss_then_store(self):
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.json.return_value = {"elements": [{"id": 42}]}
        mock_resp.raise_for_status = MagicMock()

        with tempfile.TemporaryDirectory() as tmpdir:
            with patch("power_grid.overpass.requests.post", return_value=mock_resp):
                client = OverpassClient(cache_dir=tmpdir, min_interval=0)
                result = client.query("new query")

            assert result["elements"][0]["id"] == 42

            # Verify it was cached
            key = client._cache_key("new query")
            cached_path = os.path.join(tmpdir, f"{key}.json")
            assert os.path.exists(cached_path)

    def test_no_cache_when_disabled(self):
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.json.return_value = {"elements": []}
        mock_resp.raise_for_status = MagicMock()

        with patch("power_grid.overpass.requests.post", return_value=mock_resp):
            client = OverpassClient(cache_dir=None, min_interval=0)
            result = client.query("test")

        assert result == {"elements": []}

"""Overpass API client with retry, backoff, rate limiting, and file-based caching."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import time

import requests

logger = logging.getLogger("power_grid")

OVERPASS_URL = "http://overpass-api.de/api/interpreter"


class OverpassClient:
    """Overpass API client with exponential backoff and optional file cache."""

    def __init__(
        self,
        timeout: int = 180,
        cache_dir: str | None = None,
        max_retries: int = 3,
        min_interval: float = 1.0,
    ):
        self.timeout = timeout
        self.cache_dir = cache_dir
        self.max_retries = max_retries
        self.min_interval = min_interval
        self._last_request_time: float = 0

        if cache_dir:
            os.makedirs(cache_dir, exist_ok=True)

    def query(self, overpass_ql: str) -> dict | None:
        """Execute an Overpass QL query and return parsed JSON.

        Returns None on unrecoverable failure.
        """
        cached = self._cache_get(overpass_ql)
        if cached is not None:
            logger.debug("Cache hit for query")
            return cached

        for attempt in range(1, self.max_retries + 1):
            self._rate_limit()
            try:
                logger.debug("Overpass query attempt %d/%d", attempt, self.max_retries)
                resp = requests.post(
                    OVERPASS_URL,
                    data=overpass_ql,
                    timeout=self.timeout,
                )

                if resp.status_code == 429:
                    retry_after = int(resp.headers.get("Retry-After", 30))
                    logger.warning("Rate limited (429). Waiting %ds...", retry_after)
                    time.sleep(retry_after)
                    continue

                resp.raise_for_status()
                data = resp.json()
                self._cache_put(overpass_ql, data)
                return data

            except requests.exceptions.Timeout:
                wait = 2**attempt
                logger.warning("Timeout on attempt %d. Retrying in %ds...", attempt, wait)
                time.sleep(wait)
            except requests.exceptions.RequestException as e:
                wait = 2**attempt
                logger.error("Request error on attempt %d: %s. Retrying in %ds...", attempt, e, wait)
                time.sleep(wait)

        logger.error("All %d attempts failed for query", self.max_retries)
        return None

    def _rate_limit(self) -> None:
        elapsed = time.time() - self._last_request_time
        if elapsed < self.min_interval:
            time.sleep(self.min_interval - elapsed)
        self._last_request_time = time.time()

    def _cache_key(self, query: str) -> str:
        return hashlib.sha256(query.encode()).hexdigest()

    def _cache_path(self, query: str) -> str | None:
        if not self.cache_dir:
            return None
        return os.path.join(self.cache_dir, f"{self._cache_key(query)}.json")

    def _cache_get(self, query: str) -> dict | None:
        path = self._cache_path(query)
        if path and os.path.exists(path):
            with open(path) as f:
                return json.load(f)
        return None

    def _cache_put(self, query: str, data: dict) -> None:
        path = self._cache_path(query)
        if path:
            with open(path, "w") as f:
                json.dump(data, f)

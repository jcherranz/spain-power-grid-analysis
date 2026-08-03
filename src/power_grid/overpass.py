"""Overpass API client with retry, failover, rate limiting, and file-based caching."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import time

import requests

logger = logging.getLogger("power_grid")

DEFAULT_OVERPASS_URLS = [
    "https://overpass-api.de/api/interpreter",
    "https://lz4.overpass-api.de/api/interpreter",
    "https://overpass.kumi.systems/api/interpreter",
]
# Backward-compatibility constant (primary endpoint).
OVERPASS_URL = DEFAULT_OVERPASS_URLS[0]


def _resolve_overpass_urls() -> list[str]:
    """Resolve endpoint list from env vars, falling back to defaults.

    POWER_GRID_OVERPASS_URLS supports a comma-separated list.
    POWER_GRID_OVERPASS_URL supports a single endpoint.
    """
    urls_csv = os.getenv("POWER_GRID_OVERPASS_URLS")
    if urls_csv:
        urls = [u.strip() for u in urls_csv.split(",") if u.strip()]
        if urls:
            return urls

    url_single = os.getenv("POWER_GRID_OVERPASS_URL")
    if url_single and url_single.strip():
        return [url_single.strip()]

    return list(DEFAULT_OVERPASS_URLS)


class OverpassClient:
    """Overpass API client with exponential backoff and optional file cache."""

    def __init__(
        self,
        timeout: int = 180,
        cache_dir: str | None = None,
        max_retries: int = 3,
        min_interval: float = 1.0,
        overpass_urls: list[str] | None = None,
    ):
        self.timeout = timeout
        self.cache_dir = cache_dir
        self.max_retries = max_retries
        self.min_interval = min_interval
        self.overpass_urls = overpass_urls or _resolve_overpass_urls()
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

        endpoint_count = len(self.overpass_urls)
        total_attempts = self.max_retries * endpoint_count

        for attempt in range(1, total_attempts + 1):
            self._rate_limit()
            endpoint = self.overpass_urls[(attempt - 1) % endpoint_count]
            cycle = ((attempt - 1) // endpoint_count) + 1
            cycle_end = attempt % endpoint_count == 0
            try:
                logger.debug(
                    "Overpass query attempt %d/%d (cycle %d/%d) via %s",
                    attempt,
                    total_attempts,
                    cycle,
                    self.max_retries,
                    endpoint,
                )
                resp = requests.post(
                    endpoint,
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
                wait = min(2**cycle, 8) if cycle_end else 0
                if wait:
                    logger.warning(
                        "Timeout on attempt %d/%d (%s). Retrying in %ds...",
                        attempt,
                        total_attempts,
                        endpoint,
                        wait,
                    )
                    time.sleep(wait)
                else:
                    logger.warning(
                        "Timeout on attempt %d/%d (%s). Retrying immediately on next endpoint...",
                        attempt,
                        total_attempts,
                        endpoint,
                    )
            except requests.exceptions.RequestException as e:
                wait = min(2**cycle, 8) if cycle_end else 0
                if wait:
                    logger.error(
                        "Request error on attempt %d/%d (%s): %s. Retrying in %ds...",
                        attempt,
                        total_attempts,
                        endpoint,
                        e,
                        wait,
                    )
                    time.sleep(wait)
                else:
                    logger.error(
                        "Request error on attempt %d/%d (%s): %s. Retrying immediately on next endpoint...",
                        attempt,
                        total_attempts,
                        endpoint,
                        e,
                    )

        logger.error(
            "All %d attempts failed for query (endpoints=%s)",
            total_attempts,
            ",".join(self.overpass_urls),
        )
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

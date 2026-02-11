# Lessons Learned

## Overpass API

- **Timeout handling:** Always set `[timeout:N]` in the Overpass query string AND in the `requests.post()` timeout parameter. They are independent — the query timeout tells the server when to stop, the requests timeout tells Python when to stop waiting.
- **Rate limiting:** The public Overpass API (`overpass-api.de`) has no published rate limit, but sending rapid-fire queries will get you temporarily blocked. Add `time.sleep(1)` between sequential queries.
- **`out center;` for ways:** Ways don't have a single coordinate. Use `out center;` to get the centroid. Without it, you only get node IDs.

## Coordinates

- **lat,lon vs lon,lat:** OSM and most geographic systems use `lat,lon` (latitude first). But some formats (GeoJSON, KML) use `lon,lat`. Triple-check on every conversion.
- **Bbox order:** Overpass uses `south,west,north,east`. This is NOT alphabetical and NOT the same as GeoJSON (`west,south,east,north`). Getting this wrong returns empty results with no error.

## Code Quality

- **Hardcoded OSM IDs are fragile:** OSM IDs can change when mappers edit objects. Never hardcode them in production code. Accept them as CLI arguments or config.
- **Duplicate logic across scripts:** When 4 scripts each implement Haversine, logging setup, and Overpass queries, bugs get fixed in one and not the others. Consolidation is the fix.
- **Relative paths break depending on CWD:** Using `../logs` assumes the script runs from `code/`. Use `pathlib.Path(__file__).parent.parent` or similar to resolve from script location.

# Spain Power Grid Analysis

Extract and analyze power plants and substations in Spain using OpenStreetMap data.

## What it does

1. Queries OpenStreetMap's Overpass API for power infrastructure (plants, substations, lines)
2. Analyzes connections using multiple methods (proximity, membership, line tracing, BFS)
3. Exports results to Excel, CSV, and GeoJSON

## Quick Start

```bash
# Setup
make setup

# Run tests (80 tests, no API calls)
make test

# Analyze Madrid region
python -m power_grid region --name madrid

# Analyze a specific substation
python -m power_grid substation 170140947

# With caching (recommended for repeated runs)
python -m power_grid --cache-dir cache/ region --name spain
```

## CLI

```bash
# Region scan — find all plants and substations in an area
python -m power_grid region --name madrid           # Named region
python -m power_grid region --bbox "40.3,-3.8,40.5,-3.6"  # Custom bbox

# Substation analysis — find connected plants using 4 methods
python -m power_grid substation 170140947            # OSM way ID
python -m power_grid substation 170140947 --max-depth 15 --radius 20

# Options
python -m power_grid -v                   # Verbose logging
python -m power_grid --cache-dir cache/   # Enable API cache
python -m power_grid --format geojson     # Output format (excel/csv/geojson/all)
```

## Project Structure

```
src/power_grid/
├── cli.py              # CLI with region/substation subcommands
├── models.py           # Plant, Substation, Connection, BBox, Coordinates
├── overpass.py         # API client with retry, backoff, caching
├── geo.py              # Haversine, coordinate extraction
├── export.py           # Excel, CSV, GeoJSON output
└── analyzers/
    ├── region.py       # Bbox scan + proximity classification
    └── substation.py   # Membership + line tracing + BFS + proximity
```

## Tech Stack

- Python 3.10+ with `requests`, `pandas`, `openpyxl`
- OpenStreetMap Overpass API
- 80 unit tests (`pytest`)

## Development

```bash
make setup     # Create venv and install with dev dependencies
make test      # Run tests
make check     # Verify installation
make clean     # Remove outputs
```

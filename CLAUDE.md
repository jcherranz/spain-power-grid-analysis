# Spain Power Grid Analysis

## Project Goal

Extract and analyze power plants and substations in Spain using OpenStreetMap's Overpass API. The tool queries OSM for power infrastructure, analyzes plant-to-substation connections via proximity and network tracing, and exports results to Excel/CSV/GeoJSON.

## Data Flow

```
Overpass API  →  Python processing  →  Excel/CSV/GeoJSON export
(OSM data)       (analysis)            (results)
```

## Architecture

A proper Python package (`src/` layout, PEP 621) with two analysis modes:

| Mode | Module | Approach |
|------|--------|----------|
| **Region scan** | `analyzers/region.py` | Bbox query + proximity classification |
| **Substation analysis** | `analyzers/substation.py` | 3-method: membership + line tracing + BFS + proximity |

### Shared Modules

| Module | Responsibility |
|--------|---------------|
| `models.py` | Dataclasses: Plant, Substation, Connection, BBox, Coordinates |
| `geo.py` | Haversine distance, coordinate extraction, bbox math |
| `overpass.py` | API client with retry, backoff, rate limiting, file-based cache |
| `export.py` | Excel, CSV, GeoJSON output |
| `logging_config.py` | Centralized logging setup |
| `cli.py` | argparse CLI with region/substation subcommands |

## Tech Stack

- **Language:** Python 3.10+
- **HTTP:** `requests` (Overpass API queries)
- **Data:** `pandas` (analysis and export)
- **Excel:** `openpyxl` (Excel writing)
- **Testing:** `pytest` (80 unit tests, 0 real API calls)
- **API:** OpenStreetMap Overpass API (`overpass-api.de`)
- **Build:** `pyproject.toml` (PEP 621), `src/` layout

## Project Structure

```
spain-power-grid-analysis/
├── CLAUDE.md                   ← YOU ARE HERE
├── README.md                   ← Project overview
├── Makefile                    ← Build automation
├── pyproject.toml              ← Dependencies and build config (PEP 621)
├── src/power_grid/
│   ├── __init__.py             ← Package version
│   ├── __main__.py             ← python -m power_grid entry point
│   ├── cli.py                  ← argparse CLI with subcommands
│   ├── models.py               ← Dataclasses
│   ├── overpass.py             ← API client with retry and cache
│   ├── geo.py                  ← Geographic utilities
│   ├── export.py               ← Multi-format output
│   ├── logging_config.py       ← Centralized logging
│   └── analyzers/
│       ├── region.py           ← Bbox scan + proximity
│       └── substation.py       ← Membership + line trace + BFS + proximity
├── tests/
│   ├── conftest.py             ← Shared fixtures
│   ├── test_models.py
│   ├── test_geo.py
│   ├── test_overpass.py
│   ├── test_export.py
│   ├── test_region_analyzer.py
│   ├── test_substation_analyzer.py
│   ├── test_cli.py
│   └── fixtures/               ← Mock API responses
├── docs/                       ← Project documentation
├── outputs/                    ← Generated files (gitignored)
├── logs/                       ← Runtime logs (gitignored)
└── cache/                      ← API response cache (gitignored)
```

## CLI Usage

```bash
# Region scan
python -m power_grid region --name madrid
python -m power_grid region --bbox "40.3,-3.8,40.5,-3.6"
python -m power_grid region --name spain --format all --cache-dir cache/

# Substation analysis
python -m power_grid substation 170140947
python -m power_grid substation 170140947 --max-depth 15 --radius 20 --format geojson

# Global options
python -m power_grid -v --cache-dir cache/ --format all region --name madrid

# Makefile shortcuts
make setup          # Create venv and install
make test           # Run 80 unit tests
make analyze        # Region scan (Madrid)
make analyze-sub    # Substation analysis (SET Los Vientos)
make clean          # Remove outputs, logs, cache
make check          # Verify installation
```

## Key Implementation Details

### Overpass API

- Endpoint: `http://overpass-api.de/api/interpreter`
- All queries use POST with `[out:json]` format
- Bbox format: `south,west,north,east` (e.g., `40.3,-3.8,40.5,-3.6` for Madrid)
- Filter out proposed/under-construction with `[!"proposed"][!"construction"]`
- Use `out center;` to get center coordinates for ways/relations
- Exponential backoff on failure, 429 handling with `Retry-After`
- Opt-in file-based JSON cache via `--cache-dir`

### Coordinate Handling

- OSM returns `lat,lon` (geographic standard)
- GeoJSON uses `[lon, lat]` (per RFC 7946)
- Bbox format: `south,west,north,east`
- Distance calculations use Haversine formula (single implementation in `geo.py`)

### Connection Analysis Methods

1. **Proximity** — distance-based heuristic (<10km = Yes, <25km = Maybe, >25km = Unlikely)
2. **Relation members** — check if substation is member of a plant relation
3. **Power line tracing** — follow lines from substation to find connected plants
4. **Network BFS** — breadth-first traversal through intermediate substations
5. **Deduplication** — priority: membership > line_trace > BFS > proximity

### Named Regions

- `madrid` — `40.3,-3.8,40.5,-3.6`
- `barcelona` — `41.3,2.0,41.5,2.3`
- `spain` — `36.0,-9.3,43.8,3.3`

# Spain Power Grid Analysis

## Project Goal

Extract and analyze power plants and substations in Spain using OpenStreetMap's Overpass API. The tool queries OSM for power infrastructure, analyzes plant-to-substation connections via proximity and network tracing, and exports results to Excel/CSV.

**Current Focus:** Professional restart — consolidate 4 overlapping analyzers into a unified, tested tool.

## Data Flow

```
Overpass API  →  Python processing  →  Excel/CSV export
(OSM data)       (analysis)            (results)
```

## Current Architecture

The project has 4 analyzers of increasing complexity, built iteratively:

| Script | Class | Approach | Hardcoded IDs |
|--------|-------|----------|---------------|
| `simple_power_analyzer.py` | `SpainPowerAnalyzer` | Bbox query + proximity matching | No (uses bbox) |
| `substation_connection_analyzer.py` | `AdvancedSubstationAnalyzer` | Bbox expansion + relation members + line tracing | Yes: `170140947` |
| `substation_complete_analyzer.py` | `CompleteSubstationAnalyzer` | 3-method search (members, lines, proximity) | Yes: `170140947` |
| `substation_network_tracer.py` | `SubstationNetworkTracer` | BFS network traversal through substations | Yes: `170140947` |

### Utility Scripts

| Script | Purpose |
|--------|---------|
| `test_connection.py` | Checks dependencies + API connectivity |
| `debug_coordinates.py` | Debug script for coordinate extraction |

## Tech Stack

- **Language:** Python 3
- **HTTP:** `requests` (Overpass API queries)
- **Data:** `pandas`, `numpy` (analysis and export)
- **Excel:** `openpyxl` (Excel writing)
- **API:** OpenStreetMap Overpass API (`overpass-api.de`)

## Project Structure

```
spain-power-grid-analysis/
├── CLAUDE.md                 ← YOU ARE HERE
├── README.md                 ← Project overview
├── Makefile                  ← Build automation
├── requirements.txt          ← Python dependencies
├── .gitignore                ← Ignore patterns
├── run_analysis.bat          ← Windows runner (legacy)
├── setup_project.ps1         ← PowerShell setup (legacy)
├── code/
│   ├── simple_power_analyzer.py
│   ├── substation_connection_analyzer.py
│   ├── substation_complete_analyzer.py
│   ├── substation_network_tracer.py
│   ├── test_connection.py
│   └── debug_coordinates.py
├── docs/
│   ├── SENIOR_ENGINEER_PROMPT.md   ← Engineering mindset
│   ├── WORKFLOW_ORCHESTRATION.md   ← Development process
│   ├── AGENTS_code_project.md      ← Agent instructions for this project
│   ├── GITHUB_SETUP.md             ← GitHub automation
│   ├── README.md                   ← Prompt library guide
│   ├── lessons.md                  ← Lessons learned
│   ├── todo.md                     ← Task tracking
│   └── ITERATION_LOG.md            ← Change log
├── outputs/                         ← Generated files (gitignored)
└── logs/                            ← Runtime logs (gitignored)
```

## Key Implementation Details

### Overpass API

- Endpoint: `http://overpass-api.de/api/interpreter`
- All queries use POST with `[out:json]` format
- Bbox format: `south,west,north,east` (e.g., `40.3,-3.8,40.5,-3.6` for Madrid)
- Filter out proposed/under-construction with `[!"proposed"][!"construction"]`
- Use `out center;` to get center coordinates for ways/relations
- Timeouts vary: 30s (simple queries) to 180s (network traces)

### Coordinate Handling

- OSM returns `lat,lon` (geographic standard)
- Bbox format: `south,west,north,east`
- Distance calculations use Haversine formula
- Current test area: Madrid Metropolitan (`40.3,-3.8,40.5,-3.6`)

### Connection Analysis Methods

1. **Proximity** — distance-based heuristic (<10km = likely, <25km = maybe)
2. **Relation members** — check if substation is member of a plant relation
3. **Power line tracing** — follow lines from substation to find connected plants
4. **Network BFS** — breadth-first traversal through connected substations

## CLI Usage

```bash
# Simple analysis (Madrid bbox)
python code/simple_power_analyzer.py

# Complete analysis for specific substation
python code/substation_complete_analyzer.py

# Network trace from specific substation
python code/substation_network_tracer.py

# Test dependencies and connectivity
python code/test_connection.py

# Makefile shortcuts
make setup          # Install dependencies
make test           # Run tests
make analyze        # Run simple analyzer
make clean          # Remove outputs and logs
```

## Known Issues

1. **Hardcoded substation IDs** — 3 of 4 analyzers hardcode OSM ID `170140947` (SET Los Vientos)
2. **No unit tests** — `test_connection.py` is an integration test, not unit tests
3. **Windows-only scripts** — `run_analysis.bat` and `setup_project.ps1` have no Unix equivalents
4. **No error recovery** — API timeouts cause silent failures
5. **Duplicate logic** — Haversine, logging setup, and Overpass queries repeated across all scripts
6. **Relative path issues** — Scripts use `../logs` and `../outputs` assuming CWD is `code/`

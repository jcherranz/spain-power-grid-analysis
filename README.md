# Spain Power Grid Analysis

Extract and analyze power plants and substations in Spain using OpenStreetMap data via the Overpass API.

## What It Does

- Queries OpenStreetMap for power infrastructure (plants, substations, power lines)
- Analyzes plant-to-substation connections using multiple methods (proximity, relation membership, network tracing)
- Exports results to Excel and CSV with connection analysis

## Architecture

```
Overpass API  →  Python analyzers  →  Excel/CSV output
(OSM data)       (code/*.py)          (outputs/)
```

### Analyzers

| Script | Approach |
|--------|----------|
| `simple_power_analyzer.py` | Bounding box query + proximity matching |
| `substation_connection_analyzer.py` | Bbox expansion + relation members + line tracing |
| `substation_complete_analyzer.py` | 3-method search (members, lines, proximity) |
| `substation_network_tracer.py` | BFS network traversal through substations |

## Setup

### Requirements

- Python 3.10+
- Internet connection (Overpass API access)

### Install

```bash
# Clone
git clone https://github.com/jcherranz/spain-power-grid-analysis.git
cd spain-power-grid-analysis

# Install dependencies
make setup
# or: python3 -m pip install -r requirements.txt
```

## Usage

```bash
# Run the simple analyzer (Madrid metropolitan area)
make analyze
# or: python3 code/simple_power_analyzer.py

# Test dependencies and API connectivity
make test
# or: python3 code/test_connection.py

# Clean generated output
make clean
```

Results are saved to `outputs/` as Excel (.xlsx) and CSV files.

## Project Structure

```
spain-power-grid-analysis/
├── CLAUDE.md             # Project context (for AI agents)
├── README.md             # This file
├── Makefile              # Build automation
├── requirements.txt      # Python dependencies
├── code/                 # Python source code
├── docs/                 # Documentation framework
│   ├── SENIOR_ENGINEER_PROMPT.md
│   ├── WORKFLOW_ORCHESTRATION.md
│   ├── AGENTS_code_project.md
│   ├── GITHUB_SETUP.md
│   ├── lessons.md
│   ├── todo.md
│   └── ITERATION_LOG.md
├── outputs/              # Generated files (gitignored)
└── logs/                 # Runtime logs (gitignored)
```

## Current Status

This project is undergoing a professional restart. The original code (4 analyzers, 3 commits) works but has duplicate logic, hardcoded IDs, and no tests. The documentation framework is in place; code consolidation and testing are next.

See `docs/todo.md` for the current backlog and `docs/ITERATION_LOG.md` for change history.

## Tech Stack

- **Python 3** with requests, pandas, openpyxl
- **OpenStreetMap Overpass API** for power infrastructure data
- **Haversine formula** for distance calculations

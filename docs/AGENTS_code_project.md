# AGENTS.md - LLM Agent Instructions

> **This file is for AI agents/LLMs working on this project.**
> It contains the context, rules, and procedures for autonomous development.

## Document Hierarchy

This project uses three complementary documents:

| Document | Purpose | Changes |
|----------|---------|---------|
| `docs/SENIOR_ENGINEER_PROMPT.md` | **Mindset** - How to think (principles, behaviors) | Rarely |
| `docs/WORKFLOW_ORCHESTRATION.md` | **Process** - How to work (planning, verification, tasks) | Rarely |
| `docs/AGENTS_code_project.md` (this file) | **Project** - What to do on THIS project | Often |

**Read order:** SENIOR_ENGINEER -> WORKFLOW_ORCHESTRATION -> AGENTS (this file) -> CLAUDE.md

## Project Goal

Extract and analyze power plants and substations in Spain using OpenStreetMap's Overpass API, with results exported to Excel/CSV/GeoJSON.

**Current Status:** v2.0 rewrite complete. Unified package with CLI, 80 tests, no hardcoded IDs.

## Architecture

```
src/power_grid/
├── cli.py              # argparse CLI with region/substation subcommands
├── models.py           # Plant, Substation, Connection, BBox, Coordinates
├── overpass.py         # API client with retry, backoff, file-based cache
├── geo.py              # Haversine, coordinate extraction, bbox math
├── export.py           # Excel, CSV, GeoJSON output
├── logging_config.py   # Centralized logging
└── analyzers/
    ├── region.py       # Bbox scan + proximity classification
    └── substation.py   # Membership + line trace + BFS + proximity
```

### Quality Metrics

| Metric | Value |
|--------|-------|
| Unit tests | 80 |
| Analyzers | 2 modes (region scan, substation analysis) |
| Hardcoded IDs | 0 (CLI arguments) |
| Cross-platform | Yes (Makefile + python -m) |
| Export formats | Excel, CSV, GeoJSON |
| API resilience | Retry with backoff, 429 handling, opt-in cache |

## Project-Specific Rules

### 1. Overpass API Etiquette
- **Rate limiting:** OverpassClient enforces min 1s between queries.
- **Timeout handling:** Always set `[timeout:N]` in queries. Use 30s for simple queries, 120-180s for complex.
- **Bbox format:** `south,west,north,east`.
- **Filter proposed/construction:** Always add `[!"proposed"][!"construction"]`.

### 2. Coordinate Handling
- OSM returns `lat,lon` (geographic standard: latitude first)
- GeoJSON uses `[lon, lat]` (per RFC 7946)
- Bbox format is `south,west,north,east`
- Single Haversine implementation in `geo.py` — never duplicate

### 3. Testing Requirements
- All new code must have unit tests
- Tests must not make actual API calls (use mocks)
- Run `make test` before committing

### 4. Documentation Updates
- Update `docs/ITERATION_LOG.md` with every change
- Track work in `docs/todo.md`

## Useful Commands

```bash
make setup          # Create venv and install
make test           # Run 80 unit tests
make analyze        # Region scan (Madrid)
make analyze-sub    # Substation analysis (SET Los Vientos)
make check          # Verify installation
make clean          # Remove outputs
```

---

**Remember:** Query -> Analyze -> Export. Keep it simple, keep it tested, keep it documented.

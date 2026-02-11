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

When in doubt:
- Behavioral questions -> SENIOR_ENGINEER_PROMPT.md
- Process questions -> WORKFLOW_ORCHESTRATION.md
- Project-specific questions -> This file + CLAUDE.md

## Project Goal

Extract and analyze power plants and substations in Spain using OpenStreetMap's Overpass API, with results exported to Excel/CSV.

**Current Focus:** Professional restart — establish documentation framework, then consolidate 4 overlapping analyzers into a unified, tested tool.

## Kaizen Approach

This project follows **Kaizen** (continuous improvement) principles:
- **One iteration per session** - Complete, test, document before next
- **Measurable outcomes** - Every change has before/after metrics
- **No regressions** - All tests must pass before committing
- **Document everything** - Future agents need full context

## Current Status (Last Updated: 2026-02-11)

### What Works Now
- `simple_power_analyzer.py` — queries Madrid bbox, finds plants + substations, calculates proximity connections, exports Excel/CSV
- `substation_complete_analyzer.py` — 3-method search (relation members, power line tracing, proximity) for a hardcoded substation
- `substation_network_tracer.py` — BFS traversal through connected substations
- `test_connection.py` — integration test checking imports, internet, API, file creation

### What Needs Work
- 4 analyzers share duplicated logic (Overpass queries, Haversine, logging)
- 3 analyzers hardcode OSM ID `170140947`
- No unit tests
- Windows-only automation scripts
- Inconsistent path handling (`../logs`, `../outputs` vs `outputs/`)

### Quality Metrics

| Metric | Value | Target | Status |
|--------|-------|--------|--------|
| Unit tests | 0 | > 20 | Needs work |
| Analyzers | 4 (overlapping) | 1 (unified) | Needs work |
| Hardcoded IDs | 3 scripts | 0 | Needs work |
| Cross-platform | Windows only | All | Needs work |

## Project Architecture

### Directory Structure
```
spain-power-grid-analysis/
├── CLAUDE.md               ← Project context for AI agents
├── README.md               ← Project overview
├── Makefile                ← Build automation
├── requirements.txt        ← Python dependencies
├── .gitignore              ← Ignore patterns
├── code/                   ← Source code (6 Python scripts)
│   ├── simple_power_analyzer.py
│   ├── substation_connection_analyzer.py
│   ├── substation_complete_analyzer.py
│   ├── substation_network_tracer.py
│   ├── test_connection.py
│   └── debug_coordinates.py
├── docs/                   ← Documentation
│   ├── SENIOR_ENGINEER_PROMPT.md
│   ├── WORKFLOW_ORCHESTRATION.md
│   ├── AGENTS_code_project.md  ← YOU ARE HERE
│   ├── GITHUB_SETUP.md
│   ├── README.md
│   ├── lessons.md
│   ├── todo.md
│   └── ITERATION_LOG.md
├── outputs/                ← Generated files (gitignored)
└── logs/                   ← Runtime logs (gitignored)
```

## Project-Specific Rules

> For general principles, see `docs/SENIOR_ENGINEER_PROMPT.md`.
> For workflow, see `docs/WORKFLOW_ORCHESTRATION.md`.

### 1. Overpass API Etiquette
- **Rate limiting:** Wait at least 1 second between queries. The public Overpass API has usage limits.
- **Timeout handling:** Always set `[timeout:N]` in queries. Use 30s for simple queries, 60-120s for complex.
- **Bbox format:** `south,west,north,east` — easy to confuse with other conventions.
- **Filter proposed/construction:** Always add `[!"proposed"][!"construction"]` to avoid non-operational infrastructure.

### 2. Coordinate Handling
- OSM returns `lat,lon` (geographic standard: latitude first)
- Bbox format is `south,west,north,east` (NOT `west,south,east,north`)
- Distance calculations must use Haversine formula (flat-earth approximation is insufficient at Spain's scale)

### 3. Documentation Updates
- Update `docs/ITERATION_LOG.md` with every change (what, why, metrics)
- Track work in `docs/todo.md`
- Record mistakes in `docs/lessons.md`

### 4. Testing Requirements
- All new code must have unit tests
- Integration tests (API calls) must be skippable with `--no-network` or similar
- Tests must not make actual API calls unless explicitly running integration tests

## Iteration Workflow

### Step 1: Read Current State
1. Read `CLAUDE.md` (project context)
2. Read `docs/AGENTS_code_project.md` (this file)
3. Read `docs/ITERATION_LOG.md` — see what's been done
4. Read `docs/todo.md` — see current priorities

### Step 2: Plan Your Work
1. Check todo.md for pending tasks
2. Create a plan with checkable items
3. Document expected outcomes

### Step 3: Implement
1. Make changes to code
2. Add/update tests
3. Run tests

### Step 4: Document
1. Update `docs/ITERATION_LOG.md` with results
2. Update `docs/todo.md`

### Step 5: Verify
1. Check that all tests pass
2. Verify quality didn't degrade
3. Confirm documentation is complete

## Common Pitfalls

1. **API timeouts** — Overpass API can be slow or rate-limited. Always handle `requests.exceptions.Timeout` and retry with backoff.
2. **Coordinate order** — OSM uses `lat,lon` but some formats expect `lon,lat`. Triple-check when building queries or exporting.
3. **Hardcoded IDs** — Never hardcode OSM IDs in production code. They can change or be deleted by mappers.
4. **Way vs Node coordinates** — Ways don't have direct coordinates; use `out center;` to get center point.
5. **Empty results** — Some areas have no power infrastructure mapped in OSM. Always handle empty responses.
6. **Relative paths** — Scripts use `../logs` and `../outputs` assuming CWD is `code/`. Use project-root-relative paths instead.

## Useful Commands

```bash
# Setup
make setup                              # Install Python dependencies

# Run analysis
make analyze                            # Run simple power analyzer
python code/simple_power_analyzer.py    # Direct execution

# Test
make test                               # Run all tests
python code/test_connection.py          # Test dependencies + API

# Clean
make clean                              # Remove outputs and logs
```

---

**Remember:** Query → Analyze → Export. Keep it simple, keep it tested, keep it documented.

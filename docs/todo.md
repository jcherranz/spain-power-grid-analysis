# Task Tracking

## In Progress

- [ ] Professional restart: documentation framework (iteration 0)

## Pending (Backlog)

### High Priority
- [ ] Consolidate 4 analyzers into unified tool with CLI arguments
- [ ] Add proper unit tests (target: 20+)
- [ ] Remove hardcoded substation IDs — accept as CLI arguments
- [ ] Fix relative path issues (use project-root-relative paths)

### Medium Priority
- [ ] Add cross-platform support (replace `.bat`/`.ps1` with Makefile)
- [ ] Parameterize geographic regions (not just Madrid bbox)
- [ ] Extract shared utilities (Overpass client, Haversine, logging setup)
- [ ] Add proper error handling with retry/backoff for API calls

### Low Priority
- [ ] Add GeoJSON output format
- [ ] Add progress bars for long-running queries
- [ ] Add configuration file support (YAML/TOML)
- [ ] Consider caching Overpass responses for development

## Completed

- [x] ~~Initial project creation (May 2025)~~ — 3 commits, 4 analyzers
- [x] ~~Documentation framework (Feb 2026)~~ — CLAUDE.md, docs/, Makefile, .gitignore, README

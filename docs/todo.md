# Task Tracking

## Completed

- [x] ~~Initial project creation (May 2025)~~ -- 3 commits, 4 analyzers
- [x] ~~Documentation framework (Feb 2026)~~ -- CLAUDE.md, docs/, Makefile, .gitignore, README
- [x] ~~Consolidate 4 analyzers into unified tool with CLI arguments~~
- [x] ~~Add proper unit tests (target: 20+)~~ -- 80 tests
- [x] ~~Remove hardcoded substation IDs -- accept as CLI arguments~~
- [x] ~~Fix relative path issues (use project-root-relative paths)~~
- [x] ~~Add cross-platform support (replace .bat/.ps1 with Makefile)~~
- [x] ~~Parameterize geographic regions (not just Madrid bbox)~~
- [x] ~~Extract shared utilities (Overpass client, Haversine, logging setup)~~
- [x] ~~Add proper error handling with retry/backoff for API calls~~
- [x] ~~Add GeoJSON output format~~
- [x] ~~Consider caching Overpass responses for development~~

## Pending (Future)

### Medium Priority
- [ ] Add progress bars for long-running queries
- [ ] Add more named regions (valencia, andalucia, etc.)
- [ ] Integration tests with real API (opt-in via marker)

### Low Priority
- [ ] Configuration file support (TOML)
- [ ] Parallel Overpass queries for large regions
- [ ] HTML report generation

# Spain Power Grid Intelligence Roadmap (Public Data, Realistic Maximum Ambition)

Date prepared: February 11, 2026
Scope: Spain national power-system intelligence from public and reusable data sources.
North star: Build a best-in-class public-data intelligence platform for auditable probabilistic connectivity (not an operator-grade real-time digital twin).

## 1) Research-Grounded Feasibility Envelope

### 1.1 What can realistically be known with public data

1. Generation asset metadata can be very strong.
- Spain has structured public registries with frequent updates (MITECO and Electra workflows).
- ENTSO-E provides structured generation-unit datasets with meaningful technical fields.

2. High-voltage transmission-level context is strong at aggregate level.
- REE publishes robust system-level indicators and annual transmission-network reporting.
- These are good for coverage reconciliation and consistency checks.

3. Exact topology and switching-level truth is not fully available as reusable public geometry.
- ENTSO-E map materials are explicitly non-precise for geolocation use cases.
- Public map data should be used for plausibility, not geometric ground truth.

4. OSM is highly useful but incomplete and uneven.
- OpenInfraMap warns completeness varies by country.
- Spain still has substantial missing voltage tagging on mapped line length.

Conclusion:
- A high-confidence public-data intelligence graph is feasible.
- A complete authoritative operational digital twin is not feasible without privileged operator data.

### 1.2 Practical implications for roadmap design

1. The platform must be probabilistic by design.
- Every inferred connection should include confidence tier and evidence trace.

2. Source fusion is mandatory.
- OSM-only is insufficient for ambitious quality targets.

3. Top-down validation must be institutionalized.
- Monthly reconciliation to REE-level aggregates is required.

4. Licensing governance is first-class engineering.
- Reuse rights vary by dataset and may change; automated policy checks are required.

5. Temporal versioning is a strategic advantage.
- Public planning and infrastructure evolve; snapshot-driven reproducibility is non-negotiable.

## 2) Strategic Objectives (2026-2028)

1. Build a canonical national asset graph for Spain:
- Plants, units, substations, lines, transformers, interconnectors.

2. Produce auditable connection intelligence:
- Confidence-scored plant-substation and substation-substation relationships.

3. Deliver repeatable monthly releases:
- Versioned snapshots, quality reports, and reproducible outputs.

4. Quantify uncertainty:
- Publish where data is weak (missing voltages, unresolved entities, low-confidence edges).

5. Support planning analysis up to 2030:
- Add scenario layers tied to public planning releases.

## 3) Program Timeline and Gates

| Phase | Dates | Main objective | Exit gate |
|---|---|---|---|
| Phase 0 | 2026-02-16 to 2026-03-31 | Program setup, legal/data contracts, baseline QA | Source/license matrix signed; baseline quality dashboard live |
| Phase 1 | 2026-04-01 to 2026-06-30 | Production ingestion backbone | Automated ingestion for core sources with lineage |
| Phase 2 | 2026-07-01 to 2026-09-30 | Canonical model + entity resolution v1 | Dedupe precision >=95% on audited sample |
| Phase 3 | 2026-10-01 to 2026-12-31 | Voltage-aware topology graph v1 | National graph with provenance per node/edge |
| Phase 4 | 2027-01-01 to 2027-03-31 | Probabilistic scoring v1 | Calibrated confidence tiers; precision@TierA >=90% |
| Phase 5 | 2027-04-01 to 2027-06-30 | Validation and QA hardening | Regional validation packs + REE reconciliation |
| Phase 6 | 2027-07-01 to 2027-10-31 | Productization (API/CLI/reporting) | Stable APIs, reproducible exports, SLA monitoring |
| Phase 7 | 2027-11-01 to 2028-02-29 | 2030 scenario layer | Time-aware scenario outputs with documented assumptions |

## 4) Detailed Phase Plans

### Phase 0: Foundation and Governance (2026-02-16 to 2026-03-31)

#### Deliverables
1. Source Contract Register:
- For each source: schema, refresh cadence, SLA, known caveats, legal status, allowed use.

2. License Enforcement Matrix:
- Rules for what can be published/re-shared by source and data item.

3. Data Quality Specification v1:
- Blocking checks, warning checks, acceptance thresholds.

4. Baseline quality dashboard:
- Current pipeline metrics from repo baseline:
  - Coverage
  - Duplicate ratio
  - Missing voltage ratio
  - Connection confidence distribution

5. Non-claim policy:
- Explicitly state prohibited claims (for example exact dispatch topology).

#### Work packages
1. Data governance package:
- Create `docs/data_governance/source_contracts.md`.
- Create `docs/data_governance/license_matrix.md`.
- Add machine-readable source metadata registry (YAML/JSON).

2. Quality governance package:
- Define blocking gates for each layer (`raw`, `normalized`, `curated`).
- Define statistical drift detection thresholds.

3. Execution governance package:
- Define monthly release protocol with reproducibility checklist.

#### Exit criteria
1. Every source has a signed contract entry.
2. Legal constraints mapped to publish/no-publish decisions.
3. Baseline quality report produced automatically.

### Phase 1: Ingestion Backbone (2026-04-01 to 2026-06-30)

#### Deliverables
1. Automated source connectors:
- MITECO/Electra structured downloads.
- ENTSO-E structured data endpoints where applicable.
- OSM ingest (extract-based + Overpass fallback).
- REData aggregate indicators for sanity checks.

2. Snapshot storage:
- Immutable raw snapshots with checksum and extraction metadata.

3. Medallion data layers:
- `raw`: untouched source payloads.
- `normalized`: source-specific normalized tables.
- `curated`: cross-source canonical schema candidates.

4. Ingestion observability:
- Data freshness dashboard, failure alerts, schema drift alerts.

#### Work packages
1. Build extract jobs with retry/backoff and idempotence.
2. Add schema fingerprinting and change alerts.
3. Implement dead-letter mechanism for malformed records.
4. Implement replay from any historical snapshot.

#### Exit criteria
1. Daily/weekly scheduled runs stable for 30 days.
2. Snapshot lineage and replay validated by drill test.
3. Source freshness SLA adherence >=95%.

### Phase 2: Canonical Model and Entity Resolution (2026-07-01 to 2026-09-30)

#### Deliverables
1. Canonical entities:
- `Plant`, `GenerationUnit`, `Substation`, `LineSegment`, `Transformer`, `ConnectionClaim`.

2. Identity system:
- Stable `asset_uid` with many-to-one mapping from `source_uid` records.

3. Resolution engine:
- Deterministic pass first (hard IDs, EIC, strict geo-name rules).
- Probabilistic pass second (scored matching with explainability).

4. Conflict model:
- Preserve contradictory source claims.
- Select preferred value with explicit reason codes.

5. Human adjudication queue:
- Workflow for low-confidence merges.

#### Work packages
1. Normalize fuel and technology taxonomies.
2. Standardize voltage string parsing and unit coercion.
3. Add temporal validity fields to all core entities.
4. Add monthly unresolved-cluster audit reports.

#### Exit criteria
1. Dedupe precision >=95% on audited sample.
2. Unresolved duplicate cluster rate below target threshold.
3. Entity-level provenance complete for all canonical records.

### Phase 3: Topology Graph Engine v1 (2026-10-01 to 2026-12-31)

#### Deliverables
1. Voltage-aware multi-layer graph:
- Node types and edge types with explicit semantics.

2. Connectivity inference rules:
- Voltage compatibility gates.
- Topological continuity checks.
- Spatial plausibility constraints.
- Source-agreement weighting.

3. Provenance-first graph:
- Every inferred edge has evidence bundle and confidence precursor score.

4. Structural QA suite:
- Island detection.
- Impossible voltage-jump detection.
- Duplicate-geometry and cycle anomaly checks.

5. Graph versioning:
- Monthly immutable graph snapshots with diff tooling.

#### Work packages
1. Replace unconstrained BFS with constrained traversal policies.
2. Add snapping policy for near-miss geometries with penalties.
3. Add contradiction resolver for mutually exclusive edge claims.

#### Exit criteria
1. National graph produced for at least 2 consecutive monthly snapshots.
2. Structural QA pass rate above predefined threshold.
3. REE macro reconciliation report generated automatically.

### Phase 4: Probabilistic Scoring and Calibration v1 (2027-01-01 to 2027-03-31)

#### Deliverables
1. Connection scoring model:
- Features from topology, voltage, spatial relationships, temporal consistency, and source consensus.

2. Confidence tiers:
- `Tier A` (high confidence), `Tier B`, `Tier C`, `Tier D`.

3. Calibration artifacts:
- Reliability curves and expected calibration error.

4. Publication policy:
- Default outputs include Tier A/B only.
- Lower tiers available with explicit warning flags.

#### Work packages
1. Build labeled evaluation set from manual and trusted overlaps.
2. Train interpretable baseline model and compare alternatives.
3. Optimize for high precision to protect trust.
4. Implement drift and calibration monitoring.

#### Exit criteria
1. Precision@TierA >=90% on holdout.
2. Stable calibration metrics over consecutive runs.
3. Model card and methodology note published.

### Phase 5: Validation Hardening (2027-04-01 to 2027-06-30)

#### Deliverables
1. Regional validation packs:
- Transmission-heavy regions.
- Renewable-dense regions.
- Geographic edge cases.

2. Cross-source reconciliation:
- Compare generated coverage and counts versus REE-level references and other trusted aggregates.

3. Adversarial QA:
- Missing tags, renamed assets, moved geometry, stale source snapshots.

4. Regression framework:
- Must-pass quality gates before each release.

#### Work packages
1. Build sampling strategy for manual audits.
2. Track precision/recall by region, voltage class, asset type.
3. Build break-glass release stop mechanism when quality drops.

#### Exit criteria
1. Quarterly quality report includes confidence-stratified metrics.
2. All release-blocking QA checks automated.
3. Residual risk profile documented per region.

### Phase 6: Productization and Operations (2027-07-01 to 2027-10-31)

#### Deliverables
1. Stable public API and internal analyst API:
- Assets, edges, confidence, provenance, snapshots, diffs.

2. Enhanced CLI:
- Snapshot selection.
- Confidence filters.
- Deterministic export reproducibility.

3. Export contracts:
- GeoJSON/CSV/Parquet with metadata and provenance fields.

4. Operations and SLA framework:
- Freshness SLA.
- API latency/error SLA.
- Incident response runbooks.

#### Work packages
1. Add authentication and secret management policy.
2. Add monitoring dashboards and alert routing.
3. Define release cadence and deprecation policy.

#### Exit criteria
1. Monthly release pipeline executes with no manual intervention.
2. API and export contracts stable across 2 release cycles.
3. SLA metrics tracked and reported.

### Phase 7: Scenario Layer to 2030 (2027-11-01 to 2028-02-29)

#### Deliverables
1. Time-aware scenario modes:
- `historical`, `current`, `planned_2030`.

2. Planned infrastructure overlays:
- Candidate edges and nodes with source-backed status and confidence.

3. Scenario comparison tooling:
- What changed by region, voltage layer, and confidence tier.

4. Planning-support reports:
- Non-operational risk indicators and confidence caveats.

#### Work packages
1. Encode planning assumptions and exclusions explicitly.
2. Tie updates to official planning publication events.
3. Add scenario QA gates and uncertainty communication templates.

#### Exit criteria
1. Scenario outputs are reproducible and auditable.
2. All scenario assumptions are source-referenced.
3. Stakeholder-ready methodology publication completed.

## 5) Data Architecture Blueprint

### 5.1 Storage and data layers
1. Raw immutable snapshots:
- Content-addressed objects with metadata manifest.

2. Normalized source tables:
- Stable schema per source version.

3. Curated canonical tables:
- Resolved entities and evidence claims.

4. Graph materialization:
- Versioned node/edge tables and derived network views.

### 5.2 Metadata and lineage
1. Every record stores:
- `source_name`
- `source_record_id`
- `snapshot_id`
- `ingested_at`
- `transformation_version`
- `confidence_inputs`

2. Every release stores:
- Code commit hash
- Pipeline version
- Snapshot set
- QA report ID

### 5.3 Reproducibility standard
1. Any release must be rebuildable from immutable snapshots and versioned transforms.
2. Any inferred edge must be explainable from source evidence and scoring features.

## 6) Quality Framework and KPI Targets

### 6.1 Core KPIs
1. Freshness:
- Source-specific targets by cadence (daily/weekly/annual).

2. Completeness:
- National coverage trend by asset type and region.

3. Identity quality:
- Duplicate rate.
- Unresolved cluster rate.

4. Topology quality:
- Contradiction rate.
- Structurally invalid edge rate.

5. Prediction quality:
- Precision@TierA.
- Precision@TierA+B.
- Calibration quality metrics.

6. Explainability quality:
- Percent of published edges with full provenance payload.

### 6.2 Suggested target trajectory
1. End of 2026:
- Ingestion reliability >95%
- Entity dedupe precision >=95%
- Graph v1 stable monthly snapshots

2. Mid 2027:
- Precision@TierA >=90%
- Full release gating and regression automation

3. End of 2027:
- Tiered confidence reporting production-ready
- Consistent macro reconciliation and transparent uncertainty

## 7) Operating Model (People and Capacity)

### 7.1 Recommended team for target speed
1. Data Engineering (1-2 FTE)
2. Geospatial/Graph Engineering (1 FTE)
3. Applied Modeling/Data Science (1 FTE)
4. Domain QA and Validation (0.5-1 FTE)
5. Platform/DevOps (0.5-1 FTE)

Minimum viable staffing for full ambition: approximately 4-5 FTE mixed.

### 7.2 If working with 1-2 people
1. Keep architecture direction unchanged.
2. Stretch timeline by approximately 2x-3x.
3. Prioritize confidence/provenance over feature breadth.

## 8) Risks, Constraints, and Mitigations

1. Source licensing changes:
- Mitigation: machine-readable license checks and release blockers.

2. Source schema drift:
- Mitigation: schema fingerprinting and automated contract tests.

3. OSM incompleteness:
- Mitigation: multi-source fusion and confidence penalties where evidence is sparse.

4. False precision risk:
- Mitigation: non-claim policy and visible uncertainty labels in every output.

5. Resource bottlenecks:
- Mitigation: phased gates with strict de-scoping rules.

## 9) Implementation Mapping to Current Repository

Current repo baseline is strong for a v2 foundation (CLI, analyzers, tests). The roadmap extends, not replaces, this base.

### 9.1 Proposed module expansion
1. `src/power_grid/ingest/`
2. `src/power_grid/registry/`
3. `src/power_grid/resolve/`
4. `src/power_grid/graph/`
5. `src/power_grid/scoring/`
6. `src/power_grid/validation/`
7. `src/power_grid/provenance/`
8. `src/power_grid/release/`

### 9.2 CLI expansion targets
1. `power_grid ingest run --source ...`
2. `power_grid resolve run --snapshot ...`
3. `power_grid graph build --snapshot ...`
4. `power_grid score run --snapshot ...`
5. `power_grid validate run --release ...`
6. `power_grid release publish --snapshot ...`

### 9.3 Test strategy expansion
1. Keep unit tests as default fast layer.
2. Add contract tests for source schemas.
3. Add integration tests with mocked source snapshots.
4. Add optional live-source smoke tests (opt-in marker).

## 10) Milestone-Level Checklists

### Milestone A (end Phase 1)
1. All core sources ingested on schedule.
2. Snapshot lineage and replay proven.
3. Data contracts and license matrix operational.

### Milestone B (end Phase 3)
1. Canonical entities stable.
2. Voltage-aware graph produced monthly.
3. Provenance attached to all inferred edges.

### Milestone C (end Phase 5)
1. Confidence model calibrated and monitored.
2. Validation packs and regression gates enforced.
3. Public-facing uncertainty communication standardized.

### Milestone D (end Phase 7)
1. 2030 scenario layer operational.
2. Planning-support outputs reproducible and auditable.
3. Methodology documentation publication-ready.

## 11) Definition of Done for the North Star

The platform reaches the intended north star when all conditions below are true:

1. It produces monthly national snapshots with full reproducibility.
2. It merges public sources into a canonical graph with transparent provenance.
3. It publishes confidence-scored connectivity with calibrated reliability.
4. It reconciles top-level coverage to trusted national indicators.
5. It communicates uncertainty clearly and avoids overclaiming operational truth.

## 12) Research Sources Used

1. OpenInfraMap global statistics:
- https://openinframap.org/stats

2. OpenInfraMap Spain statistics:
- https://openinframap.org/stats/country/ES

3. REE transmission overview:
- https://www.ree.es/es/transporte-electricidad/red

4. REE system report (transport installations, 2024 provisional):
- https://www.sistemaelectrico-ree.es/es/informe-del-sistema-electrico/transporte/instalaciones-de-la-red-de-transporte

5. REData API documentation:
- https://www.ree.es/en/datos/apidata

6. MITECO registry page:
- https://www.miteco.gob.es/es/energia/energia-electrica/electricidad/energias-renovables/registro-administrativo.html

7. Electra data search/download page:
- https://energia.serviciosmin.gob.es/Electra/BuscarDatos.aspx

8. ENTSO-E data portal:
- https://www.entsoe.eu/data/

9. ENTSO-E map page:
- https://www.entsoe.eu/data/map/

10. ENTSO-E map downloads:
- https://www.entsoe.eu/data/map/downloads/

11. ENTSO-E TP help article (Production and Generation Units):
- https://transparencyplatform.zendesk.com/hc/en-us/articles/16967421232020-Production-and-Generation-Units

12. ENTSO-E TP help article (Actual Generation per Generation Unit 16.1.A):
- https://transparencyplatform.zendesk.com/hc/en-us/articles/16648326220564-Actual-Generation-per-Generation-Unit-16-1-A

13. ENTSO-E TP legal terms page:
- https://transparencyplatform.zendesk.com/hc/en-us/articles/40921911218961-Legal-Terms-and-Conditions

14. ENTSO-E TP terms PDF:
- https://transparencyplatform.zendesk.com/hc/en-us/article_attachments/40921869376401

15. ENTSO-E TP open-data list PDF:
- https://transparencyplatform.zendesk.com/hc/en-us/article_attachments/40921869379729

16. ENTSO-E disclaimer page:
- https://www.entsoe.eu/about/legal-and-regulatory/disclaimer/

17. MITECO planning horizon 2030 (proposal notice):
- https://www.miteco.gob.es/es/prensa/ultimas-noticias/2025/octubre/el-miteco-lanza-la-propuesta-de-planificacion-electrica-con-hori.html

18. OPSD conventional plants dataset page:
- https://data.open-power-system-data.org/conventional_power_plants/

19. iDesignRES Spain dataset record:
- https://zenodo.org/records/14748878


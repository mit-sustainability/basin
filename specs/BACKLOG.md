# Known Backlog

Use this file as the durable, human-readable backlog for work that is not yet complete.

## Status Rules

- `proposed`: noted, not yet shaped enough to start
- `ready`: sufficiently shaped to branch and execute
- `in_progress`: active branch or active implementation exists
- `blocked`: cannot proceed without an external dependency or decision
- `done`: completed and merged
- `dropped`: intentionally not pursuing

## Type Rules

- `pipeline`: new or changed Dagster asset flow
- `dbt`: new or changed dbt models, sources, or warehouse outputs
- `resource`: external connector, IO manager, resource, or client behavior
- `utility`: shared helper or refactor with narrow scope
- `ops`: schedules, sensors, deployment, CI, infra glue, environment handling
- `docs`: baseline docs, workflow docs, catalog docs, or backlog maintenance

## Backlog

| ID | Title | Status | Type | Scope | Branch | Spec | Outcome |
|----|-------|--------|------|-------|--------|------|---------|
| BL-001 | Split platform baseline into domain specs | proposed | docs | `specs/001-platform-baseline/` |  | optional | Break the brownfield baseline into smaller domain maps for food, travel, utilities, waste, and inventory work. |
| BL-002 | Improve orchestrator test coverage | proposed | pipeline | `orchestrator/tests`, `orchestrator/jobs`, `orchestrator/assets` |  | no | Add tests for more asset modules, job selections, schedules, and sensors so runtime behavior is less dependent on manual verification. |
| BL-003 | Document runtime environment contracts | proposed | docs | `specs/001-platform-baseline/`, `README.md`, workflow docs |  | optional | Make environment variables, secrets expectations, and service dependencies easier to audit across local, CI, and deployment flows. |
| BL-004 | Simplify spec workflow for data-platform work | in_progress | docs | `AGENTS.md`, `specs/README.md`, `specs/BACKLOG.md`, `.specify/memory/constitution.md` | `website-content-health` | no | Shift the repo to a backlog-first workflow where feature spec folders are optional for routine pipeline, dbt, resource, and utility work. |
| BL-005 | Add repo-local execution, review, and test personas | in_progress | docs | `.agents/skills`, `AGENTS.md` | `website-content-health` | no | Define Codex skills for Dagster asset implementation, code review, and unit-test coverage so parallel agents can take clearer roles. |
| BL-006 | Add MIT Sustainability website content health scan | done | pipeline | `orchestrator/assets/website_content_health.py`, `orchestrator/jobs/website_content_health.py`, `orchestrator/schedules/mitos_warehouse.py`, `orchestrator/tests/`, `specs/002-website-content-health/` | `website-content-health` | `specs/002-website-content-health/` | Scrape MIT Sustainability pages into partitioned Dagster assets and record page content plus hyperlink health for scheduled monitoring. |
| BL-008 | Refresh local Intel workspace bootstrap and dependency pins | done | ops | `.vscode`, `Makefile`, `README.md`, `orchestrator/requirements*`, `orchestrator/setup.py`, `warehouse/requirements.txt`, `specs/001-platform-baseline/` | `codex/automate-billing-downloads` | no | Opening BASIN in VS Code starts an Intel terminal on `oracle_client`, and local setup refreshes the pinned Dagster, dbt, and Playwright runtime consistently. |
| BL-009 | Add selective ECS Fargate Spot offload for heavy assets | in_progress | ops | `orchestrator/assets/website_content_health.py`, `orchestrator/resources/`, `docker-compose.yaml`, `specs/001-platform-baseline/`, `orchestrator/tests/` |  | optional | Launch selected heavy assets as ad hoc ECS Fargate Spot tasks while keeping the main Dagster instance on EC2 and preserving Postgres-backed outputs. |
| BL-010 | Add MITOS Confluence wiki snapshot pipeline | in_progress | pipeline | `orchestrator/assets`, `orchestrator/resources`, `orchestrator/jobs`, `orchestrator/tests`, `specs/BACKLOG.md`, `specs/001-platform-baseline/` | `007-confluence-wiki-snapshot` | `specs/007-confluence-wiki-snapshot/` | Fetch paginated Confluence pages from the `MITOS` space with PAT auth, convert storage XHTML to Markdown, normalize page URLs and labels, and persist raw page snapshots in Postgres for downstream RAG processing. |
| BL-011 | Add wiki chunk handoff to RAG ingestion API | proposed | resource | `orchestrator/assets`, `orchestrator/resources`, `orchestrator/tests`, `specs/001-platform-baseline/` |  | optional | Chunk normalized wiki Markdown, attach citation metadata, and upsert changed chunks to the downstream vector-ingestion API without creating duplicate embeddings. |
| BL-012 | Knowledge bundle core: models, validators, deterministic archive | done | utility | `orchestrator/resources/knowledge_bundle.py`, `orchestrator/tests/` | `knowledge-bundle-publisher` | `specs/008-knowledge-bundle-publisher/` | Pure-Python Document model, manifest writer, heading extractor, validator (rejects all invalid fixtures), and deterministic tar.gz + SHA-256 that conforms to the Beacon contract. |
| BL-013 | Knowledge publish to S3 with ledger | done | resource | `orchestrator/assets/knowledge.py`, `orchestrator/tests/` | `knowledge-bundle-publisher` | `specs/008-knowledge-bundle-publisher/` | Conditional-write upload of the archive, ledger JSON with manifest diff, and revoked-version refusal. Depends on BL-012. |
| BL-014 | Knowledge source: Confluence root-page export | done | pipeline | `orchestrator/resources/confluence.py`, `orchestrator/assets/knowledge.py` | `knowledge-bundle-publisher` | `specs/008-knowledge-bundle-publisher/` | Reuse `ConfluenceResource` (add `ancestors`, `list_descendants`, `export_view`) with a `markdownify` converter to export allowlisted root pages and descendants as Documents. |
| BL-015 | Knowledge source: public MkDocs repo export | done | pipeline | `orchestrator/assets/knowledge.py`, `orchestrator/tests/` | `knowledge-bundle-publisher` | `specs/008-knowledge-bundle-publisher/` | Clone the public repo at a pinned ref, fail on content-altering syntax, emit Documents. Depends on BL-012. |
| BL-016 | Knowledge publish job wiring and baseline docs | done | ops | `orchestrator/__init__.py`, `orchestrator/jobs/knowledge_publish.py`, `specs/001-platform-baseline/` | `knowledge-bundle-publisher` | `specs/008-knowledge-bundle-publisher/` | Manual `knowledge_publish_job`, env var docs, and runtime-contract updates. Depends on BL-013 to BL-015. |
| BL-017 | Consolidate emission factor and CPI assets | done | utility | `orchestrator/assets/emission_factors.py`, `orchestrator/assets/{construction,commuting,waste,food,business_travel}.py`, `orchestrator/__init__.py`, `orchestrator/tests/assets/` | `emission-factors-archive` | `specs/009-emission-factor-archive/` | Move the six legacy factor/CPI assets into one module with unchanged asset keys and job selections. |
| BL-018 | Emission factor archive raw assets | done | pipeline | `orchestrator/assets/emission_factors.py`, `orchestrator/resources/datahub.py`, `orchestrator/tests/assets/` | `emission-factors-archive` | `specs/009-emission-factor-archive/` | Release registry plus versioned raw archive tables (Supply Chain, Cornerstone EEIO, GHG EF Hub, SIMAP) in one long schema. Depends on BL-017. |
| BL-019 | Emission factor archive dbt contract | done | dbt | `warehouse/models/staging/`, `warehouse/seeds/`, `warehouse/tests/`, `warehouse/models/sources.yml` | `emission-factors-archive` | `specs/009-emission-factor-archive/` | `stg_emission_factor_archive`, assignment seed and `emission_factor_by_fiscal_year` contract with overlap/version tests. Depends on BL-018. |
| BL-020 | Inflate-to-dollar-year macro | done | dbt | `warehouse/macros/utils/`, `warehouse/tests/` | `emission-factors-archive` | `specs/009-emission-factor-archive/` | Shared CPI macro converting spend to the assigned factor set's dollar year. Depends on BL-019. |
| BL-021 | Emission factor archive baseline docs | done | docs | `specs/001-platform-baseline/` | `emission-factors-archive` | `specs/009-emission-factor-archive/` | Record the archive contract and inflation semantics in the runtime contracts and data model. Depends on BL-019. |
| BL-022 | Migrate purchased goods to emission factor contract | done | dbt | `warehouse/models/staging/stg_purchased_goods_invoice.sql` | | `specs/009-emission-factor-archive/` | Join `emission_factor_by_fiscal_year` (category `purchased_goods`) and use `inflate_to_dollar_year`; drop hardcoded 2021 target. Depends on BL-019, BL-020. |
| BL-023 | Migrate construction and DOF maintenance to emission factor contract | proposed | dbt | `warehouse/models/staging/stg_construction_expense.sql`, `stg_dof_maintenance_cost.sql`, `final/construction_expense_emission.sql` | | `specs/009-emission-factor-archive/` | Use contract factors and inflation (fiscal year as spend year, since sources are annual); drop hardcoded 2021. Depends on BL-019, BL-020. |
| BL-024 | Migrate business travel to Supply Chain via emission factor contract | done | dbt | `warehouse/models/staging/stg_travel_spending.sql`, seed, `orchestrator/assets/emission_factors.py` | | `specs/009-emission-factor-archive/` | Larger item: add `business_travel` seed rows on `supply_chain_naics`. Travel codes 481000, 482000, 483000, 485000, 721000 and 722211 exist in v1.2, v1.3.0 and v1.4.0-rc.1, so no remap is needed. Move from 2012 USD to the assigned dollar year, retire `emission_factor_useeio_v2`, and replace the USEEIO name/category columns `emission_factor_naics` takes from it. Migrated on `ef-pipeline-migration`; restatement of FY2019-2024 (+7 to +11%, air +18%) accepted. `emission_factor_useeio_v2` stays until BL-023: construction/DOF still read `emission_factor_naics`, which is built from it. Follow-up idea: `misc.` (16% of spend: conference, per diem, agency fees, parking) has factor 0 and could map to Supply Chain codes. |
| BL-025 | Migrate commuting to emission factor contract | proposed | dbt | `warehouse/models/staging/stg_commuting_survey_*.sql` | | `specs/009-emission-factor-archive/` | Join contract vehicle-type keys (footnote letters stripped). The legacy asset reads the April 2024 Hub file, whose Passenger Car/Light-Duty Truck factors differ from the June 2024 re-issue the archive uses, so review the restated numbers. Depends on BL-019. |
| BL-026 | Migrate waste to emission factor contract | done | dbt | `warehouse/models/staging/stg_waste_emission.sql` | | `specs/009-emission-factor-archive/` | Replace the `ef`/`roll`/CASE logic with a join on `waste_stream_emission_factor` (stream = material, fiscal_year); it already collapses Hub `material|disposal` keys to MIT streams via the `waste_stream_factor_map` seed and reproduces today's factors. Depends on BL-019. |
| BL-027 | Migrate food to emission factor contract | proposed | dbt | `warehouse/models/staging/stg_food_order.sql` | | `specs/009-emission-factor-archive/` | Join SIMAP spend/weight factors via the contract; decide whether spend factors get inflation adjustment (currently none). Depends on BL-019, BL-020. |
| BL-028 | Register final Supply Chain v1.4.0 (2024 USD) | proposed | dbt | `orchestrator/assets/emission_factors.py`, `warehouse/seeds/emission_factor_assignment.csv` | | `specs/009-emission-factor-archive/` | Upload the final v1.4.0 file to DataHub, add a registry entry, and repoint FY2025+ seed rows from v1.4.0-rc.1. |

## Maintenance Rules

- Add a backlog entry before opening a new feature branch unless the work is an emergency fix already in progress.
- Use backlog rows as the default unit of parallel work for agents.
- Keep each row narrow enough that one agent can own it without stepping on unrelated work.
- When a branch is created, add the branch name to the relevant backlog row.
- Mark `Spec` as `no` by default. Use `optional` or a concrete spec path only when the work crosses the threshold described in `specs/README.md`.
- When scope changes materially, update both the backlog row and the feature spec if one exists.
- Remove as little history as possible; prefer changing status over deleting rows.

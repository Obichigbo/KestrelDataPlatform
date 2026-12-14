# Kestrel Data Platform

A Databricks Declarative Automation Bundle (DAB) for incrementally processing contact-centre interactions, learner records and tutoring-session changes.

## Architecture and Design Decisions

- **Bronze:** Incremental Auto Loader ingestion into append-only Delta tables with source metadata and persistent checkpoints for file-level idempotency.
- **Silver Contacts:** Flattens API responses, normalises UK phone prefixes, validates durations and deduplicates overlapping pages using AUTO CDC (SCD Type 1).
- **Silver Learners:** Pseudonymises `learner_ref` using HMAC-SHA256 and maintains SCD Type 2 history sequenced by `updated_at`.
- **Silver Sessions:** Applies CDC inserts, updates and deletes using SCD Type 1, sequenced by source `lsn`.
- **Gold:** Implements a star schema with point-in-time learner joins and daily programme and contact-centre metrics using UK local dates.
- **Orchestration & Isolation:** A parent_orchestration Lakeflow job triggers all jobs and pipelines sequentially to stay within the assessment timebox and Databricks Free Edition's one-active-pipeline limit. DABs manage deployment, with shared utilities packaged as a Python wheel using `uv`. Development uses `kl_dev` with developer-specific schema suffixes; production uses `kl_prod` with standard schemas.


## Assumptions

- **Timestamps & Ordering:** Source timestamps represent UTC. Source `lsn` determines session CDC ordering, while `updated_at` uniquely sequences versions per learner.
- **Join Key:** Sessions and learner history are joined using `learner_id` and SCD Type 2 validity windows.
- **Immutable Files:** Source files are treated as immutable batches, with overlapping records resolved in Silver.

## Data Quality Issues & Handling

Three quality policies are applied: **Fail**, **Drop / Quarantine**, and **Standardise / Warn**.

- **Duplicates:** Preserved in Bronze and deduplicated in Silver.
- **Late CDC events and deletes:** Resolved through source sequencing and tombstone-aware validation.
- **Invalid sessions:** Rejected far-future timestamps, non-conforming statuses and invalid CDC contracts.
- **Invalid contacts:** Rejected invalid keys and negative durations.
- **Missing learner identity or timestamps:** Applied structural expectations to protect SCD Type 2 integrity.
- **Invalid learner references:** Removed whitespace before Modulus 11 validation; quarantined null references and invalid checksums before pseudonymisation.
- **Inconsistent formats and schema evolution:** Normalised UK phone prefixes and applied Auto Loader schema evolution and explicit `TRY_CAST` transformations.
- **Malformed records:** Used permissive parsing, rescued data and quarantine mechanisms to support investigation and recovery.

## Testing and Evidence

Successfully executed the Bronze-to-Gold workflow in Databricks. The validation notebook reports layer-level row counts and checks Bronze traceability, Silver uniqueness, CDC deletes, SCD Type 2 validity and Gold reconciliation.

## What I Would Do With Another Day

- **Governance as Code:** Implement reusable Unity Catalog permission and ownership management using least privilege.
- **CI/CD:** Implement GitHub Actions for automated testing, bundle validation and approval-based production deployment using service principals.
- **Observability & Logging:** Persist run-level metrics, reconciliation results and structured execution logs.
- **Automated Testing:** Expand unit and integration tests covering CDC, SCD Type 2, pseudonymisation, idempotency and metric calculations.
- **Alerting & SLAs:** Configure failure, freshness and data quality alerts.
- **Quarantine Remediation:** Implement controlled correction and replay with remediation status and audit history.
- **Performance Optimisation:** Evaluate liquid clustering and compute utilisation against representative production workloads.

## AI-Use Declaration

GitHub Copilot and Genie were used as pair-programming assistants for script generation, code completion, debugging, refactoring, and documentation. AI-generated outputs were reviewed and adapted to the assessment requirements.

Key modifications and rejected suggestions:

- Extracted reusable logic into a shared Python wheel.
- Rejected `xxHash64` for pseudonymisation in favour of keyed HMAC-SHA256.
- Selected native SDP expectations over Great Expectations to reduce external dependencies and integration complexity.
- Replaced hardcoded workspace values with parameterised DAB target variables.
- Preserved raw records in Bronze rather than deduplicating prematurely.

I retained responsibility for architectural decisions, implementation and validation.
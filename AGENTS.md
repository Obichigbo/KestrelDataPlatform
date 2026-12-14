# Declarative Automation Bundles Project

This project uses Declarative Automation Bundles (DABs) for deployment. Add project-specific instructions below.

## For AI Agents: Use Databricks AI Tools

**BEFORE any other action, read the `databricks-core` skill.**

It sets you up to work with this project reliably: CLI authentication, profile
selection, data discovery, and the bundle deployment workflow. Without it,
results are often slower and less accurate.

If this skill is not available (Databricks AI Tools are not installed), you can install them for your coding agent in seconds:

```bash
databricks aitools install
```

If the CLI is not installed, see: https://docs.databricks.com/dev-tools/cli/install

---

## Project Instructions

### Project structure and conventions

- This repository is a Databricks Declarative Automation Bundle. Keep job and pipeline definitions in `resources/`, reusable Python schemas and utilities in `src/KestrelDataPlatform/`, and notebook transformations in `src/notebooks/`.
- Preserve the medallion flow: Bronze ingests source records; Silver applies validation, standardisation, privacy controls, and CDC; add Gold models only when requested.
- Use Python 3.12 and `uv` for dependency management. Follow the Ruff configuration in `pyproject.toml` (120-character line length) and existing naming and formatting patterns.
- Keep schemas and shared logic in the Python package rather than duplicating them across notebooks. Avoid unrelated edits and generated deployment artifacts.

### Data and privacy

- Treat source files and schemas as explicit contracts. Preserve source metadata in Bronze and use persistent Auto Loader checkpoints.
- Use Lakeflow Declarative Pipelines expectations for data-quality rules. Choose deliberately whether invalid records should be dropped or fail the pipeline; do not silently discard data.
- Never publish raw learner identifiers or personal data in Silver/Gold. Use the existing keyed HMAC pseudonymiser from `KestrelDataPlatform.utils.privacy`; keep secrets in Databricks Secrets, never in code or logs. 
- Before changing a pipeline, verify its source table names against the Bronze outputs. In particular, check the contacts and sessions table wiring (`raw_contacts` / `raw_sessions` versus the Silver source names).
- Preserve CDC semantics: session changes are ordered by source LSN; learner history uses source update timestamps and SCD Type 2; contact deduplication uses the contact/interaction key.

### Validation and deployment

- For Python changes, run the smallest relevant tests, then `uv run pytest` when practical. Tests use Databricks Connect and may require workspace authentication and compute; report clearly if they could not be run.
- Validate bundle changes with `databricks bundle validate --target dev` before deployment. Use the existing `dev` and `prod` targets; never deploy to production unless explicitly requested.
- Update directly related documentation when behavior, configuration, or operational steps change. Do not claim a pipeline or test succeeded without executing it.

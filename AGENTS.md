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
- Keep schemas and shared logic in the Python package rather than duplicating them across notebooks. Avoid unrelated edits and generated deployment artifacts.

### Code reuse and best practices

- Follow “write once, use many”: put reusable schemas, validation rules, and helper functions in the shared Python package and import them where needed instead of copying logic.
- Keep functions focused and transformations straightforward. Extract shared logic when it is genuinely reused; avoid abstractions that make notebook flow harder to follow.
- Make configuration explicit and environment-driven. Do not hardcode workspace-specific paths, catalogs, secrets, or credentials.
- Handle errors and invalid records visibly using project-standard logging, quarantine tables, or pipeline expectations. Do not silently swallow exceptions or discard data.
- Add or update focused tests when behavior changes, and keep documentation consistent with the implementation.

### Data and privacy

- Treat source files and schemas as explicit contracts. Preserve source metadata in Bronze and use persistent Auto Loader checkpoints.
- Use Lakeflow Declarative Pipelines expectations for data-quality rules. Choose deliberately whether invalid records should be dropped or fail the pipeline; do not silently discard data.
- Preserve CDC semantics: session changes are ordered by source LSN; learner history uses source update timestamps and SCD Type 2; contact deduplication uses the contact/interaction key.

### Validation and deployment

- For Python changes, run the smallest relevant tests, then `uv run pytest` when practical. Tests use Databricks Connect and may require workspace authentication and compute; report clearly if they could not be run.
- Validate bundle changes with `databricks bundle validate --target dev` before deployment. Use the existing `dev` and `prod` targets; never deploy to production unless explicitly requested.
- Update directly related documentation when behavior, configuration, or operational steps change. Do not claim a pipeline or test succeeded without executing it.


### Python style

- Use Black to format Python scripts.
- Use isort to sort imports.
- Use snake_case for Python variables, functions, and modules.
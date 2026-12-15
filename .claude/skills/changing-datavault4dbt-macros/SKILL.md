---
name: changing-datavault4dbt-macros
description: Changes or fixes macros in the datavault4dbt package source - locating the front-end macro and its 12 adapter implementations, applying the change to every affected adapter, keeping .yml, .md and docs/ in sync, and following the package's Jinja conventions. Use when working in the datavault4dbt source repository on a bug fix, refactoring or behavior change in macros/. Not for building Data Vault models in a dbt project.
metadata:
  author: scalefree
  audience: contributors
---

# Changing datavault4dbt macros

The most common review finding in this repository is a change that reached one adapter but not the
others. Work adapter-complete from the start.

## Workflow

1. **Locate the code.** For a public macro `<m>`:
   - front end: `macros/tables/<m>.sql` (or `macros/staging/stage.sql`, `macros/hooks/clean_up_pits.sql`)
   - implementations: `macros/tables/<adapter>/<m>.sql`; `default__<m>` is in the `bigquery/` folder
   - docs: `macros/tables/<m>.yml`, `macros/tables/<m>.md`, the page under `docs/01_macro-instructions/`

   For a helper, find the dispatcher and all variants:
   `grep -rn "macro [a-z]*__<helper>(" macros/` and `grep -rn "datavault4dbt.<helper>(" macros/`.
   See [references/adapter-matrix.md](references/adapter-matrix.md) for which adapter has its own variant.
2. **Understand before editing.** Read the implementation for the adapter in question and for at least one
   member of its code family (`databricks`/`fabricspark`, `fabric`/`sqlserver`/`synapse`,
   `postgres`/`redshift`). A bug on one adapter is often a divergence from the others: diff them.
   Internals (parser, hashing, ghost records, HWM) are in [references/internals.md](references/internals.md).
3. **Decide the scope and write it down** before editing: which adapters change, which do not and why.
   This list goes into the PR description.
4. **Edit minimally.** Keep the change to the root cause. Follow
   [references/code-style.md](references/code-style.md). Do not reformat unrelated lines.
5. **Keep defaults stable.** With default settings the compiled SQL must not change unless the change is a
   bug fix whose purpose is to change it. Note any change of column types or values as a compatibility
   point in the PR.
6. **Update the documentation in the same change:**
   - `.yml` `arguments` when parameters change (Fusion-valid types only)
   - `.md` docs block when usage examples change (Jinja inside `{% raw %}`)
   - `docs/` page when user-visible behavior changes (see `updating-datavault4dbt-docs`)
   - `fusion_static_analysis.sql` and the Fusion docs table if a macro starts or stops needing
     `static_analysis='off'` on an adapter
7. **Validate:** run the `validating-datavault4dbt-changes` skill, then compile in a sandbox project and
   compare the compiled SQL before and after.

## Rules that reviewers enforce

- Every top-level macro keeps: parameter `*_description` strings, `yaml_metadata_parser` calls, the
  `get_static_analysis_config` block, the premium package call and the dispatch call.
- Pass every parameter from the front end to `adapter.dispatch(...)` as a keyword argument; never pass
  `yaml_metadata` down.
- Use `datavault4dbt.` for every package macro call, `exceptions.raise_compiler_error` for invalid input
  (with a message that names the parameter and the fix), and `{% if execute %}` around `run_query` and
  warnings.
- Incremental logic handles unit tests: `this is none` raises an error that tells the user to add the
  model as a `given` input; `this is string` uses the subquery high-water mark. Copy the pattern from
  `macros/tables/bigquery/hub.sql`.
- One macro per adapter file; new helpers get their own file and a `.yml` entry.

## Common mistakes

| Mistake | Correct |
|---|---|
| Fix only `snowflake__x` because the issue mentions Snowflake | Check all 12; fix every adapter with the same logic, list the unaffected ones in the PR |
| Edit `macros/tables/bigquery/x.sql` thinking it only affects BigQuery | It holds `default__x`; every adapter without its own variant uses it |
| Hard-code a value that is configurable elsewhere | Use the reader macro, e.g. `datavault4dbt.timestamp_default_dtype()` |
| `-- comment` in SQL | `{# comment #}`; SQL comments end up in compiled code |
| Call `is_something(x)` | `datavault4dbt.is_something(x)` |
| Leave debug `log()` calls | Guard them with `var('datavault4dbt.show_debug_logs', false)` or remove them |

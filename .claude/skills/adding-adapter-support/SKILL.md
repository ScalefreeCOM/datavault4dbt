---
name: adding-adapter-support
description: Adds support for a new database adapter to the datavault4dbt package source by copying the closest existing adapter and adapting every dispatched macro - table and stage implementations, rehashing, global-variable readers, hashing variants, adapter-keyed defaults in dbt_project.yml, dbt v2 static-analysis settings, .yml entries, docs and README. Use when working in the datavault4dbt source repository on a new adapter or on an adapter that lacks implementations. Not for configuring datavault4dbt for a warehouse in a user's project.
metadata:
  author: scalefree
  audience: contributors
---

# Adding adapter support

Adding an adapter is the largest change type (`fabricspark` touched almost 70 files). Its risk is not the
SQL of the entities but the silent fallbacks: any dispatched macro without a variant for the new adapter
falls back to `default__`, and many `default__` readers return BigQuery values.

## 1. Pick the template adapter

Choose the existing adapter whose SQL dialect is closest (`fabricspark` started as a copy of `databricks`).
All work below starts from a copy of that adapter, and the PR explains every deviation.

## 2. Inventory what the template implements

```bash
T=databricks   # template adapter
grep -rhoE "macro +${T}__[A-Za-z0-9_]+" macros/ | sed -E "s/macro +${T}__//" | sort -u
```

Every name in that list needs a decision for the new adapter `<new>`: copy and adapt, or explicitly rely
on `default__` (write down why).

## 3. Create the implementations

- `macros/tables/<new>/` with all 17 table macros, `macros/staging/<new>/stage.sql`,
  `macros/rehashing/single_entities/<new>/` with the 5 rehash files. Rename every macro to `<new>__...`.
- Add `<new>__` variants to the shared files in `macros/supporting/` (hashing, ghost records, timestamp and
  date readers, clocktick, performance filters, `current_timestamp`, ...), `macros/staging/`
  (`process_columns_to_select`, `hash_columns`), `macros/hooks/clean_up_pits.sql`,
  `macros/internal/metadata_processing/` (`escape_column_name`, `concat_ws`) and
  `macros/rehashing/internal_overwrites/` as the inventory requires.
- `control_snap_v1` and the rehashing macros have no `default__`: the new adapter must implement them.

## 4. Configuration

- `dbt_project.yml`: add a `<new>` key to **every** adapter-keyed dict (`hash_input_*_dtype`,
  `first_day_of_week`, `beginning_of_all_times*`, `end_of_all_times*`, `timestamp_format`, `date_format`,
  `*_default_dtype`, `clocktick_unit`). `grep -n "bigquery" dbt_project.yml` lists them.
- `macros/supporting/fusion_static_analysis.sql`: add the macros that fail dbt v2's static analysis on the
  new adapter, and the column in the table on the Fusion compatibility docs page.

## 5. Documentation

- `.yml` entries for every new implementation, in the existing wording:
  `<Adapter>-specific implementation of <macro>. Accepts the same arguments as the parent <macro> macro.`
- `docs/26_general-usage-notes/33_adapter-specific-notes/<NN>_<new>/<NN>_<new>.md` with the adapter's
  limitations and required settings (see `updating-datavault4dbt-docs` for numbering).
- `README.md` "Supported platforms" list.
- Global variables page: per-adapter defaults.

## 6. Verify

- The inventory from step 2 is fully covered, every adapter-keyed dict the new adapter needs has its key,
  and `dbt parse` passes.
- Build a dbt project with models for every entity on the new adapter: full refresh, then an incremental
  run, both with default variables. Report PASS/ERROR counts and adapter versions in the PR.
- Ask a maintainer to add the adapter to the CI test matrix.

## Common mistakes

| Mistake | Correct |
|---|---|
| Only tables and stage implemented | Readers and hashing variants too, or values silently come from BigQuery |
| Dict vars without the new key | Every adapter-keyed dict gets the key |
| No rehashing implementation | Required, there is no `default__` |
| README and docs untouched | Supported platforms list and adapter notes page in the same PR |

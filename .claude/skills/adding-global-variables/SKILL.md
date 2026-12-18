---
name: adding-global-variables
description: Adds a new datavault4dbt.* global variable to the package source - its default in dbt_project.yml (adapter-keyed when the value differs per adapter), the reader macro with one variant per adapter, backward compatible defaults at every var() call, and the global variables docs page. Use when working in the datavault4dbt source repository and a hard-coded value should become configurable. Not for setting global variables in a user's dbt project.
metadata:
  author: scalefree
  audience: contributors
---

# Adding a global variable

Global variables are the package's configuration surface. Users copy the `vars:` block of this
repository's `dbt_project.yml` into their own project, so every variable must work when it is **missing**
from the user's project (older copies) and when it is set to a plain value or to an adapter-keyed dict.

Existing examples: `clocktick_unit` (adapter-keyed, reader macro per adapter), the
`hash_input_*_dtype` variables (adapter-keyed), `hashdiff_use_rtrim` (a plain boolean).

## 1. Choose the shape

| Shape | When | Example |
|---|---|---|
| Plain value | Same meaning and default on every adapter | `datavault4dbt.hashdiff_use_rtrim: false` |
| Adapter-keyed dict | Default differs per adapter (types, formats, units) | `datavault4dbt.clocktick_unit: {"bigquery": "MICROSECOND", ...}` |

Name it `datavault4dbt.<snake_case>`. Never use names without the `datavault4dbt.` prefix.

## 2. `dbt_project.yml`

Add the variable under `vars:` in the matching comment section. For an adapter-keyed dict, add a key
(lower case, same order as the neighboring dicts) for every adapter the variable applies to; each adapter
with its own reader variant needs one. An adapter can be left out when the reader's built-in default is
right for it (existing dicts do this, e.g. `first_day_of_week` has no `trino` key). The default must
equal the value that was hard-coded before, per adapter.

## 3. Read it

- **Plain value:** read with `var('datavault4dbt.<name>', <old hard-coded value>)` at every call site.
  Always pass the default.
- **Adapter-keyed:** add a reader macro in `macros/supporting/<name>.sql`, modelled on
  `macros/supporting/clocktick_unit.sql`:
  - a dispatcher `<name>()` that returns `adapter.dispatch('<name>', 'datavault4dbt')()`
  - one `<adapter>__<name>()` per adapter that accepts a plain value or a dict, picks its own key
    (`'<adapter>' in global_var.keys()|map('lower')`), warns inside `{% if execute %}` when its key is
    missing, and falls back to its own hard-coded default
  - `default__<name>()` reads the `bigquery` key (the existing convention), so give every other adapter
    its own variant
  - call it as `datavault4dbt.<name>()` where the value is needed
- If a per-call macro parameter can override the variable, the parameter wins; resolve that in the front
  end (see `adding-macro-parameters`).

## 4. Document it

- `macros/supporting/supporting.yml`: an entry for the reader macro and its variants.
- `docs/26_general-usage-notes/29_global-variables/29_global-variables.md`: a row in the matching table
  (`| Name | Usage | Explanation |`), with the per-adapter defaults if they differ, and
  "Available from vX.Y.Z". Explain what changes for existing data when users change the value (for
  example "Changing it changes existing hashdiffs").
- The docs page of each macro that uses it, if the behavior is visible there.
- Mention the new variable in the PR: the user-facing agent skills repository mirrors the variable list.

## 5. Verify

- `dbt parse` passes, and every adapter the variable applies to has a key.
- Compile a model on at least one adapter with the variable unset (identical SQL to `main`), set to a plain
  value, and set to a dict.

## Common mistakes

| Mistake | Correct |
|---|---|
| `var('datavault4dbt.x')` without default | `var('datavault4dbt.x', <old value>)`, users may not have the variable |
| Dict with only the adapters you tested | A key for every adapter the variable applies to |
| Only `default__` reader | One variant per adapter, otherwise every adapter reads the `bigquery` key |
| Renaming an existing variable | Breaking for every user override; add a new one and keep reading the old one |
| Docs row without the default per adapter | List the defaults, they differ per adapter |

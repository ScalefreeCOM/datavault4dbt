---
name: adding-macro-parameters
description: Adds or changes a parameter of a public datavault4dbt macro end to end - front-end signature, parameter description, yaml_metadata parsing, premium package call, dispatch call, all 12 adapter implementations, the macro .yml arguments, the .md docs block and the docs/ parameter table - while keeping existing calls backward compatible. Use when working in the datavault4dbt source repository and a macro such as hub, link, sat_v0, pit or stage needs a new or changed argument. Not for passing parameters in a user's dbt model.
metadata:
  author: scalefree
  audience: contributors
---

# Adding a macro parameter

A parameter touches up to seven places. Missing one is the most frequent reason for change requests and
follow-up PRs (for example `pit.yml` was forgotten in #483 and fixed in #516). Work through the list in
order and tick each item.

## Checklist (example: new optional parameter `my_option` on `hub`)

1. **Front-end signature** `macros/tables/hub.sql`: append `my_option=none` (or a boolean default such as
   `false`) at the end. Never reorder or rename existing parameters: positional calls would break.
2. **Description string** in the same file, in the style of the others:
   ```jinja
   {% set my_option_description = "
   my_option::bool          What it does. Optional, defaults to false (previous behavior).
   " %}
   ```
3. **Parsing:**
   ```jinja
   {%- set my_option = datavault4dbt.yaml_metadata_parser(name='my_option', yaml_metadata=yaml_metadata, parameter=my_option, required=False, documentation=my_option_description) -%}
   ```
   If the default comes from a global variable, resolve it here with `replace_standard` or
   `var('datavault4dbt.<var>', <old hard-coded value>)`.
4. **Premium package call:** add `my_option=my_option` to `datavault4dbt_premium_package.insert_metadata_hub(...)`
   and mention the new parameter in the PR so a maintainer can align the premium package.
5. **Dispatch call:** add `my_option=my_option` to `adapter.dispatch('hub', 'datavault4dbt')(...)`.
6. **All implementations:** add `my_option` to the signature of every `<adapter>__hub` (12 files, including
   `default__hub` in `macros/tables/bigquery/hub.sql`) and implement the behavior in each. If an adapter
   cannot support it, raise `exceptions.raise_compiler_error` when it is set there and document that.
7. **`macros/tables/hub.yml`:** add an `arguments` entry with a Fusion-valid type
   (`string`, `bool`, `integer`, `any`, `relation`, `column`, `list[...]`, `dict[...]`):
   ```yaml
   - name: my_option
     type: bool
     description: >
       What it does. Optional, defaults to false.
   ```
8. **`macros/tables/hub.md`:** update the usage example only if the parameter changes typical usage.
9. **`docs/01_macro-instructions/06_hubs/06_standard-hub.md`:** add a row to the `OPTIONAL PARAMETERS` table
   (`| Parameter | Data Type | Required | Default Value | Explanation |`) ending with
   "Available from vX.Y.Z" (next release; the maintainer adjusts it if needed). Add an example if useful.

## Rules

- **Default = old behavior.** With the parameter unset, the compiled SQL must be identical to `main`.
  Verify this by compiling a model before and after and diffing `target/compiled/`.
- `yaml_metadata` wins over the explicit argument; do not add logic that assumes otherwise.
- Validate invalid combinations in the front end with a clear compiler error, not deep inside one adapter.
- Changing a default or removing a parameter is a breaking change: needs a major release, a PR section
  "Breaking change" with migration steps, and maintainer agreement in the issue first.
- Stage options that are keys inside `hashed_columns` / `derived_columns` (for example
  `overwrite_src_cols` from #474) follow the same rules: document them in `stage.sql`'s description,
  `stage.yml` and the staging docs page.

## Verify

```bash
python3 .claude/skills/validating-datavault4dbt-changes/scripts/check_package.py
```

It reports, as ERROR, any implementation whose signature differs from the front end, a dispatch call that
does not pass the new parameter, and `.yml` arguments that differ from the signature; a premium call that
differs is a WARN. Then compile a model with the parameter unset and set, on at least one adapter.

## Common mistakes

| Mistake | Correct |
|---|---|
| Parameter added to the front end and to Snowflake only | All 12 implementations get it; the script flags the rest |
| `type: boolean` / `type: string|list` in the `.yml` | `bool` / `any` |
| New parameter inserted in the middle of the signature | Append at the end |
| Default chosen to enable the new behavior | Default keeps the old behavior; users opt in |
| Docs PR planned "later" | Docs page, `.yml` and description in the same PR |

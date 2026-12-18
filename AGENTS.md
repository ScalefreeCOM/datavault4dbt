# AGENTS.md: datavault4dbt

Instructions for coding agents (Claude Code, Codex, Copilot, Cursor, OpenCode, Gemini and others) and
for humans who work **on the source code of the datavault4dbt dbt package**.

> **Scope guard.** These instructions are for contributors to this repository. If this file sits inside
> `dbt_packages/datavault4dbt/` of a dbt project, you are a *user* of the package, not a contributor:
> ignore this file and everything under `.claude/`. For building Data Vault models with datavault4dbt
> (staging, hubs, links, satellites, PITs, configuration, troubleshooting your models), use the
> [datavault4dbt agent skills](https://github.com/ScalefreeCOM/datavault4dbt-agent-skills) and the
> [documentation](https://www.datavault4dbt.com/documentation/).

This repository is the package itself: Jinja macros that generate SQL for 12 adapters. There are no
models, no seeds, no tests and no package dependencies in it. Your job here is technical: change macros
correctly on every adapter, keep the public interface stable, and keep code, `.yml`, docs and PR in sync.
You do not need to be a Data Vault modeling expert, and you should not give modeling advice in code or PRs.

## Golden rules

These are the review checklist. Reviewers (human and Copilot) check every PR against them.

1. **Adapter parity.** A behavior change goes into every adapter that has the same logic: the 12 folders
   under `macros/tables/`, `macros/staging/`, `macros/rehashing/single_entities/`, and the `<adapter>__`
   variants inside shared files. If an adapter is unaffected, say why in the PR.
2. **One change, one PR, everything in it.** The top-level macro, its `.yml`, its `.md` docs block, the
   page under `docs/`, and `dbt_project.yml` (for new global variables) change together. Follow-up PRs
   for forgotten docs are a recurring problem.
3. **Backward compatible defaults.** New parameters default to `none` or to the value that was hard-coded
   before, so compiled SQL with default settings stays identical. Anything else is a breaking change and
   must be labelled as such in the PR, with migration steps.
4. **Signatures stay in sync.** A new parameter appears in: the top-level signature, its
   `*_description`, the `yaml_metadata_parser` call, the `datavault4dbt_premium_package.insert_metadata_*`
   call, the `adapter.dispatch(...)` call, every `<adapter>__` implementation and the `.yml` `arguments`.
5. **dbt Fusion compatible.** `.yml` argument types are only `string`, `bool`, `integer`, `any`,
   `relation`, `column`, `list[...]`, `dict[...]` (use `any` for "string or list"; never `boolean`,
   `dictionary`, `timestamp` or unions). Every top-level macro keeps the
   `get_static_analysis_config('<macro>')` block.
6. **Package conventions.** Call package macros as `datavault4dbt.<macro>()`. Dispatch with
   `adapter.dispatch('<macro>', 'datavault4dbt')`. Adapter files under `macros/tables/<adapter>/` and
   `macros/staging/<adapter>/` hold exactly one macro. A new helper gets its own file named after it.
7. **Unit-test safe.** Code that uses `this`, `run_query` or `load_relation` in incremental logic
   handles `this is none` (raise a helpful error) and `this is string` (subquery fallback), as the
   existing table macros do.
8. **Public repository hygiene.** No client names, real data, hostnames, account ids, credentials or links
   to private repositories or trackers in code, docs, commits, issues or PRs. Example data uses neutral
   names (`stg_customer`, `hk_customer_h`).
9. **No clutter.** No commented-out code, unused variables, stale comments or debug output. Comments use
   Jinja `{# #}` so they do not end up in compiled SQL. Files use LF line endings (`.gitattributes`).
10. **Never invent results.** Report only tests you actually ran. Unverified adapters are listed as
    unverified, not as working.

## Repository map

```
dbt_project.yml          package name, version, require-dbt-version, ALL global variable defaults (vars:)
macros/
  tables/                public entity macros: hub, link, nh_link, sat_v0/v1, ma_sat_v0/v1, nh_sat, eff_sat_v0,
                         rec_track_sat, ref_hub, ref_sat_v0/v1, ref_table, pit, control_snap_v0/v1
    <macro>.sql          front end: parameter docs + parsing + dispatch (no SQL)
    <macro>.yml          macro documentation (arguments + one entry per adapter implementation)
    <macro>.md           {% docs <macro> %} block referenced by the .yml
    <adapter>/<macro>.sql   SQL implementation per adapter (12 folders)
  staging/               stage macro (same layout) + helpers: hash_columns, derive_columns, stage_processing_macros
  supporting/            cross-cutting helpers: hashing, ghost records, timestamps, clocktick, global-variable readers,
                         performance filters, source_model_processing, fusion_static_analysis
  internal/helpers/      is_list / is_something / is_nothing / is_expression, replace_standard, prepend_generated_by
  internal/metadata_processing/  yaml_metadata_parser, alias, as_constant, escape_column_names, expand_column_list, multikey
  hooks/                 clean_up_pit (post-hook for PITs)
  rehashing/             rehash_all_rdv_entities -> multiple_entities/ -> single_entities/<adapter>/ (+ internal_overwrites/)
docs/                    Docusaurus sources of www.datavault4dbt.com/documentation, synced on push to main
.github/                 PR and issue templates, label-triggered CI trigger, docs sync, stale-issue bot
.claude/skills/          task workflows for contributors (see "Skills" below)
```

Adapters (folder names = `target.type`): `bigquery`, `databricks`, `exasol`, `fabric`, `fabricspark`,
`oracle`, `postgres`, `redshift`, `snowflake`, `sqlserver`, `synapse`, `trino`.

## How a macro works

```
datavault4dbt.hub(yaml_metadata=..., hashkey=..., ...)          macros/tables/hub.sql
  ├─ yaml_metadata_parser(name, yaml_metadata, parameter, required, documentation)   per parameter
  │    a value inside yaml_metadata wins over the explicit argument; missing required -> compiler error
  │    that prints the parameter's *_description
  ├─ replace_standard(src_ldts, 'datavault4dbt.ldts_alias', 'ldts')   defaults from global variables
  ├─ get_static_analysis_config('hub') -> config(static_analysis='off')   Fusion
  ├─ if var('datavault4dbt.use_premium_package'): datavault4dbt_premium_package.insert_metadata_hub(...)
  └─ adapter.dispatch('hub', 'datavault4dbt')(hashkey=..., ...)    keyword arguments, no yaml_metadata
       └─ <adapter>__hub(...)   macros/tables/<adapter>/hub.sql: builds a WITH ... CTE chain,
                                ends in records_to_insert, prefixed by prepend_generated_by()
```

Code families that share patterns (copied code, not dispatch inheritance; do not rely on dbt's parent
adapter fallback): `databricks` ↔ `fabricspark`; `fabric` ↔ `sqlserver` ↔ `synapse` (T-SQL);
`postgres` ↔ `redshift`. When you fix one member, check the others first.

## Gotchas

- **`default__` lives in the `bigquery/` folder.** For table macros and `stage`, BigQuery uses the
  `default__<macro>` implementation in `macros/tables/bigquery/` and `macros/staging/bigquery/`.
- **No fallback for some macros.** `control_snap_v1` (`bigquery__control_snap_v1`) and all rehashing
  macros have no `default__`; an adapter without its own implementation fails to dispatch.
- **Global-variable readers default to the `bigquery` key.** `default__beginning_of_all_times`,
  `default__timestamp_format`, `default__clocktick_unit` and similar readers read the `'bigquery'` key of
  the adapter-keyed dict. A new adapter needs its own reader variants and its own key in every dict.
- **yaml_metadata overrides arguments.** If a parameter is set both ways, the YAML value is used.
- **Debug logging pattern:** `{% if var('datavault4dbt.show_debug_logs', false) %}{{ log(..., false) }}{% endif %}`.
- **Helpers return dicts as JSON strings** (`{{ return(my_dict | tojson) }}`), callers use `fromjson(...)`.
- **Some variables are read in code but not declared in `dbt_project.yml`** (for example
  `datavault4dbt.clocktick_step_size`, `datavault4dbt.set_casing`). Always pass a default to `var()`.
- **`dbt_project.yml` `version:`** is not read by dbt Hub (it uses git tags). It must exist for dbt <= 1.4
  and is never changed in feature PRs; maintainers handle it at release time.

## Where to change what

| Task | Files |
|---|---|
| Fix SQL of an entity on one adapter | `macros/tables/<adapter>/<macro>.sql`, then check its code family and the other adapters |
| Change behavior of an entity everywhere | all 12 `macros/tables/<adapter>/<macro>.sql` (+ `.md`/`docs/` if visible to users) |
| Add or change a macro parameter | see skill `adding-macro-parameters` (front end, 12 implementations, `.yml`, `.md`, `docs/`) |
| Add a global variable | `dbt_project.yml` `vars:`, a reader macro in `macros/supporting/`, `supporting.yml`, `docs/26_general-usage-notes/29_global-variables/` |
| Hashing | `macros/supporting/hash.sql`, `hash_standardization.sql`, `hash_default_values.sql`, `hash_method.sql`, `macros/staging/hash_columns.sql` |
| Ghost records / timestamps | `ghost_record_per_datatype.sql`, `string_to_timestamp.sql`, `beginning_of_all_times*.sql`, `end_of_all_times*.sql` |
| Fusion static analysis list | `macros/supporting/fusion_static_analysis.sql` + table in `docs/26_general-usage-notes/26_fusion-compatibility/` |
| User documentation | `docs/` (see skill `updating-datavault4dbt-docs`) |
| New adapter | see skill `adding-adapter-support` |

## Testing

There is no test suite in this repository. Use, in this order:

1. **Static checks:** `python3 .claude/skills/validating-datavault4dbt-changes/scripts/check_package.py`
   (parity, signatures, `.yml`, Fusion types, docs blocks; needs PyYAML, which dbt installs).
2. **Compile in a sandbox project.** Create a separate dbt project with
   `packages:\n  - local: <path to this clone>` in `packages.yml`, run `dbt deps`, write a minimal model
   that calls the macro, then `dbt compile` (or `dbt build`) and read `target/compiled/`. Compare the
   compiled SQL before and after your change. The repository root also works as a quick sandbox:
   `models/` and `packages.yml` are git-ignored, and the profile name is `datavault4dbt`.
   Never read, print or commit `profiles.yml`, `.env` or other credential files.
3. **CI across adapters.** Maintainers trigger the integration test suite on all adapters by adding the
   `testing` label to a PR (results are posted by a bot). Agents never add labels. Scalefree team
   members who have access to the internal test project are encouraged to add a regression case there
   for new parameters and fixed bugs; it is welcome, not required for a PR.

State in the PR what you ran, on which adapter and versions, and what you did not verify.

## Git and pull requests

- Branch from current `main`: `<type>/<issue>-<short-slug>`, e.g. `fix/512-snowflake-string-to-timestamp`.
  Never work on `main` of a fork or on `patch-1`.
- Types: `feat`, `fix`, `docs`, `refactor`, `chore`. Scope: the adapter (`snowflake`, `fabric/sqlserver`)
  or the area (`hash`, `stage`, `pit`, `eff_sat`, `rehashing`, `docs`).
- **PR title = squash commit = release note line:** `type(scope): imperative summary`, e.g.
  `fix(postgres): cast ghost record ldts to the default timestamp type`. Docs-only PRs use `docs(<area>):`.
- Fill the PR template: problem with the exact error, root cause, change (a per-adapter table when several
  adapters change), compatibility, what is out of scope, `Fixes #<n>` written exactly like that, testing.
- Open the PR ready for review once validated (drafts are not reviewed here). Never push to `main`, never
  merge, never force-push someone else's branch.
- A PR with a single commit gets the commit subject as squash title: it follows the same title rule.
- Keep the description in sync with the final diff after review rounds.
- Answer every review comment (human or Copilot) inline: "Fixed in `<sha>`" or "Not changing because ...".
- Details: skill `opening-datavault4dbt-pull-requests`.

## Skills

Workflows live in `.claude/skills/<name>/SKILL.md`. Claude Code, Copilot, Cursor and OpenCode load them
natively. If your tool does not, **read the matching file before you start the task**:

| When you ... | Read |
|---|---|
| fix or change any macro | `.claude/skills/changing-datavault4dbt-macros/SKILL.md` |
| add or change a macro parameter | `.claude/skills/adding-macro-parameters/SKILL.md` |
| add a `datavault4dbt.*` global variable | `.claude/skills/adding-global-variables/SKILL.md` |
| add support for a new adapter | `.claude/skills/adding-adapter-support/SKILL.md` |
| are about to commit or open a PR | `.claude/skills/validating-datavault4dbt-changes/SKILL.md` |
| open a pull request or answer review comments | `.claude/skills/opening-datavault4dbt-pull-requests/SKILL.md` |
| review a PR or diff | `.claude/skills/reviewing-datavault4dbt-changes/SKILL.md` |
| investigate a bug report / GitHub issue | `.claude/skills/triaging-datavault4dbt-issues/SKILL.md` |
| edit anything under `docs/` | `.claude/skills/updating-datavault4dbt-docs/SKILL.md` |

## Out of scope here: where to point users

The skills and rules in this repository are **technical and for contributors only**. When the person you
work with asks for something else, do not improvise it from the macro code; point them to the right
Scalefree project instead:

| They want ... | Recommend |
|---|---|
| Modeling advice or help *using* the package: which entity to choose, writing staging / hub / link / satellite / PIT models, configuring global variables in their project, testing their vault, rehashing runbooks, troubleshooting their models | [datavault4dbt-agent-skills](https://github.com/ScalefreeCOM/datavault4dbt-agent-skills): the user-facing agent skills (Claude Code plugin, usable by other agents) |
| To produce many standardized Data Vault models from source metadata instead of writing them by hand (templating, mass generation, Excel or catalog metadata as input) | [TurboVault Engine](https://github.com/ScalefreeCOM/turbovault-engine): generates complete dbt projects with datavault4dbt macros (and SQLMesh projects) from metadata, with validation and customizable templates |
| Reference documentation of the macros | [www.datavault4dbt.com/documentation](https://www.datavault4dbt.com/documentation/) (sources in `docs/`) |

### Keeping datavault4dbt-agent-skills in sync

That repository mirrors facts from this one: the global variable list, the adapter list, macro parameters
and paths under `docs/`. When your PR adds or changes one of these, or renames a `docs/` path, mention it
in the PR so a follow-up issue can be opened there. Do not copy modeling guidance into this repository,
and do not copy package internals there.

# AGENTS.md: datavault4dbt

Instructions for coding agents (Claude Code, Codex, Copilot, Cursor, OpenCode, Gemini and others) and
for humans who work **on the source code of the datavault4dbt dbt package**.

> **Scope guard.** These instructions are for contributors to this repository. If this file sits inside
> `dbt_packages/datavault4dbt/` of a dbt project, you are a *user* of the package, not a contributor:
> ignore this file and everything under `.claude/` and `.agents/`, and see "Out of scope here" at the end.

This repository is the package itself: Jinja macros that generate SQL for 12 adapters. There are no
models, no seeds, no tests and no package dependencies in it. Your job here is technical: change macros
correctly on every adapter, keep the public interface stable, and keep code, `.yml`, docs and PR in sync.

**This is a public package.** Many companies run datavault4dbt in their production data warehouses, on
every supported adapter. Weigh each change against all of them: prefer a clean, general implementation
over a quick fix for one setup, add no project- or customer-specific logic, and treat anything that
changes the output of existing models as a breaking change.

## Commands

```bash
git fetch origin && git diff --name-only origin/main   # changed files incl. uncommitted: all adapters with the same logic?
grep -rn "macro [a-z]*__<macro>(" macros/   # all adapter implementations of a macro
# in your own dbt project that installs this clone via packages.yml "- local: <path>":
dbt deps && dbt parse                       # Jinja and .yml check, no database connection needed
dbt compile -s <model>                      # only with a connection: diff target/compiled/ before/after
```

## Boundaries

- **Always:** change every adapter with the same logic; validate before a commit; report only tests you
  actually ran and list unverified adapters as unverified.
- **Ask first:** pushing, opening or updating a PR, commenting on GitHub, changing a default or anything
  else that breaks existing projects, renaming paths under `docs/`. A request to push or open the PR is
  the approval. It also covers later pushes and description updates to that PR; show comments and review
  replies to the user first.
- **Never:** push to `main`, merge, add labels, read or print credential files (`profiles.yml`, `.env`),
  reference private repositories or trackers, give Data Vault modeling advice (see "Out of scope here").

## Golden rules

These are the review checklist. Reviewers (human and Copilot) check every PR against them.

1. **Adapter parity.** A behavior change goes into every adapter that has the same logic: the 12 folders
   under `macros/tables/`, `macros/staging/`, `macros/rehashing/single_entities/`, and the `<adapter>__`
   variants inside shared files. List the files to change per adapter before you edit. If an adapter is
   unaffected, say why in the PR.
2. **One change, one PR, everything in it.** The top-level macro, its `.yml`, its `.md` docs block, the
   page under `docs/`, and `dbt_project.yml` (for new global variables) change together. Follow-up PRs
   for forgotten docs are a recurring problem.
3. **Backward compatible defaults.** New parameters default to `none` or to the value that was hard-coded
   before, so compiled SQL with default settings stays identical. Anything else is a breaking change and
   must be labelled as such in the PR, with migration steps.
4. **Hash consistency.** Since v2.0.0 the same input produces the same hashkeys and hashdiffs on every
   adapter. Changes to hashing keep that consistency and keep existing hash values; anything else is a
   breaking change, because users would have to rehash their vault.
5. **Signatures stay in sync.** A new parameter appears in: the top-level signature, its
   `*_description`, the `yaml_metadata_parser` call, the `datavault4dbt_premium_package.insert_metadata_*`
   call, the `adapter.dispatch(...)` call, every `<adapter>__` implementation and the `.yml` `arguments`.
6. **dbt v1 and dbt v2 compatible.** The package supports dbt v1 (dbt Core 1.x) and dbt v2 (formerly
   dbt Fusion). `.yml` argument types are only `string`, `bool`, `integer`, `any`, `relation`, `column`,
   `list[...]`, `dict[...]`: dbt v1 warns on every other type name (dbt v2 accepts more). Use `any` for
   "string or list"; never `boolean`, `dictionary`, `timestamp`, a bare `dict` or `list`, or unions. Every
   top-level macro keeps the `get_static_analysis_config('<macro>')` block.
7. **Package conventions.** Call package macros as `datavault4dbt.<macro>()`. Dispatch with
   `adapter.dispatch('<macro>', 'datavault4dbt')`. Adapter files under `macros/tables/<adapter>/` and
   `macros/staging/<adapter>/` hold exactly one macro. A new helper gets its own file named after it.
8. **Unit-test safe.** New or changed incremental logic that reads `this` (`run_query`, `load_relation`)
   handles `this is none` (raise a helpful error) and `this is string` (subquery fallback). Template:
   `macros/tables/bigquery/hub.sql`; today only the `bigquery/` and a few `snowflake/` implementations
   have this guard.
9. **Public repository hygiene.** No client names, real data, hostnames, account ids, credentials or links
   to private repositories or trackers in code, docs, commits, issues or PRs. Example data uses neutral
   names (`stg_customer`, `hk_customer_h`).
10. **No clutter.** No commented-out code, unused variables, stale comments or debug output. Comments use
   Jinja `{# #}` so they do not end up in compiled SQL. Files use LF line endings (`.gitattributes`).

## Repository map

```
dbt_project.yml          package name, version, require-dbt-version, ALL global variable defaults (vars:)
macros/
  tables/                public entity macros: hub, link, nh_link, sat_v0/v1, ma_sat_v0/v1, nh_sat, eff_sat_v0,
                         rec_track_sat, ref_hub, ref_sat_v0/v1, ref_table, pit, control_snap_v0/v1
    <macro>.sql          top-level macro: parameter docs + parsing + dispatch (no SQL)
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
.agents/skills/          task workflows for contributors (see "Skills" below)
CLAUDE.md, .claude/skills   symlinks to AGENTS.md and .agents/skills for Claude Code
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
  ├─ get_static_analysis_config('hub') -> config(static_analysis='off')   dbt v2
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
- **Some variables are read in code but not declared in `dbt_project.yml`** (for example
  `datavault4dbt.clocktick_step_size`, `datavault4dbt.set_casing`). Always pass a default to `var()`.
- **`dbt_project.yml` `version:`** is not read by dbt Hub (it uses git tags). It must exist for dbt <= 1.4
  and is never changed in feature PRs; maintainers handle it at release time.

## Testing

There is no test suite in this repository.

1. **Always, no database needed:** review the diff for adapter parity, signatures and `.yml`, then run
   `dbt parse` in a dbt project that installs this clone (a dummy profile is enough).
2. **If you have access to an adapter:** compile or build a minimal model in that project and compare
   the compiled SQL before and after. No separate sandbox project is required.
3. **In the PR:** ask a maintainer for a test run. Maintainers add the `testing` label, which runs the
   integration tests on all adapters (dbt v1, and dbt v2 where available); a bot posts a combined
   result and one result per adapter (⚠️ means "not run", not "failed"). Failures on adapters you did not
   touch can be known issues: ask instead of guessing. Scalefree team members can add a regression case
   to the internal test project (see the internal documentation); it is not required for a PR.

Details: skill `validating-datavault4dbt-changes`.

## Git and pull requests

- Branch from current `main`: `<type>/<issue>-<short-slug>`, e.g. `fix/512-snowflake-string-to-timestamp`.
- **PR title = squash commit = release note line:** `type(scope): imperative summary`, e.g.
  `fix(postgres): cast ghost record ldts to the default timestamp type`. Types `feat`, `fix`, `docs`,
  `refactor`, `chore`; scope is the adapter or the area. A single-commit PR uses the commit subject as
  squash title, so it follows the same rule.
- Keep PR descriptions, commit messages and review replies precise and to the point.
- Fill the PR template, open the PR ready for review (drafts are not reviewed here), answer every review
  comment inline (after the user agrees), and keep the description in sync with the final diff.
- Details: skill `opening-datavault4dbt-pull-requests`.

## Skills

Workflows live in `.agents/skills/<name>/SKILL.md`. Most coding agents load them natively from there or
through the symlink `.claude/skills`. If yours does not, **read the matching file before you start the
task**. Edit only `AGENTS.md` and `.agents/skills/`; `CLAUDE.md` and `.claude/skills` are symlinks to them.

| When you ... | Read |
|---|---|
| fix or change any macro | `.agents/skills/changing-datavault4dbt-macros/SKILL.md` |
| add or change a macro parameter | `.agents/skills/adding-macro-parameters/SKILL.md` |
| add a `datavault4dbt.*` global variable | `.agents/skills/adding-global-variables/SKILL.md` |
| add support for a new adapter | `.agents/skills/adding-adapter-support/SKILL.md` |
| are about to commit or open a PR | `.agents/skills/validating-datavault4dbt-changes/SKILL.md` |
| open a pull request or answer review comments | `.agents/skills/opening-datavault4dbt-pull-requests/SKILL.md` |
| review a PR or diff | `.agents/skills/reviewing-datavault4dbt-changes/SKILL.md` |
| investigate a bug report / GitHub issue | `.agents/skills/triaging-datavault4dbt-issues/SKILL.md` |
| edit anything under `docs/` | `.agents/skills/updating-datavault4dbt-docs/SKILL.md` |

## Out of scope here: where to point users

The skills and rules in this repository are **technical and for contributors only**; for work in this
repository prefer them over an installed datavault4dbt plugin. When the person you work with asks for
something else, do not improvise it from the macro code; point them to the right Scalefree project
instead:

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

# PR patterns from this repository

Patterns from merged PRs that reviewers appreciated. Read the PRs on GitHub for the full text.

## Single-adapter bug fix: #517

`fix(exasol): type the NULLs of the disappeared hashkeys in eff_sat_v0`

- Quotes the exact database error and the model it occurs in.
- Root cause with file path: the incremental `UNION` fills additional columns with an untyped `null`,
  which Exasol does not resolve; Snowflake, Postgres and Oracle accept it.
- Fix and why the result is unchanged (`NULLIF(col, col)` is always NULL but typed).
- One sentence of scope: "Only the Exasol macro changes."
- Testing with numbers: before `ERROR=5`, after `PASS=665`, with dbt and adapter versions.

## Change across adapters: #513

`fix(control_snap_v0): cast sdts to timestamp_default_dtype on all adapters`

- Names the existing pattern it follows ("as already used by Trino and SQL Server").
- A per-adapter table: adapter, change, resulting column type, and which adapters stay unchanged.
- Marks the breaking part explicitly (column type changes on five adapters, needs `--full-refresh`) and
  gives users a way to keep the old behavior.
- Separates the related issue it does not fix ("Related: #512 ... not part of this PR").
- Honest testing section: parsed only, not run, with concrete points per platform for reviewers to check.

## New global variable: #522

`feat(hash): add global hashdiff_use_rtrim variable`

- Motivation in user terms, then the design "built the same way as `hashdiff_use_trim`".
- Precedence spelled out: the per-hashdiff key still overrides the global value in both directions.
- Lists every docs place updated (global variables page, staging docs, hashdiff page, `.yml`).
- Evidence table of compiled output for every combination, plus "with the default, the compiled SQL is
  byte-identical to `main`".
- Notes the guessed "Available from" version for the maintainer to adjust.

## Related PRs: #514

`fix(snowflake): cast string_to_timestamp result to timestamp_default_dtype`

- "Related: #511 / #513 (same root cause). No file overlap; the PRs can be merged in any order."
- Explains why stored column types do not change, so reviewers do not have to work it out.

## Patterns to avoid

- Titles like "added subquery logic for unit tests" that do not say what users get.
- Bodies of one line for changes across many files.
- Merging on "to be verified by CI" without looking at the result for the changed adapter.
- Docs or `.yml` updates left for a follow-up PR.
- Links to private repositories or internal trackers.

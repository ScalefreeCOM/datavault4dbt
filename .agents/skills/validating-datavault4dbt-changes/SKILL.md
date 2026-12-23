---
name: validating-datavault4dbt-changes
description: Validates a change to the datavault4dbt package source before commit or PR - parses the Jinja with dbt parse, checks adapter parity, signatures against the macro .yml, yml types valid for dbt v1 and adapter keys with a few git and grep commands, optionally compiles on an available adapter, and walks the golden-rules checklist. Use when working in the datavault4dbt source repository and you are about to commit, push or open a pull request, or after addressing review comments. Not for testing a user's Data Vault models.
metadata:
  author: scalefree
  audience: contributors
---

# Validating a change

Report what you ran and what you could not run; never claim an adapter works without having run it.

## 1. Quick checks

```bash
git fetch origin
git diff --name-only origin/main                         # what changed, including uncommitted edits
git status --short                                       # new, untracked files
git diff --check origin/main                             # trailing whitespace, CRLF
```

- **Adapter parity.** For every changed file `macros/<area>/<adapter>/<file>.sql`, the same file of the
  other adapters is changed too, or the PR says why not: `ls macros/<area>/*/<file>.sql`.
  For variants inside one shared file: `grep -n "macro [a-z]*__<macro>(" macros/ -r`.
- **Signatures.** After a parameter change, every implementation has the same parameters as the
  top-level macro (without `yaml_metadata`), and the dispatch and premium calls pass all of them:
  `grep -rn "macro [a-z]*__<macro>(" macros/` and compare with `macros/<area>/<macro>.sql`.
- **`.yml`.** The `arguments` of the macro's `.yml` match the signature. Types are only `string`, `bool`,
  `integer`, `any`, `relation`, `column`, `list[...]`, `dict[...]`; dbt v1 warns on any other type name
  (`dbt parse` shows `has an invalid type`). For the files you changed,
  `grep -nE "type: ((boolean|dictionary|timestamp|dict|list) *$|.*\|)" <files>` must return nothing.
- **Docs blocks.** Every Jinja example in a `macros/**/*.md` docs block is inside `{% raw %}`.
- **Global variables.** A new adapter-keyed variable has a key for every adapter that reads it (see
  `adding-global-variables`).

## 2. Parse the Jinja (no database needed)

In a dbt project of your own that installs this clone with `packages.yml` -> `- local: <path>`:

```bash
dbt deps && dbt parse
```

It needs the adapter plugin and a profile, but no connection, so a dummy profile is enough. It catches
Jinja syntax errors in all macros, Jinja outside `{% raw %}` in docs blocks, broken `.yml` and missing
docs blocks. It does not check the generated SQL. Do not read or print an existing `profiles.yml`.

## 3. Compile (only if you have access to an adapter)

1. Write the smallest model that exercises the change, and one that uses only defaults.
2. `dbt compile -s <model>` on `main` and on your branch; diff `target/compiled/`. With default settings
   the SQL must be identical unless the change is meant to alter it.
3. If possible, `dbt build` a full refresh and an incremental run.

Without access, say so in the PR. The run on all adapters happens in the PR: ask a maintainer for the
`testing` label.

## 4. Checklist

- [ ] `dbt parse` passes
- [ ] Every adapter with the same logic changed, or the PR says why not
- [ ] Top-level macro, implementations, premium call, dispatch call and `.yml` agree on parameters
- [ ] `docs/` page and macro `.md` updated
- [ ] Defaults unchanged, or the PR has a "Breaking change" section with migration steps
- [ ] Hash output unchanged on every adapter, unless the change is declared as breaking
- [ ] No commented-out code, unused variables, debug output or unrelated reformatting
- [ ] No client data, credentials, internal hostnames or private links

---
name: validating-datavault4dbt-changes
description: Validates a change to the datavault4dbt package source before commit or PR - checks adapter parity, signatures against the macro .yml, Fusion-valid yml types and docs blocks with a few git and grep commands, compiles in a sandbox project, and walks the golden-rules checklist. Use when working in the datavault4dbt source repository and you are about to commit, push or open a pull request, or after addressing review comments. Not for testing a user's Data Vault models.
metadata:
  author: scalefree
  audience: contributors
---

# Validating a change

Report what you ran and what you could not run; never claim an adapter works without having run it.

## 1. Quick checks

```bash
git diff --name-only origin/main...HEAD                  # what changed
git diff --check origin/main...HEAD                      # trailing whitespace, CRLF
```

- **Adapter parity.** For every changed file `macros/<area>/<adapter>/<file>.sql`, the same file of the
  other adapters is changed too, or the PR says why not: `ls macros/<area>/*/<file>.sql`.
  For variants inside one shared file: `grep -n "macro [a-z]*__<macro>(" macros/ -r`.
- **Signatures.** After a parameter change, every implementation has the same parameters as the
  top-level macro (without `yaml_metadata`), and the dispatch and premium calls pass all of them:
  `grep -rn "macro [a-z]*__<macro>(" macros/` and compare with `macros/<area>/<macro>.sql`.
- **`.yml`.** The `arguments` of the macro's `.yml` match the signature. Types are only `string`, `bool`,
  `integer`, `any`, `relation`, `column`, `list[...]`, `dict[...]`:
  `grep -rnE "type: (boolean|dictionary|timestamp|.*\|)" macros/ --include='*.yml'` must return nothing.
- **Docs blocks.** Every Jinja example in a `macros/**/*.md` docs block is inside `{% raw %}`.
- **Global variables.** A new adapter-keyed variable in `dbt_project.yml` has all 12 adapter keys.

## 2. Compile

In a sandbox dbt project that installs this clone with `packages.yml` -> `- local: <path>` (or in the
repository root, where `models/` and `packages.yml` are git-ignored and the profile is `datavault4dbt`):

1. Write the smallest model that exercises the change, and one that uses only defaults.
2. `dbt compile -s <model>` on `main` and on your branch; diff `target/compiled/`.
3. With default settings the SQL must be identical unless the change is meant to alter it.
4. If you can, `dbt build` a full refresh and an incremental run on each changed adapter.

`dbt parse` also catches broken Jinja in macros and docs blocks. Do not read or print `profiles.yml`.

## 3. Checklist

- [ ] Every adapter with the same logic changed, or the PR says why not
- [ ] Top-level macro, implementations, premium call, dispatch call and `.yml` agree on parameters
- [ ] `docs/` page and macro `.md` updated, "Available from vX.Y.Z" for new options
- [ ] Defaults unchanged, or the PR has a "Breaking change" section with migration steps
- [ ] Hash output unchanged on every adapter, unless the change is declared as breaking
- [ ] No commented-out code, unused variables, debug output or unrelated reformatting
- [ ] No client data, credentials, internal hostnames or private links

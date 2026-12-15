---
name: updating-datavault4dbt-docs
description: Edits the datavault4dbt documentation sources in docs/ (published to www.datavault4dbt.com) and the macro .md docs blocks following their conventions - Docusaurus front matter, numeric prefixes that equal sidebar_position, _category_.json, parameter tables, "Available from" notes, relative links and images. Use when working in the datavault4dbt source repository and adding or changing documentation for a macro, parameter, global variable or adapter, or fixing broken links and typos. Not for writing documentation of a user's Data Vault project.
metadata:
  author: scalefree
  audience: contributors
---

# Updating the docs

`docs/` is the source of www.datavault4dbt.com/documentation. `.github/workflows/send_to_docs.yml` copies
it to the website repository on every push to `main` that touches `docs/**` and on every release tag.
Whatever is merged is published; there is no separate review step.

The user-facing agent skills repository links to paths under `docs/`. **Do not rename or move existing
docs files or folders** unless the issue asks for it; if you must, say so in the PR.

## Structure

```
docs/
  01_macro-instructions/         02 staging ... 25 snapshot control
  26_general-usage-notes/        26 fusion ... 32 rsrc_static, 33-41 adapter notes, 40 testing, 41 rehashing
    _category_.json              {"label": "General Usage Notes"}
    29_global-variables/29_global-variables.md
    31_how-to-track-effectivity/img/<image>.avif
```

- Folder and file names: `NN_kebab-case`. The number of a folder is the number of its first page.
- **`sidebar_position` equals the file's numeric prefix.** Numbers run through the whole tree; reuse the
  pattern of the folder you add to.
- A new folder needs `_category_.json` with `{"label": "<Sidebar label>"}`.
- Images go to an `img/` folder next to the page and are linked as `./img/<file>`.

## Page format

```markdown
---
sidebar_position: 6
sidebar_label: Standard Hub
title: Standard Hub
---

# STANDARD HUB

---

Intro paragraph, features list.

### REQUIRED PARAMETERS

| Parameter | Data Type | Required  | Default Value | Explanation |
|-----------|-----------|-----------|---------------|-------------|

### OPTIONAL PARAMETERS

| Parameter | Data Type | Required | Default Value | Explanation |
|-----------|-----------|----------|---------------|-------------|

## EXAMPLE 1

(jinja code block with a yaml_metadata set block)

### DESCRIPTION

- **parameter:** explanation of the example
```

- New parameters and variables end their explanation with "Available from vX.Y.Z" (the next release;
  tell the maintainer in the PR that the number is a guess).
- Global variables: a row in the matching table of `29_global-variables.md`, with per-adapter defaults.
- Links between pages are relative paths to the `.md` file:
  `[rsrc_static Attribute](../../26_general-usage-notes/32_the-rsrc-static-attribute/32_the-rsrc-static-attribute.md)`.
  Links to the website use `https://www.datavault4dbt.com/documentation/<section>/<page>/` (number
  prefixes stripped).
- Example models use neutral names (`stage_account`, `hk_account_h`), call macros as
  `datavault4dbt.<macro>(...)`, and must be valid for the current signature.

## Macro docs blocks (`macros/**/<macro>.md`)

These are dbt docs blocks referenced from the `.yml` (`description: '{{ doc("hub") }}'`). dbt parses
them, so **every Jinja example must be wrapped in `{% raw %}` ... `{% endraw %}`**, or `dbt parse` fails
for every user of the package.

## Verify

```bash
python3 .claude/skills/validating-datavault4dbt-changes/scripts/check_package.py
```

It flags `sidebar_position` mismatches, relative links that do not resolve, and unescaped Jinja in docs
blocks. Re-read the rendered Markdown table syntax (pipes in cells must be escaped as `\|`).

Docs-only PRs use the title `docs(<area>): <summary>`, for example `docs(pit): document mandatory_strategy`.

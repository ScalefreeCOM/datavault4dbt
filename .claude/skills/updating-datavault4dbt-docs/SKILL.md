---
name: updating-datavault4dbt-docs
description: Edits the datavault4dbt documentation sources in docs/ (published to www.datavault4dbt.com) and the macro .md docs blocks following their conventions - Docusaurus front matter, numeric prefixes that equal sidebar_position, _category_.json, parameter tables, "Available from" notes, relative links and images. Use when working in the datavault4dbt source repository and adding or changing documentation for a macro, parameter, global variable or adapter, or fixing broken links and typos. Not for writing documentation of a user's Data Vault project.
metadata:
  author: scalefree
  audience: contributors
---

# Updating the docs

`docs/` is the source of www.datavault4dbt.com/documentation, a versioned Docusaurus 3 site.
`.github/workflows/send_to_docs.yml` copies it to the site on every push to `main` that touches `docs/**`
and on every release tag:

- Merged docs go live right away as the current (unreleased) version. There is no separate docs review.
- A release tag freezes the docs as version `vX.Y`, which is what most users read. That is why new
  options need "Available from vX.Y.Z".
- **The site build fails on a broken link** (relative `.md` links and site links are checked), and pages
  are parsed as MDX. Either error stops the docs deployment after your merge.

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
- **`sidebar_position` equals the file's numeric prefix.** Numbers increase within a section; the same
  number can appear in different folders (`40_sqlserver` and `40_testing-a-data-vault` both exist).
- **Adding a page:** append it at the end of its section with the next free number of that section. Never
  renumber or rename existing files to make room.
- A folder that holds several pages gets a `_category_.json` with `{"label": "<Sidebar label>"}`.
  Single-page folders (each adapter-notes page, `29_global-variables`, ...) have none; follow the siblings.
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
- **Pages are parsed as MDX:** put Jinja, dicts and anything with
  `{`, `}` or `<` inside backticks or code fences, never as plain text (also not in table cells).
- Code fences use `jinja`, `sql` or `yaml`. Long optional examples go into `<details>` blocks, as on the
  reference data pages.
- Warnings that affect existing data (changed hash values, truncation, a needed full refresh or rehash)
  go into a `:::warning` admonition and say what users have to do.
- Example models use neutral names (`stage_account`, `hk_account_h`), call macros as
  `datavault4dbt.<macro>(...)`, and must be valid for the current signature.

## Macro docs blocks (`macros/**/<macro>.md`)

These are dbt docs blocks referenced from the `.yml` (`description: '{{ doc("hub") }}'`). dbt parses
them, so **every Jinja example must be wrapped in `{% raw %}` ... `{% endraw %}`**, or `dbt parse` fails
for every user of the package.

## Verify

- `sidebar_position` equals the file prefix, and every relative link points to an existing file.
- No `{`, `}` or `<` outside backticks, code fences or intended `<details>` blocks.
- Jinja in macro docs blocks is inside `{% raw %}`; `dbt parse` passes.
- Markdown tables render: pipes inside cells are escaped as `\|`.

Docs-only PRs use the title `docs(<area>): <summary>`, for example `docs(pit): document mandatory_strategy`.

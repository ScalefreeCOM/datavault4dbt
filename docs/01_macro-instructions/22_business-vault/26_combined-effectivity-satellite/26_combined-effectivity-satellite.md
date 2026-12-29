---
sidebar_position: 26
sidebar_label: Combined Effectivity Satellite
title: Combined Effectivity Satellite
---

# COMBINED EFFECTIVITY SATELLITE

---

This macro combines two or more [Effectivity Satellites](../../10_satellites/14_effectivity-satellites/14_effectivity-satellites.md) into one. It is used when a hub or link is loaded by multiple sources, and there is one effectivity satellite for each source.

The result has the same structure as an effectivity satellite v0: hashkey, load date, record source and `is_active`. It only contains status changes of the combined timeline.

Features:

- Supports two or more sources.
- Two different rules to combine the effectivity, see below.
- Can be materialized as **view**, **table**, or **incremental**.

### HOW THE EFFECTIVITY IS COMBINED

| inactive_when   | A hashkey is inactive ...                                | A hashkey is active ...                             |
|-----------------|----------------------------------------------------------|-----------------------------------------------------|
| `all` (default) | only while **all** sources have it inactive.             | while at least one source has it active.            |
| `any`           | as soon as **any** source has it inactive.               | while all sources that know it have it active.      |

Example: source A has a link inactive from January 3rd to 6th, source B from January 4th to 8th.

- `all`: the link is inactive from January 4th to 6th.
- `any`: the link is inactive from January 3rd to 8th.

Further rules:

- A source that does not know a hashkey (yet) is ignored. If a hashkey only appears in one source, the timeline of that source is used.
- If `is_active` is NULL, it is treated as inactive.
- The record source is taken from the row that causes the status change. If multiple sources cause it at the same load date, the first one in `source_models` is used.

### INCREMENTAL LOADING

In incremental runs, only hashkeys with new rows in any source are processed. Their complete timeline is recalculated and replaced, because a source that is loaded late can change the combined history. This means that the result is **not insert-only**.

- The macro sets `unique_key` and `incremental_strategy` by itself. Do not set them in the model.
- `lookback_days` defines how late a source may be loaded, relative to the newest row in the combined effectivity satellite. Rows that arrive later than that are only included after a full refresh.
- Run a full refresh after changing `source_models` or `inactive_when`.
- The strategy `delete+insert` is used. For Databricks and Fabric Spark this requires the file format `delta`.
- BigQuery does not support `delete+insert`, so `merge` is used there. If a late source turns an existing row into one without a status change, the row is kept with the correct status. The timeline is still correct, but can contain such redundant rows until the next full refresh.

### REQUIRED PARAMETERS

| Parameters       | Data Type       | Required  | Default Value | Explanation |
|------------------|-----------------|-----------|---------------|-------------|
| source_models    | list of strings | mandatory | –             | Names of the effectivity satellites to combine, at least two. All of them need to use the same column names. |
| tracked_hashkey  | string          | mandatory | –             | Name of the tracked hashkey column. |

### OPTIONAL PARAMETERS

| Parameters       | Data Type | Required | Default Value                 | Explanation |
|------------------|-----------|----------|-------------------------------|-------------|
| inactive_when    | string    | optional | all                           | `all` or `any`. Defines how the effectivity is combined, see above. |
| lookback_days    | integer   | optional | 7                             | Only for incremental models. Number of days a source may be loaded late. |
| src_ldts         | string    | optional | datavault4dbt.ldts_alias      | Name of the ldts column inside the source models. |
| src_rsrc         | string    | optional | datavault4dbt.rsrc_alias      | Name of the rsrc column inside the source models. |
| is_active_alias  | string    | optional | datavault4dbt.is_active_alias | Name of the effectivity column inside the source models and in the result. |

## EXAMPLE 1

```jinja
{{ config(materialized='incremental') }}

{%- set yaml_metadata -%}
source_models:
    - account_contact_crm_es
    - account_contact_erp_es
tracked_hashkey: hk_account_contact_l
{%- endset -%}

{{ datavault4dbt.eff_sat_combined(yaml_metadata=yaml_metadata) }}
```

### DESCRIPTION

With this example, the effectivity of the link between account and contact is combined out of two sources.

- **source_models**:
  - __account_contact_crm_es__, __account_contact_erp_es__: One effectivity satellite v0 for each source of the link.
- **tracked_hashkey**:
  - __hk_account_contact_l__: The link hashkey that is tracked in both effectivity satellites.

## EXAMPLE 2

```jinja
{{ config(materialized='view') }}

{%- set yaml_metadata -%}
source_models:
    - account_contact_crm_es
    - account_contact_erp_es
    - account_contact_shop_es
tracked_hashkey: hk_account_contact_l
inactive_when: any
{%- endset -%}

{{ datavault4dbt.eff_sat_combined(yaml_metadata=yaml_metadata) }}
```

### DESCRIPTION

- **inactive_when**:
  - __any__: The link is inactive as soon as one of the three sources has it inactive.

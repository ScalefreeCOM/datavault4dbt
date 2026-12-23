# Adapter matrix

Adapters: `bigquery`, `databricks`, `exasol`, `fabric`, `fabricspark`, `oracle`, `postgres`, `redshift`,
`snowflake`, `sqlserver`, `synapse`, `trino`. All dispatch calls use the namespace `datavault4dbt`; there
is no `dispatch:` block in `dbt_project.yml`.

Regenerate any row of this file from the code instead of trusting it blindly:

```bash
grep -rhoE "macro +[a-z]+__<macro>\(" macros/ | sort    # which variants exist for <macro>
```

## Public table macros and stage

Every adapter has its own implementation of every public table macro and of `stage`.

| Macro | Where the BigQuery code lives | Fallback for unknown adapters |
|---|---|---|
| hub, link, nh_link, sat_v0, sat_v1, ma_sat_v0, ma_sat_v1, nh_sat, eff_sat_v0, rec_track_sat, ref_hub, ref_sat_v0, ref_sat_v1, ref_table, pit, control_snap_v0, stage | `default__<macro>` in `bigquery/` | yes (`default__`) |
| control_snap_v1 | `bigquery__control_snap_v1` in `bigquery/` | **none** |

## Rehashing

`rehash_single_{hub,link,satellite,ma_satellite,nh_satellite}` and `{hub,link,satellite,ma_satellite,nh_satellite}_update_statement`
have one variant per adapter in `macros/rehashing/single_entities/<adapter>/` and **no `default__`**.
Trino rebuilds the table with CTAS; its `*_update_statement` macros raise an error on purpose.
`custom_alter_relation_add_remove_columns` has variants for all 12 adapters plus `default__`.

## Supporting macros with per-adapter variants

Variants live side by side in one file under `macros/supporting/` (or `macros/hooks/`). An adapter without
its own variant uses `default__`.

| Macro family | Own variants | Uses default__ |
|---|---|---|
| attribute_standardise, concattenated_standardise, multi_active_concattenated_standardise (`hash_standardization.sql`) | all except bigquery | bigquery |
| hash | all except bigquery, snowflake | bigquery, snowflake |
| hash_default_values | snowflake, exasol, redshift, synapse, fabric, databricks, fabricspark, trino, sqlserver | bigquery, postgres, oracle |
| hash_method | snowflake, exasol | all others |
| hash_columns (`macros/staging/hash_columns.sql`) | redshift | all others |
| beginning_of_all_times, end_of_all_times, timestamp_format, timestamp_default_dtype, string_default_dtype, string_to_timestamp, ghost_record_per_datatype, clocktick_unit, subtract_clocktick, clean_up_pit | all except bigquery | bigquery |
| beginning_of_all_times_date, end_of_all_times_date, date_format | all except bigquery, trino | bigquery, trino |
| filter_latest_entries_in_sat, filter_distinct_target_hashkey_in_* (`performance_filter.sql`) | all except bigquery, fabricspark, trino | bigquery, fabricspark, trino |
| process_columns_to_select (`stage_processing_macros.sql`) | fabric, databricks, fabricspark, synapse, sqlserver, trino | others |
| current_timestamp, current_timestamp_in_utc, type_timestamp, max_datetime, limit_rows, concat_ws, escape_column_name | a few adapters each | others |
| hash_input_dtype, first_day_of_week, prefix, multikey, alias, alias_all, as_constant, derive_columns, get_distinct_value | default__ only (read `target.type` where needed) | all |

**The `default__` global-variable readers read the `'bigquery'` key** of adapter-keyed dicts. That is
correct for BigQuery, and silently wrong for an adapter that has no variant of its own.

## Code families

These adapters share code patterns (the code was copied, not inherited through dispatch):

| Family | Members | Visible in the defaults |
|---|---|---|
| Spark | databricks, fabricspark | `STRING` hash and string types, identical `fusion_static_analysis.sql` lists |
| T-SQL | fabric, sqlserver, synapse | `timestamp_format` is the `CONVERT` style `126`, `NANOSECOND` clocktick on sqlserver/synapse |
| Postgres | postgres, redshift | `TIMESTAMPTZ` timestamp type, `VARCHAR` hash input |

Fix one member, then open the same file for the other members and decide explicitly.

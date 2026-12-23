# Package internals

Technical map of the machinery behind the public macros. Read the referenced file before you change
anything in it; this page tells you where to look and what depends on what.

Contents: parameter parsing · source models · incremental loading and high-water marks · hashing ·
ghost records and timestamps · global-variable readers · dbt v2 static analysis · premium package hook · rehashing

## Parameter parsing (`macros/internal/metadata_processing/yaml_metadata_parser.sql`)

`yaml_metadata_parser(name, yaml_metadata, parameter, required, documentation)`:

- parses `yaml_metadata` with `fromyaml` once per parameter
- **the YAML value wins** over an explicitly passed argument (a debug log notes the conflict)
- uses `is_something_or_false`, so `false` and `0` count as set
- a missing required parameter raises `"[<model>] Error: Required parameter '<name>' not defined ..."`
  followed by the `documentation` string, which is why every parameter has a `*_description` text

Afterwards, aliases fall back to global variables with
`replace_standard(param, 'datavault4dbt.<var>', '<hard default>')` (`macros/internal/helpers/replace_standard.sql`).

## Source models (`macros/supporting/source_models.sql`)

`source_model_processing(source_models, set_rsrc_static, parameters, business_keys, reference_keys, foreign_hashkeys, payload)` normalises the
`source_models` argument of hubs, links and satellites (string, list or dict) into a list of dicts and
returns JSON with `source_model_list`, `has_rsrc_static_defined` and `source_models_rsrc_dict`.
Callers parse it with `fromjson`. Its look-ups against `this` are skipped for unit tests, full refreshes and missing relations.

## Incremental loading and high-water marks

Table implementations select new rows only when `is_incremental()`:

- a high-water mark per source on `ldts` (disabled with `disable_hwm`)
- for multi-source entities with `rsrc_static`, the max `ldts` per record source pattern (matched with
  `LIKE`; see `docs/26_general-usage-notes/32_the-rsrc-static-attribute/`)
- `source_model_should_be_selected.sql` implements execution-aware loading
  (`datavault4dbt.multi_source_models__execution_aware_loading`)
- `performance_filter.sql` holds per-adapter filters (`filter_latest_entries_in_sat`,
  `filter_distinct_target_hashkey_in_{hub,link,nh_link,nh_sat}`)

Unit tests on incremental models can make `this` `none` or a string. The `bigquery/` (`default__`) and a
few `snowflake/` implementations raise a helpful error for `none` and use a subquery high-water mark for
strings; the other adapters do not have this guard yet. Add it when you write or change such logic.

## Hashing

```
stage -> hash_columns (macros/staging/hash_columns.sql)
           list value                -> hashkey
           dict with is_hashdiff     -> hashdiff (optional use_trim / use_rtrim)
         -> hash() (macros/supporting/hash.sql)
              resolves trim / rtrim defaults from hashdiff_use_trim / hashdiff_use_rtrim
              (hashkeys always trim, never rtrim), then dispatches:
              hash_method()                 algorithm from datavault4dbt.hash
              hash_default_values()         JSON {hash_alg, unknown_key, error_key}
              attribute_standardise()       per-column template: cast to hash_input_dtype('attribute'),
                                            optional TRIM / UPPER, delimiter collisions replaced by the
                                            *_replacement tokens, wrapped in quote_character
              concattenated_standardise()   JSON {standardise_prefix, standardise_suffix} around the concat
              multi_active_concattenated_standardise()   same, aggregated per multi-active group
```

The templates use placeholders (`[EXPRESSION]`, `[QUOTE]`, `[NULL_PLACEHOLDER_STRING]`,
`[CONCAT_STRING]`, `[ALL_NULL]`) that `hash()` replaces. All-NULL input becomes the zero key.
Adapter differences live in the `<adapter>__` variants in `hash.sql`, `hash_standardization.sql`,
`hash_default_values.sql` and `hash_method.sql`.

Since v2.0.0 the hash standardization is unified, so the same input yields the same hash on every adapter.
A change to one adapter's variant must keep it identical to the others.

**Any change to hashing changes stored hash values** unless it is behind a new option whose default keeps
the old output. Users would have to rehash (`macros/rehashing/`, `docs/26_general-usage-notes/41_rehashing/`).
Treat it as breaking unless you can show byte-identical compiled SQL with default settings.

## Ghost records and timestamps

- `ghost_record_per_datatype(column_name, datatype, ghost_record_type, col_size, alias)` maps a datatype to
  the unknown (`ghost_record_type='unknown'`) or error value: timestamps from
  `beginning_of_all_times()` / `end_of_all_times()`, dates from the `*_date` readers, strings from
  `unknown_value__STRING` / `error_value__STRING`, numerics `-1` / `-2`, hash types the zero / f keys,
  anything else `CAST(NULL AS <type>)`.
- `string_to_timestamp(format, timestamp)` is a one-liner per adapter (`PARSE_TIMESTAMP`, `TO_TIMESTAMP`,
  `CONVERT(..., 126)`, `date_parse`).
- `subtract_clocktick(timestamp_expression)` combines `clocktick_unit()` and `clocktick_step_size()` to compute `ledts`
  in `sat_v1`, `ma_sat_v1`, `ref_sat_v1` and `pit`.

## Global-variable readers

Three patterns exist; pick the one the surrounding code uses:

1. `var('datavault4dbt.x', <default>)` at the call site (always pass the default).
2. `replace_standard(...)` for alias parameters.
3. A dispatched reader macro per variable (`timestamp_format()`, `clocktick_unit()`, ...): every
   `<adapter>__` variant accepts a plain value or an adapter-keyed dict, picks its own key, and warns plus
   falls back to a hard-coded default when the key is missing. Template: `macros/supporting/clocktick_unit.sql`.

## dbt v2 static analysis

dbt v2 is the former dbt Fusion engine (renamed in September 2026); dbt v1 is dbt Core 1.x. Both are
supported. The `static_analysis` config only exists in dbt v2; dbt v1 ignores it.

`get_static_analysis_config(macro_name)` (`macros/supporting/fusion_static_analysis.sql`) returns `'off'`
for listed macro/adapter pairs when `datavault4dbt.enable_static_analysis_overwrite` is true; the top-level macro
then emits `{{ config(static_analysis='off') }}`. `require-dbt-version` allows `<3.0.0` for dbt v2.

## Premium package hook

Every top-level macro calls `datavault4dbt_premium_package.insert_metadata_<entity>(...)` when
`datavault4dbt.use_premium_package` is true. That package is maintained separately by Scalefree; this
repository only has to pass the same arguments as to the dispatch call. Mention any new parameter in the
PR so maintainers can update the premium package.

## Rehashing

`rehash_all_rdv_entities(entity_yaml, drop_old_values)` -> `rehash_<type>s(...)` (multiple_entities) ->
`rehash_single_<type>(...)` dispatched per adapter. Each adapter adds a `<hk>_new` column, fills it with an
`UPDATE ... FROM (SELECT ..., datavault4dbt.hash_columns(...))`, optionally renames old to `_deprecated`
and new to the original name. Trino rebuilds with CTAS. Uses `run_query`, so it only runs on execution.

{%- macro hash(columns=none, alias=none, is_hashdiff=false, multi_active_key=none, main_hashkey_column=none, use_trim=none, rtrim_hashdiff=none) -%}

    {%- if is_hashdiff is none -%}
        {%- set is_hashdiff = false -%}
    {%- endif -%}
    {%- set global_hdiff_rtrim = var('datavault4dbt.hashdiff_use_rtrim', false) -%}

    {%- if rtrim_hashdiff is none -%}
            {%- if is_hashdiff -%}
                {%- set rtrim_hashdiff = global_hdiff_rtrim -%}
            {%- else -%}
                {%- set rtrim_hashdiff = false -%}
            {%- endif -%}
    {%- endif -%}

    {%- set global_hdiff_trim = var('datavault4dbt.hashdiff_use_trim', true) -%}
    {%- set global_hkey_trim = var('datavault4dbt.hashkey_use_trim', true) -%}

    {%- if use_trim is none -%}
            {%- if is_hashdiff -%}
                {%- set use_trim = global_hdiff_trim -%}
            {%- else -%}
                {%- set use_trim = global_hkey_trim -%}
            {%- endif -%}
    {%- endif -%}

    {{- adapter.dispatch('hash', 'datavault4dbt')(columns=columns,
                                             alias=alias,
                                             is_hashdiff=is_hashdiff,
                                             multi_active_key=multi_active_key,
                                             main_hashkey_column=main_hashkey_column,
                                             rtrim_hashdiff=rtrim_hashdiff,
                                             use_trim=use_trim) -}}

{%- endmacro %}


{%- macro default__hash(columns, alias, is_hashdiff, multi_active_key, main_hashkey_column, use_trim, rtrim_hashdiff) -%}

{%- set hash = datavault4dbt.hash_method() -%}
{%- set concat_string = var('datavault4dbt.concat_string', '||') -%}
{%- set quote = var('datavault4dbt.quote_character', '"') -%}
{%- set null_placeholder_string = var('datavault4dbt.null_placeholder_string', '^^') -%}

{%- set hashkey_input_case_sensitive = var('datavault4dbt.hashkey_input_case_sensitive', FALSE) -%}
{%- set hashdiff_input_case_sensitive = var('datavault4dbt.hashdiff_input_case_sensitive', TRUE) -%}

{#- Select hashing algorithm -#}
{%- set hash_dtype = var('datavault4dbt.hash_datatype', 'STRING') -%}
{% if var('datavault4dbt.show_debug_logs', false) %}{{ log('hash type in hash macro: ' ~ hash_dtype, false) }}{% endif %}
{%- set hash_default_values = fromjson(datavault4dbt.hash_default_values(hash_function=hash,hash_datatype=hash_dtype)) -%}
{%- set hash_alg = hash_default_values['hash_alg'] -%}
{%- set unknown_key = hash_default_values['unknown_key'] -%}
{%- set error_key = hash_default_values['error_key'] -%}

{%- set attribute_standardise = datavault4dbt.attribute_standardise(use_trim=use_trim) %}

{#- If single column to hash -#}
{%- if columns is string -%}
    {%- set columns = [columns] -%}
{%- endif -%}

{%- set all_null = [] -%}

{%- if is_hashdiff  and datavault4dbt.is_something(multi_active_key) -%}
    {%- set std_dict = fromjson(datavault4dbt.multi_active_concattenated_standardise(case_sensitive=hashdiff_input_case_sensitive, hash_alg=hash_alg, datatype=hash_dtype, alias=alias, zero_key=unknown_key, multi_active_key=multi_active_key, main_hashkey_column=main_hashkey_column, is_hashdiff=is_hashdiff, rtrim_hashdiff=rtrim_hashdiff)) -%}
{%- elif is_hashdiff -%}
    {%- set std_dict = fromjson(datavault4dbt.concattenated_standardise(case_sensitive=hashdiff_input_case_sensitive, hash_alg=hash_alg, datatype=hash_dtype, alias=alias, zero_key=unknown_key, is_hashdiff=is_hashdiff, rtrim_hashdiff=rtrim_hashdiff)) -%}
{%- else -%}
    {%- set std_dict = fromjson(datavault4dbt.concattenated_standardise(case_sensitive=hashkey_input_case_sensitive, hash_alg=hash_alg, datatype=hash_dtype, alias=alias, zero_key=unknown_key, is_hashdiff=is_hashdiff, rtrim_hashdiff=rtrim_hashdiff)) -%}
{%- endif -%}

    {%- set standardise_prefix = std_dict['standardise_prefix'] -%}
    {%- set standardise_suffix = std_dict['standardise_suffix'] -%}

{{ standardise_prefix }}

{%- for column in columns -%}

    {%- do all_null.append(null_placeholder_string) -%}

    {%- if '.' in column %}
        {% set column_str = column -%}
    {%- else -%}
        {%- set column_str = datavault4dbt.as_constant(column) -%}
    {%- endif -%}

    {{- "\nIFNULL(({}), '{}')".format(attribute_standardise | replace('[EXPRESSION]', column_str) | replace('[QUOTE]', quote) | replace('[NULL_PLACEHOLDER_STRING]', null_placeholder_string) | replace('[CONCAT_STRING]', concat_string), null_placeholder_string) | indent(4) -}}
    {{- ",'{}',".format(concat_string) if not loop.last -}}

    {%- if loop.last -%}

        {{ standardise_suffix | replace('[ALL_NULL]', all_null | join("")) | replace('[NULL_PLACEHOLDER_STRING]', null_placeholder_string) | replace('[CONCAT_STRING]', concat_string) | indent(4) }}

    {%- else -%}

        {%- do all_null.append(concat_string) -%}

    {%- endif -%}

{%- endfor -%}

{%- endmacro -%}

{%- macro exasol__hash(columns, alias, is_hashdiff, multi_active_key, main_hashkey_column, use_trim, rtrim_hashdiff) -%}

    {%- set hash = datavault4dbt.hash_method() -%}
    {%- set concat_string = var('datavault4dbt.concat_string', '||') -%}
    {%- set quote = var('datavault4dbt.quote_character', '"') -%}
    {%- set null_placeholder_string = var('datavault4dbt.null_placeholder_string', '^^') -%}

    {%- set hashkey_input_case_sensitive = var('datavault4dbt.hashkey_input_case_sensitive', FALSE) -%}
    {%- set hashdiff_input_case_sensitive = var('datavault4dbt.hashdiff_input_case_sensitive', TRUE) -%}

    {#- Select hashing algorithm -#}
    {%- set hash_dtype = var('datavault4dbt.hash_datatype', 'HASHTYPE') -%}
    {%- set hash_default_values = fromjson(datavault4dbt.hash_default_values(hash_function=hash,hash_datatype=hash_dtype)) -%}
    {%- set hash_alg = hash_default_values['hash_alg'] -%}
    {%- set unknown_key = hash_default_values['unknown_key'] -%}
    {%- set error_key = hash_default_values['error_key'] -%}

    {%- set attribute_standardise = datavault4dbt.attribute_standardise(use_trim=use_trim) %}

    {#- If single column to hash -#}
    {%- if columns is string -%}
        {%- set columns = [columns] -%}
    {%- endif -%}

    {%- set all_null = [] -%}

    {%- if is_hashdiff  and datavault4dbt.is_something(multi_active_key) -%}
        {%- set std_dict = fromjson(datavault4dbt.multi_active_concattenated_standardise(case_sensitive=hashdiff_input_case_sensitive, hash_alg=hash_alg, datatype=hash_dtype, alias=alias, zero_key=unknown_key, multi_active_key=multi_active_key, main_hashkey_column=main_hashkey_column, is_hashdiff=is_hashdiff, rtrim_hashdiff=rtrim_hashdiff)) -%}
    {%- elif is_hashdiff -%}
        {%- set std_dict = fromjson(datavault4dbt.concattenated_standardise(case_sensitive=hashdiff_input_case_sensitive, hash_alg=hash_alg, datatype=hash_dtype, alias=alias, zero_key=unknown_key, is_hashdiff=is_hashdiff, rtrim_hashdiff=rtrim_hashdiff)) -%}
    {%- else -%}
        {%- set std_dict = fromjson(datavault4dbt.concattenated_standardise(case_sensitive=hashkey_input_case_sensitive, hash_alg=hash_alg, datatype=hash_dtype, alias=alias, zero_key=unknown_key, is_hashdiff=is_hashdiff, rtrim_hashdiff=rtrim_hashdiff)) -%}

    {%- endif -%}

    {%- set standardise_prefix = std_dict['standardise_prefix'] -%}
    {%- set standardise_suffix = std_dict['standardise_suffix'] -%}

    {{" "~ standardise_prefix }}

    {%- for column in columns -%}

        {%- do all_null.append(null_placeholder_string) -%}

        {%- if '.' in column %}
            {% set column_str = column -%}
        {%- else -%}
            {%- set column_str = datavault4dbt.as_constant(column) -%}
        {%- endif -%}

        {{- "\n NULLIF(({}), '{}')".format(attribute_standardise | replace('[EXPRESSION]', column_str) | replace('[QUOTE]', quote) | replace('[NULL_PLACEHOLDER_STRING]', null_placeholder_string) | replace('[CONCAT_STRING]', concat_string), null_placeholder_string) | indent(4) -}}
        {{- ",'{}',".format(concat_string) if not loop.last -}}

        {%- if loop.last -%}

        {{ standardise_suffix | replace('[ALL_NULL]', all_null | join("")) | replace('[NULL_PLACEHOLDER_STRING]', null_placeholder_string) | replace('[CONCAT_STRING]', concat_string) | indent(4) }}

        {%- else -%}

            {%- do all_null.append(concat_string) -%}

        {%- endif -%}

    {%- endfor -%}

{%- endmacro -%}


{%- macro synapse__hash(columns, alias, is_hashdiff, multi_active_key, main_hashkey_column, use_trim, rtrim_hashdiff) -%}

{%- set hash = var('datavault4dbt.hash', 'MD5') -%}
{%- set concat_string = var('datavault4dbt.concat_string', '||') -%}
{%- set quote = var('datavault4dbt.quote_character', '"') -%}
{%- set null_placeholder_string = var('datavault4dbt.null_placeholder_string', '^^') -%}

{%- set hashkey_input_case_sensitive = var('datavault4dbt.hashkey_input_case_sensitive', FALSE) -%}
{%- set hashdiff_input_case_sensitive = var('datavault4dbt.hashdiff_input_case_sensitive', TRUE) -%}

{#- Select hashing algorithm -#}
{%- set hash_dtype = var('datavault4dbt.hash_datatype', 'BINARY(16)') -%}
{% if var('datavault4dbt.show_debug_logs', false) %}{{ log('hash type in hash macro: ' ~ hash_dtype, false) }}{% endif %}
{%- set hash_default_values = fromjson(datavault4dbt.hash_default_values(hash_function=hash,hash_datatype=hash_dtype)) -%}
{%- set hash_alg = hash_default_values['hash_alg'] -%}
{%- set unknown_key = hash_default_values['unknown_key'] -%}
{%- set error_key = hash_default_values['error_key'] -%}

{%- if is_hashdiff -%}
    {%- set attribute_standardise = datavault4dbt.attribute_standardise(hash_type='hashdiff', use_trim=use_trim) %}
{%- else -%}
    {%- set attribute_standardise = datavault4dbt.attribute_standardise(hash_type='hashkey', use_trim=use_trim) %}
{%- endif -%}

{#- If single column to hash -#}
{%- if columns is string -%}
    {%- set columns = [columns] -%}
{%- endif -%}

{%- set all_null = [] -%}

{%- if is_hashdiff  and datavault4dbt.is_something(multi_active_key) -%}
    {%- set std_dict = fromjson(datavault4dbt.multi_active_concattenated_standardise(case_sensitive=hashdiff_input_case_sensitive, hash_alg=hash_alg, datatype=hash_dtype, alias=alias, zero_key=unknown_key, multi_active_key=multi_active_key, main_hashkey_column=main_hashkey_column, is_hashdiff=is_hashdiff, rtrim_hashdiff=rtrim_hashdiff)) -%}
{%- elif is_hashdiff -%}
    {%- set std_dict = fromjson(datavault4dbt.concattenated_standardise(case_sensitive=hashdiff_input_case_sensitive, hash_alg=hash_alg, datatype=hash_dtype, alias=alias, zero_key=unknown_key, is_hashdiff=is_hashdiff, rtrim_hashdiff=rtrim_hashdiff)) -%}
{%- else -%}
    {%- set std_dict = fromjson(datavault4dbt.concattenated_standardise(case_sensitive=hashkey_input_case_sensitive, hash_alg=hash_alg, datatype=hash_dtype, alias=alias, zero_key=unknown_key, is_hashdiff=is_hashdiff, rtrim_hashdiff=rtrim_hashdiff)) -%}
{%- endif -%}

    {%- set standardise_prefix = std_dict['standardise_prefix'] -%}
    {%- set standardise_suffix = std_dict['standardise_suffix'] -%}

{{ standardise_prefix }}

{%- for column in columns -%}

    {%- do all_null.append(null_placeholder_string) -%}

    {%- if '.' in column %}
        {% set column_str = column -%}
    {%- else -%}
        {%- set column_str = datavault4dbt.as_constant(column) -%}
    {%- endif -%}
    {% if var('datavault4dbt.show_debug_logs', false) %}{{ log('attribute_standardise: '~attribute_standardise, false)}}{% endif %}

    {{- "\nISNULL(({}), '{}')".format(attribute_standardise | replace('[EXPRESSION]', column_str) | replace('[QUOTE]', quote) | replace('[NULL_PLACEHOLDER_STRING]', null_placeholder_string) | replace('[CONCAT_STRING]', concat_string), null_placeholder_string) | indent(4) -}}
    {{- ",'{}',".format(concat_string) if not loop.last -}}
    {{- ", ''" if columns|length == 1 -}}

    {%- if loop.last -%}

        {{ standardise_suffix | replace('[ALL_NULL]', all_null | join("")) | replace('[NULL_PLACEHOLDER_STRING]', null_placeholder_string) | replace('[CONCAT_STRING]', concat_string) | indent(4) }}

    {%- else -%}

        {%- do all_null.append(concat_string) -%}

    {%- endif -%}

{%- endfor -%}

{%- endmacro -%}    


{%- macro postgres__hash(columns, alias, is_hashdiff, multi_active_key, main_hashkey_column, use_trim, rtrim_hashdiff) -%}


{%- set hash = var('datavault4dbt.hash', 'MD5') -%}
{%- set concat_string = var('datavault4dbt.concat_string', '||') -%}
{%- set quote = var('datavault4dbt.quote_character', '"') -%}
{%- set null_placeholder_string = var('datavault4dbt.null_placeholder_string', '^^') -%}

{%- set hashkey_input_case_sensitive = var('datavault4dbt.hashkey_input_case_sensitive', FALSE) -%}
{%- set hashdiff_input_case_sensitive = var('datavault4dbt.hashdiff_input_case_sensitive', TRUE) -%}

{#- Select hashing algorithm -#}

{%- set hash_dtype = var('datavault4dbt.hash_datatype', 'VARCHAR') -%}

{% if var('datavault4dbt.show_debug_logs', false) %}{{ log('hash type in hash macro: ' ~ hash_dtype, false) }}{% endif %}
{%- set hash_default_values = fromjson(datavault4dbt.hash_default_values(hash_function=hash,hash_datatype=hash_dtype)) -%}
{%- set hash_alg = hash_default_values['hash_alg'] -%}
{%- set unknown_key = hash_default_values['unknown_key'] -%}
{%- set error_key = hash_default_values['error_key'] -%}

{%- if is_hashdiff -%}
    {%- set attribute_standardise = datavault4dbt.attribute_standardise(hash_type='hashdiff', use_trim=use_trim) %}
{%- else -%}
    {%- set attribute_standardise = datavault4dbt.attribute_standardise(hash_type='hashkey', use_trim=use_trim) %}
{%- endif -%}


{#- If single column to hash -#}
{%- if columns is string -%}
    {%- set columns = [columns] -%}
{%- endif -%}

{%- set all_null = [] -%}

{%- if is_hashdiff  and datavault4dbt.is_something(multi_active_key) -%}
    {%- set std_dict = fromjson(datavault4dbt.multi_active_concattenated_standardise(case_sensitive=hashdiff_input_case_sensitive, hash_alg=hash_alg, datatype=hash_dtype, alias=alias, zero_key=unknown_key, multi_active_key=multi_active_key, main_hashkey_column=main_hashkey_column, is_hashdiff=is_hashdiff, rtrim_hashdiff=rtrim_hashdiff)) -%}
{%- elif is_hashdiff -%}
    {%- set std_dict = fromjson(datavault4dbt.concattenated_standardise(case_sensitive=hashdiff_input_case_sensitive, hash_alg=hash_alg, datatype=hash_dtype, alias=alias, zero_key=unknown_key, is_hashdiff=is_hashdiff, rtrim_hashdiff=rtrim_hashdiff)) -%}
{%- else -%}
    {%- set std_dict = fromjson(datavault4dbt.concattenated_standardise(case_sensitive=hashkey_input_case_sensitive, hash_alg=hash_alg, datatype=hash_dtype, alias=alias, zero_key=unknown_key, is_hashdiff=is_hashdiff, rtrim_hashdiff=rtrim_hashdiff)) -%}
{%- endif -%}

    {%- set standardise_prefix = std_dict['standardise_prefix'] -%}
    {%- set standardise_suffix = std_dict['standardise_suffix'] -%}

{{ standardise_prefix }}

{%- for column in columns -%}

    {%- do all_null.append(null_placeholder_string) -%}

    {%- if '.' in column %}
        {% set column_str = column -%}
    {%- else -%}
        {%- set column_str = datavault4dbt.as_constant(column) -%}
    {%- endif -%}

    {{- "\nCOALESCE(({}), '{}')".format(attribute_standardise | replace('[EXPRESSION]', column_str) | replace('[QUOTE]', quote) | replace('[NULL_PLACEHOLDER_STRING]', null_placeholder_string) | replace('[CONCAT_STRING]', concat_string), null_placeholder_string) | indent(4) -}}
    {{- ",'{}',".format(concat_string) if not loop.last -}}

    {%- if loop.last -%}

        {{ standardise_suffix | replace('[ALL_NULL]', all_null | join("")) | replace('[NULL_PLACEHOLDER_STRING]', null_placeholder_string) | replace('[CONCAT_STRING]', concat_string) | indent(4) }}

    {%- else -%}

        {%- do all_null.append(concat_string) -%}

    {%- endif -%}

{%- endfor -%}

{%- endmacro -%}


{%- macro redshift__hash(columns, alias, is_hashdiff, multi_active_key, main_hashkey_column, use_trim, rtrim_hashdiff) -%}

{%- set hash = var('datavault4dbt.hash', 'MD5') -%}
{%- set concat_string = var('datavault4dbt.concat_string', '||') -%}
{%- set quote = var('datavault4dbt.quote_character', '"') -%}
{%- set null_placeholder_string = var('datavault4dbt.null_placeholder_string', '^^') -%}

{%- set hashkey_input_case_sensitive = var('datavault4dbt.hashkey_input_case_sensitive', FALSE) -%}
{%- set hashdiff_input_case_sensitive = var('datavault4dbt.hashdiff_input_case_sensitive', TRUE) -%}

{#- Select hashing algorithm -#}
{%- set hash_dtype = var('datavault4dbt.hash_datatype', 'VARCHAR(32)') -%}
{% if var('datavault4dbt.show_debug_logs', false) %}{{ log('hash type in hash macro: ' ~ hash_dtype, false) }}{% endif %}
{%- set hash_default_values = fromjson(datavault4dbt.hash_default_values(hash_function=hash,hash_datatype=hash_dtype)) -%}
{%- set hash_alg = hash_default_values['hash_alg'] -%}
{%- set unknown_key = hash_default_values['unknown_key'] -%}
{%- set error_key = hash_default_values['error_key'] -%}

{%- set attribute_standardise = datavault4dbt.attribute_standardise(use_trim=use_trim) %}

{#- If single column to hash -#}
{%- if columns is string -%}
    {%- set columns = [columns] -%}
{%- endif -%}

{%- set all_null = [] -%}

{%- if is_hashdiff  and datavault4dbt.is_something(multi_active_key) -%}
    {%- set std_dict = fromjson(datavault4dbt.multi_active_concattenated_standardise(case_sensitive=hashdiff_input_case_sensitive, hash_alg=hash_alg, datatype=hash_dtype, alias=alias, zero_key=unknown_key, multi_active_key=multi_active_key, main_hashkey_column=main_hashkey_column, is_hashdiff=is_hashdiff, rtrim_hashdiff=rtrim_hashdiff)) -%}
{%- elif is_hashdiff -%}
    {%- set std_dict = fromjson(datavault4dbt.concattenated_standardise(case_sensitive=hashdiff_input_case_sensitive, hash_alg=hash_alg, datatype=hash_dtype, alias=alias, zero_key=unknown_key, is_hashdiff=is_hashdiff, rtrim_hashdiff=rtrim_hashdiff)) -%}
{%- else -%}
    {%- set std_dict = fromjson(datavault4dbt.concattenated_standardise(case_sensitive=hashkey_input_case_sensitive, hash_alg=hash_alg, datatype=hash_dtype, alias=alias, zero_key=unknown_key, is_hashdiff=is_hashdiff, rtrim_hashdiff=rtrim_hashdiff)) -%}
{%- endif -%}

    {%- set standardise_prefix = std_dict['standardise_prefix'] -%}
    {%- set standardise_suffix = std_dict['standardise_suffix'] -%}

{{ standardise_prefix }}

{%- for column in columns -%}

    {%- do all_null.append(null_placeholder_string) -%}

    {%- if '.' in column %}
        {% set column_str = column -%}
    {%- else -%}
        {%- set column_str = datavault4dbt.as_constant(column) -%}
    {%- endif -%}

    {{- "\nCOALESCE({}, '{}')".format(attribute_standardise | replace('[EXPRESSION]', column_str) | replace('[QUOTE]', quote) | replace('[NULL_PLACEHOLDER_STRING]', null_placeholder_string) | replace('[CONCAT_STRING]', concat_string), null_placeholder_string) | indent(4) -}}
    {{- "|| '{}' ||".format(concat_string) if not loop.last -}}


    {%- if loop.last -%}

        {{ standardise_suffix | replace('[ALL_NULL]', all_null | join("")) | replace('[NULL_PLACEHOLDER_STRING]', null_placeholder_string) | replace('[CONCAT_STRING]', concat_string) | indent(4) }}

    {%- else -%}

        {%- do all_null.append(concat_string) -%}

    {%- endif -%}

{%- endfor -%}

{%- endmacro -%}


{%- macro fabric__hash(columns, alias, is_hashdiff, multi_active_key, main_hashkey_column, use_trim, rtrim_hashdiff) -%}

{%- set hash = var('datavault4dbt.hash', 'MD5') -%}
{%- set concat_string = var('datavault4dbt.concat_string', '||') -%}
{%- set quote = var('datavault4dbt.quote_character', '"') -%}
{%- set null_placeholder_string = var('datavault4dbt.null_placeholder_string', '^^') -%}

{%- set hashkey_input_case_sensitive = var('datavault4dbt.hashkey_input_case_sensitive', FALSE) -%}
{%- set hashdiff_input_case_sensitive = var('datavault4dbt.hashdiff_input_case_sensitive', TRUE) -%}

{#- Select hashing algorithm -#}
{%- set hash_dtype = var('datavault4dbt.hash_datatype', 'VARBINARY(16)') -%}
{% if var('datavault4dbt.show_debug_logs', false) %}{{ log('hash type in hash macro: ' ~ hash_dtype, false) }}{% endif %}
{%- set hash_default_values = fromjson(datavault4dbt.hash_default_values(hash_function=hash,hash_datatype=hash_dtype)) -%}
{%- set hash_alg = hash_default_values['hash_alg'] -%}
{%- set unknown_key = hash_default_values['unknown_key'] -%}
{%- set error_key = hash_default_values['error_key'] -%}

{%- if is_hashdiff -%}
    {%- set attribute_standardise = datavault4dbt.attribute_standardise(hash_type='hashdiff',use_trim=use_trim) %}
{%- else -%}
    {%- set attribute_standardise = datavault4dbt.attribute_standardise(hash_type='hashkey',use_trim=use_trim) %}
{%- endif -%}

{% if var('datavault4dbt.show_debug_logs', false) %}{{ log('attribute_standardise: '~attribute_standardise, false)}}{% endif %}

{#- If single column to hash -#}
{%- if columns is string -%}
    {%- set columns = [columns] -%}
{%- endif -%}

{%- set all_null = [] -%}

{%- if is_hashdiff  and datavault4dbt.is_something(multi_active_key) -%}
    {%- set std_dict = fromjson(datavault4dbt.multi_active_concattenated_standardise(case_sensitive=hashdiff_input_case_sensitive, hash_alg=hash_alg, datatype=hash_dtype, alias=alias, zero_key=unknown_key, multi_active_key=multi_active_key, main_hashkey_column=main_hashkey_column, is_hashdiff=is_hashdiff, rtrim_hashdiff=rtrim_hashdiff)) -%}
{%- elif is_hashdiff -%}
    {%- set std_dict = fromjson(datavault4dbt.concattenated_standardise(case_sensitive=hashdiff_input_case_sensitive, hash_alg=hash_alg, datatype=hash_dtype, alias=alias, zero_key=unknown_key, is_hashdiff=is_hashdiff, rtrim_hashdiff=rtrim_hashdiff)) -%}
{%- else -%}
    {%- set std_dict = fromjson(datavault4dbt.concattenated_standardise(case_sensitive=hashkey_input_case_sensitive, hash_alg=hash_alg, datatype=hash_dtype, alias=alias, zero_key=unknown_key, is_hashdiff=is_hashdiff, rtrim_hashdiff=rtrim_hashdiff)) -%}
{%- endif -%}

    {%- set standardise_prefix = std_dict['standardise_prefix'] -%}
    {%- set standardise_suffix = std_dict['standardise_suffix'] -%}

{%- if columns | length == 1 -%}
    {%- set concat_function = 'CONCAT(' -%}
{%- elif columns | length > 1 -%}
    {%- set concat_function = 'CONCAT_WS(\'' ~ concat_string ~ '\', ' -%}
{%- endif -%}

{{ standardise_prefix | replace('[CONCAT_FUNCTION]', concat_function) }}

{%- for column in columns -%}

    {%- do all_null.append(null_placeholder_string) -%}

    {%- if '.' in column %}
        {% set column_str = column -%}
    {%- else -%}
        {%- set column_str = datavault4dbt.as_constant(column) -%}
    {%- endif -%}

    {{- "\nISNULL(({}), '{}')".format(attribute_standardise | replace('[EXPRESSION]', column_str) | replace('[QUOTE]', quote) | replace('[NULL_PLACEHOLDER_STRING]', null_placeholder_string) | replace('[CONCAT_STRING]', concat_string), null_placeholder_string) | indent(4) -}}
    {{- ", " if not loop.last -}}
    {{- ", ''" if columns|length == 1 -}}

    {%- if loop.last -%}

        {{ standardise_suffix | replace('[ALL_NULL]', all_null | join("")) | replace('[NULL_PLACEHOLDER_STRING]', null_placeholder_string) | replace('[CONCAT_STRING]', concat_string) | indent(4) }}

    {%- else -%}

        {%- do all_null.append(concat_string) -%}

    {%- endif -%}

{%- endfor -%}

{%- endmacro -%}


{%- macro databricks__hash(columns, alias, is_hashdiff, multi_active_key, main_hashkey_column, use_trim, rtrim_hashdiff) -%}

{%- set hash = datavault4dbt.hash_method() -%}
{%- set concat_string = var('datavault4dbt.concat_string', '||') -%}
{%- set quote = var('datavault4dbt.quote_character', '"') -%}
{%- set null_placeholder_string = var('datavault4dbt.null_placeholder_string', '^^') -%}

{%- set hashkey_input_case_sensitive = var('datavault4dbt.hashkey_input_case_sensitive', FALSE) -%}
{%- set hashdiff_input_case_sensitive = var('datavault4dbt.hashdiff_input_case_sensitive', TRUE) -%}

{#- Select hashing algorithm -#}
{%- set hash_dtype = var('datavault4dbt.hash_datatype', 'STRING') -%}
{% if var('datavault4dbt.show_debug_logs', false) %}{{ log('hash type in hash macro: ' ~ hash_dtype, false) }}{% endif %}
{%- set hash_default_values = fromjson(datavault4dbt.hash_default_values(hash_function=hash,hash_datatype=hash_dtype)) -%}
{%- set hash_alg = hash_default_values['hash_alg'] -%}
{%- set unknown_key = hash_default_values['unknown_key'] -%}
{%- set error_key = hash_default_values['error_key'] -%}

{%- set attribute_standardise = datavault4dbt.attribute_standardise(use_trim=use_trim) %}


{#- If single column to hash -#}
{%- if columns is string -%}
    {%- set columns = [columns] -%}
{%- endif -%}

{%- set all_null = [] -%}

{%- if is_hashdiff  and datavault4dbt.is_something(multi_active_key) -%}
    {%- set std_dict = fromjson(datavault4dbt.multi_active_concattenated_standardise(case_sensitive=hashdiff_input_case_sensitive, hash_alg=hash_alg, datatype=hash_dtype, alias=alias, zero_key=unknown_key, multi_active_key=multi_active_key, main_hashkey_column=main_hashkey_column, is_hashdiff=is_hashdiff, rtrim_hashdiff=rtrim_hashdiff)) -%}
{%- elif is_hashdiff -%}
    {%- set std_dict = fromjson(datavault4dbt.concattenated_standardise(case_sensitive=hashdiff_input_case_sensitive, hash_alg=hash_alg, datatype=hash_dtype, alias=alias, zero_key=unknown_key, is_hashdiff=is_hashdiff, rtrim_hashdiff=rtrim_hashdiff)) -%}
{%- else -%}
    {%- set std_dict = fromjson(datavault4dbt.concattenated_standardise(case_sensitive=hashkey_input_case_sensitive, hash_alg=hash_alg, datatype=hash_dtype, alias=alias, zero_key=unknown_key, is_hashdiff=is_hashdiff, rtrim_hashdiff=rtrim_hashdiff)) -%}
{%- endif -%}

    {%- set standardise_prefix = std_dict['standardise_prefix'] -%}
    {%- set standardise_suffix = std_dict['standardise_suffix'] -%}

{{ standardise_prefix | replace('[NULL_PLACEHOLDER_STRING]', null_placeholder_string) | replace('[CONCAT_STRING]', concat_string) }}

{%- for column in columns -%}

    {%- do all_null.append(null_placeholder_string) -%}

    {%- if '.' in column %}
        {% set column_str = column -%}
    {%- else -%}
        {%- set column_str = datavault4dbt.as_constant(column) -%}
    {%- endif -%}

    {{- "\nIFNULL(({}), '{}')".format(attribute_standardise | replace('[EXPRESSION]', column_str) | replace('[QUOTE]', quote) | replace('[NULL_PLACEHOLDER_STRING]', null_placeholder_string) | replace('[CONCAT_STRING]', concat_string), null_placeholder_string) | indent(4) -}}
    {{- ",'{}',".format(concat_string) if not loop.last -}}

    {%- if loop.last -%}

        {{ standardise_suffix | replace('[ALL_NULL]', all_null | join("")) | replace('[NULL_PLACEHOLDER_STRING]', null_placeholder_string) | replace('[CONCAT_STRING]', concat_string) | indent(4) }}

    {%- else -%}

        {%- do all_null.append(concat_string) -%}

    {%- endif -%}

{%- endfor -%}

{%- endmacro -%}

{%- macro fabricspark__hash(columns, alias, is_hashdiff, multi_active_key, main_hashkey_column, use_trim, rtrim_hashdiff) -%}

{%- set hash = datavault4dbt.hash_method() -%}
{%- set concat_string = var('datavault4dbt.concat_string', '||') -%}
{%- set quote = var('datavault4dbt.quote_character', '"') -%}
{%- set null_placeholder_string = var('datavault4dbt.null_placeholder_string', '^^') -%}

{%- set hashkey_input_case_sensitive = var('datavault4dbt.hashkey_input_case_sensitive', FALSE) -%}
{%- set hashdiff_input_case_sensitive = var('datavault4dbt.hashdiff_input_case_sensitive', TRUE) -%}

{#- Select hashing algorithm -#}
{%- set hash_dtype = var('datavault4dbt.hash_datatype', 'STRING') -%}
{% if var('datavault4dbt.show_debug_logs', false) %}{{ log('hash type in hash macro: ' ~ hash_dtype, false) }}{% endif %}
{%- set hash_default_values = fromjson(datavault4dbt.hash_default_values(hash_function=hash,hash_datatype=hash_dtype)) -%}
{%- set hash_alg = hash_default_values['hash_alg'] -%}
{%- set unknown_key = hash_default_values['unknown_key'] -%}
{%- set error_key = hash_default_values['error_key'] -%}

{%- set attribute_standardise = datavault4dbt.attribute_standardise(use_trim=use_trim) %}


{#- If single column to hash -#}
{%- if columns is string -%}
    {%- set columns = [columns] -%}
{%- endif -%}

{%- set all_null = [] -%}

{%- if is_hashdiff  and datavault4dbt.is_something(multi_active_key) -%}
    {%- set std_dict = fromjson(datavault4dbt.multi_active_concattenated_standardise(case_sensitive=hashdiff_input_case_sensitive, hash_alg=hash_alg, datatype=hash_dtype, alias=alias, zero_key=unknown_key, multi_active_key=multi_active_key, main_hashkey_column=main_hashkey_column, is_hashdiff=is_hashdiff, rtrim_hashdiff=rtrim_hashdiff)) -%}
{%- elif is_hashdiff -%}
    {%- set std_dict = fromjson(datavault4dbt.concattenated_standardise(case_sensitive=hashdiff_input_case_sensitive, hash_alg=hash_alg, datatype=hash_dtype, alias=alias, zero_key=unknown_key, is_hashdiff=is_hashdiff, rtrim_hashdiff=rtrim_hashdiff)) -%}
{%- else -%}
    {%- set std_dict = fromjson(datavault4dbt.concattenated_standardise(case_sensitive=hashkey_input_case_sensitive, hash_alg=hash_alg, datatype=hash_dtype, alias=alias, zero_key=unknown_key, is_hashdiff=is_hashdiff, rtrim_hashdiff=rtrim_hashdiff)) -%}
{%- endif -%}

    {%- set standardise_prefix = std_dict['standardise_prefix'] -%}
    {%- set standardise_suffix = std_dict['standardise_suffix'] -%}

{{ standardise_prefix | replace('[NULL_PLACEHOLDER_STRING]', null_placeholder_string) | replace('[CONCAT_STRING]', concat_string) }}

{%- for column in columns -%}

    {%- do all_null.append(null_placeholder_string) -%}

    {%- if '.' in column %}
        {% set column_str = column -%}
    {%- else -%}
        {%- set column_str = datavault4dbt.as_constant(column) -%}
    {%- endif -%}

    {{- "\nIFNULL(({}), '{}')".format(attribute_standardise | replace('[EXPRESSION]', column_str) | replace('[QUOTE]', quote) | replace('[NULL_PLACEHOLDER_STRING]', null_placeholder_string) | replace('[CONCAT_STRING]', concat_string), null_placeholder_string) | indent(4) -}}
    {{- ",'{}',".format(concat_string) if not loop.last -}}

    {%- if loop.last -%}

        {{ standardise_suffix | replace('[ALL_NULL]', all_null | join("")) | replace('[NULL_PLACEHOLDER_STRING]', null_placeholder_string) | replace('[CONCAT_STRING]', concat_string) | indent(4) }}

    {%- else -%}

        {%- do all_null.append(concat_string) -%}

    {%- endif -%}

{%- endfor -%}

{%- endmacro -%}


{%- macro oracle__hash(columns, alias, is_hashdiff, multi_active_key, main_hashkey_column, use_trim, rtrim_hashdiff) -%}

{%- set hash = var('datavault4dbt.hash', 'MD5') -%}
{%- set concat_string = var('datavault4dbt.concat_string', '||') -%}
{%- set quote = var('datavault4dbt.quote_character', '"') -%}
{%- set null_placeholder_string = var('datavault4dbt.null_placeholder_string', '^^') -%}

{%- set hashkey_input_case_sensitive = var('datavault4dbt.hashkey_input_case_sensitive', FALSE) -%}
{%- set hashdiff_input_case_sensitive = var('datavault4dbt.hashdiff_input_case_sensitive', TRUE) -%}

{#- Select hashing algorithm -#}
{%- set hash_dtype = var('datavault4dbt.hash_datatype', 'VARCHAR2(40)') -%}
{% if var('datavault4dbt.show_debug_logs', false) %}{{ log('hash type in hash macro: ' ~ hash_dtype, false) }}{% endif %}
{%- set hash_default_values = fromjson(datavault4dbt.hash_default_values(hash_function=hash,hash_datatype=hash_dtype)) -%}
{%- set hash_alg = hash_default_values['hash_alg'] -%}
{%- set unknown_key = hash_default_values['unknown_key'] -%}
{%- set error_key = hash_default_values['error_key'] -%}

{%- set attribute_standardise = datavault4dbt.attribute_standardise(use_trim=use_trim) %}

{#- If single column to hash -#}
{%- if columns is string -%}
    {%- set columns = [columns] -%}
{%- endif -%}

{%- set all_null = [] -%}

{%- if is_hashdiff  and datavault4dbt.is_something(multi_active_key) -%}
    {%- set std_dict = fromjson(datavault4dbt.multi_active_concattenated_standardise(case_sensitive=hashdiff_input_case_sensitive, hash_alg=hash_alg, datatype=hash_dtype, alias=alias, zero_key=unknown_key, multi_active_key=multi_active_key, main_hashkey_column=main_hashkey_column, is_hashdiff=is_hashdiff, rtrim_hashdiff=rtrim_hashdiff)) -%}
{%- elif is_hashdiff -%}
    {%- set std_dict = fromjson(datavault4dbt.concattenated_standardise(case_sensitive=hashdiff_input_case_sensitive, hash_alg=hash_alg, datatype=hash_dtype, alias=alias, zero_key=unknown_key, is_hashdiff=is_hashdiff, rtrim_hashdiff=rtrim_hashdiff)) -%}
{%- else -%}
    {%- set std_dict = fromjson(datavault4dbt.concattenated_standardise(case_sensitive=hashkey_input_case_sensitive, hash_alg=hash_alg, datatype=hash_dtype, alias=alias, zero_key=unknown_key, is_hashdiff=is_hashdiff, rtrim_hashdiff=rtrim_hashdiff)) -%}
{%- endif -%}

    {%- set standardise_prefix = std_dict['standardise_prefix'] -%}
    {%- set standardise_suffix = std_dict['standardise_suffix'] -%}

{{ standardise_prefix }}

{%- for column in columns -%}

    {%- do all_null.append(null_placeholder_string) -%}

    {%- if '.' in column %}
        {% set column_str = column -%}
    {%- else -%}
        {%- set column_str = datavault4dbt.as_constant(column) -%}
    {%- endif -%}

    {{- "\nNVL(({}), '{}')".format(attribute_standardise | replace('[EXPRESSION]', column_str) | replace('[QUOTE]', quote) | replace('[NULL_PLACEHOLDER_STRING]', null_placeholder_string) | replace('[CONCAT_STRING]', concat_string), null_placeholder_string) | indent(4) -}}
    {{- "|| '{}' ||".format(concat_string) if not loop.last -}}


    {%- if loop.last -%}

        {{ standardise_suffix | replace('[ALL_NULL]', all_null | join("")) | replace('[NULL_PLACEHOLDER_STRING]', null_placeholder_string) | replace('[CONCAT_STRING]', concat_string) | indent(4) }}

    {%- else -%}

        {%- do all_null.append(concat_string) -%}

    {%- endif -%}

{%- endfor -%}

{%- endmacro -%}

{%- macro trino__hash(columns, alias, is_hashdiff, multi_active_key, main_hashkey_column, use_trim, rtrim_hashdiff) -%}
    {%- set hash = var('datavault4dbt.hash', 'MD5') -%}
    {%- set concat_string = var('datavault4dbt.concat_string', '||') -%}
    {%- set quote = var('datavault4dbt.quote_character', '"') -%}
    {%- set null_placeholder_string = var('datavault4dbt.null_placeholder_string', '^^') -%}

    {%- set hashkey_input_case_sensitive = var('datavault4dbt.hashkey_input_case_sensitive', FALSE) -%}
    {%- set hashdiff_input_case_sensitive = var('datavault4dbt.hashdiff_input_case_sensitive', TRUE) -%}

    {#- Select hashing algorithm -#}
    {%- set hash_dtype = var('datavault4dbt.hash_datatype', 'VARCHAR(32)') -%}
    {%- set hash_default_values = fromjson(datavault4dbt.hash_default_values(hash_function=hash,hash_datatype=hash_dtype)) -%}
    {%- set hash_alg = hash_default_values['hash_alg'] -%}
    {%- set unknown_key = hash_default_values['unknown_key'] -%}
    {%- set error_key = hash_default_values['error_key'] -%}

    {%- set attribute_standardise = datavault4dbt.attribute_standardise(use_trim=use_trim) %}

    {#- If single column to hash -#}
    {%- if columns is string -%}
        {%- set columns = [columns] -%}
    {%- endif -%}

    {%- set all_null = [] -%}

    {%- if is_hashdiff  and datavault4dbt.is_something(multi_active_key) -%}
        {%- set std_dict = fromjson(datavault4dbt.multi_active_concattenated_standardise(case_sensitive=hashdiff_input_case_sensitive, hash_alg=hash_alg, datatype=hash_dtype, alias=alias, zero_key=unknown_key, multi_active_key=multi_active_key, main_hashkey_column=main_hashkey_column, is_hashdiff=is_hashdiff, rtrim_hashdiff=rtrim_hashdiff)) -%}
    {%- elif is_hashdiff -%}
        {%- set std_dict = fromjson(datavault4dbt.concattenated_standardise(case_sensitive=hashdiff_input_case_sensitive, hash_alg=hash_alg, datatype=hash_dtype, alias=alias, zero_key=unknown_key, is_hashdiff=is_hashdiff, rtrim_hashdiff=rtrim_hashdiff)) -%}
    {%- else -%}
        {%- set std_dict = fromjson(datavault4dbt.concattenated_standardise(case_sensitive=hashkey_input_case_sensitive, hash_alg=hash_alg, datatype=hash_dtype, alias=alias, zero_key=unknown_key, is_hashdiff=is_hashdiff, rtrim_hashdiff=rtrim_hashdiff)) -%}
    {%- endif -%}

    {%- set standardise_prefix = std_dict['standardise_prefix'] -%}
    {%- set standardise_suffix = std_dict['standardise_suffix'] -%}

{%- if columns | length == 1 -%}
    {%- set concat_function = 'CONCAT(' -%}
{%- elif columns | length > 1 -%}
    {%- set concat_function = 'CONCAT_WS(\'' ~ concat_string ~ '\', ' -%}
{%- endif -%}

    {{ standardise_prefix | replace('CONCAT(', concat_function) }}

    {%- for column in columns -%}
        {%- do all_null.append(null_placeholder_string) -%}
        {%- if '.' in column %}
            {% set column_str = column -%}
        {%- else -%}
            {%- set column_str = datavault4dbt.as_constant(column) -%}
        {%- endif -%}
        {{- "\nCOALESCE({}, '{}')".format(attribute_standardise | replace('[EXPRESSION]', column_str) | replace('[QUOTE]', quote) | replace('[NULL_PLACEHOLDER_STRING]', null_placeholder_string) | replace('[CONCAT_STRING]', concat_string), null_placeholder_string) | indent(4) -}}
        {{- ", " if not loop.last -}}
        {{- ", ''" if columns|length == 1 -}}

        {%- if loop.last -%}
            {{ standardise_suffix | replace('[ALL_NULL]', all_null | join("")) | replace('[NULL_PLACEHOLDER_STRING]', null_placeholder_string) | replace('[CONCAT_STRING]', concat_string) | indent(4) }}
        {%- else -%}
            {%- do all_null.append(concat_string) -%}
        {%- endif -%}
    {%- endfor -%}

{%- endmacro -%}

{%- macro sqlserver__hash(columns, alias, is_hashdiff, multi_active_key, main_hashkey_column, use_trim, rtrim_hashdiff) -%}

{%- set hash = var('datavault4dbt.hash', 'MD5') -%}
{%- set concat_string = var('datavault4dbt.concat_string', '||') -%}
{%- set quote = var('datavault4dbt.quote_character', '"') -%}
{%- set null_placeholder_string = var('datavault4dbt.null_placeholder_string', '^^') -%}

{%- set hashkey_input_case_sensitive = var('datavault4dbt.hashkey_input_case_sensitive', FALSE) -%}
{%- set hashdiff_input_case_sensitive = var('datavault4dbt.hashdiff_input_case_sensitive', TRUE) -%}

{#- Select hashing algorithm -#}
{%- set hash_dtype = var('datavault4dbt.hash_datatype', 'VARBINARY(16)') -%}
{% if var('datavault4dbt.show_debug_logs', false) %}{{ log('hash type in hash macro: ' ~ hash_dtype, false) }}{% endif %}
{%- set hash_default_values = fromjson(datavault4dbt.hash_default_values(hash_function=hash,hash_datatype=hash_dtype)) -%}
{%- set hash_alg = hash_default_values['hash_alg'] -%}
{%- set unknown_key = hash_default_values['unknown_key'] -%}
{%- set error_key = hash_default_values['error_key'] -%}

{%- if is_hashdiff -%}
    {%- set attribute_standardise = datavault4dbt.attribute_standardise(hash_type='hashdiff', use_trim=use_trim) %}
{%- else -%}
    {%- set attribute_standardise = datavault4dbt.attribute_standardise(hash_type='hashkey', use_trim=use_trim) %}
{%- endif -%}

{% if var('datavault4dbt.show_debug_logs', false) %}{{ log('attribute_standardise: '~attribute_standardise, false)}}{% endif %}

{#- If single column to hash -#}
{%- if columns is string -%}
    {%- set columns = [columns] -%}
{%- endif -%}

{%- set all_null = [] -%}

{%- if is_hashdiff and datavault4dbt.is_something(multi_active_key) -%}
    {%- set std_dict = fromjson(datavault4dbt.multi_active_concattenated_standardise(case_sensitive=hashdiff_input_case_sensitive, hash_alg=hash_alg, datatype=hash_dtype, alias=alias, zero_key=unknown_key, multi_active_key=multi_active_key, main_hashkey_column=main_hashkey_column, is_hashdiff=is_hashdiff, rtrim_hashdiff=rtrim_hashdiff)) -%}
{%- elif is_hashdiff -%}
    {%- set std_dict = fromjson(datavault4dbt.concattenated_standardise(case_sensitive=hashdiff_input_case_sensitive, hash_alg=hash_alg, datatype=hash_dtype, alias=alias, zero_key=unknown_key, is_hashdiff=is_hashdiff, rtrim_hashdiff=rtrim_hashdiff)) -%}
{%- else -%}
    {%- set std_dict = fromjson(datavault4dbt.concattenated_standardise(case_sensitive=hashkey_input_case_sensitive, hash_alg=hash_alg, datatype=hash_dtype, alias=alias, zero_key=unknown_key, is_hashdiff=is_hashdiff, rtrim_hashdiff=rtrim_hashdiff)) -%}
{%- endif -%}

    {%- set standardise_prefix = std_dict['standardise_prefix'] -%}
    {%- set standardise_suffix = std_dict['standardise_suffix'] -%}

{%- if columns | length == 1 -%}
    {%- set concat_function = 'CONCAT(' -%}
{%- elif columns | length > 1 -%}
    {%- set concat_function = 'CONCAT_WS(\'' ~ concat_string ~ '\', ' -%}
{%- endif -%}

{{ standardise_prefix | replace('[CONCAT_FUNCTION]', concat_function) | replace('[NULL_PLACEHOLDER_STRING]', null_placeholder_string) | replace('[CONCAT_STRING]', concat_string) }}

{%- for column in columns -%}

    {%- do all_null.append(null_placeholder_string) -%}

    {%- if '.' in column %}
        {% set column_str = column -%}
    {%- else -%}
        {%- set column_str = datavault4dbt.as_constant(column) -%}
    {%- endif -%}

    {{- "\nISNULL(({}), '{}')".format(attribute_standardise | replace('[EXPRESSION]', column_str) | replace('[QUOTE]', quote) | replace('[NULL_PLACEHOLDER_STRING]', null_placeholder_string) | replace('[CONCAT_STRING]', concat_string), null_placeholder_string) | indent(4) -}}
    {{- ", " if not loop.last -}}
    {{- ", ''" if columns|length == 1 -}}

    {%- if loop.last -%}

        {{ standardise_suffix | replace('[ALL_NULL]', all_null | join("")) | replace('[NULL_PLACEHOLDER_STRING]', null_placeholder_string) | replace('[CONCAT_STRING]', concat_string) | indent(4) }}

    {%- else -%}

        {%- do all_null.append(concat_string) -%}

    {%- endif -%}

{%- endfor -%}

{%- endmacro -%}
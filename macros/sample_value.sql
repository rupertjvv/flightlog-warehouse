{#
sample_value.sql - Finds and types one sample field across decoded CSV headers.

The raw table grows as new log headers arrive, so only existing columns can
appear in the compiled SQL. A warehouse can hold several header formats at
once, which means the fallback has to happen for each row.

 - sample_value() chooses the first non-blank alias and casts it

Author: Rupert
#}

{# Rupert - Created function, coalesces the existing aliases before converting their text #}
{% macro sample_value(columns, aliases, data_type) -%}
    {%- set values = [] -%}
    {%- for alias in aliases -%}
        {%- for column in columns -%}
            {%- if column.name | lower | replace(' ', '') == alias | lower | replace(' ', '') -%}
                {# tabs and newlines are blank readings too, so strip all surrounding whitespace #}
                {%- do values.append("nullif(regexp_replace(" ~ adapter.quote(column.name)
                                     ~ ", '^\\s+|\\s+$', '', 'g'), '')") -%}
            {%- endif -%}
        {%- endfor -%}
    {%- endfor -%}
    {%- if values -%}
        cast(coalesce({{ values | join(', ') }}) as {{ data_type }})
    {%- else -%}
        cast(null as {{ data_type }})
    {%- endif -%}
{%- endmacro %}

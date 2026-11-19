{#
generate_schema_name.sql - Puts each model layer in a schema named after it.

By default dbt joins a custom schema onto the target's, which would put the
marts in staging_marts. This warehouse has a single target, so the layer name
on its own reads better in a query.

 - generate_schema_name() uses a model's custom schema as given, or the target's

Author: Rupert
#}

{# Rupert - Created function, uses the custom schema name without the target prefix #}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}

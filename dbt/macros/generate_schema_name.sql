{#- Use the folder schema as-is (staging, marts, ...) instead of prefixing it with the
    target schema. Keeps relation names stable across environments. -#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ (custom_schema_name or target.schema) | trim }}
{%- endmacro %}

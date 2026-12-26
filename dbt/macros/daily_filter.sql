{# Limit a staging model to the day being rebuilt. #}
{% macro daily_filter() %}
    {% if is_incremental() and var('dt') %}
        where dt = '{{ var("dt") }}'
    {% endif %}
{% endmacro %}

{% macro pacific_date(column) -%}
    cast(timezone('America/Los_Angeles', {{ column }}) as date)
{%- endmacro %}

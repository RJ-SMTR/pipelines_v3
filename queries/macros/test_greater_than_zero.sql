{% test greater_than_zero(model, column_name) %}
    {{ config(meta={"quality_dimension": "validity"}) }}

    select *
    from {{ model }}
    where {{ column_name }} <= 0

{% endtest %}

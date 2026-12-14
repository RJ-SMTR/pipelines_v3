{{
    config(
        meta={"quality_dimension": "consistency"},
        description="Toda data do calendario tem viagens em viagem_validacao, com tipo_dia e feed_start_date iguais aos do calendario.",
    )
}}

{% set data_filter %}
    data between date('{{ var("date_range_start") }}') and date(
        '{{ var("date_range_end") }}'
    )
{% endset %}

with
    viagens as (
        select data, tipo_dia, feed_start_date, count(*) as quantidade_viagens
        from {{ ref("viagem_validacao") }}
        where {{ data_filter }}
        group by all
    ),
    calendario as (
        select data, tipo_dia, feed_start_date, true as indicador_calendario
        from {{ ref("calendario") }}
        where
            {{ data_filter }} and data >= date("{{ var('DATA_SUBSIDIO_V25_INICIO') }}")
    )
select
    data,
    v.tipo_dia,
    c.tipo_dia as tipo_dia_calendario,
    v.feed_start_date,
    c.feed_start_date as feed_start_date_calendario,
    v.quantidade_viagens
from viagens as v
full outer join calendario as c using (data)
where
    v.quantidade_viagens is null
    or c.indicador_calendario is null
    or v.tipo_dia is distinct from c.tipo_dia
    or v.feed_start_date is distinct from c.feed_start_date

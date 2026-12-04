{{
    config(
        description="O tipo_dia e o feed_start_date das viagens em viagem_validacao correspondem ao calendario de cada data."
    )
}}

with
    viagens as (
        select data, tipo_dia, feed_start_date, count(*) as quantidade_viagens
        from {{ ref("viagem_validacao") }}
        where
            data between date('{{ var("date_range_start") }}') and date(
                '{{ var("date_range_end") }}'
            )
        group by all
    ),
    calendario as (
        select data, tipo_dia, feed_start_date
        from {{ ref("calendario") }}
        where
            data between date('{{ var("date_range_start") }}') and date(
                '{{ var("date_range_end") }}'
            )
    )
select
    data,
    v.tipo_dia,
    c.tipo_dia as tipo_dia_calendario,
    v.feed_start_date,
    c.feed_start_date as feed_start_date_calendario,
    v.quantidade_viagens
from viagens as v
left join calendario as c using (data)
where
    v.tipo_dia is distinct from c.tipo_dia
    or v.feed_start_date is distinct from c.feed_start_date

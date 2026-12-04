{{
    config(
        description="O feed_start_date, tipo_dia, subtipo_dia e tipo_os do calendario correspondem ao calendário manual em cada data."
    )
}}

with
    calendario as (
        select data, feed_start_date, tipo_dia, subtipo_dia, tipo_os
        from {{ ref("calendario") }}
        where
            data between date('{{ var("date_range_start") }}') and date(
                '{{ var("date_range_end") }}'
            )
    ),
    calendario_manual as (
        select data, feed_start_date, tipo_dia, subtipo_dia, tipo_os
        from {{ ref("aux_calendario_manual") }}
        where
            data between date('{{ var("date_range_start") }}') and date(
                '{{ var("date_range_end") }}'
            )
    )
select
    data,
    c.feed_start_date,
    m.feed_start_date as feed_start_date_manual,
    c.tipo_dia,
    m.tipo_dia as tipo_dia_manual,
    c.subtipo_dia,
    m.subtipo_dia as subtipo_dia_manual,
    c.tipo_os,
    m.tipo_os as tipo_os_manual
from calendario as c
left join calendario_manual as m using (data)
/* Campos nulos no calendário manual são preenchidos pelo GTFS e não são comparados, exceto tipo_os, cujo padrão é 'Regular' */
where
    (m.feed_start_date is not null and c.feed_start_date != m.feed_start_date)
    or (m.tipo_dia is not null and c.tipo_dia is distinct from m.tipo_dia)
    or (m.subtipo_dia is not null and c.subtipo_dia is distinct from m.subtipo_dia)
    or c.tipo_os is distinct from ifnull(m.tipo_os, 'Regular')

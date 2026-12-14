{{
    config(
        meta={"quality_dimension": "consistency"},
        description="O tipo_dia, subtipo_dia e tipo_os do calendario correspondem à última captura da planilha do calendário manual em cada data.",
    )
}}

{% set data_filter %}
    data between greatest(
        date('{{ var("date_range_start") }}'),
        date('{{ var("data_inicio_calendario_sheets") }}')
    ) and date('{{ var("date_range_end") }}')
{% endset %}

with
    calendario as (
        select data, tipo_dia, subtipo_dia, tipo_os, true as indicador_calendario
        from {{ ref("calendario") }}
        where {{ data_filter }}
    ),
    /* Lê a planilha direto do source, pois alterações em datas passadas são capturadas sem rematerializar o aux_calendario_manual */
    calendario_manual as (
        select
            safe_cast(dia as date) as data,
            nullif(trim(json_value(content, '$.tipo_dia')), '') as tipo_dia,
            nullif(trim(json_value(content, '$.subtipo_dia')), '') as subtipo_dia,
            nullif(trim(json_value(content, '$.tipo_os')), '') as tipo_os,
            true as indicador_calendario_manual
        from {{ source("source_smtr", "calendario_manual") }}
        qualify
            row_number() over (
                partition by safe_cast(dia as date) order by timestamp_captura desc
            )
            = 1
    )
select
    data,
    c.tipo_dia,
    m.tipo_dia as tipo_dia_manual,
    c.subtipo_dia,
    m.subtipo_dia as subtipo_dia_manual,
    c.tipo_os,
    m.tipo_os as tipo_os_manual,
    c.indicador_calendario is null as indicador_ausencia_calendario
from calendario as c
full outer join calendario_manual as m using (data)
/* Campos nulos na planilha são preenchidos pelo GTFS e não são comparados, exceto tipo_os, cujo padrão é 'Regular' */
where
    {{ data_filter }}
    and (
        c.indicador_calendario is null
        or (m.tipo_dia is not null and c.tipo_dia is distinct from m.tipo_dia)
        or (m.subtipo_dia is not null and c.subtipo_dia is distinct from m.subtipo_dia)
        or c.tipo_os is distinct from ifnull(m.tipo_os, 'Regular')
    )

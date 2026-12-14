{{
    config(
        meta={"quality_dimension": "consistency"},
        description="O shape de uma viagem planejada não pode aparecer também entre os seus trajetos alternativos no mesmo feed.",
        severity="error",
    )
}}

select
    v.feed_start_date,
    v.sistema,
    v.tipo_os,
    v.servico,
    v.sentido,
    v.shape_id,
    a.trip_id as trip_id_alternativo,
    a.evento,
    count(distinct v.trip_id) as quantidade_trips_regulares
from {{ ref("viagem_planejada_planejamento") }} as v
cross join unnest(v.trajetos_alternativos) as a
where
    v.feed_start_date = date('{{ var("data_versao_gtfs") }}')
    and v.shape_id = a.shape_id
group by all

{{
    config(
        description="Todos os serviços com viagens no GTFS ativas na data, conforme o calendário, possuem planejamento em `servico_planejado_faixa_horaria`, inclusive os do sistema RIO."
    )
}}

with
    /* Tabela testada */
    servicos_planejados as (
        select distinct data, feed_start_date, servico
        from {{ ref("servico_planejado_faixa_horaria") }}
        where
            data between date('{{ var("date_range_start") }}') and date(
                '{{ var("date_range_end") }}'
            )
    ),
    calendario as (
        select data, feed_start_date, tipo_dia, tipo_os, service_ids
        from {{ ref("calendario") }}
        where
            data between date('{{ var("date_range_start") }}') and date(
                '{{ var("date_range_end") }}'
            )
            /* Antes da V26, a tabela não continha todos os sistemas */
            and data >= date('{{ var("DATA_SUBSIDIO_V26_INICIO") }}')
    ),
    /*
    O tipo_os não entra na associação: uma OS com tipo diferente do calendário
    remove as viagens do planejamento diário e deve ser acusada
    */
    servicos_gtfs as (
        select
            c.data,
            c.feed_start_date,
            c.tipo_dia,
            c.tipo_os as tipo_os_calendario,
            vp.sistema,
            vp.servico,
            string_agg(distinct vp.tipo_os) as tipo_os_viagens,
            count(*) as quantidade_viagens_gtfs
        from calendario c
        join
            {{ ref("viagem_planejada_planejamento") }} vp
            on c.feed_start_date = vp.feed_start_date
            and c.tipo_dia = vp.tipo_dia
            and vp.service_id in unnest(c.service_ids)
        group by all
    )
select g.*
from servicos_gtfs g
left join servicos_planejados p using (data, feed_start_date, servico)
where p.servico is null

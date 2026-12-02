{{
    config(
        description="As partidas e a quilometragem das viagens planejadas do SPPO no GTFS correspondem às da Ordem de Serviço para cada feed_start_date, tipo_dia, tipo_os, servico, sentido e faixa horária."
    )
}}

{% set validar_intervalo = var("flow_name") == "treatment--subsidio-sppo-apuracao" %}
{% set feed_filter %}
    {% if validar_intervalo %}
        feed_start_date in (select feed_start_date from calendario_intervalo)
    {% else %}
        feed_start_date = date('{{ var("data_versao_gtfs") }}')
    {% endif %}
{% endset %}

with
    {% if validar_intervalo %}
        calendario_intervalo as (
            select distinct feed_start_date, tipo_dia, tipo_os
            from {{ ref("calendario") }}
            where
                data between date('{{ var("date_range_start") }}') and date(
                    '{{ var("date_range_end") }}'
                )
        ),
    {% endif %}
    servicos_sppo as (
        select distinct feed_start_date, route_short_name as servico
        from {{ ref("routes_gtfs") }}
        where
            {{ feed_filter }}
            and agency_id in ("22005", "22002", "22004", "22003")
            and route_type = '700'
    ),
    viagens as (
        select
            feed_start_date,
            tipo_dia,
            tipo_os,
            servico,
            sentido,
            horario_partida,
            extensao
        from {{ ref("viagem_planejada_planejamento") }}
        where {{ feed_filter }} and sistema = 'SPPO'
    ),
    ordem_servico as (
        select
            feed_start_date,
            tipo_dia,
            tipo_os,
            servico,
            left(sentido, 1) as sentido,
            faixa_horaria_inicio,
            faixa_horaria_fim,
            partidas,
            quilometragem
        from {{ ref("ordem_servico_faixa_horaria_sentido") }}
        inner join servicos_sppo using (feed_start_date, servico)
    ),
    /* Horários no formato HH:MM:SS permitem comparar como string. Viagens fora de qualquer faixa da OS ficam com faixa nula e aparecem como divergência */
    viagens_faixa as (
        select
            v.feed_start_date,
            v.tipo_dia,
            v.tipo_os,
            v.servico,
            v.sentido,
            o.faixa_horaria_inicio,
            o.faixa_horaria_fim,
            count(*) as partidas,
            sum(v.extensao) as quilometragem
        from viagens as v
        left join
            ordem_servico as o
            on v.feed_start_date = o.feed_start_date
            and v.tipo_dia = o.tipo_dia
            and v.tipo_os = o.tipo_os
            and v.servico = o.servico
            and v.sentido = o.sentido
            and v.horario_partida between o.faixa_horaria_inicio and o.faixa_horaria_fim
        group by all
    ),
    /* Uma coluna booleana por erro catalogado, exposta como booleano (true/false) no select final */
    diagnostico as (
        select
            feed_start_date,
            tipo_dia,
            tipo_os,
            servico,
            sentido,
            faixa_horaria_inicio,
            faixa_horaria_fim,
            v.partidas as partidas_gtfs,
            o.partidas as partidas_ordem_servico,
            v.quilometragem as quilometragem_gtfs,
            o.quilometragem as quilometragem_ordem_servico,
            /* Divergência de partidas entre GTFS e OS (qualquer direção) */
            coalesce(v.partidas, 0)
            != coalesce(o.partidas, 0) as indicador_partidas_divergente,
            /* Divergência de quilometragem acima de 0.1 km */
            abs(coalesce(v.quilometragem, 0) - coalesce(o.quilometragem, 0))
            > 0.1 as indicador_quilometragem_divergente,
            /* GTFS sem partidas numa faixa em que a OS tem serviço */
            v.partidas is null
            and coalesce(o.partidas, 0) > 0 as indicador_ausencia_partidas_gtfs
        from viagens_faixa as v
        full outer join
            ordem_servico as o using (
                feed_start_date,
                tipo_dia,
                tipo_os,
                servico,
                sentido,
                faixa_horaria_inicio,
                faixa_horaria_fim
            )
    )
select
    feed_start_date,
    tipo_dia,
    tipo_os,
    servico,
    sentido,
    faixa_horaria_inicio,
    faixa_horaria_fim,
    partidas_gtfs,
    partidas_ordem_servico,
    quilometragem_gtfs,
    quilometragem_ordem_servico,
    indicador_partidas_divergente,
    indicador_quilometragem_divergente,
    indicador_ausencia_partidas_gtfs
from diagnostico as d
where
    {% if validar_intervalo %}
        exists (
            select 1
            from calendario_intervalo as c
            where
                c.feed_start_date = d.feed_start_date
                and c.tipo_dia is not distinct from d.tipo_dia
                -- O planejamento diário aceita viagens sem OS no tipo de dia do
                -- calendário.
                and (d.tipo_os is null or c.tipo_os = d.tipo_os)
        )
        and
    {% endif %}
    (
        /* OS com partidas e GTFS sem partidas: acusa sempre, inclusive nos casos tolerados abaixo */
        indicador_ausencia_partidas_gtfs
        or (
            (indicador_partidas_divergente or indicador_quilometragem_divergente)
            /* As exceções usam coalesce(..., false) para que tipo_dia/tipo_os nulos não tornem a condição NULL e escondam divergências */
            /* Feed 15/11/2026: OS emitida somente para domingo (demais tipos de dia zerados por definição); valida apenas domingo */
            and not coalesce(
                feed_start_date = '2026-11-15' and tipo_dia != 'Domingo', false
            )
            /* Feeds das eleições: OS sem partidas em Dia Útil, Sábado e Ponto Facultativo */
            and feed_start_date not in ('2026-10-04', '2026-10-25')
            and not coalesce(
                feed_start_date >= '2026-10-19' and tipo_dia = 'Ponto Facultativo',
                false
            )
            /* OS de Verão: exceção aprovada a partir do feed 14/11/2026 solicitada por Matheus Dias Magalhães (16/11/2026, 19:43, grupo Dominio de Planejamento), até nova comunicação para reativar */
            and not coalesce(
                feed_start_date >= '2026-11-14' and tipo_os = 'Verão', false
            )
        )
    )

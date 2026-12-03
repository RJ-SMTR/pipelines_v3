{{
    config(
        description="As partidas e a quilometragem das viagens planejadas do SPPO no GTFS correspondem às da Ordem de Serviço para cada feed_start_date, tipo_dia, tipo_os, servico, sentido e faixa horária."
    )
}}

{% set is_subsidio_pretest = var("flow_name") == "treatment--subsidio-sppo-apuracao" %}

{% if is_subsidio_pretest %}
    {% set calendario = ref("calendario") %}
    {% set gtfs_feeds = [] %}
    {% if execute %}
        {% set gtfs_feeds_query %}
            select distinct concat("'", feed_start_date, "'") as feed_start_date
            from {{ calendario }}
            where
                data between date('{{ var("date_range_start") }}') and date(
                    '{{ var("date_range_end") }}'
                )
        {% endset %}
        {% set gtfs_feeds = run_query(gtfs_feeds_query).columns[0].values() %}
    {% endif %}
    {% set feed_filter %}
        {% if gtfs_feeds | length > 0 %}
            feed_start_date in ({{ gtfs_feeds | join(", ") }})
        {% else %} false
        {% endif %}
    {% endset %}
{% else %}
    {% set feed_filter %}
        feed_start_date = date('{{ var("data_versao_gtfs") }}')
    {% endset %}
{% endif %}

with
    /* Universo SPPO pela classificação canônica de aux_trips (mesma regra usada no lado planejado via viagem_planejada.sistema). Restringe a OS a serviços SPPO, evitando falsos positivos de serviços do sistema RIO presentes na Ordem de Serviço mas ausentes do GTFS do subsídio */
    servicos_sppo as (
        select distinct feed_start_date, servico
        from {{ ref("aux_trips") }}
        where {{ feed_filter }} and sistema = 'SPPO'
    ),
    {% if is_subsidio_pretest %}
        /* No pré-teste da apuração, restringe a validação às combinações (feed, tipo_dia, tipo_os) efetivamente vigentes no calendário da janela. O feed GTFS é copiado de um feed anterior e editado, então carrega tipo_dia/tipo_os que não valiam no período; sem este recorte, essas entradas herdadas viram falsos positivos */
        calendario_vigente as (
            select distinct feed_start_date, tipo_dia, tipo_os
            from {{ ref("calendario") }}
            where
                data between date('{{ var("date_range_start") }}') and date(
                    '{{ var("date_range_end") }}'
                )
        ),
    {% endif %}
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
        {% if is_subsidio_pretest %}
            inner join calendario_vigente using (feed_start_date, tipo_dia, tipo_os)
        {% endif %}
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
        {% if is_subsidio_pretest %}
            inner join calendario_vigente using (feed_start_date, tipo_dia, tipo_os)
        {% endif %}
        where {{ feed_filter }}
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
from diagnostico
where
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
            feed_start_date >= '2026-10-19' and tipo_dia = 'Ponto Facultativo', false
        )
        /* OS de Verão: exceção aprovada a partir do feed 14/11/2026 solicitada por Matheus Dias Magalhães (16/11/2026, 19:43, grupo Dominio de Planejamento), até nova comunicação para reativar */
        and not coalesce(feed_start_date >= '2026-11-14' and tipo_os = 'Verão', false)
    )

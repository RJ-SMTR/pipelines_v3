{{
    config(
        description="As partidas e a quilometragem das viagens planejadas do SPPO no GTFS correspondem às da Ordem de Serviço para cada feed_start_date, tipo_dia, tipo_os, servico, sentido e faixa horária."
    )
}}

{% set is_subsidio_pretest = var("flow_name") == "treatment--subsidio-sppo-apuracao" %}

{% if is_subsidio_pretest %}
    {% set calendario = ref("calendario") %}
    {% set gtfs_feeds = [] %}
    {% set combinacoes_vigentes = [] %}
    {% if execute %}
        {% set gtfs_feeds_query %}
            select distinct
                concat("'", feed_start_date, "'") as feed_start_date,
                format("(date('%t'), '%s', '%s')", feed_start_date, tipo_dia, tipo_os) as combinacao
            from {{ calendario }}
            where
                data between date('{{ var("date_range_start") }}') and date(
                    '{{ var("date_range_end") }}'
                )
        {% endset %}
        {% set gtfs_feeds_result = run_query(gtfs_feeds_query) %}
        {% set gtfs_feeds = gtfs_feeds_result.columns[0].values() | unique | list %}
        {% set combinacoes_vigentes = gtfs_feeds_result.columns[1].values() %}
    {% endif %}
    {% set feed_filter %}
        {% if gtfs_feeds | length > 0 %}
            feed_start_date in ({{ gtfs_feeds | join(", ") }})
        {% else %} false
        {% endif %}
    {% endset %}
    {% set combinacao_filter %}
        {% if combinacoes_vigentes | length > 0 %}
            (feed_start_date, tipo_dia, tipo_os) in ({{ combinacoes_vigentes | join(", ") }})
        {% else %} false
        {% endif %}
    {% endset %}
{% else %}
    {% set feed_filter %}
        feed_start_date = date('{{ var("data_versao_gtfs") }}')
    {% endset %}
    {% set combinacao_filter %} true {% endset %}
{% endif %}

with
    servicos_nao_sppo as (
        select distinct
            feed_start_date, route_short_name as servico, true as indicador_nao_sppo
        from {{ ref("routes_gtfs") }}
        where {{ feed_filter }} and {{ sistema_gtfs_case() }} is distinct from 'SPPO'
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
        where {{ feed_filter }} and {{ combinacao_filter }} and sistema = 'SPPO'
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
        left join servicos_nao_sppo using (feed_start_date, servico)
        where
            {{ feed_filter }} and {{ combinacao_filter }} and indicador_nao_sppo is null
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
        /* Fim de ano: quando a OS sai com tipo_os de operação especial, o GTFS
           mantém os quatro tipo_dia do feed e as partidas e a quilometragem
           divergem em todos eles (#1006). Nos feeds já publicados esta exceção
           ainda não altera o resultado: o feed de 24/12/2026 traz 'Atípico' nos
           dois lados e suas divergências são de ausência de partidas no GTFS,
           acusada sempre no ramo acima, ou de viagens sem OS, com tipo_os nulo; o
           feed de 25/12/2026 saiu como 'Regular' e 'Verão'. Os nomes de 2025 ficam
           na lista para o caso de os feeds de 31/12 e 01/01, ainda não publicados,
           voltarem ao padrão nominal. A restrição de feed_start_date preserva as OS
           'Atípico' dos feeds eleitorais de outubro. */
        and not coalesce(
            feed_start_date between date('2026-12-19') and date('2027-01-01')
            and tipo_os in ('Atípico', 'Natal', 'Reveillon_31-12', 'Reveillon_01-01'),
            false
        )
    )

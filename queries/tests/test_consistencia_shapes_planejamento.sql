{# O planejamento diário materializa as duas tabelas antes de executar o teste. #}
{{
    config(
        description="Os mesmos shapes regulares e alternativos estão disponíveis no planejamento diário e por faixa horária, por data, feed, sistema, serviço e sentido.",
        enabled=var("flow_name") in ("", "treatment--planejamento-diario"),
    )
}}

{% set filtro %}
    p.data between date("{{ var('date_range_start') }}")
    and date_add(date("{{ var('date_range_end') }}"), interval 2 day)
    and shape.shape_id is not null
{% endset %}

with
    diario as (
        select distinct
            p.data,
            p.feed_start_date,
            p.sistema,
            p.servico,
            p.sentido,
            shape.tipo_shape,
            shape.shape_id
        from {{ ref("viagem_planejada_planejamento_dia") }} p
        cross join
            unnest(
                array_concat(
                    [struct('regular' as tipo_shape, p.shape_id as shape_id)],
                    array(
                        select as struct 'alternativo' as tipo_shape, a.shape_id
                        from unnest(p.trajetos_alternativos) a
                    )
                )
            ) shape
        where {{ filtro }}
    ),
    faixa as (
        select distinct
            p.data,
            p.feed_start_date,
            p.sistema,
            p.servico,
            p.sentido,
            shape.tipo_shape,
            shape.shape_id
        from {{ ref("servico_planejado_faixa_horaria") }} p
        cross join
            unnest(
                array_concat(
                    array(
                        select as struct 'regular' as tipo_shape, t.shape_id
                        from unnest(p.trip_info) t
                    ),
                    array(
                        select as struct 'alternativo' as tipo_shape, a.shape_id
                        from unnest(p.trajetos_alternativos) a
                    )
                )
            ) shape
        where {{ filtro }}
    ),
    faltando_na_faixa as (
        select *
        from diario
        except distinct
        select *
        from faixa
    ),
    faltando_no_diario as (
        select *
        from faixa
        except distinct
        select *
        from diario
    )
select 'faltando_na_faixa' as motivo, *
from faltando_na_faixa
union all
select 'faltando_no_diario' as motivo, *
from faltando_no_diario

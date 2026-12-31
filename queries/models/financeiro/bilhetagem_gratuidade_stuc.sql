{{
    config(
        materialized="incremental",
        partition_by={
            "field": "data_ordem",
            "data_type": "date",
            "granularity": "day",
        },
        incremental_strategy="insert_overwrite",
    )
}}

{% set data_ordem_transacao = ref("data_ordem_transacao") %}

{% if execute %}
    {% if table_exists(this) %}
        {% set columns = (
            list_columns()
            | reject(
                "in",
                ["versao", "datetime_ultima_atualizacao", "id_execucao_dbt"],
            )
            | list
        ) %}
        {% set sha_column %}
            sha256(
            to_json_string(
                struct(
                    {% for c in columns %}
                        cast({{ c }} as string) as `{{ c }}`
                        {% if not loop.last %}, {% endif %}
                    {% endfor %}
                )
            )
        )
        {% endset %}

    {% else %}
        {% set sha_column %}
            cast(null as bytes)
        {% endset %}
    {% endif %}

    {% set datas_transacao_query %}
        with
            dt as (
                select distinct data_transacao
                from {{ data_ordem_transacao }}
                where data_ordem between date("{{ var('date_range_start') }}") and date("{{ var('date_range_end') }}")
            ),
            dt_posterior as (
                select distinct date_add(data_transacao, interval 1 day) as data_transacao
                from dt
            )
        select concat("'",data_transacao,"'")
        from dt
        union distinct
        select concat("'",data_transacao,"'")
        from dt_posterior
    {% endset %}

    {% set datas_transacao = run_query(datas_transacao_query).columns[0].values() %}

{% endif %}

with
    transacao as (
        select
            data,
            id_transacao,
            datetime_transacao,
            datetime_processamento,
            id_cliente,
            tipo_transacao_jae,
            consorcio,
            id_operadora_jae,
            data_ordem,
            id_ordem_pagamento_consorcio_operador_dia,
            cadastro_cliente
        from {{ ref("transacao") }}
        where
            {% if datas_transacao | length > 0 %}
                data in ({{ datas_transacao | join(", ") }})
            {% else %} false
            {% endif %} and lower(tipo_transacao_jae) like "%gratuidade%"
    ),
    transacao_gratuidade_atualizada as (
        select
            t.*,
            prox.id_transacao as prox_id_transacao,
            prox.datetime_transacao as prox_datetime_transacao,
            prox.datetime_processamento as prox_datetime_processamento,
            prox.tipo_transacao_jae as prox_tipo_transacao_jae,
            if(
                prox.tipo_transacao_jae = 'Integração gratuidade',
                'Integração gratuidade',
                t.tipo_transacao_jae
            ) as tipo_transacao_atualizado
        from transacao t
        left join
            transacao prox
            on t.id_cliente = prox.id_cliente
            and prox.datetime_transacao > t.datetime_transacao
            and datetime_diff(prox.datetime_transacao, t.datetime_transacao, minute)
            <= 180
            and date(prox.datetime_processamento - interval 180 minute)
            <= date(t.datetime_processamento)
            and t.cadastro_cliente = 'Cadastrado'
        qualify
            row_number() over (
                partition by t.id_transacao order by prox.datetime_transacao
            )
            = 1
    ),
    datas as (
        select d as data_ordem
        from
            (
                select
                    date("{{ var('date_range_start') }}") as data_ordem_inicial,
                    date("{{ var('date_range_end') }}") as data_ordem_final
            ),
            unnest(generate_date_array(data_ordem_inicial, data_ordem_final)) as d
    ),
    tarifa_van as (
        select
            date(data_inicio_validade + interval 1 day) as data_inicio_validade,
            date(data_fim_validade + interval 1 day) as data_fim_validade,
            tarifa_ida as tarifa
        from {{ ref("servico_operadora") }}
        where consorcio = 'STPL'
    ),
    tarifa_van_data_contagem as (
        select d.data_ordem, t.tarifa, count(1) as quantidade
        from datas d
        join
            tarifa_van t
            on d.data_ordem >= t.data_inicio_validade
            and (d.data_ordem < t.data_fim_validade or t.data_fim_validade is null)
        group by all
    ),
    tarifa_van_data_ordem as (
        select data_ordem, tarifa
        from tarifa_van_data_contagem
        qualify quantidade = max(quantidade) over (partition by data_ordem)
    ),
    transacao_valor_gratuidade as (
        select
            data_ordem,
            t.tipo_transacao_atualizado,
            t.consorcio,
            t.id_operadora_jae,
            t.id_ordem_pagamento_consorcio_operador_dia,
            case
                when
                    row_number() over (
                        partition by
                            data_ordem, t.id_ordem_pagamento_consorcio_operador_dia
                        order by t.datetime_transacao
                    )
                    <= 10
                then tv.tarifa
                when t.tipo_transacao_atualizado = 'Integração gratuidade'
                then tv.tarifa * 0.5
                else tv.tarifa * 0.4
            end as valor_gratuidade,
            tv.tarifa
        from transacao_gratuidade_atualizada t
        join tarifa_van_data_ordem tv using (data_ordem)
        where
            t.consorcio in ('STPC', 'STPL', 'TEC')
            and data_ordem between date("{{ var('date_range_start') }}") and date(
                "{{ var('date_range_end') }}"
            )
    ),
    gratuidade_agg as (
        select
            data_ordem,
            id_ordem_pagamento_consorcio_operador_dia,
            id_operadora_jae,
            countif(
                tipo_transacao_atualizado != 'Integração gratuidade'
            ) as quantidade_gratuidade,
            countif(
                tipo_transacao_atualizado = 'Integração gratuidade'
            ) as quantidade_integracao_gratuidade,
            sum(valor_gratuidade) as valor_gratuidade,
            tarifa as valor_tarifa
        from transacao_valor_gratuidade
        group by all
    ),
    {% if table_exists(this) %} dados_atuais as (select * from {{ this }}), {% endif %}
    sha_dados_novos as (
        select *, {{ sha_column }} as sha_dado_novo from gratuidade_agg
    ),
    sha_dados_atuais as (
        {% if table_exists(this) %}

            select
                id_ordem_pagamento_consorcio_operador_dia,
                {{ sha_column }} as sha_dado_atual,
                datetime_ultima_atualizacao as datetime_ultima_atualizacao_atual,
                id_execucao_dbt as id_execucao_dbt_atual
            from dados_atuais

        {% else %}
            select
                cast(null as string) as id_ordem_pagamento_consorcio_operador_dia,
                cast(null as bytes) as sha_dado_atual,
                datetime(null) as datetime_ultima_atualizacao_atual,
                cast(null as string) as id_execucao_dbt_atual
        {% endif %}
    ),
    contagem_dados_atuais as (
        {% if table_exists(this) %}

            select data_ordem, count(1) as quantidade_linha_atual
            from dados_atuais
            group by 1

        {% else %}
            select
                cast(null as date) as data_ordem,
                cast(null as integer) as quantidade_linha_atual
        {% endif %}
    ),
    contagem_dados_novos as (
        select data_ordem, count(1) as quantidade_linha_novo
        from sha_dados_novos
        group by 1
    ),
    checagem_contagem as (
        select
            data_ordem
            quantidade_linha_atual is not null
            and quantidade_linha_atual
            is distinct from quantidade_linha_novo as indicador_contagem_divergente
        from contagem_dados_novos n
        full outer join contagem_dados_atuais a using (data_ordem)
    ),
    sha_dados_completos as (
        select n.*, a.* except (id_ordem_pagamento_consorcio_operador_dia)
        from sha_dados_novos n
        left join sha_dados_atuais a using (id_ordem_pagamento_consorcio_operador_dia)
    ),
    ordem_colunas_controle as (
        select
            s.* except (
                sha_dado_novo,
                sha_dado_atual,
                datetime_ultima_atualizacao_atual,
                id_execucao_dbt_atual
            ),
            '{{ var("version") }}' as versao,
            case
                when s.sha_dado_atual is null or s.sha_dado_novo != s.sha_dado_atual
                then current_datetime("America/Sao_Paulo")
                else s.datetime_ultima_atualizacao_atual
            end as datetime_ultima_atualizacao,
            case
                when
                    (
                        (
                            s.sha_dado_atual is not null
                            and s.sha_dado_novo != s.sha_dado_atual
                        )
                        or c.indicador_contagem_divergente
                    )
                    and not {{ var("ignorar_diferenca_ordem_stuc") }}
                then cast(1 / 0 as string)
                when s.sha_dado_atual is null or s.sha_dado_novo != s.sha_dado_atual
                then '{{ invocation_id }}'
                else s.id_execucao_dbt_atual
            end as id_execucao_dbt
        from sha_dados_completos s
        left join checagem_contagem c using (data_ordem)
    )
select *
from ordem_colunas_controle

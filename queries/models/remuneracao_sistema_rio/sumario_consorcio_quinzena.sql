{{
    config(
        materialized="incremental",
        partition_by={
            "field": "data_inicio_quinzena",
            "data_type": "date",
            "granularity": "day",
        },
        incremental_strategy="insert_overwrite",
    )
}}

{% set data_inicio %}
    {{ inicio_quinzena("date('" ~ var("date_range_start") ~ "')") }}
{% endset %}
{% set data_fim %}
    {{ fim_quinzena("date('" ~ var("date_range_end") ~ "')") }}
{% endset %}

{% set incremental_filter %}
    data between {{ data_inicio }} and {{ data_fim }}
{% endset %}

{% set filtro_quinzena %}
    data_inicio_quinzena between {{ data_inicio }} and {{ data_fim }}
{% endset %}

{% set dias_capex %}
    case
        when
            data_inicio_quinzena = date '2026-08-16'
            and data_fim_quinzena = date '2026-08-31'
        then date_diff(date '2026-08-31', date '2026-08-24', day) + 1
        else date_diff(data_fim_quinzena, data_inicio_quinzena, day) + 1
    end
{% endset %}

with
    servico_dia as (
        select
            {{ inicio_quinzena("data") }} as data_inicio_quinzena,
            {{ fim_quinzena("data") }} as data_fim_quinzena,
            lote,
            consorcio,
            desconto_operacao_precaria_dia,
            remuneracao_opex_dia
        from {{ ref("sumario_servico_sentido_dia") }}
        where {{ incremental_filter }}
        qualify
            datetime_processamento
            = max(datetime_processamento) over (partition by data)
    ),
    opex_quinzena as (
        select
            data_inicio_quinzena,
            data_fim_quinzena,
            lote,
            consorcio,
            sum(desconto_operacao_precaria_dia) as desconto_operacao_precaria_quinzena,
            sum(remuneracao_opex_dia) as remuneracao_opex_quinzena
        from servico_dia
        group by data_inicio_quinzena, data_fim_quinzena, lote, consorcio
    ),
    apuracao_lote_dia as (
        select
            {{ inicio_quinzena("data") }} as data_inicio_quinzena,
            lote,
            frota_operante,
            lote_frota_estimada,
            lote_km_referencia_quinzena,
            tipo_dia,
            tarifa_remuneracao,
            alpha
        from {{ ref("sumario_lote_dia") }}
        where {{ incremental_filter }}
        qualify
            datetime_processamento
            = max(datetime_processamento) over (partition by data)
    ),
    frota_quinzena as (
        select
            data_inicio_quinzena,
            lote,
            avg(
                if(tipo_dia = 'Dia Útil', frota_operante, null)
            ) as frota_operante_media,
            any_value(lote_frota_estimada) as lote_frota_estimada,
            any_value(lote_km_referencia_quinzena) as lote_km_referencia_quinzena,
            any_value(tarifa_remuneracao) as tarifa_remuneracao,
            any_value(alpha) as alpha
        from apuracao_lote_dia
        group by data_inicio_quinzena, lote
    ),
    receita_dia as (
        select
            date_sub(data_ordem, interval 1 day) as data,
            consorcio,
            sum(valor_total_transacao_bruto) as receita_tarifa_publica_dia
        from {{ ref("bilhetagem_consorcio_operador_dia") }}
        where
            data_ordem between date_add({{ data_inicio }}, interval 1 day) and date_add(
                {{ data_fim }}, interval 1 day
            )
        group by data, consorcio
    ),
    receita_quinzena as (
        select
            {{ inicio_quinzena("data") }} as data_inicio_quinzena,
            {{ lote_consorcio_rio("consorcio") }} as lote,
            consorcio,
            sum(receita_tarifa_publica_dia) as receita_tarifa_publica_quinzena
        from receita_dia
        group by data_inicio_quinzena, lote, consorcio
    ),
    base as (
        select
            o.data_inicio_quinzena,
            o.data_fim_quinzena,
            o.lote,
            o.consorcio,
            o.desconto_operacao_precaria_quinzena,
            o.remuneracao_opex_quinzena,
            if(
                o.data_fim_quinzena <= date('2026-10-31'),
                -- o.data_fim_quinzena <= date('2026-09-30'),
                1.0,
                least(
                    1.0,
                    coalesce(
                        safe_divide(f.frota_operante_media, f.lote_frota_estimada), 0.0
                    )
                )
            ) as fator_cumprimento_frota,
            f.tarifa_remuneracao,
            f.alpha,
            f.lote_km_referencia_quinzena,
            coalesce(
                r.receita_tarifa_publica_quinzena, 0.0
            ) as receita_tarifa_publica_quinzena
        from opex_quinzena as o
        left join
            frota_quinzena as f
            on f.data_inicio_quinzena = o.data_inicio_quinzena
            and f.lote = o.lote
        left join
            receita_quinzena as r
            on r.data_inicio_quinzena = o.data_inicio_quinzena
            and r.lote = o.lote
            and r.consorcio = o.consorcio
    ),
    remuneracao_capex as (
        select
            *,
            tarifa_remuneracao
            * alpha
            * coalesce(lote_km_referencia_quinzena, 0.0)
            / 15
            * ({{ dias_capex }})
            * fator_cumprimento_frota as remuneracao_capex_quinzena
        from base
    ),
    valor_bruto as (
        select
            *,
            remuneracao_capex_quinzena
            + remuneracao_opex_quinzena
            - receita_tarifa_publica_quinzena
            - coalesce(
                desconto_operacao_precaria_quinzena, 0.0
            ) as valor_a_pagar_bruto_quinzena
        from remuneracao_capex
    ),
    valor_imposto as (
        select *, greatest(valor_a_pagar_bruto_quinzena, 0.0) as base_imposto
        from valor_bruto
    ),
    dados_novos as (
        select
            data_inicio_quinzena,
            data_fim_quinzena,
            lote,
            consorcio,
            desconto_operacao_precaria_quinzena,
            remuneracao_opex_quinzena,
            fator_cumprimento_frota,
            remuneracao_capex_quinzena,
            receita_tarifa_publica_quinzena,
            valor_a_pagar_bruto_quinzena,
            base_imposto * 0.02 as valor_imposto_iss,
            base_imposto * 0.024 as valor_imposto_irrf,
            valor_a_pagar_bruto_quinzena
            - (base_imposto * 0.02)
            - (base_imposto * 0.024) as valor_subsidio_liquido_quinzena,
            '{{ var("version") }}' as versao,
            current_datetime("America/Sao_Paulo") as datetime_ultima_atualizacao,
            '{{ invocation_id }}' as id_execucao_dbt
        from valor_imposto
    )
    {{
        historico_datetime_processamento(
            filtro_quinzena, particao="data_inicio_quinzena"
        )
    }}

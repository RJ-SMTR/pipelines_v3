{% macro indicador_prazo_envio_viagem(alias) %}
    (
        {{ alias }}.data < date('{{ var("DATA_SUBSIDIO_V26_INICIO") }}')
        or ifnull(
            date({{ alias }}.datetime_processamento)
            <= date_add({{ alias }}.data, interval 5 day),
            false
        )
        {% if var("tipo_materializacao") != "monitoramento" %}
            or exists (
                select 1
                from {{ ref("aux_viagem_validacao_excecao") }} as e
                where
                    {{ alias }}.data between e.data_inicio and e.data_fim
                    and (
                        e.fonte_viagem is null
                        or e.fonte_viagem = {{ alias }}.fonte_viagem
                    )
                    and date({{ alias }}.datetime_processamento) <= e.data_limite_envio
            )
        {% endif %}
    )
{% endmacro %}

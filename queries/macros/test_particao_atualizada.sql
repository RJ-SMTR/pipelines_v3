{% test particao_atualizada(model, model_relation, origem_relation, lookback_days=0) -%}
    {#
      Falha nas datas em que a partição do modelo é mais antiga que a da origem, ou não
      existe. Pega o caso em que a linha está presente mas foi calculada sobre uma versão
      anterior da origem, que um teste de relacionamento não enxerga (PR #1007).
    #}
    {% set data_inicio = (
        'date_sub(date("'
        ~ var("date_range_start")
        ~ '"), interval '
        ~ lookback_days
        ~ " day)"
    ) %}
    with
        particoes_origem as (
            select
                parse_date("%Y%m%d", partition_id) as data,
                datetime(last_modified_time, "America/Sao_Paulo") as atualizacao_origem
            from
                `{{ origem_relation.database }}.{{ origem_relation.schema }}.INFORMATION_SCHEMA.PARTITIONS`
            where
                table_name = "{{ origem_relation.identifier }}"
                and partition_id not in ("__NULL__", "__UNPARTITIONED__")
                and parse_date("%Y%m%d", partition_id)
                between {{ data_inicio }} and date("{{ var('date_range_end') }}")
        ),
        particoes_modelo as (
            select
                parse_date("%Y%m%d", partition_id) as data,
                datetime(last_modified_time, "America/Sao_Paulo") as atualizacao_modelo
            from
                `{{ model_relation.database }}.{{ model_relation.schema }}.INFORMATION_SCHEMA.PARTITIONS`
            where
                table_name = "{{ model_relation.identifier }}"
                and partition_id not in ("__NULL__", "__UNPARTITIONED__")
                and parse_date("%Y%m%d", partition_id)
                between {{ data_inicio }} and date("{{ var('date_range_end') }}")
        )
    select o.data, o.atualizacao_origem, m.atualizacao_modelo
    from particoes_origem as o
    left join particoes_modelo as m using (data)
    where m.atualizacao_modelo is null or m.atualizacao_modelo < o.atualizacao_origem
{%- endtest %}

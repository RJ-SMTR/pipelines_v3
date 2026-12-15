{% test test_check_data_arquivo_licenciamento(model) %}
    {% set previous_file_query %}
        select
            ifnull(max(data_arquivo_fonte), date("{{ var('date_range_start') }}")) as data
        from {{ ref("veiculo_licenciamento_dia") }}
        where data = date_sub(date("{{ var('date_range_start') }}"), interval 1 day)
    {% endset %}

    {% set previous_file_date = var("date_range_start") %}
    {% if execute %}
        {% set previous_file_date = (
            run_query(previous_file_query).columns[0].values()[0]
        ) %}
    {% endif %}

    with
        veiculo_licenciamento_dados as (
            select data, data_arquivo_fonte, id_veiculo, placa
            from {{ model }}
            where
                data between date("{{ var('date_range_start') }}") and date(
                    "{{ var('date_range_end') }}"
                )
            qualify
                row_number() over (
                    partition by data, id_veiculo, placa
                    order by data_processamento desc
                )
                = 1
        ),
        staging_licenciamento_stu as (
            select date(sls.data) as data, id_veiculo, placa
            from {{ ref("staging_licenciamento_stu") }} sls
            where
                date(sls.data) between date("{{ previous_file_date }}") and date(
                    "{{ var('date_range_end') }}"
                )
        ),
        data_arquivo_mais_recente_por_veiculo as (
            select
                vld.data,
                vld.id_veiculo,
                vld.placa,
                coalesce(
                    max(case when sls.data <= vld.data then sls.data end), min(sls.data)
                ) as data_arquivo_mais_recente
            from veiculo_licenciamento_dados vld
            left join
                staging_licenciamento_stu sls
                on vld.id_veiculo = sls.id_veiculo
                and vld.placa = sls.placa
            group by vld.data, vld.id_veiculo, vld.placa
        )
    select
        vld.data,
        vld.data_arquivo_fonte,
        damrpv.data_arquivo_mais_recente,
        vld.id_veiculo,
        vld.placa
    from veiculo_licenciamento_dados vld
    join
        data_arquivo_mais_recente_por_veiculo damrpv
        on vld.data = damrpv.data
        and vld.id_veiculo = damrpv.id_veiculo
        and vld.placa = damrpv.placa
    where
        vld.data_arquivo_fonte != damrpv.data_arquivo_mais_recente
        or damrpv.data_arquivo_mais_recente is null
{% endtest %}

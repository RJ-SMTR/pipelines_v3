# -*- coding: utf-8 -*-
from datetime import datetime

from pyspark.sql import Window
from pyspark.sql.functions import col
from pyspark.sql.functions import max as spark_max
from rio_rac_bus_subsidy import calculate_remuneration, get_rule_version


def model(dbt, session):  # noqa: ARG001 - assinatura do dbt
    dbt.config(materialized="table")

    data_inicio = datetime.fromisoformat(dbt.config.get("date_range_start")).date()
    data_fim = datetime.fromisoformat(dbt.config.get("date_range_end")).date()
    incremental_filter = col("data").between(data_inicio, data_fim)

    # Versão vigente: maior datetime_processamento de cada data
    versao_vigente = spark_max("datetime_processamento").over(Window.partitionBy("data"))
    viagens = (
        dbt.ref("viagem_valida_classificada")
        .filter(incremental_filter)
        .withColumn("datetime_processamento_vigente", versao_vigente)
        .filter(col("datetime_processamento") == col("datetime_processamento_vigente"))
        .filter(col("indicador_viagem_apurada"))
        .drop("datetime_processamento", "datetime_processamento_vigente")
        .toPandas()
    )
    planejamento = dbt.ref("servico_oferta_faixa").filter(incremental_filter).toPandas()

    resultado = calculate_remuneration(trips=viagens, schedule=planejamento)
    resultado["versao_regra"] = get_rule_version()
    resultado["id_execucao"] = dbt.config.get("invocation_id")

    return resultado

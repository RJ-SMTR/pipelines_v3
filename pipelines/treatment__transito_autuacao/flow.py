# -*- coding: utf-8 -*-
"""
Flow de materialização de autuações de trânsito

Executa o selector DBT 'transito_autuacao' para materializar dados no BigQuery.

Reprocessamento: informe só datetime_start ou use um datetime_end na data atual.
Uma janela que termina no passado sobrescreve dados mais recentes, porque o modelo
autuacao mantém, para cada autuação, a última versão processada. Além disso,
aux_autuacao_negativacao e snapshot_autuacao só leem as partições de autuacao
modificadas dentro da janela, e a modificação acontece no dia da execução.

DBT: 2026-04-16
"""

from typing import Optional

from pipelines.common.treatment.default_treatment.flow import (
    create_materialization_flows_default_tasks,
)
from pipelines.common.treatment.default_treatment.utils import rename_treatment_flow_run
from pipelines.common.utils.prefect import flow
from pipelines.treatment__transito_autuacao import constants


@flow(log_prints=True, flow_run_name=rename_treatment_flow_run)
def treatment__transito_autuacao(  # noqa: PLR0913
    env: Optional[str] = None,
    datetime_start: Optional[str] = None,
    datetime_end: Optional[str] = None,
    flags: Optional[list[str]] = None,
    additional_vars: Optional[dict] = None,
    force_test_run: bool = False,
    skip_source_check: bool = False,
):
    create_materialization_flows_default_tasks(
        env=env,
        selectors=[constants.TRANSITO_AUTUACAO_SELECTOR],
        snapshot_selector=constants.SNAPSHOT_TRANSITO_SELECTOR,
        datetime_start=datetime_start,
        datetime_end=datetime_end,
        flags=flags,
        additional_vars=additional_vars,
        test_scheduled_time=None,
        force_test_run=force_test_run,
        skip_source_check=skip_source_check,
    )

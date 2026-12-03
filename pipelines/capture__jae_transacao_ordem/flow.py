# -*- coding: utf-8 -*-
"""
Flow de captura da transação ordem da Jaé

Executa a captura de dados de transação ordem do sistema Jaé.

Common: 2026-05-20
"""

from typing import Optional

from pipelines.capture__jae_transacao_ordem import constants
from pipelines.capture__jae_transacao_ordem.tasks import create_transacao_ordem_extractor
from pipelines.common.capture.default_capture.flow import create_capture_flows_default_tasks
from pipelines.common.capture.default_capture.utils import rename_capture_flow_run
from pipelines.common.capture.jae.tasks import create_payment_order_check_jae_extractor
from pipelines.common.utils.prefect import flow


@flow(log_prints=True, flow_run_name=rename_capture_flow_run)
def capture__jae_transacao_ordem(
    env: Optional[str] = None,
    timestamp: Optional[str] = None,
    recapture: bool = True,
    recapture_days: int = 2,
    recapture_timestamps: Optional[list[str]] = None,
):
    create_capture_flows_default_tasks(
        env=env,
        sources=[constants.JAE_TRANSACAO_ORDEM_SOURCE],
        timestamp=timestamp,
        create_extractor_task=create_payment_order_check_jae_extractor,
        recapture=recapture,
        recapture_days=recapture_days,
        recapture_timestamps=recapture_timestamps,
    )

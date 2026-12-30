# -*- coding: utf-8 -*-
"""Flow genérico de captura dos arquivos do GTFS."""

from typing import Optional

from pipelines.capture__smtr_gtfs import constants
from pipelines.capture__smtr_gtfs.tasks import create_gtfs_extractor, should_capture_gtfs
from pipelines.common.capture.default_capture.flow import (
    create_capture_flows_default_tasks,
)
from pipelines.common.tasks import run_subflow
from pipelines.common.utils.prefect import flow, handler_notify_failure, rename_flow_run
from pipelines.treatment__gtfs.flow import treatment__gtfs


@flow(
    log_prints=True,
    flow_run_name=rename_flow_run,
    timeout_seconds=7200,
    on_failure=[handler_notify_failure(webhook="gtfs")],
)
async def capture__smtr_gtfs(
    env: Optional[str] = None,
    upload_from_gcs: bool = False,  # noqa: ARG001
    data_versao_gtfs: Optional[str] = None,  # noqa: ARG001
    flags: Optional[list[str]] = None,
    skip_data_contract_validation: bool = False,
):
    tasks = create_capture_flows_default_tasks(
        env=env,
        sources=constants.GTFS_SOURCES,
        timestamp=None,
        create_extractor_task=create_gtfs_extractor,
        recapture=False,
        recapture_days=0,
        recapture_timestamps=[],
        should_capture_task=should_capture_gtfs,
        skip_data_contract_validation=skip_data_contract_validation,
        data_contract_webhook_key=constants.GTFS_GOOGLE_CHAT_WEBHOOK_KEY,
    )

    if not tasks["should_capture"]:
        return

    capture_info = tasks["should_capture_result"].payload
    await run_subflow(
        env=tasks["env"],
        flow=treatment__gtfs,
        parameters=[
            {"env": tasks["env"], "flags": flags, "data_versao": capture_info["data_versao_gtfs"]}
        ],
        wait_for_completion=False,
    )

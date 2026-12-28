# -*- coding: utf-8 -*-
"""Testes da janela de captura da Jaé."""

import re
from collections.abc import Callable
from datetime import datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from pipelines.common.capture.default_capture.utils import SourceCaptureContext
from pipelines.common.capture.jae import constants
from pipelines.common.capture.jae.utils import (
    create_jae_extractor,
    get_capture_delay_minutes,
    get_jae_database_settings,
)
from pipelines.common.utils.extractors.db import get_raw_db, get_raw_db_paginated
from pipelines.common.utils.gcp.bigquery import SourceTable

SAO_PAULO = ZoneInfo("America/Sao_Paulo")
DELAYS = {"0": 5, "2025-09-25 12:00:00": 10, "2025-09-26 09:00:00": 15}
CREDENTIALS = {"user": "usuario", "password": "senha"}


@pytest.fixture
def create_context(monkeypatch: pytest.MonkeyPatch) -> Callable[..., SourceCaptureContext]:
    """Cria o contexto de captura de uma tabela da Jaé com o cron informado."""

    def create(table_id: str, cron: str, timestamp: str, **kwargs: Any) -> SourceCaptureContext:
        monkeypatch.setattr(SourceTable, "_get_schedule_cron", lambda _: cron)
        source = SourceTable(
            source_name=constants.JAE_SOURCE_NAME,
            table_id=table_id,
            first_timestamp=datetime(2024, 1, 1, tzinfo=SAO_PAULO),
            **kwargs,
        )
        return SourceCaptureContext(source=source, timestamp=datetime.fromisoformat(timestamp))

    return create


def get_capture_window(query: str) -> tuple[datetime, datetime]:
    """Retorna o início e o fim do filtro da query, já com o delay subtraído."""
    limits = re.findall(r"timestamp '(.+?)' - INTERVAL '(\d+) minutes'", query)
    start, end = (
        datetime.fromisoformat(limit) - timedelta(minutes=int(delay)) for limit, delay in limits
    )
    return start, end


@pytest.mark.parametrize(
    ("timestamp", "expected"),
    [
        ("2025-09-25T11:59:59-03:00", 5),
        ("2025-09-25T12:00:00-03:00", 10),
        ("2025-09-26T08:59:59-03:00", 10),
        ("2025-09-26T09:00:00-03:00", 15),
        # As chaves estão no horário de São Paulo, mesmo que o timestamp esteja em UTC
        ("2025-09-25T14:59:59+00:00", 5),
        ("2025-09-25T15:00:00+00:00", 10),
    ],
)
def test_get_capture_delay_minutes(timestamp: str, expected: int) -> None:
    assert get_capture_delay_minutes(DELAYS, datetime.fromisoformat(timestamp)) == expected


def test_get_capture_delay_minutes_with_only_default() -> None:
    assert get_capture_delay_minutes({"0": 7}, datetime(2025, 1, 1, tzinfo=SAO_PAULO)) == 7


@pytest.mark.parametrize(
    "delays",
    [
        pytest.param(params["capture_delay_minutes"], id=table_id)
        for table_id, params in constants.JAE_TABLE_CAPTURE_PARAMS.items()
        if "capture_delay_minutes" in params
    ],
)
def test_configured_delays_never_decrease(delays: dict[str, int]) -> None:
    """Reduzir o delay deixa um intervalo sem captura entre duas execuções."""
    assert list(delays) == sorted(delays)
    assert list(delays.values()) == sorted(delays.values())


def test_jae_database_settings_do_not_change_constants(monkeypatch: pytest.MonkeyPatch) -> None:
    original_host = constants.JAE_DATABASE_SETTINGS["processador_transacao_db"]["host"]

    local_settings = get_jae_database_settings("processador_transacao_db")
    monkeypatch.setenv("RUNNING_IN_DOCKER", "1")
    deployed_settings = get_jae_database_settings("processador_transacao_db")

    assert local_settings["host"] == "processador-transacao-database-replica.internal"
    assert deployed_settings["host"] == original_host


def test_extractor_window_is_in_utc_with_delay(
    create_context: Callable[..., SourceCaptureContext],
) -> None:
    context = create_context(
        constants.TRANSACAO_TABLE_ID, cron="* * * * *", timestamp="2025-06-01T21:00:00-03:00"
    )

    extractor = create_jae_extractor(credentials=CREDENTIALS, context=context)

    query = extractor.keywords["query"]
    assert ">= timestamp '2025-06-01 23:59:00' - INTERVAL '5 minutes'" in query
    assert "< timestamp '2025-06-02 00:00:00' - INTERVAL '5 minutes'" in query
    assert extractor.keywords["user"] == "usuario"
    assert extractor.keywords["database"] == "transacao_db"


def test_extractor_windows_of_consecutive_runs_are_contiguous(
    create_context: Callable[..., SourceCaptureContext],
) -> None:
    first = create_context(
        constants.TRANSACAO_TABLE_ID, cron="*/10 * * * *", timestamp="2025-06-01T10:00:00-03:00"
    )
    second = create_context(
        constants.TRANSACAO_TABLE_ID, cron="*/10 * * * *", timestamp="2025-06-01T10:10:00-03:00"
    )

    first_query = create_jae_extractor(CREDENTIALS, first).keywords["query"]
    second_query = create_jae_extractor(CREDENTIALS, second).keywords["query"]

    assert get_capture_window(first_query)[1] == get_capture_window(second_query)[0]


def test_transacao_ordem_uses_fixed_window(
    create_context: Callable[..., SourceCaptureContext],
) -> None:
    context = create_context(
        constants.TRANSACAO_ORDEM_TABLE_ID,
        cron="0 10 * * *",
        timestamp="2025-06-02T10:00:00-03:00",
    )

    query = create_jae_extractor(CREDENTIALS, context).keywords["query"]

    assert "data_processamento >= '2025-06-01 00:00:00'" in query
    assert "data_processamento <= '2025-06-02 06:00:00'" in query


@pytest.mark.parametrize(
    ("file_chunk_size", "expected_func", "expected_page_size"),
    [(None, get_raw_db, None), (1000, get_raw_db_paginated, 1000)],
)
def test_extractor_function_depends_on_chunk_size(
    create_context: Callable[..., SourceCaptureContext],
    file_chunk_size: int | None,
    expected_func: Callable,
    expected_page_size: int | None,
) -> None:
    context = create_context(
        constants.TRANSACAO_TABLE_ID,
        cron="* * * * *",
        timestamp="2025-06-01T10:00:00-03:00",
        file_chunk_size=file_chunk_size,
    )

    extractor = create_jae_extractor(CREDENTIALS, context)

    assert extractor.func is expected_func
    assert extractor.keywords.get("page_size") == expected_page_size


def test_gps_validador_blocks_capture_before_column_change(
    create_context: Callable[..., SourceCaptureContext],
) -> None:
    before = create_context(
        constants.GPS_VALIDADOR_TABLE_ID, cron="* * * * *", timestamp="2025-03-26T15:30:59-03:00"
    )
    after = create_context(
        constants.GPS_VALIDADOR_TABLE_ID, cron="* * * * *", timestamp="2025-03-26T15:31:00-03:00"
    )

    with pytest.raises(ValueError, match="manualmente"):
        create_jae_extractor(CREDENTIALS, before)
    assert "INTERVAL '10 minutes'" in create_jae_extractor(CREDENTIALS, after).keywords["query"]

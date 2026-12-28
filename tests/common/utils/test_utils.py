# -*- coding: utf-8 -*-
"""Testes das funções gerais de data, cron e serialização."""

import json
import uuid
from datetime import UTC, date, datetime, time
from typing import Any
from zoneinfo import ZoneInfo

import pandas as pd
import pendulum
import pytest

from pipelines.common.utils.utils import (
    convert_timezone,
    cron_date_range,
    cron_get_last_date,
    cron_get_next_date,
    custom_serialization,
)

SAO_PAULO = ZoneInfo("America/Sao_Paulo")


@pytest.mark.parametrize(
    ("timestamp", "expected"),
    [
        pytest.param(
            datetime(2025, 1, 1, 3),  # noqa: DTZ001
            "2025-01-01T03:00:00-03:00",
            id="naive-assume-sao-paulo",
        ),
        pytest.param(
            datetime(2025, 1, 1, 2, 59, tzinfo=UTC),
            "2024-12-31T23:59:00-03:00",
            id="utc-antes-da-virada-do-dia",
        ),
        pytest.param(
            datetime(2025, 1, 1, 3, tzinfo=UTC),
            "2025-01-01T00:00:00-03:00",
            id="utc-na-virada-do-dia",
        ),
        pytest.param(
            datetime(2019, 1, 15, 12, tzinfo=UTC),
            "2019-01-15T10:00:00-02:00",
            id="horario-de-verao",
        ),
        pytest.param(
            pendulum.datetime(2025, 1, 1, 3, tz="UTC"),
            "2025-01-01T00:00:00-03:00",
            id="pendulum-utc",
        ),
        pytest.param(
            pendulum.naive(2025, 1, 1, 3),
            "2025-01-01T03:00:00-03:00",
            id="pendulum-naive",
        ),
    ],
)
def test_convert_timezone(timestamp: datetime, expected: str) -> None:
    assert convert_timezone(timestamp).isoformat() == expected


def test_convert_timezone_returns_plain_datetime_for_pendulum() -> None:
    assert type(convert_timezone(pendulum.datetime(2025, 1, 1))) is datetime


def test_cron_date_range_excludes_start_and_includes_end() -> None:
    result = cron_date_range(
        cron_expr="0 * * * *",
        start_time=datetime(2025, 1, 1, 22, tzinfo=SAO_PAULO),
        end_time=datetime(2025, 1, 2, 1, tzinfo=SAO_PAULO),
    )

    assert [d.isoformat() for d in result] == [
        "2025-01-01T23:00:00-03:00",
        "2025-01-02T00:00:00-03:00",
        "2025-01-02T01:00:00-03:00",
    ]


def test_cron_date_range_without_occurrences() -> None:
    result = cron_date_range(
        cron_expr="0 5 * * *",
        start_time=datetime(2025, 1, 1, 6, tzinfo=SAO_PAULO),
        end_time=datetime(2025, 1, 1, 23, tzinfo=SAO_PAULO),
    )

    assert result == []


@pytest.mark.parametrize(
    ("timestamp", "last_date", "next_date"),
    [
        # Exatamente no horário do cron, a referência não conta como última nem próxima data
        ("2025-01-02T01:00:00-03:00", "2025-01-01T01:00:00-03:00", "2025-01-03T01:00:00-03:00"),
        ("2025-01-02T01:00:01-03:00", "2025-01-02T01:00:00-03:00", "2025-01-03T01:00:00-03:00"),
        ("2025-01-01T00:59:59-03:00", "2024-12-31T01:00:00-03:00", "2025-01-01T01:00:00-03:00"),
    ],
)
def test_cron_last_and_next_date(timestamp: str, last_date: str, next_date: str) -> None:
    timestamp = datetime.fromisoformat(timestamp)

    assert cron_get_last_date("0 1 * * *", timestamp).isoformat() == last_date
    assert cron_get_next_date("0 1 * * *", timestamp).isoformat() == next_date


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (date(2025, 1, 1), "2025-01-01"),
        (time(1, 2, 3), "01:02:03"),
        # Timestamps do pandas sem timezone são tratados como UTC
        (pd.Timestamp("2025-01-01 02:00:00"), "2024-12-31T23:00:00-03:00"),
        (pd.Timestamp("2025-01-01 02:00:00", tz="UTC"), "2025-01-01T02:00:00+00:00"),
        (
            uuid.UUID("12345678-1234-5678-1234-567812345678"),
            "12345678-1234-5678-1234-567812345678",
        ),
        (memoryview(b"abc"), "YWJj"),
    ],
)
def test_custom_serialization_in_json(value: Any, expected: str) -> None:
    assert json.loads(json.dumps({"v": value}, default=custom_serialization)) == {"v": expected}


def test_custom_serialization_rejects_unknown_types() -> None:
    with pytest.raises(TypeError, match="not JSON serializable"):
        json.dumps({"v": object()}, default=custom_serialization)

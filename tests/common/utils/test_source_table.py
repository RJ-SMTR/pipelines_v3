# -*- coding: utf-8 -*-
"""Testes da lógica de agendamento e recaptura do SourceTable."""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Self
from zoneinfo import ZoneInfo

import pytest

from pipelines.common.utils.gcp import bigquery
from pipelines.common.utils.gcp.bigquery import SourceTable

SAO_PAULO = ZoneInfo("America/Sao_Paulo")
TIMESTAMP = datetime(2025, 1, 2, 3, 0, tzinfo=SAO_PAULO)


@dataclass
class FakeBlob:
    name: str


@dataclass
class FakeBucket:
    """Bucket em memória que respeita o filtro por prefixo."""

    blobs: list[FakeBlob]

    def list_blobs(self, prefix: str) -> list[FakeBlob]:
        return [blob for blob in self.blobs if blob.name.startswith(prefix)]


class FakeStorage:
    """Storage em memória com os arquivos informados."""

    def __init__(self, names: tuple[str, ...]) -> None:
        self.bucket = FakeBucket(blobs=[FakeBlob(name) for name in names])

    def __call__(self, **_: Any) -> Self:
        """Substitui o construtor do Storage."""
        return self


@pytest.fixture
def create_source(monkeypatch: pytest.MonkeyPatch) -> Callable[..., SourceTable]:
    """Cria um SourceTable com o cron informado, sem ler o prefect.yaml de um pipeline."""

    def create(cron: str | None, **kwargs: Any) -> SourceTable:
        monkeypatch.setattr(SourceTable, "_get_schedule_cron", lambda _: cron)
        kwargs.setdefault("first_timestamp", datetime(2024, 1, 1, tzinfo=SAO_PAULO))
        return SourceTable(source_name="fonte", table_id="tabela", **kwargs)

    return create


@pytest.fixture
def set_captured_files(monkeypatch: pytest.MonkeyPatch) -> Callable[..., None]:
    """Simula os arquivos existentes no Storage."""

    def set_files(*names: str) -> None:
        monkeypatch.setattr(bigquery, "Storage", FakeStorage(names))

    return set_files


def test_get_last_scheduled_timestamp_crosses_midnight(
    create_source: Callable[..., SourceTable],
) -> None:
    source = create_source("*/10 * * * *")

    result = source.get_last_scheduled_timestamp(datetime(2025, 1, 1, 0, 0, tzinfo=SAO_PAULO))

    assert result.isoformat() == "2024-12-31T23:50:00-03:00"


def test_source_without_schedule(create_source: Callable[..., SourceTable]) -> None:
    source = create_source(None)

    assert source.get_last_scheduled_timestamp(TIMESTAMP) is None
    assert source.get_uncaptured_timestamps(TIMESTAMP) == []


def test_uncaptured_timestamps_returns_only_missing_files(
    create_source: Callable[..., SourceTable], set_captured_files: Callable[..., None]
) -> None:
    source = create_source(
        "0 * * * *", first_timestamp=datetime(2025, 1, 1, 22, 30, tzinfo=SAO_PAULO)
    )
    prefix = "source/source_fonte/tabela"
    set_captured_files(
        f"{prefix}/data=2025-01-01/hora=23/2025-01-01-23-00-00.csv",
        f"{prefix}/data=2025-01-02/hora=01/2025-01-02-01-00-00.csv",
        # Arquivos com outro padrão de nome não contam como captura
        f"{prefix}/data=2025-01-02/hora=02/2025-01-02-02-00-00-123456.csv",
        f"{prefix}/data=2025-01-02/hora=03/2025-01-02-03-00-00.json",
    )

    result = source.get_uncaptured_timestamps(TIMESTAMP)

    assert [d.strftime("%d %H:%M") for d in result] == ["02 00:00", "02 02:00", "02 03:00"]


def test_uncaptured_timestamps_uses_custom_partition_key(
    create_source: Callable[..., SourceTable], set_captured_files: Callable[..., None]
) -> None:
    source = create_source("0 3 * * *", partition_key="data_particao")
    set_captured_files(
        "source/source_fonte/tabela/data_particao=2025-01-01/2025-01-01-03-00-00.csv"
    )

    result = source.get_uncaptured_timestamps(TIMESTAMP)

    assert [d.isoformat() for d in result] == ["2025-01-02T03:00:00-03:00"]


def test_uncaptured_timestamps_keeps_oldest_up_to_max_recaptures(
    create_source: Callable[..., SourceTable], set_captured_files: Callable[..., None]
) -> None:
    source = create_source("0 * * * *", max_recaptures=2)
    set_captured_files()

    result = source.get_uncaptured_timestamps(TIMESTAMP, retroactive_days=1)

    assert [d.strftime("%d %H:%M") for d in result] == ["01 04:00", "01 05:00"]

# -*- coding: utf-8 -*-
"""Testes das tasks do flow control__model_freshness."""

import pytest

from pipelines.common.treatment.default_treatment.utils import DBTTestFailedError
from pipelines.control__model_freshness import tasks
from pipelines.control__model_freshness.tasks import (
    get_test_relation,
    model_freshness_notify_discord,
    parse_model_freshness_output,
)
from tests.fakes import FakeDiscord


@pytest.fixture
def discord(monkeypatch: pytest.MonkeyPatch) -> FakeDiscord:
    fake = FakeDiscord()
    fake.install(monkeypatch, tasks)
    return fake


def test_parse_model_freshness_output_keeps_only_issues() -> None:
    test_results = [
        {"test": status.lower(), "result": status} for status in ("PASS", "FAIL", "WARN", "ERROR")
    ]

    has_issues, failed = parse_model_freshness_output.fn(test_results)

    assert has_issues
    assert list(failed) == ["fail", "warn", "error"]


def test_parse_model_freshness_output_without_issues() -> None:
    assert parse_model_freshness_output.fn([{"test": "a", "result": "PASS"}]) == (False, {})


@pytest.mark.parametrize(
    ("test_name", "query", "expected"),
    [
        ("dbt_expectations__recent_data__datetime_gps__gps_validador", None, "gps_validador"),
        ("dbt_expectations__recent_data__staging_infracao", None, "staging_infracao"),
        ("freshness__tabela", None, "tabela"),
        ("freshness__data__tabela", "select 1 from `p`.`d`.`outra`", "p.d.outra"),
    ],
)
def test_get_test_relation(test_name: str, query: str | None, expected: str) -> None:
    assert get_test_relation(test_name, query) == expected


def test_model_freshness_notify_discord_sends_message_before_failing_on_error(
    discord: FakeDiscord,
) -> None:
    failed_results = {
        "freshness__data__tabela_a": {"result": "FAIL", "query": "from `p`.`d`.`tabela_a`"},
        "freshness__data__tabela_b": {"result": "ERROR", "query": None},
    }

    with pytest.raises(DBTTestFailedError, match="freshness__data__tabela_b"):
        model_freshness_notify_discord.fn(failed_results, "tag:hourly")

    assert len(discord.messages) == 1
    outdated, errors = discord.messages[0].split(":x: **Testes com erro de execução** [`hourly`]")
    assert ":warning: **Tabelas desatualizadas** [`hourly`]" in outdated
    assert "`p.d.tabela_a`" in outdated
    assert "`tabela_b`" in errors
    assert "tabela_b" not in outdated


@pytest.mark.parametrize("result", ["FAIL", "WARN"])
def test_model_freshness_notify_discord_does_not_fail_on_outdated_tables(
    discord: FakeDiscord, result: str
) -> None:
    model_freshness_notify_discord.fn({"freshness__data__tabela": {"result": result}}, "tag:daily")

    assert len(discord.messages) == 1
    assert "`tabela`" in discord.messages[0]
    assert "Testes com erro" not in discord.messages[0]

# -*- coding: utf-8 -*-
"""Testes das tasks do flow control__model_freshness."""

import pytest

from pipelines.common.treatment.default_treatment.utils import DBTTestFailedError
from pipelines.control__model_freshness import tasks
from pipelines.control__model_freshness.tasks import (
    model_freshness_notify_discord,
    parse_model_freshness_output,
)


@pytest.fixture
def messages(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Guarda as mensagens enviadas ao Discord."""
    sent = []
    monkeypatch.setattr(tasks, "get_env_secret", lambda **_: {"dataplex": "url"})
    monkeypatch.setattr(
        tasks,
        "format_send_discord_message",
        lambda formatted_messages, **_: sent.append("".join(formatted_messages)),
    )
    return sent


def test_parse_model_freshness_output_keeps_only_issues() -> None:
    test_results = [
        {"test": status.lower(), "result": status} for status in ("PASS", "FAIL", "WARN", "ERROR")
    ]

    has_issues, failed = parse_model_freshness_output.fn(test_results)

    assert has_issues
    assert list(failed) == ["fail", "warn", "error"]


def test_parse_model_freshness_output_without_issues() -> None:
    assert parse_model_freshness_output.fn([{"test": "a", "result": "PASS"}]) == (False, {})


def test_model_freshness_notify_discord_sends_message_before_failing_on_error(
    messages: list[str],
) -> None:
    failed_results = {
        "freshness__data__tabela_a": {"result": "FAIL", "query": "from `p`.`d`.`tabela_a`"},
        "freshness__data__tabela_b": {"result": "ERROR", "query": None},
    }

    with pytest.raises(DBTTestFailedError, match="freshness__data__tabela_b"):
        model_freshness_notify_discord.fn(failed_results, "tag:hourly")

    assert len(messages) == 1
    outdated, errors = messages[0].split(":x: **Testes com erro de execução** [`hourly`]")
    assert ":warning: **Tabelas desatualizadas** [`hourly`]" in outdated
    assert "`p.d.tabela_a`" in outdated
    assert "`tabela_b`" in errors
    assert "tabela_b" not in outdated


@pytest.mark.parametrize("result", ["FAIL", "WARN"])
def test_model_freshness_notify_discord_does_not_fail_on_outdated_tables(
    messages: list[str], result: str
) -> None:
    model_freshness_notify_discord.fn({"freshness__data__tabela": {"result": result}}, "tag:daily")

    assert len(messages) == 1
    assert "`tabela`" in messages[0]
    assert "Testes com erro" not in messages[0]

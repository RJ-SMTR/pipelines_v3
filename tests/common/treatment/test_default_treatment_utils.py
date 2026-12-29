# -*- coding: utf-8 -*-
"""Testes da materialização e dos testes do dbt no fluxo de tratamento genérico."""

import json
import os
from collections.abc import Callable
from copy import deepcopy
from dataclasses import dataclass, field
from datetime import datetime, time
from pathlib import Path
from typing import Any, Self
from zoneinfo import ZoneInfo

import pytest
import yaml

from pipelines.common.treatment.default_treatment import utils
from pipelines.common.treatment.default_treatment.utils import (
    DBTSelector,
    DBTSelectorMaterializationContext,
    DBTTest,
)

SAO_PAULO = ZoneInfo("America/Sao_Paulo")
START = datetime(2025, 1, 10, 1, 30, tzinfo=SAO_PAULO)
END = datetime(2025, 1, 11, 1, 30, tzinfo=SAO_PAULO)
REDIS_KEY = "dev.selector_modelo"


class FakeRedis(dict):
    """Redis em memória com a interface usada pelos selectors."""

    # O Redis real serializa os valores: alterar um objeto lido não altera o que está salvo
    def get(self, key: str) -> dict[str, Any] | None:
        return deepcopy(super().get(key))

    def set(self, key: str, value: dict[str, Any]) -> None:
        self[key] = deepcopy(value)


@dataclass
class FakeFlowRun:
    id: str = "flow-id"
    flow_name: str = "flow"


@dataclass
class FakeTaskRun:
    id: str = "task-id"


@dataclass
class FakeRuntime:
    """Contexto de execução do Prefect."""

    flow_run: FakeFlowRun = field(default_factory=FakeFlowRun)
    task_run: FakeTaskRun = field(default_factory=FakeTaskRun)


class FakeDbtRunner:
    """Runner do dbt que guarda as chamadas e grava um log, sem executar o dbt."""

    def __init__(self) -> None:
        self.commands = []
        self.raise_on_failure = None

    def __call__(self, raise_on_failure: bool, **_: Any) -> Self:
        """Substitui o construtor do PrefectDbtRunner."""
        self.raise_on_failure = raise_on_failure
        return self

    def invoke(self, command: list[str]) -> None:
        self.commands.append(command)
        log_dir = Path(get_option(command, "--log-path"))
        log_dir.mkdir(parents=True)
        (log_dir / "dbt.log").write_text("logs", encoding="utf-8")


@pytest.fixture
def redis(monkeypatch: pytest.MonkeyPatch) -> FakeRedis:
    client = FakeRedis()
    monkeypatch.setattr(utils, "get_redis_client", lambda: client)
    return client


@pytest.fixture
def create_selector(
    monkeypatch: pytest.MonkeyPatch,
    redis: FakeRedis,  # noqa: ARG001
) -> Callable[..., DBTSelector]:
    """Cria um DBTSelector com o cron informado, sem ler o prefect.yaml de um pipeline."""

    def create(cron: str | None = "0 1 * * *", **kwargs: Any) -> DBTSelector:
        monkeypatch.setattr(DBTSelector, "_get_schedule_cron", lambda _: cron)
        kwargs.setdefault("initial_datetime", datetime(2025, 1, 1, tzinfo=SAO_PAULO))
        return DBTSelector(name="modelo", **kwargs)

    return create


@pytest.fixture
def create_context(
    monkeypatch: pytest.MonkeyPatch,
) -> Callable[..., DBTSelectorMaterializationContext]:
    """Cria um contexto de materialização sem consultar o GitHub."""
    monkeypatch.setattr(utils, "get_repo_version", lambda: "sha")

    def create(selector: DBTSelector, **kwargs: Any) -> DBTSelectorMaterializationContext:
        arguments = {
            "env": "dev",
            "timestamp": END,
            "datetime_start": None,
            "datetime_end": None,
            "additional_vars": None,
            "test_scheduled_time": None,
            "force_test_run": False,
        }
        return DBTSelectorMaterializationContext(selector=selector, **(arguments | kwargs))

    return create


@pytest.fixture
def dbt(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> FakeDbtRunner:
    """Substitui o runner do dbt por um que apenas guarda as chamadas."""
    for name in ("DBT_PROJECT_DIR", "DBT_PROFILES_DIR", "DBT_TARGET_PATH", "DBT_USER"):
        # setenv antes de delenv garante a restauração do valor original após o teste
        monkeypatch.setenv(name, "")
        monkeypatch.delenv(name)
    target_path = tmp_path / "target"
    target_path.mkdir()
    monkeypatch.setattr(utils, "get_dbt_paths", lambda: (tmp_path, tmp_path, target_path))
    monkeypatch.setattr(utils, "PrefectDbtSettings", dict)
    monkeypatch.setattr(utils, "preserve_dbt_run_results", lambda *_: None)
    monkeypatch.setattr(utils, "runtime", FakeRuntime())
    runner = FakeDbtRunner()
    monkeypatch.setattr(utils, "PrefectDbtRunner", runner)
    return runner


def get_option(command: list[str], option: str) -> str:
    return command[command.index(option) + 1]


def create_dbt_log(
    data: dict[str, Any],
    msg: str = "",
    materialized: str = "test",
    test_name: str = "not_null__id__tabela",
    event_name: str = "",
) -> str:
    """Cria uma linha de log no formato JSON emitido pelo dbt."""
    node_info = {"materialized": materialized, "node_name": test_name}
    info = {"name": event_name, "msg": msg}
    return json.dumps({"data": {"node_info": node_info, **data}, "info": info}) + "\n"


# DBTTest


def test_test_vars_with_truncated_date_and_delay() -> None:
    dbt_test = DBTTest(
        test_select="modelo", delay_days_start=1, delay_days_end=2, truncate_date=True
    )

    assert dbt_test.get_test_vars(datetime_start=START, datetime_end=END) == {
        "date_range_start": "2025-01-09T00:00:00",
        "date_range_end": "2025-01-09T23:59:59",
    }


def test_test_vars_precedence() -> None:
    dbt_test = DBTTest(test_select="modelo", additional_vars={"a": "teste"})

    result = dbt_test.get_test_vars(
        datetime_start=START,
        datetime_end=END,
        partitions=[],
        additional_vars={"a": "flow", "b": "flow", "date_range_start": "flow"},
    )

    assert result == {
        "a": "teste",
        "b": "flow",
        "date_range_start": "2025-01-10T01:30:00",
        "date_range_end": "2025-01-11T01:30:00",
        "partitions": [],
    }


def test_test_vars_rejects_reserved_variables() -> None:
    dbt_test = DBTTest(test_select="modelo", additional_vars={"date_range_end": "x"})

    with pytest.raises(ValueError, match="date_range_end"):
        dbt_test.get_test_vars(datetime_start=START, datetime_end=END)


# DBTSelector


def test_last_materialized_datetime_defaults_to_initial_datetime(
    create_selector: Callable[..., DBTSelector],
) -> None:
    selector = create_selector()

    assert selector.get_last_materialized_datetime("dev") == selector.initial_datetime


def test_redis_datetime_only_moves_forward(
    create_selector: Callable[..., DBTSelector], redis: FakeRedis
) -> None:
    selector = create_selector()

    selector.set_redis_materialized_datetime("dev", END)
    selector.set_redis_materialized_datetime("dev", START)
    assert selector.get_last_materialized_datetime("dev") == END

    later = datetime(2025, 1, 12, tzinfo=SAO_PAULO)
    selector.set_redis_materialized_datetime("dev", later)
    assert selector.get_last_materialized_datetime("dev") == later
    assert list(redis) == [REDIS_KEY]


def test_redis_key_separates_env_and_suffix(
    create_selector: Callable[..., DBTSelector], redis: FakeRedis
) -> None:
    create_selector(redis_key_suffix="sufixo").set_redis_materialized_datetime("prod", END)

    assert list(redis) == ["prod.selector_modelo_sufixo"]


@pytest.mark.parametrize(
    ("last_run", "delay_hours", "expected"),
    [
        ("2025-01-11T01:00:00", 0, True),
        ("2025-01-11T00:59:59", 0, False),
        ("2025-01-11T00:00:00", 1, True),
        ("2025-01-10T23:59:59", 1, False),
    ],
)
def test_is_up_to_date(
    create_selector: Callable[..., DBTSelector],
    redis: FakeRedis,
    last_run: str,
    delay_hours: int,
    expected: bool,
) -> None:
    redis[REDIS_KEY] = {"last_run_timestamp": last_run}
    selector = create_selector(incremental_delay_hours=delay_hours)

    assert selector.is_up_to_date("dev", END) is expected


def test_is_up_to_date_stops_at_final_datetime(
    create_selector: Callable[..., DBTSelector], redis: FakeRedis
) -> None:
    redis[REDIS_KEY] = {"last_run_timestamp": "2025-01-05T00:00:00"}
    selector = create_selector(final_datetime=datetime(2025, 1, 5, tzinfo=SAO_PAULO))

    assert selector.is_up_to_date("dev", END)


def test_selector_without_schedule_raises(create_selector: Callable[..., DBTSelector]) -> None:
    selector = create_selector(cron=None)

    with pytest.raises(ValueError, match="agendamento"):
        selector.is_up_to_date("dev", END)
    with pytest.raises(ValueError, match="agendamento"):
        selector.get_next_schedule_datetime(END)


# DBTSelectorMaterializationContext


def test_context_interval_comes_from_redis_and_delay(
    create_selector: Callable[..., DBTSelector],
    create_context: Callable[..., DBTSelectorMaterializationContext],
    redis: FakeRedis,
) -> None:
    redis[REDIS_KEY] = {"last_run_timestamp": "2025-01-10T00:00:00"}

    context = create_context(create_selector(incremental_delay_hours=2))

    assert context.dbt_vars == {
        "date_range_start": "2025-01-10T00:00:00",
        "date_range_end": "2025-01-10T23:30:00",
        "version": "sha",
        "start_date": "2025-01-10",
        "end_date": "2025-01-10",
    }


def test_context_limits_manual_interval_to_selector_range(
    create_selector: Callable[..., DBTSelector],
    create_context: Callable[..., DBTSelectorMaterializationContext],
) -> None:
    selector = create_selector(final_datetime=datetime(2025, 1, 5, tzinfo=SAO_PAULO))

    context = create_context(
        selector, datetime_start="2020-01-01T00:00:00", datetime_end="2030-01-01T00:00:00"
    )

    assert context.datetime_start == selector.initial_datetime
    assert context.datetime_end == selector.final_datetime
    assert context.should_run


def test_context_does_not_run_after_final_datetime(
    create_selector: Callable[..., DBTSelector],
    create_context: Callable[..., DBTSelectorMaterializationContext],
) -> None:
    selector = create_selector(
        final_datetime=datetime(2025, 1, 5, tzinfo=SAO_PAULO), post_test=DBTTest("modelo")
    )

    context = create_context(
        selector, datetime_start="2025-01-05T00:00:00", datetime_end=None, force_test_run=True
    )

    assert not context.should_run
    assert not context.should_run_post_test
    assert context.post_test_dbt_vars is None


@pytest.mark.parametrize(
    ("scheduled_time", "force_test_run", "skip_pre_test", "expected"),
    [
        (None, False, False, (True, True)),
        (time(1, 30), False, False, (True, True)),
        (time(2, 0), False, False, (False, False)),
        (time(2, 0), True, False, (True, True)),
        (None, False, True, (False, True)),
    ],
)
def test_context_decides_when_tests_run(  # noqa: PLR0913
    create_selector: Callable[..., DBTSelector],
    create_context: Callable[..., DBTSelectorMaterializationContext],
    scheduled_time: time | None,
    force_test_run: bool,
    skip_pre_test: bool,
    expected: tuple[bool, bool],
) -> None:
    selector = create_selector(pre_test=DBTTest("pre"), post_test=DBTTest("post"))

    context = create_context(
        selector,
        test_scheduled_time=scheduled_time,
        force_test_run=force_test_run,
        skip_pre_test=skip_pre_test,
    )

    assert (context.should_run_pre_test, context.should_run_post_test) == expected


# Comandos do dbt


@pytest.mark.parametrize(
    ("dbt_command", "expected"),
    [
        (["run", "--select", "a", "--exclude", "b"], ["--select", "a", "--exclude", "b"]),
        (["run"], []),
        (["test", "--select", "a"], []),
        ([], []),
        ("source freshness", []),
        (None, []),
    ],
)
def test_get_dbt_selection_args_from_command(
    dbt_command: list[str] | str | None, expected: list[str]
) -> None:
    assert utils.get_dbt_selection_args(dbt_obj=None, dbt_command=dbt_command) == expected


def test_get_dbt_selection_args_from_selector(create_selector: Callable[..., DBTSelector]) -> None:
    result = utils.get_dbt_selection_args(dbt_obj=create_selector(), dbt_command=None)

    assert result == ["--selector", "modelo"]


@pytest.mark.parametrize(("is_snapshot", "expected"), [(False, "run"), (True, "snapshot")])
def test_run_dbt_with_selector(
    dbt: FakeDbtRunner,
    create_selector: Callable[..., DBTSelector],
    is_snapshot: bool,
    expected: str,
) -> None:
    log = utils.run_dbt(
        dbt_obj=create_selector(),
        dbt_vars={"start_date": "2025-01-10"},
        flags=["--full-refresh"],
        is_snapshot=is_snapshot,
        env="dev",
    )

    command = dbt.commands[0]
    assert log == "logs"
    assert command[:3] == [expected, "--selector", "modelo"]
    assert yaml.safe_load(get_option(command, "--vars")) == {
        "start_date": "2025-01-10",
        "flow_name": "flow",
    }
    assert get_option(command, "--target") == "dev"
    assert "--full-refresh" in command
    assert dbt.raise_on_failure is True


@pytest.mark.parametrize(
    ("env", "in_docker", "expected"),
    [("prod", True, "prod"), ("prod", False, "prod"), ("dev", True, "hmg"), ("dev", False, "dev")],
)
def test_run_dbt_target(
    dbt: FakeDbtRunner,
    monkeypatch: pytest.MonkeyPatch,
    env: str,
    in_docker: bool,
    expected: str,
) -> None:
    if in_docker:
        monkeypatch.setenv("RUNNING_IN_DOCKER", "1")

    utils.run_dbt(dbt_command=["run"], env=env)

    assert get_option(dbt.commands[0], "--target") == expected


def test_run_dbt_keeps_explicit_target(dbt: FakeDbtRunner) -> None:
    utils.run_dbt(dbt_command="source freshness", flags=["--target", "hmg"], env="prod")

    assert dbt.commands[0][:2] == ["source", "freshness"]
    assert dbt.commands[0].count("--target") == 1
    assert get_option(dbt.commands[0], "--target") == "hmg"


def test_run_dbt_discards_artifacts_from_previous_run(dbt: FakeDbtRunner, tmp_path: Path) -> None:  # noqa: ARG001
    artifacts = [tmp_path / "target" / name for name in ("run_results.json", "manifest.json")]
    for artifact in artifacts:
        artifact.write_text("{}", encoding="utf-8")

    utils.run_dbt(dbt_command=["run"], env="dev")

    assert not any(artifact.exists() for artifact in artifacts)
    assert os.environ["DBT_TARGET_PATH"] == str(tmp_path / "target")


def test_run_dbt_tests_removes_materialization_flags(
    dbt: FakeDbtRunner, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(utils, "parse_dbt_test_output", lambda _: {"t__tabela": {"result": "PASS"}})

    _, dbt_vars, results = utils.run_dbt_tests(
        dbt_test=DBTTest(test_select="modelo", exclude="outro"),
        datetime_start=START,
        datetime_end=END,
        env="dev",
        flags=["--empty", "--full-refresh", "--fail-fast"],
    )

    command = dbt.commands[0]
    assert command[:3] == ["test", "--select", "modelo"]
    assert get_option(command, "--exclude-resource-type") == "unit_test"
    assert get_option(command, "--exclude") == "outro"
    assert "--fail-fast" in command
    assert not {"--empty", "--full-refresh"} & set(command)
    assert dbt_vars["date_range_start"] == "2025-01-10T01:30:00"
    assert [r["result"] for r in results] == ["PASS"]
    # Falhas dos testes não podem interromper o flow antes da notificação
    assert dbt.raise_on_failure is False


# Resultados dos testes do dbt


def test_parse_dbt_test_output_ignores_empty_and_non_test_logs() -> None:
    logs = "\n" + create_dbt_log({"status": "success"}, materialized="table") + "\n"

    assert utils.parse_dbt_test_output(logs) == {}
    assert utils.parse_dbt_test_output("") == {}


@pytest.mark.parametrize("status", ["fail", "warn"])
def test_parse_dbt_test_output_reads_compiled_query(tmp_path: Path, status: str) -> None:
    query_path = tmp_path / "teste.sql"
    query_path.write_text("select 1\n\n\nfrom tabela\n", encoding="utf-8")
    logs = (
        create_dbt_log({}, msg="1 of 2 START test")
        + create_dbt_log({"status": "pass"}, test_name="unique__id__tabela")
        + create_dbt_log({"status": status})
        + create_dbt_log({"path": str(query_path)}, msg=f"  compiled code at {query_path}")
    )

    assert utils.parse_dbt_test_output(logs) == {
        "unique__id__tabela": {"result": "PASS"},
        "not_null__id__tabela": {
            "result": status.upper(),
            "query": "select 1\nfrom tabela\n",
        },
    }


def test_parse_dbt_test_output_with_error_status(tmp_path: Path) -> None:
    query_path = tmp_path / "teste.sql"
    query_path.write_text("select 1\n", encoding="utf-8")
    logs = (
        create_dbt_log({"status": "error"}, event_name="LogTestResult")
        + create_dbt_log({"path": "models/schema.yml"}, event_name="RunResultFailure")
        + create_dbt_log({"msg": "Database Error\n  Access Denied"}, event_name="RunResultError")
        + create_dbt_log({"path": str(query_path)}, msg=f"  compiled code at {query_path}")
    )

    assert utils.parse_dbt_test_output(logs) == {
        "not_null__id__tabela": {
            "result": "ERROR",
            "error": "Database Error\n  Access Denied",
            "query": "select 1\n",
        }
    }


def test_parse_dbt_test_output_with_error_status_without_message() -> None:
    logs = create_dbt_log({"status": "error"}, event_name="LogTestResult") + create_dbt_log(
        {"status": "error"}, event_name="RunResultErrorNoMessage"
    )

    assert utils.parse_dbt_test_output(logs) == {"not_null__id__tabela": {"result": "ERROR"}}


def test_parse_dbt_test_output_with_error_without_test_result() -> None:
    logs = create_dbt_log({"msg": "Exception on worker thread"}, event_name="RunResultError")

    assert utils.parse_dbt_test_output(logs) == {
        "not_null__id__tabela": {"result": "ERROR", "error": "Exception on worker thread"}
    }


@pytest.mark.parametrize("status", ["fail", "warn"])
def test_parse_dbt_test_output_without_compiled_query(status: str) -> None:
    logs = create_dbt_log({"status": status}, event_name="LogTestResult")

    assert utils.parse_dbt_test_output(logs) == {"not_null__id__tabela": {"result": status.upper()}}


def test_parse_dbt_test_output_with_missing_query_file(tmp_path: Path) -> None:
    query_path = tmp_path / "inexistente.sql"
    logs = create_dbt_log({"status": "fail"}) + create_dbt_log(
        {"path": str(query_path)}, msg=f"  compiled code at {query_path}"
    )

    assert utils.parse_dbt_test_output(logs) == {"not_null__id__tabela": {"result": "FAIL"}}


def test_parse_dbt_test_output_ignores_failure_count_message() -> None:
    logs = create_dbt_log({"status": "fail"}, event_name="LogTestResult") + create_dbt_log(
        {"msg": "Got 3 results, configured to fail if != 0"}, event_name="RunResultError"
    )

    assert "error" not in utils.parse_dbt_test_output(logs)["not_null__id__tabela"]


def test_dbt_test_notify_discord_sends_error_results(monkeypatch: pytest.MonkeyPatch) -> None:
    messages = []
    monkeypatch.setattr(utils, "get_env_secret", lambda **_: {"dataplex": "url"})
    monkeypatch.setattr(utils, "get_dbt_test_descriptions", dict)
    monkeypatch.setattr(utils, "runtime", FakeRuntime())
    monkeypatch.setattr(
        utils,
        "format_send_discord_message",
        lambda formatted_messages, _: messages.append("".join(formatted_messages)),
    )
    logs = create_dbt_log({"status": "error"}, event_name="LogTestResult")

    with pytest.raises(utils.DBTTestFailedError):
        utils.dbt_test_notify_discord(dbt_vars={}, dbt_logs=logs)

    assert len(messages) == 1
    assert ":x: Teste: not\\_null\\_\\_id\\_\\_tabela" in messages[0]
    assert "Testes falharam" in messages[0]


@pytest.mark.parametrize(
    ("test_id", "expected"),
    [
        ("not_null__id__tabela", "tabela"),
        ("dbt_utils__unique_combination__tabela", "tabela"),
        ("sem_separador", "sem_separador"),
    ],
)
def test_get_dbt_test_table_name(test_id: str, expected: str) -> None:
    assert utils.get_dbt_test_table_name(test_id) == expected


def test_get_dbt_test_results_groups_by_table() -> None:
    results = utils.get_dbt_test_results(
        checks_results={
            "unique__id__a": {"result": "PASS"},
            "unique__id__b": {"result": "FAIL", "query": "select 1"},
            "not_null__id__a": {"result": "ERROR", "error": "Database Error"},
        },
        test_descriptions={"unique__id__b": "Id único"},
    )

    assert [r["test"] for r in results] == ["unique__id__a", "not_null__id__a", "unique__id__b"]
    assert results[2] == {
        "table": "b",
        "test": "unique__id__b",
        "description": "Id único",
        "result": "FAIL",
        "query": "select 1",
        "error": None,
    }
    assert results[0]["description"] is None
    assert results[1]["error"] == "Database Error"


@pytest.mark.parametrize(
    ("dbt_vars", "expected"),
    [
        ({}, None),
        ({"date_range_start": None, "flow_name": "flow"}, None),
        (
            {"data_versao_gtfs": "2025-01-10", "start_date": "2025-01-01"},
            "data_versao_gtfs=2025-01-10",
        ),
        (
            {"date_range_start": "2025-01-10T01:30:00", "date_range_end": "2025-01-11 01:30:00"},
            "2025-01-10 a 2025-01-11",
        ),
        (
            {"date_range_start": "2025-01-10T00:00:00", "date_range_end": "2025-01-10T23:59:59"},
            "2025-01-10",
        ),
        ({"start_date": "2025-01-10"}, "2025-01-10"),
    ],
)
def test_format_dbt_vars_interval(dbt_vars: dict[str, Any], expected: str | None) -> None:
    assert utils.format_dbt_vars_interval(dbt_vars) == expected

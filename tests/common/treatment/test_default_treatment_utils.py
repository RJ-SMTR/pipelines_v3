# -*- coding: utf-8 -*-
"""Testes da materialização e dos testes do dbt no fluxo de tratamento genérico."""

import json
import os
from datetime import datetime, time
from pathlib import Path
from types import SimpleNamespace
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

    def set(self, key, value):
        self[key] = value


@pytest.fixture
def redis(monkeypatch):
    client = FakeRedis()
    monkeypatch.setattr(utils, "get_redis_client", lambda: client)
    return client


@pytest.fixture
def create_selector(monkeypatch, redis):  # noqa: ARG001
    """Cria um DBTSelector com o cron informado, sem ler o prefect.yaml de um pipeline."""

    def create(cron="0 1 * * *", **kwargs):
        monkeypatch.setattr(DBTSelector, "_get_schedule_cron", lambda _: cron)
        kwargs.setdefault("initial_datetime", datetime(2025, 1, 1, tzinfo=SAO_PAULO))
        return DBTSelector(name="modelo", **kwargs)

    return create


@pytest.fixture
def create_context(monkeypatch):
    """Cria um contexto de materialização sem consultar o GitHub."""
    monkeypatch.setattr(utils, "get_repo_version", lambda: "sha")

    def create(selector, **kwargs):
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
def dbt(monkeypatch, tmp_path):
    """Substitui o runner do dbt e guarda os comandos executados."""
    for name in ("DBT_PROJECT_DIR", "DBT_PROFILES_DIR", "DBT_TARGET_PATH", "DBT_USER"):
        # setenv antes de delenv garante a restauração do valor original após o teste
        monkeypatch.setenv(name, "")
        monkeypatch.delenv(name)
    target_path = tmp_path / "target"
    target_path.mkdir()
    monkeypatch.setattr(utils, "get_dbt_paths", lambda: (tmp_path, tmp_path, target_path))
    monkeypatch.setattr(utils, "PrefectDbtSettings", lambda **kwargs: kwargs)
    monkeypatch.setattr(utils, "preserve_dbt_run_results", lambda *_: None)
    monkeypatch.setattr(
        utils,
        "runtime",
        SimpleNamespace(
            flow_run=SimpleNamespace(id="flow-id", flow_name="flow"),
            task_run=SimpleNamespace(id="task-id"),
        ),
    )
    commands = []

    class FakeRunner:
        def __init__(self, **_):
            pass

        def invoke(self, command):
            commands.append(command)
            log_dir = Path(get_option(command, "--log-path"))
            log_dir.mkdir(parents=True)
            (log_dir / "dbt.log").write_text("logs", encoding="utf-8")

    monkeypatch.setattr(utils, "PrefectDbtRunner", FakeRunner)
    return commands


def get_option(command, option):
    return command[command.index(option) + 1]


def create_dbt_log(data, msg="", materialized="test", test_name="not_null__id__tabela"):
    """Cria uma linha de log no formato JSON emitido pelo dbt."""
    node_info = {"materialized": materialized, "node_name": test_name}
    return json.dumps({"data": {"node_info": node_info, **data}, "info": {"msg": msg}}) + "\n"


# DBTTest


def test_test_vars_with_truncated_date_and_delay():
    dbt_test = DBTTest(
        test_select="modelo", delay_days_start=1, delay_days_end=2, truncate_date=True
    )

    assert dbt_test.get_test_vars(datetime_start=START, datetime_end=END) == {
        "date_range_start": "2025-01-09T00:00:00",
        "date_range_end": "2025-01-09T23:59:59",
    }


def test_test_vars_precedence():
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


def test_test_vars_rejects_reserved_variables():
    dbt_test = DBTTest(test_select="modelo", additional_vars={"date_range_end": "x"})

    with pytest.raises(ValueError, match="date_range_end"):
        dbt_test.get_test_vars(datetime_start=START, datetime_end=END)


# DBTSelector


def test_last_materialized_datetime_defaults_to_initial_datetime(create_selector):
    selector = create_selector()

    assert selector.get_last_materialized_datetime("dev") == selector.initial_datetime


def test_redis_datetime_only_moves_forward(create_selector, redis):
    selector = create_selector()

    selector.set_redis_materialized_datetime("dev", END)
    selector.set_redis_materialized_datetime("dev", START)
    assert selector.get_last_materialized_datetime("dev") == END

    later = datetime(2025, 1, 12, tzinfo=SAO_PAULO)
    selector.set_redis_materialized_datetime("dev", later)
    assert selector.get_last_materialized_datetime("dev") == later
    assert list(redis) == [REDIS_KEY]


def test_redis_key_separates_env_and_suffix(create_selector, redis):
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
def test_is_up_to_date(create_selector, redis, last_run, delay_hours, expected):
    redis[REDIS_KEY] = {"last_run_timestamp": last_run}
    selector = create_selector(incremental_delay_hours=delay_hours)

    assert selector.is_up_to_date("dev", END) is expected


def test_is_up_to_date_stops_at_final_datetime(create_selector, redis):
    redis[REDIS_KEY] = {"last_run_timestamp": "2025-01-05T00:00:00"}
    selector = create_selector(final_datetime=datetime(2025, 1, 5, tzinfo=SAO_PAULO))

    assert selector.is_up_to_date("dev", END)


def test_selector_without_schedule_raises(create_selector):
    selector = create_selector(cron=None)

    with pytest.raises(ValueError, match="agendamento"):
        selector.is_up_to_date("dev", END)
    with pytest.raises(ValueError, match="agendamento"):
        selector.get_next_schedule_datetime(END)


# DBTSelectorMaterializationContext


def test_context_interval_comes_from_redis_and_delay(create_selector, create_context, redis):
    redis[REDIS_KEY] = {"last_run_timestamp": "2025-01-10T00:00:00"}

    context = create_context(create_selector(incremental_delay_hours=2))

    assert context.dbt_vars == {
        "date_range_start": "2025-01-10T00:00:00",
        "date_range_end": "2025-01-10T23:30:00",
        "version": "sha",
        "start_date": "2025-01-10",
        "end_date": "2025-01-10",
    }


def test_context_limits_manual_interval_to_selector_range(create_selector, create_context):
    selector = create_selector(final_datetime=datetime(2025, 1, 5, tzinfo=SAO_PAULO))

    context = create_context(
        selector, datetime_start="2020-01-01T00:00:00", datetime_end="2030-01-01T00:00:00"
    )

    assert context.datetime_start == selector.initial_datetime
    assert context.datetime_end == selector.final_datetime
    assert context.should_run


def test_context_does_not_run_after_final_datetime(create_selector, create_context):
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
    create_selector, create_context, scheduled_time, force_test_run, skip_pre_test, expected
):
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
    ("env", "in_docker", "expected"),
    [
        ("prod", False, "prod"),
        ("prod", True, "prod"),
        ("dev", False, "dev"),
        ("dev", True, "hmg"),
    ],
)
def test_get_dbt_target(monkeypatch, env, in_docker, expected):
    if in_docker:
        monkeypatch.setenv("RUNNING_IN_DOCKER", "1")

    assert utils.get_dbt_target(env) == expected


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
def test_get_dbt_selection_args_from_command(dbt_command, expected):
    assert utils.get_dbt_selection_args(dbt_obj=None, dbt_command=dbt_command) == expected


def test_get_dbt_selection_args_from_selector(create_selector):
    result = utils.get_dbt_selection_args(dbt_obj=create_selector(), dbt_command=None)

    assert result == ["--selector", "modelo"]


@pytest.mark.parametrize(("is_snapshot", "expected"), [(False, "run"), (True, "snapshot")])
def test_run_dbt_with_selector(dbt, create_selector, is_snapshot, expected):
    log = utils.run_dbt(
        dbt_obj=create_selector(),
        dbt_vars={"start_date": "2025-01-10"},
        flags=["--full-refresh"],
        is_snapshot=is_snapshot,
        env="dev",
    )

    command = dbt[0]
    assert log == "logs"
    assert command[:3] == [expected, "--selector", "modelo"]
    assert yaml.safe_load(get_option(command, "--vars")) == {
        "start_date": "2025-01-10",
        "flow_name": "flow",
    }
    assert get_option(command, "--target") == "dev"
    assert "--full-refresh" in command


def test_run_dbt_keeps_explicit_target(dbt):
    utils.run_dbt(dbt_command="source freshness", flags=["--target", "hmg"], env="prod")

    assert dbt[0][:2] == ["source", "freshness"]
    assert dbt[0].count("--target") == 1
    assert get_option(dbt[0], "--target") == "hmg"


def test_run_dbt_discards_artifacts_from_previous_run(dbt, tmp_path):  # noqa: ARG001
    artifacts = [tmp_path / "target" / name for name in ("run_results.json", "manifest.json")]
    for artifact in artifacts:
        artifact.write_text("{}", encoding="utf-8")

    utils.run_dbt(dbt_command=["run"], env="dev")

    assert not any(artifact.exists() for artifact in artifacts)
    assert os.environ["DBT_TARGET_PATH"] == str(tmp_path / "target")


def test_run_dbt_tests_removes_materialization_flags(dbt, monkeypatch):
    monkeypatch.setattr(utils, "parse_dbt_test_output", lambda _: {"t__tabela": {"result": "PASS"}})

    _, dbt_vars, results = utils.run_dbt_tests(
        dbt_test=DBTTest(test_select="modelo", exclude="outro"),
        datetime_start=START,
        datetime_end=END,
        env="dev",
        flags=["--empty", "--full-refresh", "--fail-fast"],
    )

    command = dbt[0]
    assert command[:3] == ["test", "--select", "modelo"]
    assert get_option(command, "--exclude-resource-type") == "unit_test"
    assert get_option(command, "--exclude") == "outro"
    assert "--fail-fast" in command
    assert not {"--empty", "--full-refresh"} & set(command)
    assert dbt_vars["date_range_start"] == "2025-01-10T01:30:00"
    assert [r["result"] for r in results] == ["PASS"]


# Resultados dos testes do dbt


def test_parse_dbt_test_output_ignores_empty_and_non_test_logs():
    logs = "\n" + create_dbt_log({"status": "success"}, materialized="table") + "\n"

    assert utils.parse_dbt_test_output(logs) == {}
    assert utils.parse_dbt_test_output("") == {}


@pytest.mark.parametrize("status", ["fail", "warn"])
def test_parse_dbt_test_output_reads_compiled_query(tmp_path, status):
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


@pytest.mark.xfail(
    strict=True,
    raises=KeyError,
    reason="Teste do dbt com status ERROR quebra o parse, que lê a chave 'error' nunca preenchida",
)
def test_parse_dbt_test_output_with_error_status():
    logs = create_dbt_log({"status": "error"}, msg="1 of 1 ERROR not_null__id__tabela")

    assert utils.parse_dbt_test_output(logs)["not_null__id__tabela"]["result"] == "ERROR"


@pytest.mark.parametrize(
    ("test_id", "expected"),
    [
        ("not_null__id__tabela", "tabela"),
        ("teste_singular__tabela", "tabela"),
        ("dbt_utils__unique_combination__tabela", "tabela"),
        ("dbt_expectations__tabela", "tabela"),
        ("sem_separador", "sem_separador"),
    ],
)
def test_get_dbt_test_table_name(test_id, expected):
    assert utils.get_dbt_test_table_name(test_id) == expected


def test_get_dbt_test_results_groups_by_table():
    results = utils.get_dbt_test_results(
        checks_results={
            "unique__id__a": {"result": "PASS"},
            "unique__id__b": {"result": "FAIL", "query": "select 1"},
            "not_null__id__a": {"result": "PASS"},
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
    }
    assert results[0]["description"] is None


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
def test_format_dbt_vars_interval(dbt_vars, expected):
    assert utils.format_dbt_vars_interval(dbt_vars) == expected

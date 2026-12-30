# -*- coding: utf-8 -*-
"""Testes das tasks de uso geral."""

import pytest

from pipelines.common.tasks import get_run_env, get_scheduled_timestamp


@pytest.mark.parametrize(
    ("env", "deployment_name", "expected"),
    [
        (None, "rj-capture--jae_auxiliar--prod", "prod"),
        (None, "rj-capture--jae_auxiliar--staging", "dev"),
        # O nome do deployment prevalece sobre o env informado
        ("dev", "rj-capture--jae_auxiliar--prod", "prod"),
        ("prod", "rj-capture--jae_auxiliar--staging", "dev"),
        ("prod", "rj-capture--prod--staging", "dev"),
        ("prod", None, "prod"),
        (None, None, "dev"),
    ],
)
def test_get_run_env(env: str | None, deployment_name: str | None, expected: str) -> None:
    assert get_run_env.fn(env=env, deployment_name=deployment_name) == expected


def test_get_run_env_rejects_unknown_env() -> None:
    with pytest.raises(ValueError, match="prod ou dev"):
        get_run_env.fn(env="staging", deployment_name=None)


def test_get_run_env_requires_env_outside_local_execution(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("RUNNING_IN_DOCKER", "1")

    with pytest.raises(ValueError, match="prod ou dev"):
        get_run_env.fn(env=None, deployment_name=None)


@pytest.mark.parametrize(
    ("timestamp", "expected"),
    [
        ("2025-01-01T10:20:35", "2025-01-01T10:20:00-03:00"),
        # Meia-noite e meia em UTC ainda é o dia anterior em São Paulo
        ("2025-01-01T00:30:59+00:00", "2024-12-31T21:30:00-03:00"),
    ],
)
def test_get_scheduled_timestamp_from_parameter(timestamp: str, expected: str) -> None:
    assert get_scheduled_timestamp.fn(timestamp=timestamp).isoformat() == expected

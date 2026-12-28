# -*- coding: utf-8 -*-
"""Testes das tasks do flow control__model_freshness."""

from pipelines.control__model_freshness.tasks import parse_model_freshness_output


def test_parse_model_freshness_output_keeps_only_issues():
    test_results = [
        {"test": status.lower(), "result": status} for status in ("PASS", "FAIL", "WARN", "ERROR")
    ]

    has_issues, failed = parse_model_freshness_output.fn(test_results)

    assert has_issues
    assert list(failed) == ["fail", "warn", "error"]


def test_parse_model_freshness_output_without_issues():
    assert parse_model_freshness_output.fn([{"test": "a", "result": "PASS"}]) == (False, {})

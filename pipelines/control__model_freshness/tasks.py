# -*- coding: utf-8 -*-
"""Tasks para pipeline control__model_freshness"""

from typing import Optional

from prefect import task
from prefect.cache_policies import NO_CACHE

from pipelines.common import constants as common_constants
from pipelines.common.treatment.default_treatment.utils import (
    DBTTestFailedError,
    extract_relation_from_query,
)
from pipelines.common.utils.discord import format_send_discord_message
from pipelines.common.utils.secret import get_env_secret


@task(cache_policy=NO_CACHE, name="Parse Model Freshness Output")
def parse_model_freshness_output(test_results: list[dict]) -> tuple[bool, Optional[dict]]:
    """
    Extrai as tabelas desatualizadas dos resultados dos testes do dbt.

    Args:
        test_results (list[dict]): Resultados retornados por `run_dbt_tests`.

    Returns:
        tuple[bool, Optional[dict]]:
            - Booleano indicando se há resultados FAIL/WARN/ERROR.
            - Dicionário {test_name: {"result": ..., ...}} contendo apenas falhas.
    """
    failed = {
        result["test"]: result
        for result in test_results
        if result["result"] in ("FAIL", "WARN", "ERROR")
    }
    return len(failed) > 0, failed


def get_test_relation(test_name: str, query: Optional[str]) -> str:
    """
    Identifica a tabela testada pela query compilada ou, sem ela, pelo nome do teste.

    Args:
        test_name (str): Nome do teste no dbt.
        query (Optional[str]): Query compilada do teste.

    Returns:
        str: Nome da tabela.
    """
    relation = extract_relation_from_query(query)
    if relation is not None:
        return relation
    parts = test_name.split("__")
    if len(parts) >= 3:  # noqa: PLR2004
        return parts[2]
    return parts[-1]


@task(cache_policy=NO_CACHE, name="Notify Discord - Model Freshness")
def model_freshness_notify_discord(failed_results: dict, test_select: str):
    """
    Notifica no Discord as tabelas desatualizadas e os testes com erro de execução.

    Após o envio, lança erro se algum teste terminou com ERROR, pois a atualização da tabela
    não foi verificada.

    Args:
        failed_results (dict): Resultados retornados por `parse_model_freshness_output`.
        test_select (str): Selector dbt usado na execução (ex.: "tag:hourly").
    """
    webhook_url = get_env_secret(secret_path=common_constants.WEBHOOKS_SECRET_PATH)["dataplex"]
    mention_id = common_constants.OWNERS_DISCORD_MENTIONS["dados_smtr"]["user_id"]
    mentions_tag = f" - <@&{mention_id}>\n"
    tag_label = ", ".join(selector.removeprefix("tag:") for selector in test_select.split())

    errors = [name for name, info in failed_results.items() if info["result"] == "ERROR"]
    outdated = [name for name in failed_results if name not in errors]

    formatted_messages = []
    for title, test_names in (
        (":warning: **Tabelas desatualizadas**", outdated),
        (":x: **Testes com erro de execução**", errors),
    ):
        if not test_names:
            continue
        formatted_messages.append(f"{title} [`{tag_label}`]{mentions_tag}")
        formatted_messages.extend(
            f" - `{get_test_relation(name, failed_results[name].get('query'))}`\n"
            for name in test_names
        )

    format_send_discord_message(formatted_messages=formatted_messages, webhook_url=webhook_url)

    if errors:
        raise DBTTestFailedError(f"Testes com erro de execução: {', '.join(errors)}")

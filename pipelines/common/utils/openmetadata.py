# -*- coding: utf-8 -*-
"""Utilitários para ingestão de metadados no OpenMetadata."""

import json
import os
import re
import shutil
import subprocess
import tempfile
from collections.abc import Iterable
from pathlib import Path
from typing import Optional, TypedDict
from urllib.parse import quote

import requests
import yaml
from google.cloud import storage
from jinja2 import Environment, TemplateSyntaxError, nodes

from pipelines.common import constants
from pipelines.common.utils.secret import get_env_secret

CLI_PATH = "/opt/openmetadata/bin/metadata"
CLI_PYTHON_PATH = "/opt/openmetadata/bin/python"
CLI_TIMEOUT_SECONDS = 600
CONFIG_PATH = Path(__file__).parents[1] / "config" / "openmetadata"
GCS_BUCKET_NAME = "rj-smtr"
GCS_PREFIX = "openmetadata/dbt"
# O enum do OpenMetadata 1.13.3 não inclui a dimensão freshness do Elementary.
OPENMETADATA_DIMENSIONS = {
    dimension.lower(): dimension
    for dimension in (
        "Accuracy",
        "Completeness",
        "Consistency",
        "Integrity",
        "SQL",
        "Uniqueness",
        "Validity",
    )
}
ELEMENTARY_MAPPING_MACRO = "macro.elementary.get_common_tests_configs_mapping"
REQUEST_TIMEOUT_SECONDS = 10


class PendingDbtArtifact(TypedDict):
    """Caminhos locais e nomes remotos de um par de artefatos pendentes."""

    manifest_path: str
    run_results_path: str
    manifest_blob_name: str
    run_results_blob_name: str
    artifacts_path: str


def get_elementary_test_configs(manifest: dict) -> dict:
    """Lê o dicionário literal da macro Elementary instalada na execução dbt."""
    macro = (manifest.get("macros") or {}).get(ELEMENTARY_MAPPING_MACRO)
    if macro is None:
        return {}
    try:
        template = Environment(extensions=["jinja2.ext.do"]).parse(macro["macro_sql"])
        assignment = next(
            assignment
            for assignment in template.find_all(nodes.Assign)
            if isinstance(assignment.target, nodes.Name)
            and assignment.target.name == "common_tests_configs_mapping"
            and isinstance(assignment.node, nodes.Dict)
        )
        return assignment.node.as_const()
    except (KeyError, StopIteration, TemplateSyntaxError, nodes.Impossible) as error:
        raise ValueError("não foi possível ler o mapeamento da macro do Elementary") from error


def get_test_quality_dimension(test_node: dict, elementary_configs: dict) -> str | None:
    """Resolve a dimensão usando a mesma precedência do Elementary."""
    meta = {
        **((test_node.get("config") or {}).get("meta") or {}),
        **(test_node.get("meta") or {}),
    }
    test_metadata = test_node.get("test_metadata") or {}
    namespace = test_metadata.get("namespace")
    if namespace is None:
        namespace = "dbt"
    test_config = elementary_configs.get(namespace, {}).get(test_metadata.get("name"), {})
    dimension = meta.get("quality_dimension") or test_config.get("quality_dimension")
    return dimension.strip().lower() if isinstance(dimension, str) else None


def get_dbt_run_dimensions(manifest_path: Path, run_results_path: Path) -> dict[str, str]:
    """Seleciona as definições correspondentes aos testes executados neste par de artefatos."""
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    run_results = json.loads(run_results_path.read_text(encoding="utf-8"))
    elementary_configs = get_elementary_test_configs(manifest)
    manifest_nodes = manifest.get("nodes") or {}
    dimensions_by_name: dict[str, set[str | None]] = {}
    for result in run_results.get("results") or []:
        if not isinstance(result, dict) or not result.get("message"):
            # O conector 1.13.3 ignora resultados sem mensagem.
            continue
        unique_id = result.get("unique_id", "")
        test_node = manifest_nodes.get(unique_id)
        if not unique_id.startswith("test.") or not test_node or not test_node.get("name"):
            continue
        name = test_node["name"]
        dimension = get_test_quality_dimension(test_node, elementary_configs)
        dimensions_by_name.setdefault(name, set()).add(OPENMETADATA_DIMENSIONS.get(dimension or ""))

    # Na versão 1.13.3, o conector usa manifest_node.name como chave da definição.
    return {
        name: dimension
        for name, dimensions in dimensions_by_name.items()
        if len(dimensions) == 1 and (dimension := next(iter(dimensions))) is not None
    }


def sync_dbt_test_dimensions(dimensions: dict[str, str]) -> dict[str, str]:
    """Sincroniza definições dbt existentes e retorna as que ainda não foram criadas."""
    if not dimensions:
        return {}

    missing = {}
    updated = 0
    try:
        secret = get_env_secret("openmetadata")
        url = f"{secret['host_port'].rstrip('/')}/v1/dataQuality/testDefinitions"
        with requests.Session() as session:
            session.headers["Authorization"] = f"Bearer {secret['jwt_token']}"
            for name, dimension in dimensions.items():
                response = session.get(
                    f"{url}/name/{quote(name, safe='')}", timeout=REQUEST_TIMEOUT_SECONDS
                )
                if response.status_code == requests.codes.not_found:
                    missing[name] = dimension
                    continue
                response.raise_for_status()
                definition = response.json()
                if (
                    definition.get("testPlatforms") != ["dbt"]
                    or definition.get("provider") == "system"
                    or definition.get("dataQualityDimension") == dimension
                ):
                    continue
                session.patch(
                    f"{url}/{definition['id']}",
                    json=[{"op": "add", "path": "/dataQualityDimension", "value": dimension}],
                    headers={"Content-Type": "application/json-patch+json"},
                    timeout=REQUEST_TIMEOUT_SECONDS,
                ).raise_for_status()
                updated += 1
    except (KeyError, ValueError, requests.RequestException) as error:
        print(f"OpenMetadata: falha não fatal ao sincronizar dimensões de testes dbt: {error}")
    if updated:
        print(f"OpenMetadata: dimensão atualizada em {updated} definição(ões) de testes dbt")
    return missing


def _exact_patterns(values: Iterable[str]) -> list[str]:
    """Cria padrões regex para correspondência exata dos valores informados."""
    return [f"^{re.escape(value)}$" for value in sorted(values)]


def _get_dbt_filter_patterns(
    manifest_path: Path,
    run_results_path: Path,
) -> dict[str, dict[str, list[str]]]:
    """Extrai dos resultados dbt os filtros das tabelas físicas testadas."""
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    run_results = json.loads(run_results_path.read_text(encoding="utf-8"))
    manifest_nodes = manifest.get("nodes") or {}
    manifest_sources = manifest.get("sources") or {}

    databases = set()
    schemas = set()
    tables = set()
    for result in run_results.get("results") or []:
        if not isinstance(result, dict):
            continue

        test_id = result.get("unique_id", "")
        if not test_id.startswith("test."):
            continue

        test_node = manifest_nodes.get(test_id)
        if not isinstance(test_node, dict):
            continue

        attached_node = test_node.get("attached_node")
        if attached_node:
            entity_ids = [attached_node]
        else:
            entity_ids = (test_node.get("depends_on") or {}).get("nodes") or []

        for entity_id in entity_ids:
            entity = manifest_nodes.get(entity_id) or manifest_sources.get(entity_id)
            if not isinstance(entity, dict):
                continue

            database = entity.get("database")
            schema = entity.get("schema")
            table = entity.get("alias") or entity.get("name")
            if not all(isinstance(value, str) and value for value in (database, schema, table)):
                continue

            databases.add(database)
            schemas.add(schema)
            tables.add(table)

    if not databases or not schemas or not tables:
        raise ValueError(
            f"nenhuma tabela física encontrada para os testes de {run_results_path.name}"
        )

    return {
        "databaseFilterPattern": {"includes": _exact_patterns(databases)},
        "schemaFilterPattern": {"includes": _exact_patterns(schemas)},
        "tableFilterPattern": {"includes": _exact_patterns(tables)},
    }


def _create_dbt_ingestion_config(
    manifest_path: Path,
    run_results_path: Path,
) -> Path:
    """Cria o YAML de ingestão dbt com filtros derivados dos artefatos."""
    config = yaml.safe_load((CONFIG_PATH / "dbt_run_results.yaml").read_text(encoding="utf-8"))
    source_config = config["source"]["sourceConfig"]["config"]
    filter_patterns = _get_dbt_filter_patterns(manifest_path, run_results_path)
    source_config.update(filter_patterns)

    destination = run_results_path.with_name("dbt_config.yaml")
    destination.write_text(
        yaml.safe_dump(config, allow_unicode=True, sort_keys=False),
        encoding="utf-8",
    )

    databases = ", ".join(filter_patterns["databaseFilterPattern"]["includes"])
    schemas = ", ".join(filter_patterns["schemaFilterPattern"]["includes"])
    tables = ", ".join(filter_patterns["tableFilterPattern"]["includes"])
    print(
        f"OpenMetadata: filtros de {run_results_path.name}: "
        f"databases=[{databases}], schemas=[{schemas}], tables=[{tables}]"
    )
    return destination


def _create_bigquery_ingestion_config(
    project_ids: list[str],
    billing_project_id: str,
    schema_filter_pattern: Optional[dict[str, list[str]]] = None,
    table_filter_pattern: Optional[dict[str, list[str]]] = None,
) -> dict:
    """Carrega e parametriza a configuração de ingestão do BigQuery."""
    config = yaml.safe_load((CONFIG_PATH / "bigquery.yaml").read_text(encoding="utf-8"))
    connection_config = config["source"]["serviceConnection"]["config"]
    source_config = config["source"]["sourceConfig"]["config"]

    connection_config["billingProjectId"] = billing_project_id
    connection_config["credentials"]["gcpConfig"]["projectId"] = project_ids
    source_config["databaseFilterPattern"] = {"includes": _exact_patterns(project_ids)}

    if schema_filter_pattern:
        source_config["schemaFilterPattern"] = {
            filter_type: _exact_patterns(values)
            for filter_type, values in schema_filter_pattern.items()
        }
    if table_filter_pattern:
        source_config["tableFilterPattern"] = {
            filter_type: _exact_patterns(values)
            for filter_type, values in table_filter_pattern.items()
        }

    return config


def preserve_dbt_run_results(
    target_path: Path,
    flow_run_id: object,
) -> Optional[Path]:
    """Preserva os artefatos gerados sem permitir que observabilidade falhe o dbt."""
    try:
        source_path = Path(target_path) / "run_results.json"
        if not source_path.exists():
            print("OpenMetadata: comando dbt não gerou run_results.json")
            return None

        run_results = json.loads(source_path.read_text(encoding="utf-8"))
        invocation_id = run_results.get("metadata", {}).get("invocation_id")
        if not invocation_id:
            print("OpenMetadata: run_results.json ausente ou inválido; artefato ignorado")
            return None

        has_test_results = any(
            isinstance(result, dict) and result.get("unique_id", "").startswith("test.")
            for result in (run_results.get("results") or [])
        )
        if not has_test_results:
            print("OpenMetadata: run_results.json sem resultados de testes; artefato ignorado")
            return None

        artifacts_dir = Path(target_path) / "openmetadata" / str(flow_run_id)
        artifacts_dir.mkdir(parents=True, exist_ok=True)
        sequence = len(list(artifacts_dir.glob("run_results_*.json"))) + 1
        filename_suffix = f"{sequence:04d}_{invocation_id}.json"
        destination = artifacts_dir / f"run_results_{filename_suffix}"
        manifest_destination = artifacts_dir / f"manifest_{filename_suffix}"
        shutil.copyfile(source_path, destination)
        shutil.copyfile(Path(target_path) / "manifest.json", manifest_destination)
        print(f"OpenMetadata: artefatos preservados em {destination} e {manifest_destination}")
        return destination
    except Exception as error:
        print(f"OpenMetadata: falha não fatal ao preservar run_results.json: {error}")
        return None


def _prepare_dbt_artifact_pair(
    manifest_path: Path,
    run_results_path: Path,
    ingestion_directory: Path,
) -> tuple[Path, Path]:
    """Prepara os artefatos e contorna o bug open-metadata/OpenMetadata#29824."""
    ingestion_directory.mkdir(parents=True, exist_ok=True)
    ingestion_manifest_path = ingestion_directory / "manifest.json"
    ingestion_run_results_path = ingestion_directory / "run_results.json"
    shutil.copyfile(manifest_path, ingestion_manifest_path)

    run_results = json.loads(run_results_path.read_text(encoding="utf-8"))
    normalized_results = 0
    for result in run_results.get("results") or []:
        if not isinstance(result, dict):
            continue

        unique_id = result.get("unique_id", "")
        status = result.get("status")
        if (
            unique_id.startswith("test.")
            and isinstance(status, str)
            and status
            and status != "success"
            and not result.get("message")
        ):
            # O OpenMetadata 1.13.3 descarta indevidamente testes executados quando
            # message=null. O valor não é persistido para resultados com sucesso.
            result["message"] = f"dbt test finished with status '{status}'"
            normalized_results += 1

    ingestion_run_results_path.write_text(
        json.dumps(run_results, ensure_ascii=False),
        encoding="utf-8",
    )
    if normalized_results:
        print(
            "OpenMetadata: workaround para message=null aplicado a "
            f"{normalized_results} resultado(s) de {run_results_path.name}"
        )

    return ingestion_manifest_path, ingestion_run_results_path


def _run_cli(
    config_path: Path,
    artifact_name: str,
    extra_environment: Optional[dict[str, str]] = None,
    timeout_seconds: int = CLI_TIMEOUT_SECONDS,
    service_name: Optional[str] = None,
) -> bool:
    """Executa uma configuração de ingestão pelo CLI isolado do OpenMetadata."""
    try:
        secret = get_env_secret("openmetadata")
        cli_env = os.environ.copy()
        cli_env.update(
            {
                "OPENMETADATA_HOST_PORT": secret["host_port"],
                "OPENMETADATA_JWT_TOKEN": secret["jwt_token"],
            }
        )
        service_name = service_name or secret.get("service_name")
        if service_name:
            cli_env["OPENMETADATA_SERVICE_NAME"] = service_name
        if extra_environment:
            cli_env.update(extra_environment)

        config_text = config_path.read_text(encoding="utf-8")
        variables = set(re.findall(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}", config_text))
        missing_variables = sorted(variable for variable in variables if variable not in cli_env)
        if missing_variables:
            raise ValueError(
                "variáveis ausentes na configuração do OpenMetadata: "
                + ", ".join(missing_variables)
            )
        rendered_config = re.sub(
            r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}",
            lambda match: cli_env[match.group(1)],
            config_text,
        )

        # O modo isolado impede PYTHONPATH/PYTHONHOME do flow (Python 3.13) de
        # contaminarem o virtualenv do OpenMetadata (Python 3.11).
        with tempfile.TemporaryDirectory(prefix="openmetadata-config-") as temporary_directory:
            rendered_config_path = Path(temporary_directory) / config_path.name
            rendered_config_path.write_text(rendered_config, encoding="utf-8")
            result = subprocess.run(
                [CLI_PYTHON_PATH, "-I", CLI_PATH, "ingest", "-c", str(rendered_config_path)],
                check=False,
                capture_output=True,
                text=True,
                timeout=timeout_seconds,
                env=cli_env,
            )
        if result.returncode:
            print(
                f"OpenMetadata: falha ao ingerir {artifact_name} "
                f"(código {result.returncode}):\n{result.stdout}\n{result.stderr}"
            )
            return False
    except subprocess.TimeoutExpired as error:
        print(
            f"OpenMetadata: timeout ao ingerir {artifact_name}:\n"
            f"{error.stdout or ''}\n{error.stderr or ''}"
        )
        return False
    except (KeyError, OSError, ValueError) as error:
        print(f"OpenMetadata: falha ao ingerir {artifact_name}: {error}")
        return False

    print(f"OpenMetadata: {artifact_name} ingerido com sucesso")
    return True


def _upload_artifacts_to_gcs(
    artifact_paths: list[Path],
    env: str,
    deployment_name: str,
    flow_run_id: object,
) -> None:
    """Envia para o GCS os artefatos cuja ingestão direta falhou."""
    deployment_folder = deployment_name or "local"
    remote_prefix = f"{GCS_PREFIX}/pending/{deployment_folder}/{flow_run_id}"
    client = storage.Client(project=constants.PROJECT_NAME[env])
    bucket = client.bucket(GCS_BUCKET_NAME)
    for path in artifact_paths:
        blob_name = f"{remote_prefix}/{path.name}"
        blob = bucket.blob(blob_name)
        if not blob.exists(client=client):
            blob.upload_from_filename(
                str(path), content_type="application/json", if_generation_match=0
            )
    print(f"OpenMetadata: artefatos enviados para gs://{GCS_BUCKET_NAME}/{remote_prefix}")


def ingest_dbt_artifacts(  # noqa: PLR0913
    artifacts_path: Path,
    upload_to_gcs: bool = True,
    env: Optional[str] = None,
    deployment_name: Optional[str] = None,
    flow_run_id: Optional[object] = None,
    timeout_seconds: int = CLI_TIMEOUT_SECONDS,
) -> list[Path]:
    """Ingere artefatos dbt e opcionalmente envia falhas ao GCS."""
    successful_artifact_paths = []
    failed_artifact_paths = []

    try:
        run_results_paths = sorted(Path(artifacts_path).rglob("run_results_*.json"))
        if not run_results_paths:
            print("OpenMetadata: nenhum run_results.json para ingerir")
            return successful_artifact_paths

        with tempfile.TemporaryDirectory(prefix="openmetadata-ingestion-") as temporary_dir:
            temporary_path = Path(temporary_dir)
            for run_results_path in run_results_paths:
                suffix = run_results_path.name.removeprefix("run_results_")
                manifest_path = run_results_path.with_name(f"manifest_{suffix}")
                if not manifest_path.is_file():
                    print(
                        "OpenMetadata: manifest correspondente não encontrado para "
                        f"{run_results_path.name}"
                    )
                    continue

                try:
                    ingestion_manifest_path, ingestion_run_results_path = (
                        _prepare_dbt_artifact_pair(
                            manifest_path,
                            run_results_path,
                            temporary_path / suffix.removesuffix(".json"),
                        )
                    )
                    config_path = _create_dbt_ingestion_config(
                        ingestion_manifest_path,
                        ingestion_run_results_path,
                    )
                    pending_dimensions = {}
                    try:
                        dimensions = get_dbt_run_dimensions(
                            ingestion_manifest_path,
                            ingestion_run_results_path,
                        )
                        # A ingestão do resultado atualiza o índice do caso com a dimensão.
                        pending_dimensions = sync_dbt_test_dimensions(dimensions)
                    except (OSError, TypeError, ValueError) as error:
                        print(f"OpenMetadata: falha não fatal ao classificar testes dbt: {error}")

                    success = _run_cli(
                        config_path=config_path,
                        artifact_name=run_results_path.name,
                        extra_environment={
                            "OPENMETADATA_DBT_MANIFEST_PATH": str(ingestion_manifest_path),
                            "OPENMETADATA_DBT_RUN_RESULTS_PATH": str(ingestion_run_results_path),
                        },
                        timeout_seconds=timeout_seconds,
                    )
                except (KeyError, OSError, TypeError, ValueError, yaml.YAMLError) as error:
                    print(f"OpenMetadata: falha ao preparar {run_results_path.name}: {error}")
                    success = False

                if success:
                    successful_artifact_paths.append(run_results_path)
                    # O conector cria as definições que ainda não existiam.
                    sync_dbt_test_dimensions(pending_dimensions)
                else:
                    failed_artifact_paths.extend([manifest_path, run_results_path])

        if failed_artifact_paths and upload_to_gcs:
            _upload_artifacts_to_gcs(
                failed_artifact_paths,
                env,
                deployment_name,
                flow_run_id,
            )
        if not failed_artifact_paths:
            print("OpenMetadata: ingestão concluída com sucesso")
    except Exception as error:
        print(f"OpenMetadata: falha não fatal na ingestão: {error}")

    return successful_artifact_paths

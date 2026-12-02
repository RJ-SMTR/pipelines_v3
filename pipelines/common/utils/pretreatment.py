# -*- coding: utf-8 -*-
"""Functions to pretreat data"""

import re
import unicodedata
from datetime import datetime
from typing import Callable, Optional

import pandas as pd
import pytz

from pipelines.common import constants
from pipelines.common.capture.default_capture.utils import SourceCaptureContext


def normalize_text(
    text: str,
    snake_case: bool = False,
    case: Optional[str] = None,
    remove_multiple_spaces: bool = True,
) -> str:
    """
    Normaliza um texto removendo acentos e caracteres especiais.

    Args:
        text (str): Texto a ser normalizado.
        snake_case (bool): Se deve substituir espaços por underscores.
        case (str): "lower", "upper" ou None.
        remove_multiple_spaces (bool): Se deve remover espaços múltiplos.

    Returns:
        str: Texto normalizado.
    """
    if not text:
        return ""

    text = unicodedata.normalize("NFD", text)
    text = re.sub(r"[^A-Za-z0-9 ]", "", text)

    if remove_multiple_spaces:
        text = re.sub(r"\s+", " ", text).strip()

    if snake_case:
        text = text.replace(" ", "_")

    if case == "lower":
        text = text.lower()
    elif case == "upper":
        text = text.upper()

    return text


def transform_to_nested_structure(
    data: pd.DataFrame,
    primary_keys: list,
) -> pd.DataFrame:
    """
    Transforma colunas do DataFrame na coluna content no formato Json
    agrupando pelas primary keys

    Args:
        data (pd.DataFrame): DataFrame para aplicar o tratamento
        primary_keys (list): Lista de primary keys

    Returns:
        pd.DataFrame: Dataframe contendo as colunas listadas nas primary keys + coluna content
    """
    content_columns = [c for c in data.columns if c not in primary_keys]
    data["content"] = data[content_columns].to_json(orient="records", lines=True).splitlines()
    return data[[*primary_keys, "content"]]


def strip_string_columns(
    data: pd.DataFrame,
    context: Optional[SourceCaptureContext] = None,  # noqa: ARG001
) -> pd.DataFrame:
    """
    Aplica a função strip em todas as colunas do formato string
    de um DataFrame. Pode ser usada como pretreat_func de um SourceTable.

    Args:
        data (pd.DataFrame): Dataframe a ser tratado
        context (Optional[SourceCaptureContext]): Contexto da captura (não utilizado)

    Returns:
        pd.DataFrame: Dataframe tratado
    """
    for col in data.columns[data.dtypes == "object"].to_list():
        try:
            data[col] = data[col].str.strip()
        except AttributeError as e:
            print(f"Error {e} on column {col}")
    return data


def add_context_columns(
    data: pd.DataFrame,
    context: Optional[SourceCaptureContext] = None,
) -> pd.DataFrame:
    """
    Adiciona colunas com valor fixo definidas em extra_parameters["context_columns"].
    Pode ser usada como pretreat_func de um SourceTable para gravar no content
    informações da execução que não estão nos dados de origem.

    Args:
        data (pd.DataFrame): Dataframe a ser tratado
        context (Optional[SourceCaptureContext]): Contexto da captura

    Returns:
        pd.DataFrame: Dataframe com as colunas adicionadas
    """
    extra_parameters = (context.extra_parameters if context else None) or {}
    for column, value in (extra_parameters.get("context_columns") or {}).items():
        data[column] = value
    return data


def raise_if_column_isna(
    column_name: str,
) -> Callable[[pd.DataFrame, datetime, list], pd.DataFrame]:
    """
    Cria uma função de validação que lança um erro caso a coluna especificada contenha valores nulos

    Args:
        column_name (str): Nome da coluna a ser validada

    Returns:
        Callable[[pd.DataFrame, datetime, list], pd.DataFrame]:
        Uma função que recebe um DataFrame, um timestamp e chaves primárias,
        validando a coluna especificada
    """

    def func(
        data: pd.DataFrame,
        context: SourceCaptureContext,  # noqa: ARG001
    ):
        if not data[data[column_name].isna()].empty:
            raise ValueError(f"A coluna {column_name} está nula")
        return data

    return func


def create_timestamp_captura(timestamp: datetime) -> str:
    """
    Cria o valor para a coluna timestamp_captura

    Args:
        timestamp (datetime): timestamp a ser escrita

    Returns:
        str: Valor a ser escrito na coluna timestamp_captura
    """

    return timestamp.astimezone(tz=pytz.timezone(constants.TIMEZONE)).strftime(
        "%Y-%m-%d %H:%M:%S-03:00"
    )

# -*- coding: utf-8 -*-
"""Tasks de captura dos dados da Jaé"""

from prefect import task
from prefect.cache_policies import NO_CACHE
from sqlalchemy import create_engine, text

from pipelines.common.capture.default_capture.utils import SourceCaptureContext
from pipelines.common.capture.jae import constants
from pipelines.common.capture.jae.utils import (
    create_jae_extractor,
    get_jae_database_settings,
)
from pipelines.common.utils.database import create_database_url
from pipelines.common.utils.secret import get_env_secret


@task(cache_policy=NO_CACHE)
def create_jae_general_extractor(context: SourceCaptureContext):
    """Cria a extração de tabelas da Jaé"""
    credentials = get_env_secret(constants.JAE_SECRET_PATH)
    return create_jae_extractor(credentials=credentials, context=context)


@task(cache_policy=NO_CACHE)
def create_payment_order_check_jae_extractor(context: SourceCaptureContext):
    """
    Cria a extração para tabelas que devem ser capturadas depois da geração da ordem de pagamento.
    """
    credentials = get_env_secret(constants.JAE_SECRET_PATH)
    ressarcimento_db_name = "ressarcimento_db"
    ressarcimento_database = get_jae_database_settings(database_name=ressarcimento_db_name)
    query_data_ordem = text("""
        SELECT MAX(data_ordem)::date = CURRENT_DATE AS is_today
        FROM ordem_pagamento
    """)
    ressarcimento_db_engine = create_engine(
        url=create_database_url(
            engine=ressarcimento_database["engine"],
            host=ressarcimento_database["host"],
            user=credentials["user"],
            password=credentials["password"],
            database=ressarcimento_db_name,
        )
    )

    with ressarcimento_db_engine.connect() as connection:
        is_op_updated = connection.execute(query_data_ordem).scalar()

    if not is_op_updated:
        raise ValueError("A ordem pagamento ainda não foi gerada!")

    return create_jae_extractor(credentials=credentials, context=context)

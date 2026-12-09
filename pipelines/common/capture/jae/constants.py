# -*- coding: utf-8 -*-
"""
Valores constantes para captura de dados da Jaé
"""

from datetime import datetime
from zoneinfo import ZoneInfo

from pipelines.common import constants as smtr_constants
from pipelines.common.utils.pretreatment import raise_if_column_isna

JAE_SOURCE_NAME = "jae"

JAE_DATABASE_SETTINGS = {
    "principal_db": {
        "engine": "mysql",
        "host": "10.60.14.142",
    },
    "tarifa_db": {
        "engine": "postgresql",
        "host": "10.128.0.59",
    },
    "transacao_db": {
        "engine": "postgresql",
        "host": "10.128.0.62",
    },
    "tracking_db": {
        "engine": "postgresql",
        "host": "10.128.15.195",
    },
    "ressarcimento_db": {
        "engine": "postgresql",
        "host": "10.128.15.246",
    },
    "gratuidade_db": {
        "engine": "postgresql",
        "host": "10.128.15.247",
    },
    "fiscalizacao_db": {
        "engine": "postgresql",
        "host": "10.128.15.248",
    },
    "atm_gateway_db": {
        "engine": "postgresql",
        "host": "10.128.15.249",
    },
    "device_db": {
        "engine": "postgresql",
        "host": "10.128.15.250",
    },
    "erp_integracao_db": {
        "engine": "postgresql",
        "host": "10.128.15.251",
    },
    "financeiro_db": {
        "engine": "postgresql",
        "host": "10.128.15.252",
    },
    "midia_db": {
        "engine": "postgresql",
        "host": "10.128.15.253",
    },
    "processador_transacao_db": {
        "engine": "postgresql",
        "host": "10.128.0.64",
    },
    "atendimento_db": {
        "engine": "postgresql",
        "host": "10.128.0.65",
    },
    "gateway_pagamento_db": {
        "engine": "postgresql",
        "host": "10.128.0.66",
    },
    # "iam_db": {
    #     "engine": "mysql",
    #     "host": "10.128.0.120",
    # },
    "vendas_db": {
        "engine": "postgresql",
        "host": "10.128.0.31",
    },
    "estacionamento_db": {
        "engine": "postgresql",
        "host": "10.60.7.134",
    },
}

JAE_SECRET_PATH = "smtr_jae_access_data"
JAE_PRIVATE_BUCKET_NAMES = {"prod": "rj-smtr-jae-private", "dev": "rj-smtr-dev-private"}
ALERT_WEBHOOK = "alertas_bilhetagem"

TRANSACAO_TABLE_ID = "transacao"
TRANSACAO_RIOCARD_TABLE_ID = "transacao_riocard"
GPS_VALIDADOR_TABLE_ID = "gps_validador"
TRANSACAO_ERRO_TABLE_ID = "transacao_erro"
TRANSACAO_ORDEM_TABLE_ID = "transacao_ordem"
INTEGRACAO_TABLE_ID = "integracao_transacao"
TRANSACAO_RETIFICADA_TABLE_ID = "transacao_retificada"
LANCAMENTO_TABLE_ID = "lancamento"
CLIENTE_TABLE_ID = "cliente"
GRATUIDADE_TABLE_ID = "gratuidade"
ESTUDANTE_TABLE_ID = "estudante"
LAUDO_PCD_TABLE_ID = "laudo_pcd"
MOVIMENTO_ESTACIONAMENTO_VEICULO_TABLE_ID = "movimento_estacionamento_veiculo"
ESTACIONAMENTO_VEICULO_TABLE_ID = "estacionamento_veiculo"
VEICULO_TABLE_ID = "veiculo"
VEICULO_CLIENTE_TABLE_ID = "veiculo_cliente"
FISCALIZACAO_VEICULO_TABLE_ID = "fiscalizacao_veiculo"
DENUNCIA_TABLE_ID = "denuncia"
FISCALIZACAO_TABLE_ID = "fiscalizacao"


JAE_TABLE_CAPTURE_PARAMS = {
    TRANSACAO_TABLE_ID: {
        "query": """
            SELECT
                *
            FROM
                transacao
            WHERE
                data_processamento >= timestamp '{start}' - INTERVAL '{delay} minutes'
                AND data_processamento < timestamp '{end}' - INTERVAL '{delay} minutes'
        """,
        "database": "transacao_db",
        "capture_delay_minutes": {"0": 0, "2025-03-26 15:36:00": 5},
    },
    TRANSACAO_RIOCARD_TABLE_ID: {
        "query": """
                SELECT
                    *
                FROM
                    transacao_riocard
                WHERE
                    data_processamento >= timestamp '{start}' - INTERVAL '{delay} minutes'
                    AND data_processamento < timestamp '{end}' - INTERVAL '{delay} minutes'
            """,
        "database": "transacao_db",
        "capture_delay_minutes": {"0": 0, "2025-03-26 15:36:00": 5},
    },
    GPS_VALIDADOR_TABLE_ID: {
        "query": """
                SELECT
                    *
                FROM
                    tracking_detalhe
                WHERE
                    data_tracking >= timestamp '{start}' - INTERVAL '{delay} minutes'
                    AND data_tracking < timestamp '{end}' - INTERVAL '{delay} minutes'
            """,
        "database": "tracking_db",
        "capture_delay_minutes": {"0": 0, "2025-03-26 15:31:00": 10},
    },
    TRANSACAO_ERRO_TABLE_ID: {
        "query": """
                SELECT
                    *
                FROM
                    transacao_erro
                WHERE
                    dt_inclusao >= timestamp '{start}' - INTERVAL '{delay} minutes'
                    AND dt_inclusao < timestamp '{end}' - INTERVAL '{delay} minutes'
                ORDER BY dt_inclusao
            """,
        "database": "processador_transacao_db",
        "capture_delay_minutes": {"0": 5},
    },
    TRANSACAO_ORDEM_TABLE_ID: {
        "query": """
                SELECT
                    id,
                    id_ordem_ressarcimento,
                    data_processamento,
                    data_transacao
                FROM
                    transacao
                WHERE
                    data_processamento >= '{start}'
                    AND data_processamento <= '{end}'
                    AND id_ordem_ressarcimento IS NOT NULL
                ORDER BY data_processamento
            """,
        "database": "transacao_db",
    },
    TRANSACAO_RETIFICADA_TABLE_ID: {
        "query": """
                SELECT
                    r.*,
                    t.data_transacao
                FROM
                    transacao_retificada r
                JOIN transacao t on r.id_transacao = t.id
                WHERE
                    data_retificacao >= timestamp '{start}' - INTERVAL '5 minutes'
                    AND data_retificacao < timestamp '{end}' - INTERVAL '5 minutes'
            """,
        "database": "transacao_db",
    },
    INTEGRACAO_TABLE_ID: {
        "database": "ressarcimento_db",
        "query": """
                SELECT
                    *
                FROM
                    integracao_transacao
                WHERE
                    data_inclusao BETWEEN '{start}'
                    AND '{end}'
                ORDER BY data_inclusao
            """,
    },
    LANCAMENTO_TABLE_ID: {
        "query": """
            SELECT
                l.*,
                m.cd_tipo_movimento,
                tm.ds_tipo_movimento
            FROM
                lancamento l
            LEFT JOIN
                movimento m
            USING(id_movimento)
            LEFT JOIN
                tipo_movimento tm
            USING(cd_tipo_movimento)
            WHERE
                l.dt_lancamento >= timestamp '{start}' - INTERVAL '{delay} minutes'
                AND l.dt_lancamento < timestamp '{end}' - INTERVAL '{delay} minutes'
            """,
        "database": "financeiro_db",
        "capture_delay_minutes": {"0": 5, "2025-12-12 22:53:00": 1440},
    },
    FISCALIZACAO_TABLE_ID: {
        "query": """
                SELECT
                    f.*,
                    t.descricao as descricao_tipo_fiscalizacao
                FROM
                    fiscalizacao f
                LEFT JOIN
                    tipo_fiscalizacao t on f.id_tipo_fiscalizacao = t.id
                WHERE
                    f.dt_inclusao >= timestamp '{start}' - INTERVAL '{delay} minutes'
                    AND f.dt_inclusao < timestamp '{end}' - INTERVAL '{delay} minutes'
            """,
        "database": "fiscalizacao_db",
        "capture_delay_minutes": {"0": 5},
    },
    "linha": {
        "query": """
            SELECT
                *
            FROM
                LINHA
        """,
        "database": "principal_db",
        "primary_keys": ["CD_LINHA"],
        "capture_flow": "auxiliar",
    },
    "produto": {
        "query": """
            SELECT
                *
            FROM
                PRODUTO
            WHERE
                DT_INCLUSAO BETWEEN '{start}'
                AND '{end}'
        """,
        "database": "principal_db",
        "primary_keys": ["CD_PRODUTO"],
        "capture_flow": "auxiliar",
    },
    "operadora_transporte": {
        "query": """
            SELECT
                o.*,
                m.DS_TIPO_MODAL
            FROM
                OPERADORA_TRANSPORTE o
            LEFT JOIN
                TIPO_MODAL m
            ON
                o.CD_TIPO_MODAL = m.CD_TIPO_MODAL
            WHERE
                DT_INCLUSAO BETWEEN '{start}'
                AND '{end}'
        """,
        "database": "principal_db",
        "primary_keys": ["CD_OPERADORA_TRANSPORTE"],
        "capture_flow": "auxiliar",
    },
    CLIENTE_TABLE_ID: {
        "query": """
            SELECT
                c.*
            FROM
                CLIENTE c
            WHERE
                DT_CADASTRO BETWEEN '{start}'
                AND '{end}'
        """,
        "database": "principal_db",
        "primary_keys": ["CD_CLIENTE"],
        "pre_treatment_reader_args": {"dtype": {"NR_DOCUMENTO": "object"}},
        "save_bucket_names": JAE_PRIVATE_BUCKET_NAMES,
        "capture_flow": "auxiliar",
    },
    "pessoa_fisica": {
        "query": """
            SELECT
                p.*,
                c.DT_CADASTRO
            FROM
                PESSOA_FISICA p
            JOIN
                CLIENTE c
            ON
                p.CD_CLIENTE = c.CD_CLIENTE
            WHERE
                c.DT_CADASTRO BETWEEN '{start}'
                AND '{end}'
        """,
        "database": "principal_db",
        "primary_keys": ["CD_CLIENTE"],
        "save_bucket_names": JAE_PRIVATE_BUCKET_NAMES,
        "capture_flow": "auxiliar",
    },
    GRATUIDADE_TABLE_ID: {
        "query": """
            SELECT
                g.*,
                t.descricao AS tipo_gratuidade
            FROM
                gratuidade g
            LEFT JOIN
                tipo_gratuidade t
            ON
                g.id_tipo_gratuidade = t.id
            WHERE
                data_inclusao BETWEEN '{start}'
                AND '{end}'
        """,
        "database": "gratuidade_db",
        "primary_keys": ["id"],
        "save_bucket_names": JAE_PRIVATE_BUCKET_NAMES,
        "capture_flow": "auxiliar",
    },
    "consorcio": {
        "query": """
            SELECT
                *
            FROM
                CONSORCIO
            WHERE
                DT_INCLUSAO BETWEEN '{start}'
                AND '{end}'
        """,
        "database": "principal_db",
        "primary_keys": ["CD_CONSORCIO"],
        "capture_flow": "auxiliar",
    },
    "percentual_rateio_integracao": {
        "query": """
            SELECT
                *
            FROM
                percentual_rateio_integracao
            WHERE
                dt_inclusao BETWEEN '{start}'
                AND '{end}'
        """,
        "database": "ressarcimento_db",
        "primary_keys": ["id"],
        "capture_flow": "auxiliar",
    },
    "linha_tarifa": {
        "query": """
            SELECT
                *
            FROM
                linha_tarifa
            WHERE
                dt_inclusao BETWEEN '{start}'
                AND '{end}'
        """,
        "database": "tarifa_db",
        "primary_keys": [
            "cd_linha",
            "nr_sequencia",
        ],
        "capture_flow": "auxiliar",
    },
    "linha_consorcio": {
        "query": """
            SELECT
                *
            FROM
                LINHA_CONSORCIO
            WHERE
                DT_INCLUSAO BETWEEN '{start}'
                AND '{end}'
                OR DT_FIM_VALIDADE BETWEEN DATE('{start}')
                AND DATE('{end}')
        """,
        "database": "principal_db",
        "primary_keys": [
            "CD_CONSORCIO",
            "CD_LINHA",
        ],
        "capture_flow": "auxiliar",
    },
    "linha_consorcio_operadora_transporte": {
        "query": """
            SELECT
                *
            FROM
                LINHA_CONSORCIO_OPERADORA_TRANSPORTE
            WHERE
                DT_INCLUSAO BETWEEN '{start}'
                AND '{end}'
                OR DT_FIM_VALIDADE BETWEEN DATE('{start}')
                AND DATE('{end}')
        """,
        "database": "principal_db",
        "primary_keys": [
            "CD_CONSORCIO",
            "CD_OPERADORA_TRANSPORTE",
            "CD_LINHA",
        ],
        "capture_flow": "auxiliar",
    },
    "endereco": {
        "query": """
            SELECT
                *
            FROM
                ENDERECO
            WHERE
                DT_INCLUSAO BETWEEN '{start}'
                AND '{end}'
                OR
                DT_INATIVACAO BETWEEN '{start}'
                AND '{end}'
        """,
        "database": "principal_db",
        "primary_keys": [
            "NR_SEQ_ENDERECO",
        ],
        "save_bucket_names": JAE_PRIVATE_BUCKET_NAMES,
        "capture_flow": "auxiliar",
    },
    ESTUDANTE_TABLE_ID: {
        "query": """
            SELECT
                *
            FROM
                estudante
            WHERE
                data_inclusao BETWEEN '{start}'
                AND '{end}'
        """,
        "database": "gratuidade_db",
        "primary_keys": [],
        "capture_flow": "auxiliar",
        "save_bucket_names": JAE_PRIVATE_BUCKET_NAMES,
        "first_timestamp": datetime(2025, 9, 16, 0, 0, 0, tzinfo=ZoneInfo(smtr_constants.TIMEZONE)),
    },
    "escola": {
        "query": """
            SELECT
                *
            FROM
                escola
            WHERE
                data_inclusao BETWEEN '{start}'
                AND '{end}'
        """,
        "database": "gratuidade_db",
        "primary_keys": ["codigo_escola"],
        "capture_flow": "auxiliar",
        "save_bucket_names": JAE_PRIVATE_BUCKET_NAMES,
        "first_timestamp": datetime(2025, 9, 16, 0, 0, 0, tzinfo=ZoneInfo(smtr_constants.TIMEZONE)),
    },
    LAUDO_PCD_TABLE_ID: {
        "query": """
            SELECT
                *
            FROM
                laudo_pcd
            WHERE
                data_inclusao BETWEEN '{start}'
                AND '{end}'
        """,
        "database": "gratuidade_db",
        "primary_keys": ["id"],
        "capture_flow": "auxiliar",
        "save_bucket_names": JAE_PRIVATE_BUCKET_NAMES,
        "first_timestamp": datetime(2025, 9, 16, 0, 0, 0, tzinfo=ZoneInfo(smtr_constants.TIMEZONE)),
    },
    "device_operadora": {
        "query": """
            SELECT
                dop.*,
                d.nr_serial,
                d.id_tipo_device
            FROM
                device_operadora dop
            JOIN
                device d
            ON
                dop.id_device = d.id
            WHERE
                dop.data_inclusao BETWEEN '{start}'
                AND '{end}'
                OR
                dop.data_desassociacao BETWEEN '{start}'
                AND '{end}'
        """,
        "database": "device_db",
        "primary_keys": [
            "id",
        ],
        "save_bucket_names": JAE_PRIVATE_BUCKET_NAMES,
        "capture_flow": "auxiliar",
        "first_timestamp": datetime(2026, 1, 15, 0, 0, 0, tzinfo=ZoneInfo(smtr_constants.TIMEZONE)),
    },
    "ordem_ressarcimento": {
        "query": """
                SELECT
                    *
                FROM
                    ordem_ressarcimento
                WHERE
                    data_inclusao BETWEEN '{start}'
                    AND '{end}'
            """,
        "database": "ressarcimento_db",
        "primary_keys": ["id"],
        "capture_flow": "ordem_pagamento",
        "pretreat_funcs": [raise_if_column_isna(column_name="id_ordem_pagamento")],
    },
    "ordem_pagamento": {
        "query": """
                SELECT
                    *
                FROM
                    ordem_pagamento
                WHERE
                    data_inclusao BETWEEN '{start}'
                    AND '{end}'
            """,
        "database": "ressarcimento_db",
        "primary_keys": ["id"],
        "capture_flow": "ordem_pagamento",
    },
    "ordem_pagamento_consorcio_operadora": {
        "query": """
                SELECT
                    *
                FROM
                    ordem_pagamento_consorcio_operadora
                WHERE
                    data_inclusao BETWEEN '{start}'
                    AND '{end}'
            """,
        "database": "ressarcimento_db",
        "primary_keys": ["id"],
        "capture_flow": "ordem_pagamento",
    },
    "ordem_pagamento_consorcio": {
        "query": """
                SELECT
                    *
                FROM
                    ordem_pagamento_consorcio
                WHERE
                    data_inclusao BETWEEN '{start}'
                    AND '{end}'
            """,
        "database": "ressarcimento_db",
        "primary_keys": ["id"],
        "capture_flow": "ordem_pagamento",
    },
    "ordem_rateio": {
        "query": """
                SELECT
                    *
                FROM
                    ordem_rateio
                WHERE
                    data_inclusao BETWEEN '{start}'
                    AND '{end}'
            """,
        "database": "ressarcimento_db",
        "primary_keys": ["id"],
        "capture_flow": "ordem_pagamento",
        "pretreat_funcs": [raise_if_column_isna(column_name="id_ordem_pagamento")],
    },
    # "ordem_pagamento_estacionamento": {
    #     "query": """
    #             SELECT
    #                 *
    #             FROM
    #                 ordem_pagamento_estacionamento
    #             WHERE
    #                 data_inclusao BETWEEN '{start}'
    #                 AND '{end}'
    #         """,
    #     "database": "ressarcimento_db",
    #     "primary_keys": ["id"],
    #     "capture_flow": "ordem_pagamento",
    # },
    "linha_sem_ressarcimento": {
        "query": """
                SELECT
                    *
                FROM
                    linha_sem_ressarcimento
                WHERE
                    dt_inclusao BETWEEN '{start}'
                    AND '{end}'
            """,
        "database": "ressarcimento_db",
        "primary_keys": ["id_linha"],
        "capture_flow": "ordem_pagamento",
    },
    MOVIMENTO_ESTACIONAMENTO_VEICULO_TABLE_ID: {
        "query": """
                SELECT
                    m.*,
                    e.id_veiculo_cliente,
                    e.latitude,
                    e.longitude,
                    e.area_codigo
                FROM
                    movimento_estacionamento_veiculo m
                JOIN estacionamento_veiculo e ON m.id_estacionamento_veiculo = e.id
                WHERE
                    m.data_inclusao >= timestamp '{start}' - INTERVAL '{delay} minutes'
                    AND m.data_inclusao < timestamp '{end}' - INTERVAL '{delay} minutes'
            """,
        "database": "estacionamento_db",
        "capture_delay_minutes": {"0": 5},
    },
    ESTACIONAMENTO_VEICULO_TABLE_ID: {
        "query": """
                SELECT
                    *
                FROM
                    estacionamento_veiculo
                WHERE
                    data_inclusao >= timestamp '{start}' - INTERVAL '{delay} minutes'
                    AND data_inclusao < timestamp '{end}' - INTERVAL '{delay} minutes'
            """,
        "database": "estacionamento_db",
        "capture_delay_minutes": {"0": 5},
    },
    FISCALIZACAO_VEICULO_TABLE_ID: {
        "query": """
                SELECT
                    *
                FROM
                    fiscalizacao_veiculo
                WHERE
                    data_inclusao >= timestamp '{start}' - INTERVAL '{delay} minutes'
                    AND data_inclusao < timestamp '{end}' - INTERVAL '{delay} minutes'
            """,
        "database": "estacionamento_db",
        "capture_delay_minutes": {"0": 5},
    },
    DENUNCIA_TABLE_ID: {
        "query": """
            SELECT
                *
            FROM
                denuncia
            WHERE
                data_inclusao >= timestamp '{start}' - INTERVAL '{delay} minutes'
                AND data_inclusao < timestamp '{end}' - INTERVAL '{delay} minutes'
                """,
        "database": "estacionamento_db",
        "capture_delay_minutes": {"0": 5},
    },
    VEICULO_TABLE_ID: {
        "query": """
                SELECT
                    *
                FROM
                    veiculo
                WHERE
                    data_inclusao >= timestamp '{start}'
                    AND data_inclusao < timestamp '{end}'
            """,
        "database": "estacionamento_db",
        "primary_keys": ["id"],
        "capture_flow": "riorotativo_auxiliar",
    },
    VEICULO_CLIENTE_TABLE_ID: {
        "query": """
                SELECT
                    *
                FROM
                    veiculo_cliente
                WHERE
                    (data_inclusao >= timestamp '{start}'
                    AND data_inclusao < timestamp '{end}')
                    OR (data_inativacao >= timestamp '{start}'
                    AND data_inativacao < timestamp '{end}')
            """,
        "database": "estacionamento_db",
        "primary_keys": ["id"],
        "capture_flow": "riorotativo_auxiliar",
    },
    "teste_replicacao": {
        "query": """
            SELECT
                NOW() AS checked_at,
                pg_is_in_recovery() AS is_replica,
                pg_last_xact_replay_timestamp() AS last_replay_at,
                NOW() - pg_last_xact_replay_timestamp() AS replication_delay;
        """,
        "database": "estacionamento_db",
    },
}

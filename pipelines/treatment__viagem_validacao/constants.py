# -*- coding: utf-8 -*-
"""
Valores constantes para materialização dos dados de viagem validação
"""

from datetime import datetime
from zoneinfo import ZoneInfo

from pipelines.common import constants as smtr_constants
from pipelines.common.treatment.default_treatment.utils import DBTSelector, DBTTest

# from pipelines.treatment__gps_cittati import constants as gps_cittati_constants
from pipelines.treatment__gps_conecta import constants as gps_conecta_constants
from pipelines.treatment__gps_conecta_sistema_rio import (
    constants as gps_conecta_sistema_rio_constants,
)
from pipelines.treatment__gps_maxtrack import constants as gps_maxtrack_constants
from pipelines.treatment__gps_zirix import constants as gps_zirix_constants
from pipelines.treatment__planejamento_diario import constants as planejamento_constants
from pipelines.treatment__viagem_informada import constants as viagem_informada_constants

VIAGEM_VALIDACAO_TEST = DBTTest(
    test_select="viagem_validacao viagem_valida",
    exclude=(
        "check_viagem_completa__viagens_remuneradas teto_viagens__viagens_remuneradas"
        " test_consistencia_calendario__viagem_validacao"
        " dbt_utils__relationships_where__data_id_viagem__viagem_valida"
        " particao_atualizada__aux_viagem_temperatura"
    ),
    delay_days_start=6,
    truncate_date=True,
)

VIAGEM_VALIDACAO_SELECTOR = DBTSelector(
    name="viagem_validacao",
    initial_datetime=datetime(2026, 8, 1, 0, 0, 0, tzinfo=ZoneInfo(smtr_constants.TIMEZONE)),
    flow_folder_name="treatment__viagem_validacao",
    data_sources=[
        viagem_informada_constants.VIAGEM_INFORMADA_SELECTOR,
        planejamento_constants.PLANEJAMENTO_DIARIO_SELECTOR,
        gps_conecta_constants.GPS_CONECTA_SELECTOR,
        gps_maxtrack_constants.GPS_MAXTRACK_SELECTOR,
        gps_conecta_sistema_rio_constants.GPS_CONECTA_SISTEMA_RIO_SELECTOR,
        # gps_cittati_constants.GPS_CITTATI_SELECTOR,
        gps_zirix_constants.GPS_ZIRIX_SELECTOR,
    ],
    post_test=VIAGEM_VALIDACAO_TEST,
)

SNAPSHOT_VIAGEM_VALIDACAO_SELECTOR = DBTSelector(
    name="snapshot_viagem_validacao",
    initial_datetime=VIAGEM_VALIDACAO_SELECTOR.initial_datetime,
    flow_folder_name="treatment__viagem_validacao",
)

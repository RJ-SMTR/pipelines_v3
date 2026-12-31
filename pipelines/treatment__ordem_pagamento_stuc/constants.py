# -*- coding: utf-8 -*-
"""
Valores constantes para materialização das ordens de pagamento do STUC
"""

from datetime import datetime
from zoneinfo import ZoneInfo

from pipelines.common import constants as smtr_constants
from pipelines.common.treatment.default_treatment.utils import DBTSelector, DBTTest
from pipelines.treatment__financeiro_bilhetagem import (
    constants as treatment__financeiro_bilhetagem_constants,
)
from pipelines.treatment__transacao import (
    constants as treatment__transacao_constants,
)
from pipelines.treatment__transacao_ordem import (
    constants as treatment__transacao_ordem_constants,
)

ORDEM_PAGAMENTO_STUC_PRE_TEST = DBTTest(
    test_select=(
        "not_null__id_ordem_pagamento_consorcio_operador_dia__transacao "
        "not_null__data_ordem__transacao "
        "test_jae_captura_ordem_pagamento_stuc"
    ),
    truncate_date=True,
    delay_days_start=1,
)

ORDEM_PAGAMENTO_STUC_SELECTOR = DBTSelector(
    name="cadastro_veiculo",
    initial_datetime=datetime(2027, 1, 4, 0, 0, 0, tzinfo=ZoneInfo(smtr_constants.TIMEZONE)),
    flow_folder_name="treatment__ordem_pagamento_stuc",
    data_sources=[
        treatment__financeiro_bilhetagem_constants.FINANCEIRO_BILHETAGEM_SELECTOR,
        treatment__transacao_ordem_constants.TRANSACAO_ORDEM_SELECTOR,
        treatment__transacao_constants.TRANSACAO_SELECTOR,
    ],
    pre_test=ORDEM_PAGAMENTO_STUC_PRE_TEST,
)

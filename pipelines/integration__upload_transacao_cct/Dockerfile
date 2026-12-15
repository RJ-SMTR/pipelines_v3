ARG BASE_IMAGE_TAG=latest
FROM ghcr.io/rj-smtr/pipelines_v3:${BASE_IMAGE_TAG}

USER root

LABEL org.opencontainers.image.source=https://github.com/rj-smtr/pipelines_v3

WORKDIR /opt/prefect/pipelines_v3

COPY ./pyproject.toml ./uv.lock /opt/prefect/pipelines_v3/

COPY ./pipelines/capture__cct_pagamento ./pipelines/capture__cct_pagamento/

COPY ./pipelines/integration__upload_transacao_cct ./pipelines/integration__upload_transacao_cct/


COPY ./pipelines/common/ ./pipelines/common/


RUN sh ./pipelines/common/scripts/install-openmetadata.sh dbt

RUN uv sync --all-packages --frozen --no-dev --no-build

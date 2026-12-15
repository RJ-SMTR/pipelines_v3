ARG BASE_IMAGE_TAG=latest
FROM ghcr.io/rj-smtr/pipelines_v3:${BASE_IMAGE_TAG}

USER root

LABEL org.opencontainers.image.source=https://github.com/rj-smtr/pipelines_v3

WORKDIR /opt/prefect/pipelines_v3

COPY ./pyproject.toml ./uv.lock /opt/prefect/pipelines_v3/

COPY ./pipelines/integration__previnity_negativacao ./pipelines/integration__previnity_negativacao/

COPY ./pipelines/treatment__transito_autuacao ./pipelines/treatment__transito_autuacao/

COPY ./pipelines/capture__serpro_autuacao ./pipelines/capture__serpro_autuacao/

COPY ./pipelines/common/ ./pipelines/common/


RUN sh ./pipelines/common/scripts/install-openmetadata.sh dbt

RUN uv sync --all-packages --frozen --no-dev --no-build

ARG BASE_IMAGE_TAG=latest
FROM ghcr.io/rj-smtr/pipelines_v3:${BASE_IMAGE_TAG}

USER root

LABEL org.opencontainers.image.source=https://github.com/rj-smtr/pipelines_v3

WORKDIR /opt/prefect/pipelines_v3

COPY ./pyproject.toml ./uv.lock /opt/prefect/pipelines_v3/

COPY ./pipelines/treatment__viagem_informada ./pipelines/treatment__viagem_informada/

COPY ./pipelines/treatment__planejamento_diario ./pipelines/treatment__planejamento_diario/

COPY ./pipelines/capture__rioonibus_viagem_informada ./pipelines/capture__rioonibus_viagem_informada/

COPY ./pipelines/capture__maxtrack_viagem_informada ./pipelines/capture__maxtrack_viagem_informada/

COPY ./pipelines/capture__conecta_sistema_rio_viagem_informada ./pipelines/capture__conecta_sistema_rio_viagem_informada/

COPY ./pipelines/common/ ./pipelines/common/


RUN sh ./pipelines/common/scripts/install-openmetadata.sh dbt

RUN uv sync --all-packages --frozen --no-dev --no-build

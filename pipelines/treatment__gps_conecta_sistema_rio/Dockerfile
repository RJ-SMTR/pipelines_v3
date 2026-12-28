ARG BASE_IMAGE_REF
FROM ${BASE_IMAGE_REF}

# Executa como root intencionalmente (issue #925). NOSONAR
USER root

LABEL org.opencontainers.image.source=https://github.com/rj-smtr/pipelines_v3

WORKDIR /opt/prefect/pipelines_v3

COPY ./pyproject.toml ./uv.lock /opt/prefect/pipelines_v3/

COPY ./pipelines/treatment__gps_conecta_sistema_rio ./pipelines/treatment__gps_conecta_sistema_rio/

COPY ./pipelines/capture__conecta_sistema_rio_registros ./pipelines/capture__conecta_sistema_rio_registros/

COPY ./pipelines/common/ ./pipelines/common/

RUN sh ./pipelines/common/scripts/install-openmetadata.sh dbt

RUN sh ./pipelines/common/scripts/uv-sync.sh

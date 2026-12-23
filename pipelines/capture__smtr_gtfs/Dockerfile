ARG BASE_IMAGE_REF
FROM ${BASE_IMAGE_REF}

# Executa como root intencionalmente (issue #925). NOSONAR
USER root

LABEL org.opencontainers.image.source=https://github.com/rj-smtr/pipelines_v3

WORKDIR /opt/prefect/pipelines_v3

COPY ./pyproject.toml ./uv.lock /opt/prefect/pipelines_v3/

COPY ./pipelines/capture__smtr_gtfs ./pipelines/capture__smtr_gtfs/
COPY ./pipelines/treatment__gtfs ./pipelines/treatment__gtfs/
COPY ./pipelines/treatment__planejamento_diario ./pipelines/treatment__planejamento_diario/

COPY ./pipelines/common/ ./pipelines/common/

RUN sh ./pipelines/common/scripts/uv-sync.sh

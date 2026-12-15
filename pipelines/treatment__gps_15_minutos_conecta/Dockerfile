ARG BASE_IMAGE_TAG=latest
FROM ghcr.io/rj-smtr/pipelines_v3:${BASE_IMAGE_TAG}

USER root

LABEL org.opencontainers.image.source=https://github.com/rj-smtr/pipelines_v3

WORKDIR /opt/prefect/pipelines_v3

COPY ./pyproject.toml ./uv.lock /opt/prefect/pipelines_v3/

COPY ./pipelines/treatment__gps_15_minutos_conecta ./pipelines/treatment__gps_15_minutos_conecta/

COPY ./pipelines/capture__conecta_registros ./pipelines/capture__conecta_registros/

COPY ./pipelines/capture__conecta_realocacao ./pipelines/capture__conecta_realocacao/

COPY ./pipelines/common/ ./pipelines/common/


RUN sh ./pipelines/common/scripts/install-openmetadata.sh dbt

RUN uv sync --all-packages --frozen --no-dev --no-build

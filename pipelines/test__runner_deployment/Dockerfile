ARG BASE_IMAGE_REF
FROM ${BASE_IMAGE_REF}

# Executa como root intencionalmente (issue #925). NOSONAR
USER root

LABEL org.opencontainers.image.source=https://github.com/rj-smtr/pipelines_v3

WORKDIR /opt/prefect/pipelines_v3

COPY ./pyproject.toml ./uv.lock /opt/prefect/pipelines_v3/

COPY ./pipelines/test__runner_deployment ./pipelines/test__runner_deployment/
COPY ./pipelines/common/scripts/uv-sync.sh /usr/local/bin/uv-sync.sh

RUN sh /usr/local/bin/uv-sync.sh

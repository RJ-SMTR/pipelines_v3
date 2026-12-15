ARG BASE_IMAGE_REF
FROM ${BASE_IMAGE_REF}

USER root

LABEL org.opencontainers.image.source=https://github.com/rj-smtr/pipelines_v3

WORKDIR /opt/prefect/pipelines_v3

COPY ./pyproject.toml ./uv.lock /opt/prefect/pipelines_v3/

COPY ./pipelines/treatment__gps_maxtrack ./pipelines/treatment__gps_maxtrack/

COPY ./pipelines/capture__maxtrack_registros ./pipelines/capture__maxtrack_registros/

COPY ./pipelines/common/ ./pipelines/common/

RUN sh ./pipelines/common/scripts/install-openmetadata.sh dbt

RUN uv sync --all-packages --frozen --no-dev --no-build

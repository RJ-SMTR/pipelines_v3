ARG BASE_IMAGE_TAG=latest
FROM ghcr.io/rj-smtr/pipelines_v3:${BASE_IMAGE_TAG}

USER root

LABEL org.opencontainers.image.source=https://github.com/rj-smtr/pipelines_v3

WORKDIR /opt/prefect/pipelines_v3

COPY ./pyproject.toml ./uv.lock /opt/prefect/pipelines_v3/

COPY ./pipelines/{{ cookiecutter.flow_type }}__{{ cookiecutter.pipeline }} ./pipelines/{{ cookiecutter.flow_type }}__{{ cookiecutter.pipeline }}/

COPY ./pipelines/common/ ./pipelines/common/

{% if cookiecutter.flow_type == "treatment" -%}
RUN sh ./pipelines/common/scripts/install-openmetadata.sh dbt

{%- endif %}

RUN uv sync --all-packages --frozen --no-dev --no-build

ARG BASE_IMAGE_TAG=latest
FROM ghcr.io/rj-smtr/pipelines_v3:${BASE_IMAGE_TAG}

USER root

LABEL org.opencontainers.image.source=https://github.com/rj-smtr/pipelines_v3

WORKDIR /opt/prefect/pipelines_v3

COPY ./pyproject.toml ./uv.lock /opt/prefect/pipelines_v3/

COPY ./pipelines/test__serpro_connection ./pipelines/test__serpro_connection/
# Mantém o REPL no WORKDIR para uso direto via `uv run python3 utils.py`.
COPY ./pipelines/test__serpro_connection/utils.py ./utils.py
COPY ./pipelines/capture__serpro_autuacao ./pipelines/capture__serpro_autuacao/

COPY ./pipelines/common/ ./pipelines/common/

RUN uv sync --all-packages --frozen --no-dev --no-build

FROM ghcr.io/rj-smtr/pipelines_v3:latest

LABEL org.opencontainers.image.source=https://github.com/rj-smtr/pipelines_v3

WORKDIR /opt/prefect/pipelines_v3

# tracepath para o diagnóstico de rota até o SERPRO (não exige NET_RAW)
RUN apt-get update \
    && apt-get install --no-install-recommends -y iputils-tracepath \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

COPY ./pyproject.toml ./uv.lock /opt/prefect/pipelines_v3/

COPY ./pipelines/test__serpro_connection ./pipelines/test__serpro_connection/
# Mantém o REPL no WORKDIR para uso direto via `uv run python3 utils.py`.
COPY ./pipelines/test__serpro_connection/utils.py ./utils.py
COPY ./pipelines/capture__serpro_autuacao ./pipelines/capture__serpro_autuacao/

COPY ./pipelines/common/ ./pipelines/common/

RUN uv sync --all-packages

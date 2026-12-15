ARG BASE_IMAGE_REF
FROM ${BASE_IMAGE_REF}

USER root

LABEL org.opencontainers.image.source=https://github.com/rj-smtr/pipelines_v3

WORKDIR /opt/prefect/pipelines_v3

COPY ./pyproject.toml ./uv.lock /opt/prefect/pipelines_v3/

COPY ./pipelines/capture__veiculo_sppo_registro_agente_verao ./pipelines/capture__veiculo_sppo_registro_agente_verao/

COPY ./pipelines/common/ ./pipelines/common/

RUN uv sync --all-packages --frozen --no-dev --no-build

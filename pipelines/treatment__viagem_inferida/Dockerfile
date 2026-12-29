ARG BASE_IMAGE_REF
FROM ${BASE_IMAGE_REF}

# Executa como root intencionalmente (issue #925). NOSONAR
USER root

LABEL org.opencontainers.image.source=https://github.com/rj-smtr/pipelines_v3

WORKDIR /opt/prefect/pipelines_v3

COPY ./pyproject.toml ./uv.lock /opt/prefect/pipelines_v3/

COPY ./pipelines/treatment__viagem_inferida ./pipelines/treatment__viagem_inferida/

COPY ./pipelines/treatment__planejamento_diario ./pipelines/treatment__planejamento_diario/

COPY ./pipelines/treatment__gps_conecta ./pipelines/treatment__gps_conecta/

COPY ./pipelines/treatment__gps_maxtrack ./pipelines/treatment__gps_maxtrack/

COPY ./pipelines/treatment__gps_zirix ./pipelines/treatment__gps_zirix/

COPY ./pipelines/treatment__gps_sonda ./pipelines/treatment__gps_sonda/

COPY ./pipelines/treatment__gps_validador ./pipelines/treatment__gps_validador/

COPY ./pipelines/treatment__cadastro ./pipelines/treatment__cadastro/

COPY ./pipelines/treatment__operadora_cnpj/ ./pipelines/treatment__operadora_cnpj/

COPY ./pipelines/capture__conecta_registros ./pipelines/capture__conecta_registros/

COPY ./pipelines/capture__conecta_realocacao ./pipelines/capture__conecta_realocacao/

COPY ./pipelines/capture__maxtrack_registros ./pipelines/capture__maxtrack_registros/

COPY ./pipelines/capture__zirix_registros ./pipelines/capture__zirix_registros/

COPY ./pipelines/capture__zirix_realocacao ./pipelines/capture__zirix_realocacao/

COPY ./pipelines/capture__sonda_registros ./pipelines/capture__sonda_registros/

COPY ./pipelines/capture__jae_gps_validador ./pipelines/capture__jae_gps_validador/

COPY ./pipelines/capture__jae_auxiliar ./pipelines/capture__jae_auxiliar/

COPY ./pipelines/common/ ./pipelines/common/


RUN sh ./pipelines/common/scripts/install-openmetadata.sh dbt

RUN sh ./pipelines/common/scripts/uv-sync.sh

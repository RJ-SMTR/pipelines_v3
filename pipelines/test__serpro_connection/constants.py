# -*- coding: utf-8 -*-
"""
Valores constantes para pipeline test__serpro_connection
"""

DEFAULT_SLEEP_SECONDS = 14400

# Intervalo entre rodadas de sondagem TCP durante o sleep (detecta intermitência)
PROBE_INTERVAL_SECONDS = 900

TCP_TIMEOUT_SECONDS = 10
IMPALA_TIMEOUT_SECONDS = 30

# Portas testadas no mesmo IP do Impala, para separar bloqueio por porta de bloqueio por host
SERPRO_EXTRA_PORTS = [443, 80, 21000]

# Controles: outro host do SERPRO e um host neutro, para separar egress do GKE de rede do SERPRO
CONTROL_TARGETS = [
    ("www.serpro.gov.br", 443),
    ("www.google.com", 443),
]

PUBLIC_DNS_SERVERS = ["8.8.8.8", "1.1.1.1"]
DNS_POINTER_MASK = 0xC0
DNS_TYPE_A = 1
IPV4_LENGTH = 4

# Mostra só o IP de saída do caminho padrão (masquerade); NÃO é o IP usado para o SERPRO
EGRESS_IP_URL = "https://api.ipify.org"

TRACEPATH_TIMEOUT_SECONDS = 120

# Portas do IP do Impala testadas com traceroute TCP (SYN real, não UDP como o tracepath)
TCP_TRACE_PORTS = [21050, 443]

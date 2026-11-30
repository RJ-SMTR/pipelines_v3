# -*- coding: utf-8 -*-
"""
Flow de diagnóstico da conexão com o Impala do SERPRO.

Executa uma escada de testes que mostra em que ponto a conexão para:
DNS (cluster x público) -> TCP em várias portas do mesmo IP -> controles ->
tracepath -> TLS -> autenticação Impala (SASL/LDAP) -> SELECT 1.
Depois repete as sondagens TCP durante o sleep para detectar intermitência
e deixa o pod disponível para acesso via kubectl exec.
"""

import errno
import os
import random
import shutil
import socket
import ssl
import struct
import subprocess
import urllib.request
from datetime import datetime
from pathlib import Path
from time import monotonic, sleep
from zoneinfo import ZoneInfo

from impala.dbapi import connect

from pipelines.capture__serpro_autuacao.tasks import _write_serpro_certificate
from pipelines.common.tasks import setup_environment
from pipelines.common.utils.prefect import flow
from pipelines.test__serpro_connection.constants import (
    CONTROL_TARGETS,
    DEFAULT_SLEEP_SECONDS,
    DNS_POINTER_MASK,
    DNS_TYPE_A,
    EGRESS_IP_URL,
    IMPALA_TIMEOUT_SECONDS,
    IPV4_LENGTH,
    PROBE_INTERVAL_SECONDS,
    PUBLIC_DNS_SERVERS,
    SERPRO_EXTRA_PORTS,
    TCP_TIMEOUT_SECONDS,
    TCP_TRACE_PORTS,
    TRACEPATH_TIMEOUT_SECONDS,
)


def classify_error(error: BaseException) -> str:
    if isinstance(error, (TimeoutError, socket.timeout)):
        return "DROP silencioso (timeout: firewall/allowlist/rota)"
    if isinstance(error, ConnectionRefusedError):
        return "RECUSADO (host responde, porta fechada)"
    if isinstance(error, ConnectionResetError):
        return "RESET (conexão derrubada pelo outro lado)"
    if isinstance(error, OSError) and error.errno in (errno.EHOSTUNREACH, errno.ENETUNREACH):
        return "INALCANÇÁVEL (ICMP unreachable/rota)"
    return "outro erro"


def describe_error(error: BaseException) -> str:
    return f"{type(error).__name__}: {error} -> {classify_error(error)}"


def probe_tcp(host: str, port: int) -> tuple[bool, str | None]:
    started = monotonic()
    try:
        with socket.create_connection((host, port), timeout=TCP_TIMEOUT_SECONDS) as conn:
            local_ip = conn.getsockname()[0]
    except OSError as error:
        print(
            f"[TCP] {host}:{port} FALHOU em {monotonic() - started:.2f} s: {describe_error(error)}"
        )
        return False, None
    print(f"[TCP] {host}:{port} OK em {monotonic() - started:.2f} s (IP local: {local_ip})")
    return True, local_ip


def skip_dns_name(message: bytes, offset: int) -> int:
    while True:
        length = message[offset]
        if length == 0:
            return offset + 1
        if length & DNS_POINTER_MASK == DNS_POINTER_MASK:
            return offset + 2
        offset += length + 1


def query_dns_a(host: str, server: str) -> list[str]:
    txid = random.randint(0, 0xFFFF)
    qname = b"".join(bytes([len(p)]) + p.encode() for p in host.split(".")) + b"\x00"
    query = struct.pack(">HHHHHH", txid, 0x0100, 1, 0, 0, 0) + qname + struct.pack(">HH", 1, 1)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.settimeout(5)
        sock.sendto(query, (server, 53))
        message, _ = sock.recvfrom(4096)

    answer_count = struct.unpack(">H", message[6:8])[0]
    offset = skip_dns_name(message, 12) + 4
    addresses = []
    for _ in range(answer_count):
        offset = skip_dns_name(message, offset)
        rtype, _, _, rdlength = struct.unpack(">HHIH", message[offset : offset + 10])
        offset += 10
        if rtype == DNS_TYPE_A and rdlength == IPV4_LENGTH:
            addresses.append(socket.inet_ntoa(message[offset : offset + 4]))
        offset += rdlength
    return addresses


def check_dns(host: str) -> list[str]:
    try:
        cluster = sorted(
            {info[4][0] for info in socket.getaddrinfo(host, None, family=socket.AF_INET)}
        )
    except socket.gaierror as error:
        print(f"[DNS] cluster: falha ao resolver {host}: {error}")
        cluster = []
    else:
        print(f"[DNS] cluster: {host} -> {cluster}")

    for server in PUBLIC_DNS_SERVERS:
        try:
            public = sorted(set(query_dns_a(host, server)))
        except OSError as error:
            print(f"[DNS] {server}: falha: {type(error).__name__}: {error}")
            continue
        flag = "" if public == cluster else "  <-- DIFERENTE DO DNS DO CLUSTER"
        print(f"[DNS] {server}: {host} -> {public}{flag}")
    return cluster


def check_port_matrix(ip: str, port: int) -> bool:
    print(f"[MATRIZ] Portas no mesmo IP {ip} (Impala: {port}; extras: {SERPRO_EXTRA_PORTS})")
    impala_ok, _ = probe_tcp(ip, port)
    for extra_port in SERPRO_EXTRA_PORTS:
        probe_tcp(ip, extra_port)
    return impala_ok


def check_controls():
    print("[CONTROLE] Hosts de controle (separa egress do GKE de rede do SERPRO)")
    for host, port in CONTROL_TARGETS:
        probe_tcp(host, port)


def check_egress_ip():
    try:
        with urllib.request.urlopen(EGRESS_IP_URL, timeout=10) as response:
            egress_ip = response.read().decode().strip()
    except OSError as error:
        print(f"[EGRESS] falha ao consultar {EGRESS_IP_URL}: {type(error).__name__}: {error}")
        return
    print(
        f"[EGRESS] IP de saída do caminho PADRÃO (masquerade): {egress_ip}. "
        "ATENÇÃO: o tráfego para o SERPRO preserva o IP do pod e pode sair por outro "
        "caminho (Cloud NAT/VPN). Não informar este IP ao SERPRO como 'nosso IP' sem "
        "confirmação da Infra."
    )


def check_tracepath(ip: str, port: int):
    binary = shutil.which("tracepath")
    if not binary:
        print("[TRACEPATH] tracepath não instalado na imagem; pulando.")
        return
    print(f"[TRACEPATH] {binary} -n -m 30 -p {port} {ip} (UDP; mostra até onde o pacote chega)")
    try:
        result = subprocess.run(
            [binary, "-n", "-m", "30", "-p", str(port), ip],
            capture_output=True,
            text=True,
            timeout=TRACEPATH_TIMEOUT_SECONDS,
            check=False,
        )
    except subprocess.TimeoutExpired as error:
        output = error.stdout.decode() if isinstance(error.stdout, bytes) else error.stdout
        print(f"[TRACEPATH] timeout após {TRACEPATH_TIMEOUT_SECONDS} s. Saída parcial:\n{output}")
        return
    print(f"[TRACEPATH] saída (rc={result.returncode}):\n{result.stdout}{result.stderr}")


def check_tcp_traceroute(ip: str, port: int):
    binary = shutil.which("traceroute")
    if not binary:
        print("[TCP-TRACE] traceroute não instalado na imagem; pulando.")
        return
    command = [binary, "-T", "-n", "-q", "1", "-w", "2", "-m", "20", "-p", str(port), ip]
    print(
        f"[TCP-TRACE] {' '.join(command)} (SYN TCP real: mostra em que salto o SYN "
        "para de avançar; exige root + NET_RAW)"
    )
    try:
        result = subprocess.run(
            command,
            capture_output=True,
            text=True,
            timeout=TRACEPATH_TIMEOUT_SECONDS,
            check=False,
        )
    except subprocess.TimeoutExpired as error:
        output = error.stdout.decode() if isinstance(error.stdout, bytes) else error.stdout
        print(f"[TCP-TRACE] timeout após {TRACEPATH_TIMEOUT_SECONDS} s. Saída parcial:\n{output}")
        return
    print(f"[TCP-TRACE] saída (rc={result.returncode}):\n{result.stdout}{result.stderr}")


def check_tls(host: str, port: int) -> str | None:
    crt_local_path = _write_serpro_certificate(os.environ["radar_serpro_v2_crt"])
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.load_verify_locations(crt_local_path)
    started = monotonic()
    try:
        with socket.create_connection((host, port), timeout=TCP_TIMEOUT_SECONDS) as sock:
            with ctx.wrap_socket(sock, server_hostname=host) as tls:
                cert = tls.getpeercert()
                print(
                    f"[TLS] OK em {monotonic() - started:.2f} s: {tls.version()}, "
                    f"cipher={tls.cipher()[0]}, notAfter={cert.get('notAfter')}"
                )
    except (OSError, ssl.SSLError) as error:
        print(f"[TLS] FALHOU: {describe_error(error)}")
        return None
    return crt_local_path


def check_impala(host: str, port: int, crt_local_path: str):
    print(
        f"[IMPALA] connect() LDAP/SASL com timeout de {IMPALA_TIMEOUT_SECONDS} s "
        f"(usuário definido: {bool(os.environ.get('radar_serpro_v2_user'))}, "
        f"senha definida: {bool(os.environ.get('radar_serpro_v2_password'))})"
    )
    started = monotonic()
    try:
        conn = connect(
            host=host,
            port=port,
            user=os.environ["radar_serpro_v2_user"],
            password=os.environ["radar_serpro_v2_password"],
            auth_mechanism="LDAP",
            use_ssl=True,
            ca_cert=crt_local_path,
            database=os.environ["radar_serpro_v2_database"],
            timeout=IMPALA_TIMEOUT_SECONDS,
        )
    except Exception as error:
        print(
            f"[IMPALA] autenticação FALHOU em {monotonic() - started:.2f} s: "
            f"{type(error).__name__}: {error}. 'TSocket read 0 bytes' aqui = servidor/proxy "
            "fechou a conexão durante o handshake SASL (antes de qualquer SQL)."
        )
        return
    print(f"[IMPALA] autenticação OK em {monotonic() - started:.2f} s")
    try:
        with conn.cursor() as cursor:
            cursor.execute("SELECT 1")
            print(f"[IMPALA] SELECT 1 -> {cursor.fetchall()}")
    except Exception as error:
        print(f"[IMPALA] SELECT 1 FALHOU: {type(error).__name__}: {error}")
    finally:
        conn.close()


def run_diagnostics():
    host = os.environ.get("radar_serpro_v2_host")
    port = os.environ.get("radar_serpro_v2_port")
    if not host or not port:
        print("Diagnóstico indisponível: configure radar_serpro_v2_host e radar_serpro_v2_port.")
        return
    port = int(port)
    print(f"Diagnóstico SERPRO a partir do pod {socket.gethostname()} para {host}:{port}")

    addresses = check_dns(host)
    check_egress_ip()
    check_controls()

    impala_ok = False
    for ip in addresses:
        impala_ok = check_port_matrix(ip, port) or impala_ok
        check_tracepath(ip, port)
        for trace_port in TCP_TRACE_PORTS:
            check_tcp_traceroute(ip, trace_port)
    control_host, control_port = CONTROL_TARGETS[0]
    check_tcp_traceroute(control_host, control_port)

    if not impala_ok:
        print("[RESUMO] TCP na porta do Impala falhou: parando antes de TLS/autenticação.")
        return

    crt_local_path = check_tls(host, port)
    if not crt_local_path:
        print("[RESUMO] TLS falhou: parando antes da autenticação.")
        return
    check_impala(host, port, crt_local_path)


def probe_during_sleep(sleep_seconds: int):
    host = os.environ.get("radar_serpro_v2_host")
    port = os.environ.get("radar_serpro_v2_port")
    deadline = monotonic() + sleep_seconds
    while (remaining := deadline - monotonic()) > 0:
        sleep(min(PROBE_INTERVAL_SECONDS, remaining))
        if not host or not port or deadline - monotonic() <= 0:
            continue
        now = datetime.now(tz=ZoneInfo("America/Sao_Paulo"))
        print(f"[SONDA {now.isoformat(timespec='seconds')}]")
        probe_tcp(host, int(port))
        probe_tcp(CONTROL_TARGETS[0][0], CONTROL_TARGETS[0][1])


def get_kubectl_exec_cmd() -> str:
    pod = socket.gethostname()
    namespace_file = Path("/var/run/secrets/kubernetes.io/serviceaccount/namespace")
    namespace = (
        namespace_file.read_text().strip() if namespace_file.exists() else "prefect-worker-v3"
    )
    return f"kubectl exec -it -n {namespace} {pod} -- bash"


@flow(log_prints=True)
def test__serpro_connection(sleep_seconds: int = DEFAULT_SLEEP_SECONDS):  # noqa: PT028
    setup_environment(env="dev")
    run_diagnostics()
    print(f"Acesse o pod com:\n\n    {get_kubectl_exec_cmd()}\n")
    print("""Dentro do pod:
    uv run python3 utils.py

Exemplo de query:
    q('''
    SELECT
        auinf_dt_infracao,
        auinf_num_auto,
        pag_data_pagamento,
        pag_status_pagamento,
        data_atualizacao_dl
    FROM dbpro_radar_view.tb_infracao_view_smtr
    WHERE auinf_dt_infracao >= '2023-06-09'
      AND auinf_dt_infracao < '2023-06-10'
      AND auinf_num_auto IN (
        'RA20058024', 'RA20052044', 'RA10074201', 'RA20057119', 'RA10074639',
        'RA10076541', 'RA20058319', 'RA30011031', 'RA30011071', 'RA10075840',
        'RE40001263'
      )
      OR data_atualizacao_dl = '2026-01-01'
    ''')
""")
    print(
        f"Dormindo por {sleep_seconds}s ({sleep_seconds // 3600}h), "
        f"com sondagem TCP a cada {PROBE_INTERVAL_SECONDS}s..."
    )
    probe_during_sleep(sleep_seconds)

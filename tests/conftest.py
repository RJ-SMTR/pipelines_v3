# -*- coding: utf-8 -*-
"""Fixtures compartilhadas pelos testes unitários."""

import socket

import pytest


@pytest.fixture(autouse=True)
def block_network(monkeypatch):
    """Falha qualquer teste que tente abrir uma conexão de rede."""

    def raise_on_connect(_, address):
        raise RuntimeError(f"Teste unitário tentou acessar a rede: {address}")

    monkeypatch.setattr(socket.socket, "connect", raise_on_connect)
    monkeypatch.setattr(socket.socket, "connect_ex", raise_on_connect)


@pytest.fixture(autouse=True)
def running_locally(monkeypatch):
    """Garante o comportamento de execução local, mesmo dentro de um container."""
    monkeypatch.delenv("RUNNING_IN_DOCKER", raising=False)

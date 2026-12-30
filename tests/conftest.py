# -*- coding: utf-8 -*-
"""Fixtures compartilhadas pelos testes unitários."""

import socket
from typing import Any, NoReturn

import pytest


@pytest.fixture(autouse=True)
def block_network(monkeypatch: pytest.MonkeyPatch) -> None:
    """Falha qualquer teste que tente abrir uma conexão de rede."""

    def raise_on_connect(_: socket.socket, address: Any) -> NoReturn:
        raise RuntimeError(f"Teste unitário tentou acessar a rede: {address}")

    monkeypatch.setattr(socket.socket, "connect", raise_on_connect)
    monkeypatch.setattr(socket.socket, "connect_ex", raise_on_connect)


@pytest.fixture(autouse=True)
def running_locally(monkeypatch: pytest.MonkeyPatch) -> None:
    """Garante o comportamento de execução local, mesmo dentro de um container."""
    monkeypatch.delenv("RUNNING_IN_DOCKER", raising=False)

# -*- coding: utf-8 -*-
"""Substitutos de serviços externos compartilhados pelos testes unitários."""

from types import ModuleType

import pytest


class FakeDiscord:
    """Discord que guarda as mensagens enviadas, com o secret dos webhooks."""

    def __init__(self) -> None:
        self.messages: list[str] = []

    def get_env_secret(self, secret_path: str) -> dict[str, str]:  # noqa: ARG002
        return {"dataplex": "url"}

    def format_send_discord_message(self, formatted_messages: list[str], webhook_url: str) -> None:
        assert webhook_url == "url"
        self.messages.append("".join(formatted_messages))

    def install(self, monkeypatch: pytest.MonkeyPatch, module: ModuleType) -> None:
        """Substitui a leitura do secret e o envio ao Discord no módulo testado."""
        monkeypatch.setattr(module, "get_env_secret", self.get_env_secret)
        monkeypatch.setattr(module, "format_send_discord_message", self.format_send_discord_message)

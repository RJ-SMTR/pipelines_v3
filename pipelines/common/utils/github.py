# -*- coding: utf-8 -*-
import base64
import time
from pathlib import Path

import jwt
import requests

from pipelines.common import constants
from pipelines.common.utils.fs import get_data_folder_path
from pipelines.common.utils.secret import get_env_secret
from pipelines.common.utils.utils import is_running_locally


def get_pem_filepath():
    """Retorna o caminho do arquivo da chave privada do GitHub App."""
    if is_running_locally():
        return str(
            Path(get_data_folder_path())
            / Path(constants.GITHUB_V3_API_PEM_FILEPATH).relative_to("/")
        )

    return constants.GITHUB_V3_API_PEM_FILEPATH


def create_private_key_file():
    """Cria o arquivo da chave privada do GitHub App a partir do segredo armazenado em Base64."""
    private_key_b64 = get_env_secret(
        secret_path=constants.GITHUB_V3_API_SECRET_PATH,
        secret_name="privatekey",
    )["privatekey"]

    filepath = Path(get_pem_filepath())
    filepath.parent.mkdir(parents=True, exist_ok=True)

    with filepath.open("wb") as fi:
        fi.write(base64.b64decode(private_key_b64))


def get_github_jwt() -> str:
    """Gera um JWT para autenticar o GitHub App."""
    with Path(get_pem_filepath()).open("rb") as pem_file:
        signing_key = pem_file.read()

    payload = {
        "iat": int(time.time()) - 60,
        "exp": int(time.time()) + 600,
        "iss": get_env_secret(
            secret_path=constants.GITHUB_V3_API_SECRET_PATH,
            secret_name="clientid",
        )["clientid"],
    }

    return jwt.encode(payload, signing_key, algorithm="RS256")


def get_github_installation_access_token(session: requests.Session) -> str:
    """Gera um token de acesso para a instalação do GitHub App.

    Args:
        session (requests.Session): Sessão utilizada para solicitar o token de acesso da instalação.

    Returns:
        str: Token de acesso da instalação.
    """
    installation_id = get_env_secret(
        secret_path=constants.GITHUB_V3_API_SECRET_PATH,
        secret_name="installationid",
    )["installationid"]
    response = session.post(
        url=f"{constants.GITHUB_API_BASE_URL}/app/installations/{installation_id}/access_tokens",
        timeout=60,
    )
    response.raise_for_status()
    return response.json()["token"]


def create_github_session() -> requests.Session:
    """Cria uma sessão autenticada para acessar a API do GitHub.

    Returns:
        requests.Session: Sessão autenticada do requests.
    """

    session = requests.Session()

    session.headers.update(
        {
            "Authorization": f"Bearer {get_github_jwt()}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2026-03-10",
        }
    )

    session.headers.update(
        {"Authorization": f"Bearer {get_github_installation_access_token(session=session)}"}
    )

    return session

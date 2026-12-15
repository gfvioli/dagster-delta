"""Caller-supplied Databricks token generators (the `dagster-unity-catalog-polars` pattern).

The generator is *not* cached by the caller. It is called:

- once per SQL warehouse connection (``access_token=token_generator()``), and
- once per IO manager operation for Unity Catalog REST calls (see `TokenGeneratorCredentials`).

Every query and every load/handle step therefore starts with a fresh token.
"""

from __future__ import annotations

import threading
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from databricks.sdk.config import Config as SdkConfig

TOKEN_GENERATOR_AUTH_TYPE = "token-generator"


def generate_token(generator: Callable[[], str]) -> str:
    """Call `generator` and validate / normalize its result."""
    token = generator()
    if not isinstance(token, str) or not token.strip():
        raise ValueError("The Databricks token generator must return a non-empty string.")
    token = token.strip()
    if token.lower().startswith("bearer "):
        token = token[7:].strip()
    return token


class TokenGeneratorCredentials:
    """Holds the token used for Unity Catalog REST calls.

    `refresh()` calls the generator; it is invoked at the start of every IO manager operation.
    Requests made before the first refresh fetch a token lazily.
    """

    def __init__(self, generator: Callable[[], str]):
        self.generator = generator
        self._lock = threading.Lock()
        self._token: str | None = None

    def refresh(self) -> str:
        """Get a new token from the generator."""
        token = generate_token(self.generator)
        with self._lock:
            self._token = token
        return token

    def token(self) -> str:
        """The current token (fetched on first use)."""
        with self._lock:
            token = self._token
        return token if token is not None else self.refresh()


def token_generator_credentials_strategy(credentials: TokenGeneratorCredentials) -> Any:  # noqa: ANN401
    """``databricks-sdk`` credentials strategy that authenticates with `credentials`."""
    from databricks.sdk.credentials_provider import CredentialsStrategy

    class _TokenGeneratorCredentials(CredentialsStrategy):
        def auth_type(self) -> str:
            return TOKEN_GENERATOR_AUTH_TYPE

        def __call__(self, cfg: SdkConfig) -> Callable[[], dict[str, str]]:  # noqa: ARG002
            return lambda: {"Authorization": f"Bearer {credentials.token()}"}

    return _TokenGeneratorCredentials()

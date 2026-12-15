"""Storage location parsing, used to decide whether our own credentials cover a UC table.

Unity Catalog reports locations as e.g. ``abfss://container@account.dfs.core.windows.net/path``
while dagster-delta configurations commonly use ``az://container/path`` together with an
``account_name`` storage option. Both are normalized to the same :class:`StorageLocation`.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from urllib.parse import urlparse

_AZURE_SCHEMES = frozenset({"abfs", "abfss", "az", "azure", "adl", "wasb", "wasbs"})
_S3_SCHEMES = frozenset({"s3", "s3a"})
_GCS_SCHEMES = frozenset({"gs", "gcs"})


@dataclass(frozen=True)
class StorageLocation:
    """Provider-normalized storage location."""

    provider: str  # "azure" | "s3" | "gcs" | "local"
    account: str | None  # Azure storage account (lower-case); None for other providers
    container: str  # Azure container / S3 or GCS bucket; "" for local
    path: str  # normalized, without leading/trailing slashes

    def to_uri(self) -> str:
        """Canonical cloud URI, in the form Unity Catalog expects for `LOCATION`."""
        if self.provider == "azure":
            if not self.account:
                raise ValueError(
                    "Azure location has no storage account; configure `account_name` in the "
                    "Azure storage options or use an abfss://container@account... root_uri.",
                )
            base = f"abfss://{self.container}@{self.account}.dfs.core.windows.net"
        elif self.provider == "s3":
            base = f"s3://{self.container}"
        elif self.provider == "gcs":
            base = f"gs://{self.container}"
        else:
            # Unity Catalog rejects local paths itself; supported for tests / local setups.
            return f"file:///{self.path}"
        return f"{base}/{self.path}" if self.path else base

    def is_within(self, other: StorageLocation) -> bool:
        """True if `self` is `other` or lies underneath it (path-segment aware)."""
        if (self.provider, self.container) != (other.provider, other.container):
            return False
        if self.account is not None and other.account is not None and self.account != other.account:
            return False
        if self.provider == "azure" and (self.account is None or other.account is None):
            # Without an account on both sides we cannot prove they are the same storage.
            return False
        if not other.path:
            return True
        return self.path == other.path or self.path.startswith(other.path + "/")


def _normalize_path(path: str) -> str:
    parts: list[str] = []
    for segment in path.split("/"):
        if segment in ("", "."):
            continue
        if segment == "..":
            if parts:
                parts.pop()
            continue
        parts.append(segment)
    return "/".join(parts)


def parse_location(uri: str, azure_account_name: str | None = None) -> StorageLocation:
    """Parse a storage URI.

    Args:
        uri: Storage URI or local path.
        azure_account_name: Account used for Azure URIs that do not embed one
            (``az://container/path``), typically `AzureConfig.account_name`.
    """
    parsed = urlparse(uri)
    scheme = parsed.scheme.lower()

    if scheme in _AZURE_SCHEMES:
        netloc = parsed.netloc
        if "@" in netloc:
            container, host = netloc.split("@", 1)
            account = host.split(".", 1)[0]
        else:
            container = netloc
            account = azure_account_name
        return StorageLocation(
            provider="azure",
            account=account.lower() if account else None,
            container=container,
            path=_normalize_path(parsed.path),
        )
    if scheme in _S3_SCHEMES:
        return StorageLocation("s3", None, parsed.netloc, _normalize_path(parsed.path))
    if scheme in _GCS_SCHEMES:
        return StorageLocation("gcs", None, parsed.netloc, _normalize_path(parsed.path))
    if scheme in ("", "file"):
        path = parsed.path if scheme == "file" else uri
        return StorageLocation("local", None, "", _normalize_path(path))
    raise ValueError(f"Unsupported storage location scheme `{scheme}` in {uri!r}.")


def is_location_covered(
    location: str,
    allowed_prefixes: Iterable[str],
    azure_account_name: str | None = None,
) -> bool:
    """True if `location` lies under any of `allowed_prefixes`."""
    try:
        target = parse_location(location, azure_account_name)
    except ValueError:
        return False
    for prefix in allowed_prefixes:
        try:
            if target.is_within(parse_location(prefix, azure_account_name)):
                return True
        except ValueError:
            continue
    return False

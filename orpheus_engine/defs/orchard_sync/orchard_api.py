"""Direct HTTP client for the Orchard REST API (``/apiv1``).

Authenticates with an Orchard Personal Access Token (``ORCHARD_API_TOKEN``)
against ``ORCHARD_API_URL`` (default ``https://orchard.infra.hackclub.com``)
with zero external CLI dependencies.
"""

from __future__ import annotations

import logging
import os
import time
from typing import Any
from urllib.parse import quote

import requests

logger = logging.getLogger(__name__)

DEFAULT_ORCHARD_API_URL = "https://orchard.infra.hackclub.com"
_RETRYABLE_STATUS_CODES = frozenset({429, 502, 503, 504})


class OrchardApiError(RuntimeError):
    """Raised when an Orchard REST API call fails."""


class OrchardApiClient:
    """Thin, read-only HTTP client for Orchard database discovery and metadata."""

    def __init__(
        self,
        base_url: str,
        api_token: str,
        *,
        timeout_s: float = 20.0,
        max_retries: int = 3,
        session: requests.Session | None = None,
    ) -> None:
        cleaned_url = (base_url or "").strip().rstrip("/")
        if not cleaned_url:
            raise ValueError("ORCHARD_API_URL must be non-empty")
        cleaned_token = (api_token or "").strip()
        if not cleaned_token:
            raise ValueError("ORCHARD_API_TOKEN must be set")
        if cleaned_url.endswith("/apiv1"):
            self.api_base = cleaned_url
        else:
            self.api_base = f"{cleaned_url}/apiv1"
        self._api_token = cleaned_token
        self.timeout_s = timeout_s
        self.max_retries = max(1, max_retries)
        self._owns_session = session is None
        self._session = session or requests.Session()
        self._session.headers.update({
            "Authorization": f"Bearer {self._api_token}",
            "Accept": "application/json",
            "User-Agent": "orpheus-engine-orchard-sync",
        })

    def __repr__(self) -> str:
        return f"OrchardApiClient(api_base={self.api_base!r})"

    def close(self) -> None:
        if self._owns_session:
            self._session.close()

    def __enter__(self) -> "OrchardApiClient":
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    @classmethod
    def from_env(
        cls,
        *,
        api_url: str | None = None,
        api_token: str | None = None,
        timeout_s: float = 20.0,
    ) -> "OrchardApiClient":
        url = (api_url or os.environ.get("ORCHARD_API_URL") or DEFAULT_ORCHARD_API_URL).strip()
        token = (api_token or os.environ.get("ORCHARD_API_TOKEN") or "").strip()
        return cls(base_url=url, api_token=token, timeout_s=timeout_s)

    def _get_json(self, path: str, *, params: dict[str, Any] | None = None) -> Any:
        url = f"{self.api_base}/{path.lstrip('/')}"
        last_exc: Exception | None = None
        for attempt in range(1, self.max_retries + 1):
            try:
                resp = self._session.get(url, params=params, timeout=self.timeout_s)
            except requests.RequestException as exc:
                last_exc = exc
                if attempt < self.max_retries:
                    time.sleep(min(2.0 ** (attempt - 1), 5.0))
                    continue
                raise OrchardApiError(f"Orchard API request failed for {path}: {type(exc).__name__}") from exc

            if resp.status_code in _RETRYABLE_STATUS_CODES and attempt < self.max_retries:
                retry_after = resp.headers.get("Retry-After")
                try:
                    sleep_s = min(float(retry_after), 10.0) if retry_after else min(2.0 ** (attempt - 1), 5.0)
                except ValueError:
                    sleep_s = min(2.0 ** (attempt - 1), 5.0)
                time.sleep(sleep_s)
                continue

            if not resp.ok:
                raise OrchardApiError(
                    f"Orchard API GET {path} failed with HTTP {resp.status_code}"
                )
            try:
                return resp.json()
            except ValueError as exc:
                raise OrchardApiError(f"Orchard API GET {path} returned invalid JSON") from exc

        raise OrchardApiError(f"Orchard API GET {path} failed after {self.max_retries} attempts") from last_exc

    def list_databases(self, *, org_id: str | None = None) -> list[dict[str, Any]]:
        """List all accessible Postgres databases (optionally filtered to one organization)."""
        params = {"orgId": org_id} if org_id else None
        data = self._get_json("databases", params=params)
        if not isinstance(data, list):
            raise OrchardApiError("Expected a list from GET /apiv1/databases")
        return data

    def get_database(self, database_id: str, *, fast: bool = True) -> dict[str, Any]:
        """Fetch metadata for one database (``fast=True`` skips live pod-exec probes)."""
        db_id = quote(database_id, safe="")
        params = {"fast": "1"} if fast else None
        data = self._get_json(f"databases/{db_id}", params=params)
        if not isinstance(data, dict):
            raise OrchardApiError(f"Expected a JSON object from GET /apiv1/databases/{database_id}")
        return data

    def get_database_connection(self, database_id: str) -> dict[str, Any]:
        """Fetch live connection credentials for one database."""
        db_id = quote(database_id, safe="")
        data = self._get_json(f"databases/{db_id}/connection")
        if not isinstance(data, dict):
            raise OrchardApiError(f"Expected a JSON object from GET /apiv1/databases/{database_id}/connection")
        return data

    def list_organizations(self) -> list[dict[str, Any]]:
        """List organizations accessible to the API token."""
        data = self._get_json("organizations/user")
        if not isinstance(data, list):
            raise OrchardApiError("Expected a list from GET /apiv1/organizations/user")
        return data

    def list_organization_members(self, org_id: str) -> list[dict[str, Any]]:
        """List members (with org roles and explicit project memberships) for one organization."""
        oid = quote(org_id, safe="")
        data = self._get_json(f"organizations/{oid}/members")
        if not isinstance(data, list):
            raise OrchardApiError(f"Expected a list from GET /apiv1/organizations/{org_id}/members")
        return data

    def list_projects(self, *, org_id: str | None = None) -> list[dict[str, Any]]:
        """List projects visible to the API token (optionally filtered to one organization).

        Each project carries ``organization`` (``id``/``name``/``slug``) and its
        explicit ``members`` (with ``role`` and ``user``).
        """
        params = {"orgId": org_id} if org_id else None
        data = self._get_json("projects", params=params)
        if not isinstance(data, list):
            raise OrchardApiError("Expected a list from GET /apiv1/projects")
        return data

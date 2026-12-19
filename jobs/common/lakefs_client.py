"""Minimal lakeFS REST client (only what the export job needs)."""

from __future__ import annotations

from urllib.parse import quote

import requests


class LakeFSError(RuntimeError):
    pass


class LakeFSClient:
    def __init__(self, endpoint: str, access_key_id: str, secret_access_key: str, timeout: int = 60):
        if not access_key_id or not secret_access_key:
            raise LakeFSError("LAKEFS_ACCESS_KEY_ID / LAKEFS_SECRET_ACCESS_KEY are not set")
        self.base = endpoint.rstrip("/") + "/api/v1"
        self.timeout = timeout
        self.session = requests.Session()
        self.session.auth = (access_key_id, secret_access_key)

    # -- helpers ------------------------------------------------------------
    def _request(self, method: str, path: str, ok: tuple[int, ...] = (200, 201, 204), **kwargs):
        resp = self.session.request(method, self.base + path, timeout=self.timeout, **kwargs)
        if resp.status_code not in ok:
            raise LakeFSError(f"{method} {path} -> {resp.status_code}: {resp.text[:500]}")
        return resp

    @staticmethod
    def _q(value: str) -> str:
        return quote(value, safe="")

    # -- API ----------------------------------------------------------------
    def ensure_repository(self, repo: str, storage_namespace: str, default_branch: str = "main") -> None:
        resp = self._request("GET", f"/repositories/{self._q(repo)}", ok=(200, 404))
        if resp.status_code == 200:
            return
        self._request(
            "POST",
            "/repositories",
            json={"name": repo, "storage_namespace": storage_namespace, "default_branch": default_branch},
        )

    def ensure_branch(self, repo: str, branch: str, source: str = "main") -> None:
        path = f"/repositories/{self._q(repo)}/branches/{self._q(branch)}"
        resp = self._request("GET", path, ok=(200, 404))
        if resp.status_code == 200:
            return
        self._request(
            "POST", f"/repositories/{self._q(repo)}/branches", json={"name": branch, "source": source}
        )

    def upload_object(self, repo: str, branch: str, path: str, data: bytes, content_type: str) -> None:
        self._request(
            "POST",
            f"/repositories/{self._q(repo)}/branches/{self._q(branch)}/objects",
            params={"path": path},
            files={"content": (path.rsplit("/", 1)[-1], data, content_type)},
        )

    def commit(self, repo: str, branch: str, message: str, metadata: dict[str, str]) -> str:
        resp = self._request(
            "POST",
            f"/repositories/{self._q(repo)}/branches/{self._q(branch)}/commits",
            json={"message": message, "metadata": {k: str(v) for k, v in metadata.items()}},
        )
        return resp.json()["id"]

    def merge(self, repo: str, source_ref: str, destination_branch: str, message: str) -> str:
        resp = self._request(
            "POST",
            f"/repositories/{self._q(repo)}/refs/{self._q(source_ref)}/merge/{self._q(destination_branch)}",
            json={"message": message},
        )
        return resp.json().get("reference", "")

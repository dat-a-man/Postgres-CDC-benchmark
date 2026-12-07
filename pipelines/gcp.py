"""Small Google Cloud helpers for the benchmark runner: Cloud SQL Admin API and Cloud Storage.

Credentials come from `[gcp.credentials]` (a service account with Cloud SQL Admin on the project and
Storage Object Admin on the bucket), read through dlt, never from the secrets file directly.
"""

import time
from typing import Any, Dict, List, Optional
from urllib.parse import quote

import dlt
from dlt.common.configuration.specs import GcpServiceAccountCredentials
from google.auth.transport.requests import AuthorizedSession

SQLADMIN = "https://sqladmin.googleapis.com/v1"
STORAGE = "https://storage.googleapis.com/storage/v1"


class Gcp:
    def __init__(self) -> None:
        creds = dlt.secrets.get("gcp.credentials", GcpServiceAccountCredentials)
        self.project_id: str = creds.project_id
        self.client_email: str = creds.client_email
        native = creds.to_native_credentials().with_scopes(
            ["https://www.googleapis.com/auth/cloud-platform"]
        )
        self.session = AuthorizedSession(native)

    def _get(self, url: str) -> Dict[str, Any]:
        resp = self.session.get(url, timeout=60)
        resp.raise_for_status()
        return resp.json()

    def _post(self, url: str, body: Dict[str, Any]) -> Dict[str, Any]:
        resp = self.session.post(url, json=body, timeout=60)
        if resp.status_code >= 400:
            raise RuntimeError(f"{resp.status_code} {resp.text[:500]}")
        return resp.json()

    # Cloud SQL

    def list_instances(self) -> List[Dict[str, Any]]:
        return self._get(f"{SQLADMIN}/projects/{self.project_id}/instances").get("items", [])

    def find_instance_by_ip(self, ip: str) -> Optional[Dict[str, Any]]:
        for inst in self.list_instances():
            if any(a.get("ipAddress") == ip for a in inst.get("ipAddresses", [])):
                return inst
        return None

    def wait_operation(self, op: Dict[str, Any], poll_s: float = 5.0) -> Dict[str, Any]:
        name = op["name"]
        while True:
            op = self._get(f"{SQLADMIN}/projects/{self.project_id}/operations/{name}")
            if op.get("status") == "DONE":
                if op.get("error"):
                    raise RuntimeError(f"Cloud SQL operation {op.get('operationType')} failed: {op['error']}")
                return op
            time.sleep(poll_s)

    def import_sql(self, instance: str, uri: str, database: str, import_user: Optional[str] = None) -> Dict[str, Any]:
        """Runs a SQL file from GCS on the instance (`gcloud sql import sql`) and waits for it.

        `import_user` runs the file as that Postgres user, so the tables it creates belong to the
        user that replicates them (creating a publication needs table ownership).
        """
        ctx: Dict[str, Any] = {"fileType": "SQL", "uri": uri, "database": database}
        if import_user:
            ctx["importUser"] = import_user
        body = {"importContext": ctx}
        op = self._post(f"{SQLADMIN}/projects/{self.project_id}/instances/{instance}/import", body)
        return self.wait_operation(op)

    def export_sql(self, instance: str, uri: str, database: str, tables: Optional[List[str]] = None) -> Dict[str, Any]:
        """Exports a database as SQL to GCS (`gcloud sql export sql`), with DROP ... IF EXISTS before
        each object so that an import replaces what is there, and waits for it."""
        body: Dict[str, Any] = {
            "exportContext": {
                "fileType": "SQL",
                "uri": uri,
                "databases": [database],
                "sqlExportOptions": {
                    "postgresExportOptions": {"clean": True, "ifExists": True},
                    **({"tables": tables} if tables else {}),
                },
            }
        }
        op = self._post(f"{SQLADMIN}/projects/{self.project_id}/instances/{instance}/export", body)
        return self.wait_operation(op)

    # Cloud Storage

    def bucket(self, bucket: str) -> Dict[str, Any]:
        return self._get(f"{STORAGE}/b/{bucket}")

    def bucket_iam(self, bucket: str) -> Dict[str, Any]:
        return self._get(f"{STORAGE}/b/{bucket}/iam")

    def list_objects(self, bucket: str, prefix: str = "") -> List[Dict[str, Any]]:
        return self._get(f"{STORAGE}/b/{bucket}/o?prefix={prefix}").get("items", [])

    def upload_file(self, bucket: str, name: str, path: str, content_type: str = "application/octet-stream") -> Dict[str, Any]:
        """Uploads a local file to gs://bucket/name (resumable, so large files are fine)."""
        start = self.session.post(
            f"https://storage.googleapis.com/upload/storage/v1/b/{bucket}/o",
            params={"uploadType": "resumable", "name": name},
            headers={"X-Upload-Content-Type": content_type},
            timeout=60,
        )
        if start.status_code >= 400:
            raise RuntimeError(f"{start.status_code} {start.text[:500]}")
        with open(path, "rb") as f:
            resp = self.session.put(start.headers["Location"], data=f, headers={"Content-Type": content_type}, timeout=600)
        if resp.status_code >= 400:
            raise RuntimeError(f"{resp.status_code} {resp.text[:500]}")
        return resp.json()

    def download_text(self, bucket: str, name: str) -> str:
        resp = self.session.get(f"{STORAGE}/b/{bucket}/o/{quote(name, safe='')}", params={"alt": "media"}, timeout=120)
        resp.raise_for_status()
        return resp.text

    def download_file(self, bucket: str, name: str, path: str) -> str:
        """Streams gs://bucket/name to a local file."""
        resp = self.session.get(
            f"{STORAGE}/b/{bucket}/o/{quote(name, safe='')}", params={"alt": "media"}, stream=True, timeout=600
        )
        resp.raise_for_status()
        with open(path, "wb") as f:
            for chunk in resp.iter_content(1 << 20):
                f.write(chunk)
        return path

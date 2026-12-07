"""Check that the benchmark's Google Cloud access works, without changing anything.

Reports the bucket's region, the Cloud SQL instances the service account can see, and whether each
instance's own service account has access to the bucket (Cloud SQL import / export needs it).

Run from the workspace root:
    uv run python scripts/check_gcp.py <your-bucket>
"""

import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from pipelines.gcp import Gcp  # noqa: E402

WRITE_ROLES = {"roles/storage.objectAdmin", "roles/storage.admin", "roles/storage.legacyBucketWriter"}
READ_ROLES = WRITE_ROLES | {"roles/storage.objectViewer", "roles/storage.legacyBucketReader", "roles/storage.legacyObjectReader"}


def main(bucket: str) -> None:
    gcp = Gcp()
    out: dict = {"project_id": gcp.project_id, "service_account": gcp.client_email}

    try:
        b = gcp.bucket(bucket)
        out["bucket"] = {"name": b["name"], "location": b["location"], "location_type": b.get("locationType")}
        out["bucket"]["objects"] = [o["name"] for o in gcp.list_objects(bucket)][:20]
    except Exception as ex:
        out["bucket"] = {"error": str(ex)[:300]}

    try:
        iam = gcp.bucket_iam(bucket)
        members_roles: dict = {}
        for binding in iam.get("bindings", []):
            for m in binding.get("members", []):
                members_roles.setdefault(m, set()).add(binding["role"])
    except Exception as ex:
        members_roles = {}
        out["bucket_iam_error"] = str(ex)[:300]

    try:
        instances = []
        for inst in gcp.list_instances():
            sa = inst.get("serviceAccountEmailAddress")
            roles = members_roles.get(f"serviceAccount:{sa}", set())
            instances.append(
                {
                    "name": inst["name"],
                    "version": inst.get("databaseVersion"),
                    "region": inst.get("region"),
                    "state": inst.get("state"),
                    "ip": [a.get("ipAddress") for a in inst.get("ipAddresses", []) if a.get("type") == "PRIMARY"],
                    "instance_service_account": sa,
                    "bucket_read": bool(roles & READ_ROLES),
                    "bucket_write": bool(roles & WRITE_ROLES),
                }
            )
        out["cloud_sql_instances"] = instances
    except Exception as ex:
        out["cloud_sql_instances"] = {"error": str(ex)[:300]}

    print(json.dumps(out, indent=1, default=sorted))


if __name__ == "__main__":
    main(sys.argv[1])

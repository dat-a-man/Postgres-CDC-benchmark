"""Check what a dltHub runner provides for loading into SQL Server, before any benchmark run.

Prints one `DRIVER_CHECK {...}` JSON line with:
- the OS and Python version of the runner
- the ODBC drivers pyodbc can see (dlt's mssql destination needs "ODBC Driver 17/18 for SQL Server")
- whether the ADBC mssql driver can be installed with `dbc` and is then found by dlt (setup c)
- the runner's outgoing public IP and, if available, its cloud zone (for Cloud SQL authorized networks)

Run on dltHub:
    uv run dlthub --non-interactive job run driver_check
"""

import json
import os
import platform
import shutil
import subprocess
import sys
import urllib.request

from dlt.hub import run


def _get(url: str, headers: dict = None, timeout: float = 5.0) -> str:
    try:
        req = urllib.request.Request(url, headers=headers or {})
        return urllib.request.urlopen(req, timeout=timeout).read().decode().strip()
    except Exception as ex:  # report, never fail the check on this
        return f"unavailable: {type(ex).__name__}"


def _odbc_drivers() -> object:
    try:
        import pyodbc

        return pyodbc.drivers()
    except Exception as ex:
        return f"pyodbc failed: {ex}"


def _adbc_mssql() -> dict:
    from dlt.destinations._adbc_jobs import has_adbc_driver

    found_before, _ = has_adbc_driver("mssql")
    install = None
    if not found_before:
        dbc = shutil.which("dbc") or os.path.join(os.path.dirname(sys.executable), "dbc")
        proc = subprocess.run([dbc, "install", "mssql"], capture_output=True, text=True)
        install = {"returncode": proc.returncode, "output": (proc.stdout + proc.stderr).strip()[-500:]}
    found_after, err = has_adbc_driver("mssql")
    return {"found_before": found_before, "install": install, "found_after": found_after, "error": err}


@run.job(expose={"tags": ["check"]})
def driver_check() -> None:
    """Report ODBC / ADBC drivers and the outgoing IP of the dltHub runner."""
    result = {
        "os": platform.platform(),
        "python": sys.version.split()[0],
        "odbc_drivers": _odbc_drivers(),
        "adbc_mssql": _adbc_mssql(),
        "egress_ip": _get("https://api.ipify.org"),
        "gcp_zone": _get(
            "http://metadata.google.internal/computeMetadata/v1/instance/zone",
            headers={"Metadata-Flavor": "Google"},
            timeout=2.0,
        ),
    }
    print("DRIVER_CHECK " + json.dumps(result, sort_keys=True), flush=True)

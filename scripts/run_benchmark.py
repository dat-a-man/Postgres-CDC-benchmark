"""Run the benchmark: nine runs, each from a fresh start, one after another.

Every run (A1, B1, C1, A2, B2, C2, A3, B3, C3):
    bench_reset -> cdc_<run> (snapshot) -> bench_replay -> cdc_<run> (catch-up) -> cdc_cleanup
cdc_cleanup always runs, also after a failed step, so no replication slot is left holding WAL.
A failed step stops the benchmark.

Each step is a deployed dltHub job: the runner deploys once, then triggers each job, polls its status
until it ends and fetches its log. No data passes through this machine.

Output in results/<run_tag>/:
- logs/<nn>_<run>_<step>.log  the full log of every job run
- results.jsonl                one line per CDC job run (BENCHMARK and VERIFY)
- summary.md                   medians and ranges per setup and phase

Run from the workspace root:
    uv run python scripts/run_benchmark.py                # all nine runs
    uv run python scripts/run_benchmark.py --runs c1      # only some runs
"""

import argparse
import json
import os
import statistics
import subprocess
import sys
import time
from typing import Any, Dict, List, Optional

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

RUN_ORDER = ["a1", "b1", "c1", "a2", "b2", "c2", "a3", "b3", "c3"]
MARKERS = ("BENCHMARK ", "VERIFY ", "BENCH_RESET ", "BENCH_REPLAY ", "CDC_CLEANUP ")


POLL_S = 20
ACTIVE_STATES = {"pending", "queued", "scheduled", "starting", "running", "cancelling"}


def dlthub(*args: str) -> str:
    proc = subprocess.run(
        ["uv", "run", "dlthub", "--non-interactive", *args], cwd=ROOT, capture_output=True, text=True
    )
    return proc.stdout + proc.stderr


def latest_run(job: str) -> Dict[str, str]:
    """Run number and status of the job's latest run ({} if it never ran)."""
    info: Dict[str, str] = {}
    for line in dlthub("job", "runs", "info", job).splitlines():
        if line.startswith("Run #"):
            info["number"] = line.split()[-1]
        elif line.startswith("Status"):
            info["status"] = line.split()[-1]
    return info


def run_job(job: str, log_path: str) -> Dict[str, Any]:
    """Trigger one deployed dltHub job, wait until it ends, save its log, return its marker lines.

    The job's status is polled and its log fetched once it has ended. Following the live log
    stream (`job run -f`) stalled during long quiet phases and never returned.
    """
    started = time.time()
    before = latest_run(job).get("number", "0")
    out = dlthub("job", "trigger", job)
    if "1 job(s) triggered" not in out:
        raise RuntimeError(f"could not trigger {job}: {out[-500:]}")
    while True:
        time.sleep(POLL_S)
        run = latest_run(job)
        if run.get("number", "0") != before and run.get("status") not in ACTIVE_STATES:
            break
    output = dlthub("job", "logs", job, run["number"])
    with open(log_path, "w") as f:
        f.write(f"run #{run['number']} status {run['status']}\n{output}")
    found: Dict[str, Any] = {"job": job, "run_number": run["number"], "status": run["status"],
                             "elapsed_s": round(time.time() - started, 1)}
    for line in output.splitlines():
        for marker in MARKERS:
            idx = line.find(marker)
            if idx >= 0:
                try:
                    found[marker.strip()] = json.loads(line[idx + len(marker):])
                except json.JSONDecodeError:
                    pass
    found["completed"] = run["status"] == "completed"
    return found


def step(n: int, run: str, name: str, job: str, out_dir: str) -> Dict[str, Any]:
    log_path = os.path.join(out_dir, "logs", f"{n:02d}_{run}_{name}.log")
    print(f"  {name:<9} {job:<13} ...", end="", flush=True)
    result = run_job(job, log_path)
    print(f" {'ok' if result['completed'] else 'FAILED'} ({result['elapsed_s']} s)", flush=True)
    return result


def summarize(rows: List[Dict[str, Any]]) -> str:
    groups: Dict[tuple, List[Dict[str, Any]]] = {}
    for r in rows:
        b = r["BENCHMARK"]
        groups.setdefault((b["setup"], b["setup_label"], b["phase"]), []).append(b)
    lines = [
        "| Setup | Phase | Runs | Rows | Median wall (s) | Range (s) | Median rows/s | Extract / normalize / load (median s) | Load formats |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    for (setup, label, phase), bs in sorted(groups.items(), key=lambda kv: (kv[0][2] != "snapshot", kv[0][0])):
        walls = [b["wall_s"] for b in bs]
        med = lambda k: statistics.median(b["stages_s"].get(k, 0) for b in bs)  # noqa: E731
        lines.append(
            f"| {setup.upper()}: {label} | {phase} | {len(bs)} | {bs[0]['rows']:,} | {statistics.median(walls):.1f} "
            f"| {min(walls):.1f}–{max(walls):.1f} | {statistics.median(b['rows_per_s'] for b in bs):,.0f} "
            f"| {med('extract'):.1f} / {med('normalize'):.1f} / {med('load'):.1f} "
            f"| {', '.join(sorted({f for b in bs for f in b['load_file_formats']}))} |"
        )
    return "\n".join(lines) + "\n"


def main(runs: List[str], run_tag: Optional[str]) -> int:
    import dlt

    run_tag = run_tag or dlt.config.get("bench.run_tag", str) or "dev"
    out_dir = os.path.join(ROOT, "results", run_tag)
    os.makedirs(os.path.join(out_dir, "logs"), exist_ok=True)
    results_path = os.path.join(out_dir, "results.jsonl")
    print(f"benchmark round '{run_tag}': runs {', '.join(runs)} -> {out_dir}", flush=True)

    # Deploy once; every step then only triggers the deployed jobs, so editing files during
    # the round can't change what runs.
    deployed = dlthub("deploy")
    with open(os.path.join(out_dir, "logs", "00_deploy.log"), "w") as f:
        f.write(deployed)
    if "found in __deployment__" not in deployed or "Traceback" in deployed:
        print("deploy failed, see logs/00_deploy.log", flush=True)
        return 1
    print("deployed", flush=True)

    n = 0
    for run in runs:
        job = f"cdc_{run}"
        print(f"run {run.upper()}", flush=True)
        failed = None
        try:
            for name, step_job, expect in (
                ("reset", "bench_reset", "BENCH_RESET"),
                ("snapshot", job, "BENCHMARK"),
                ("replay", "bench_replay", "BENCH_REPLAY"),
                ("catchup", job, "BENCHMARK"),
            ):
                n += 1
                result = step(n, run, name, step_job, out_dir)
                if not result["completed"] or expect not in result:
                    failed = f"{name} ({step_job})"
                    break
                if expect == "BENCHMARK":
                    if result["BENCHMARK"]["phase"] != name:
                        failed = f"{name}: job ran phase {result['BENCHMARK']['phase']}"
                        break
                    with open(results_path, "a") as f:
                        f.write(json.dumps({"run": run, "BENCHMARK": result["BENCHMARK"],
                                            "VERIFY": {k: v for k, v in result.get("VERIFY", {}).items() if k != "tables"}}) + "\n")
        finally:
            n += 1
            step(n, run, "cleanup", "cdc_cleanup", out_dir)
        if failed:
            print(f"stopped: run {run.upper()} failed at {failed}; see {out_dir}/logs", flush=True)
            return 1

    rows = [json.loads(line) for line in open(results_path)]
    summary = summarize(rows)
    with open(os.path.join(out_dir, "summary.md"), "w") as f:
        f.write(summary)
    print("\n" + summary, flush=True)
    return 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--runs", nargs="*", default=RUN_ORDER, choices=RUN_ORDER)
    parser.add_argument("--run-tag", default=None, help="defaults to [bench] run_tag in config.toml")
    args = parser.parse_args()
    sys.exit(main(args.runs, args.run_tag))

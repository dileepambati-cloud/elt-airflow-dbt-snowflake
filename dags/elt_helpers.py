"""
Plain-Python helpers used by the payer ELT DAG.

Kept out of the DAG file so they can be unit tested without an Airflow
scheduler, and so the DAG file itself stays short and fast to parse.
"""
import json
import os
import shutil
from pathlib import Path

PROJECT_DIR = Path(os.getenv("PAYER_ELT_HOME", Path(__file__).resolve().parents[1]))
RAW_FILES = ["members", "providers", "claims", "claim_lines"]


def extract_dir(ds):
    """Where one day's extract files land, e.g. data/raw/2026-12-01/."""
    return PROJECT_DIR / "data" / "raw" / ds


def check_extracts(folder):
    """Fail fast if an extract is missing or empty - don't load half a batch."""
    folder = Path(folder)
    problems = []
    for name in RAW_FILES:
        f = folder / f"{name}.csv"
        if not f.exists():
            problems.append(f"missing {f.name}")
        elif sum(1 for _ in open(f)) < 2:
            problems.append(f"{f.name} has no data rows")
    if problems:
        raise ValueError(f"extract check failed in {folder}: " + ", ".join(problems))
    return {name: sum(1 for _ in open(folder / f"{name}.csv")) - 1 for name in RAW_FILES}


def copy_to_seeds(folder, seeds_dir=None):
    """Local / dev target: the day's extracts become the dbt seeds for raw."""
    seeds_dir = Path(seeds_dir or PROJECT_DIR / "seeds" / "raw")
    seeds_dir.mkdir(parents=True, exist_ok=True)
    for name in RAW_FILES:
        shutil.copy(Path(folder) / f"{name}.csv", seeds_dir / f"{name}.csv")
    return str(seeds_dir)


def put_statements(folder, stage="@payer.raw.raw_stage"):
    """Snowflake PUT commands for one day's files, one stage sub-folder per table."""
    return [
        f"PUT 'file://{Path(folder).resolve() / (name + '.csv')}' {stage}/{name}/ "
        f"AUTO_COMPRESS = TRUE OVERWRITE = FALSE"
        for name in RAW_FILES
    ]


def summarize_run_results(path):
    """
    Read dbt's target/run_results.json and count results by status.
    Returns a dict like {"success": 40, "pass": 30, "warn": 3, "error": 0, "fail": 0,
    "skipped": 0, "failed_nodes": [...], "warned_nodes": [...]}.
    """
    data = json.loads(Path(path).read_text())
    summary = {"success": 0, "pass": 0, "warn": 0, "error": 0, "fail": 0, "skipped": 0,
               "failed_nodes": [], "warned_nodes": []}
    for r in data.get("results", []):
        status = r.get("status", "").lower()
        summary[status] = summary.get(status, 0) + 1
        node = r.get("unique_id", "?")
        if status in ("error", "fail"):
            summary["failed_nodes"].append(node)
        elif status == "warn":
            summary["warned_nodes"].append(node)
    return summary


def format_message(dag_id, ds, summary=None, error=None):
    """Short text for Slack / logs."""
    if error:
        return f":red_circle: {dag_id} {ds} FAILED - {error}"
    s = summary or {}
    ok = s.get("success", 0) + s.get("pass", 0)
    line = f":large_green_circle: {dag_id} {ds} ok - {ok} passed, {s.get('warn', 0)} warnings"
    if s.get("warned_nodes"):
        line += " (" + ", ".join(n.split(".")[-1] for n in s["warned_nodes"][:5]) + ")"
    return line


def post_to_slack(text, webhook_url=None, timeout=10):
    """Best effort - a notification problem must never fail the pipeline."""
    url = webhook_url or os.getenv("SLACK_WEBHOOK_URL")
    if not url:
        print(text)
        return False
    import urllib.request
    req = urllib.request.Request(url, data=json.dumps({"text": text}).encode(),
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout):
            return True
    except OSError as exc:
        print(f"slack notify failed: {exc}\n{text}")
        return False

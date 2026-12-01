import json
import sys
from pathlib import Path

import pytest

DAGS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(DAGS))
sys.path.insert(0, str(DAGS.parent / "scripts"))

import elt_helpers as h  # noqa: E402
from generate_raw_data import generate, write  # noqa: E402


@pytest.fixture
def extracts(tmp_path):
    for name, rows in generate(seed=3, n_members=20, n_providers=5, n_claims=60).items():
        write(tmp_path / f"{name}.csv", rows)
    return tmp_path


def test_check_extracts_counts_rows(extracts):
    counts = h.check_extracts(extracts)
    assert counts["members"] == 20 and counts["providers"] == 5
    assert counts["claims"] >= 60


def test_check_extracts_fails_on_missing_or_empty(extracts):
    (extracts / "providers.csv").unlink()
    (extracts / "claim_lines.csv").write_text("claim_id,line_number\n")
    with pytest.raises(ValueError) as err:
        h.check_extracts(extracts)
    assert "missing providers.csv" in str(err.value)
    assert "claim_lines.csv has no data rows" in str(err.value)


def test_copy_to_seeds(extracts, tmp_path):
    seeds = tmp_path / "seeds_out"
    h.copy_to_seeds(extracts, seeds)
    assert sorted(p.name for p in seeds.iterdir()) == sorted(f"{n}.csv" for n in h.RAW_FILES)


def test_put_statements(extracts):
    stmts = h.put_statements(extracts)
    assert len(stmts) == 4
    assert stmts[2].startswith("PUT 'file://") and "@payer.raw.raw_stage/claims/" in stmts[2]
    assert all("OVERWRITE = FALSE" in s for s in stmts)


def test_extract_dir_is_per_day():
    assert h.extract_dir("2026-12-01").parts[-3:] == ("data", "raw", "2026-12-01")


def test_summarize_run_results(tmp_path):
    results = {"results": [
        {"unique_id": "model.payer_elt.stg_claims", "status": "success"},
        {"unique_id": "test.payer_elt.unique_x", "status": "pass"},
        {"unique_id": "test.payer_elt.rel_provider", "status": "warn"},
        {"unique_id": "test.payer_elt.not_null_y", "status": "fail"},
    ]}
    p = tmp_path / "run_results.json"
    p.write_text(json.dumps(results))
    s = h.summarize_run_results(p)
    assert (s["success"], s["pass"], s["warn"], s["fail"]) == (1, 1, 1, 1)
    assert s["failed_nodes"] == ["test.payer_elt.not_null_y"]
    assert s["warned_nodes"] == ["test.payer_elt.rel_provider"]


def test_format_message():
    ok = h.format_message("d", "2026-12-01", summary={"success": 9, "pass": 60, "warn": 3,
                                                       "warned_nodes": ["test.p.rel_provider"]})
    assert "69 passed, 3 warnings" in ok and "rel_provider" in ok
    assert "FAILED - task dbt_build" in h.format_message("d", "2026-12-01", error="task dbt_build")


def test_slack_without_url_just_prints(monkeypatch, capsys):
    monkeypatch.delenv("SLACK_WEBHOOK_URL", raising=False)
    assert h.post_to_slack("hello") is False
    assert "hello" in capsys.readouterr().out

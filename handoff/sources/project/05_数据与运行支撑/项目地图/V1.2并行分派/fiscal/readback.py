"""Verify frozen historical references and the isolated run before handoff."""
from collections import Counter
import gzip
import hashlib
import json
import os
import sys
from pathlib import Path

from run_pair import GOAL, INDEX, PERIODS, PROJECT, RUN, SCOPE, SHARED, WORK, now, save

CLICKUP = "02:F03-03"
CLICKUP_ID = "14znrcgtw53"
CONTROLLER = "REF_REDACTED"
THREAD = "REF_REDACTED"


def load(path):
    return json.loads(path.read_bytes())


def pin(path):
    assert path.is_file() and path == path.resolve(), path
    with path.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    return {"path": str(path), "bytes": path.stat().st_size, "sha256": digest}


def verified(ref):
    path = Path(ref["path"])
    assert pin(path) == ref, path
    return path


def samples(ref):
    rows = {}
    with gzip.open(verified(ref), "rt", encoding="utf-8") as stream:
        for line in stream:
            row = json.loads(line)
            key = tuple(row[name] for name in ("source_id", "security_id", "period_id",
                                              "signal_available_at", "component_id"))
            assert key not in rows
            rows[key] = row
    assert len(rows) == 2916
    return rows


def history(preflight):
    formal_path = verified(preflight["history"]["formal_index"])
    index = load(formal_path)
    witness = index["pairs"][preflight["history"]["latest_formal_pair"]]
    formal_compute = load(verified(witness["compute"]["exit"]))
    formal_check = load(verified(witness["check"]["exit"]))
    formal_receipt = load(verified(witness["independent_receipt"]))
    verified(witness["ready"])
    verified(witness["producer_result"])
    assert formal_compute["native_exit"] == formal_check["native_exit"] == 0
    assert formal_receipt["status"] == "passed"
    for lane, terminal in (("compute", formal_compute), ("check", formal_check)):
        assert witness[lane]["pid"] == terminal["pid"]

    mapping = load(verified(preflight["author_rule_map"]))
    impact = load(verified(preflight["impact_verification"]))
    assert (impact["months"], impact["sample_keys"], impact["annual_old_rows_reproduced"]) == (
        188, 548208, 94752)
    repair = {}
    for period in PERIODS:
        item = mapping["months"][period]
        recorded = impact["periods"][period]
        prior = load(verified(item["original_ready"]))["months"][period]
        adopted = load(verified(item["ready"]))["months"][period]
        assert item["ready"] == preflight["expectations"][period]
        assert prior["expected_rows"] == recorded["original_expected"]
        assert adopted == recorded["expected"]
        old, new = samples(prior["expected_rows"]), samples(adopted["expected_rows"])
        assert old.keys() == new.keys()
        changed = [key for key in old if old[key] != new[key]]
        changed_raw_state = sum((old[key]["raw_exact"], old[key]["state"]) !=
                                (new[key]["raw_exact"], new[key]["state"]) for key in changed)
        counts = {"all_rows": len(changed), "raw_or_state": changed_raw_state}
        assert counts == impact["changes"].get(period, {"all_rows": 0, "raw_or_state": 0})
        assert all(key[0].startswith("OSAP:") for key in changed)
        repair[period] = {**counts, "prior_expectations": prior["expected_rows"],
                          "adopted_expectations": adopted["expected_rows"]}
    terms_dir = (PROJECT / "因子研究与量化选股/研究数据/Sharadar全历史_2026-12-01")
    return dict(at=now(), formal_index=preflight["history"]["formal_index"],
                formal_months=preflight["history"]["accepted_months"],
                formal_keys=index["baseline_keys"] + sum(pair["structure_keys"]
                                                        for pair in index["pairs"].values()),
                latest_formal_witness=dict(task_id=witness["task_id"], months=witness["months"],
                    structure_keys=witness["structure_keys"], samples=witness["prespecified_numeric_cases"],
                    compute=witness["compute"]["exit"], check=witness["check"]["exit"],
                    independent_receipt=witness["independent_receipt"]),
                shared_lease=preflight["history"],
                old_expectation_mismatch_readback=pin(
                    GOAL / "fiscal_annual_overlap_v2/ROOT_ARTIFACT_READBACK_20261204.json"),
                author_rule=preflight["author_rule_source"], impact=preflight["impact_verification"],
                repaired_sample_deltas=repair, license_terms_snapshot=pin(terms_dir / "source_docs/terms.html"),
                license_handoff=pin(terms_dir / "DATA_HANDOFF.md"),
                license_scope="Previously authorized local research snapshot only; live subscription not checked",
                experience_release="7392ceb2389bc9af64f36685043ca92d097c61b83d9e5318af01a8f5a3e48919",
                experience_revision=1, applied_experience=["BASE-RESPONSE-STYLE"])


def success(preflight, historical):
    prefix = RUN / "output"
    compute, check = [load(RUN / f"{phase}.exit.json") for phase in ("compute", "check")]
    assert compute["exit_code"] == check["exit_code"] == 0
    comparison_path = RUN / "independent_comparison.json"
    comparison = load(comparison_path)
    assert comparison["status"] == "independent_check_passed"
    assert comparison["scope"] == SCOPE and list(comparison["months"]) == PERIODS
    assert comparison["compute_exit"] == pin(RUN / "compute.exit.json")
    ready = load(verified(comparison["producer_ready"]))
    producer = load(verified(ready["result"]))
    assert producer["keys"] == preflight["planned_keys"]
    assert producer["prepared_objects"] == len(preflight["prepared_inputs"]) == 709
    assert producer["prepared_bytes"] == 350760923
    assert comparison["expectations"] == preflight["expectations"]
    assert comparison["comparator"] == preflight["independent_core"]
    launch_files = [RUN / f"{phase}.launch.json" for phase in ("compute", "check")]
    current_inode = (WORK.parent / "v12-heavy.lock").stat().st_ino
    for terminal, launch_file in zip((compute, check), launch_files, strict=True):
        start = load(launch_file)
        assert terminal["pid"] == start["pid"] and terminal["argv"] == start["argv"]
        assert start["heavy_lock_inode"] == current_inode

    # Rehash the exact 128 bucket commits and the 896 payloads after the comparison.
    artifacts = []
    bucket_counts = Counter()
    for period in PERIODS:
        item = comparison["months"][period]
        assert item["period"] == period and item["keys"] == preflight["month_keys"][period]
        assert item["sources"] == 162 and item["keys"] == item["sources"] * item["natives"]
        assert item["independent_cases"] == 2916 and item["difference_count"] == 0
        assert sum(item["states"].values()) == item["keys"]
        for bucket, ref in ready["commits"][period]["commits"].items():
            expected_dir = prefix / f"period={period}" / f"bucket={int(bucket):02d}"
            assert verified(ref) == expected_dir / "commit.json"
            artifacts.append(ref)
            commit = load(verified(ref))
            assert len(commit["files"]) == 7
            for member in commit["files"].values():
                assert verified(member).parent == expected_dir
                artifacts.append(member)
            bucket_counts[period] += 1
    assert sum(bucket_counts.values()) == 128 and len(artifacts) == 1024
    assert len({entry["path"] for entry in artifacts}) == len(artifacts)
    manifest_path = RUN / "output_sha256.json"
    save(manifest_path, {"scope": SCOPE, "files": artifacts})
    assert preflight["history"]["formal_index"] == pin(INDEX)
    assert preflight["history"]["shared_status"] == pin(SHARED / "status.json")

    paths = [WORK / "run_pair.py", WORK / "readback.py", WORK / "historical_readback.json",
             RUN / "preflight.json", *launch_files, RUN / "compute.exit.json", RUN / "check.exit.json",
             RUN / "compute.log", RUN / "check.log", prefix / "ledger.jsonl", prefix / "attempt.json",
             prefix / "result.json", prefix / "RESULT_READY.json", comparison_path, manifest_path]
    months = comparison["months"]
    evidence = dict(scope=SCOPE, periods=PERIODS, full_structure_keys=producer["keys"],
                    prespecified_cases=sum(item["independent_cases"] for item in months.values()),
                    prespecified_differences=0, full_commit_count=128, parquet_members=896,
                    prepared_input_objects=709, prepared_input_bytes=350760923, months=months,
                    file_hash_readback=True, prior_formal_scope_months=historical["formal_months"],
                    prior_formal_scope_keys=historical["formal_keys"], posted_to_formal_ledger=False)
    result = dict(status="PASS", at=now(), family="FISCAL162", stage="calculation_correctness_only",
                  controller_chat=CONTROLLER, worker_chat=THREAD, clickup_keys=[CLICKUP], working_directory=str(PROJECT),
                  clickup_task_id=CLICKUP_ID, run_directory=str(RUN),
                  native_runs={"compute": compute, "check": check},
                  orchestrator_command=[str(PROJECT / ".venv-qlib/bin/python"), "-B", "-u",
                                        str((WORK / "run_pair.py").relative_to(PROJECT)), "run"],
                  verification_command=[str(PROJECT / ".venv-qlib/bin/python"), "-B",
                                        str(WORK / "readback.py"), "complete"],
                  readback_exit_code_on_completion=0, deliverables=[pin(p) for p in paths],
                  input_controls={"preflight": pin(RUN / "preflight.json"),
                                  "adopted_policy": preflight["policy"],
                                  "authority_rule_map": preflight["author_rule_map"],
                                  "comparison_core": preflight["independent_core"]},
                  evidence=evidence, differences=[],
                  remaining=[
                      "Controller independently review this slice and reconcile with the paused original queue before posting F03-03.",
                      "The native CLI uses a fixed shared RUNS path. This isolated run used its pinned producer and independent comparison functions, with real OS subprocess exits and without a scheduler SQLite acceptance receipt.",
                      "Numeric arithmetic was compared on 18 securities per month across all 162 sources. Full-key structure and the modeled availability clocks were checked. Actual publications, strict point-in-time validation, efficacy, and downstream scoring remain outside this result.",
                  ])
    assert pin(WORK / "historical_readback.json") in result["deliverables"]
    temp = WORK / "RESULT.json.tmp"
    save(temp, result)
    os.replace(temp, WORK / "RESULT.json")
    print(json.dumps({"status": result["status"], "scope": SCOPE, "keys": producer["keys"],
                      "sample_checks": evidence["prespecified_cases"],
                      "result": str(WORK / "RESULT.json")}, ensure_ascii=False))


if __name__ == "__main__":
    assert __debug__
    preflight = load(RUN / "preflight.json")
    match sys.argv[1:]:
        case ["history"]:
            save(WORK / "historical_readback.json", history(preflight))
        case ["complete"]:
            success(preflight, load(WORK / "historical_readback.json"))
        case _:
            sys.exit("usage: readback.py {history,complete}")

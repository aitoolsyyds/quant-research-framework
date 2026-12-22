"""Read the existing terminal, frozen sample keys and every output without running a producer."""
from collections import Counter
from importlib.util import module_from_spec, spec_from_file_location
import gzip
import hashlib
import json
from pathlib import Path
import sys

import observe_existing as observer

pair = observer.p
A = pair.A
HOME = Path(__file__).resolve().parent
KEY = ("source_id", "security_id", "period_id", "signal_available_at")


def expected_sample(period, staged):
    frozen = staged["expected"][period]
    pin = frozen["expected_rows"]
    readiness = A.read(A.checked(frozen["ready"]))["months"][period]
    assert readiness["expected_rows"] == pin
    assert readiness["expected_key_sha256"] == frozen["frozen_key_sha256"]
    with gzip.open(A.checked(pin), "rt", encoding="utf-8") as source:
        rows = [json.loads(line) for line in source]
    keys = {tuple(row[field] for field in KEY) for row in rows}
    assert len(keys) == len(rows) == frozen["frozen_sample_count"] == 2916
    sources, securities, periods, clocks = zip(*keys)
    assert len(set(sources)) == 162 and len(set(securities)) == 18
    assert set(periods) == {period} and set(clocks) == {staged["calendar"][period]["decision_at"]}
    released_keys = sorted((row["security_id"], row["source_id"], row["period_id"], row["component_id"])
                           for row in rows)
    assert {k[3] for k in released_keys} == {"raw_exact"}
    assert hashlib.sha256("".join("\t".join(k) + "\n" for k in released_keys).encode()).hexdigest() == readiness["c110_tab_key_sha256"]
    digest = hashlib.sha256(json.dumps(released_keys, separators=(",", ":")).encode()).hexdigest()
    assert digest == frozen["frozen_key_sha256"]
    states = Counter(row["state"] for row in rows)
    assert set(states).issubset({"FINITE", "HELD", "SOURCE_NULL"})
    return {"body": pin, "keys": len(keys), "key_sha256": digest, "expected_states": dict(states),
            "sources": 162, "security_ids": 18}


def read_only_verify(staged):
    source = A.checked(staged["readback_module"])
    assert source == pair.LOCAL_READBACK
    spec = spec_from_file_location("_fiscal_wave14_observer_pinned_readback", source)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.verify_completed(pair)


def main():
    watch = HOME / "TERMINAL_OBSERVATION.json"
    observed = A.read(watch)
    start = A.read(A.checked(observed["start"]))
    assert not observed["parent_alive"] and observed["success"] and start["lock"] == pair.lock_ref()
    assert int((HOME / "observe.exit").read_text()) == 0
    assert observed["committed_buckets"] == dict.fromkeys(pair.PERIODS, 64)
    parent = start["parent"]["pid"]
    pids = {parent, *[row["pid"] for row in observed["native"].values()]}
    lock_openers = observer.openers()
    assert pids.isdisjoint(lock_openers)
    assert A.process_identity(parent) != tuple(start["parent"]["identity"])
    for native in observed["native"].values():
        assert A.process_identity(native["pid"]) != tuple(native["observed_start_identity"])
    assert all(not row["active"] and row["native_exit"] == 0 for row in observed["native"].values())

    accepted_run = A.read(A.checked(start["admission"]))
    closed_run_path = pair.RUN / "final_live_readback.json"
    closed_run_ref = A.pin(closed_run_path)
    baseline = accepted_run["readback"]
    assert A.read(A.checked(closed_run_ref)) == baseline
    assert (baseline["official_months"], baseline["official_keys"]) == (102, 39225384)
    assert baseline["prior_pair_formal"] and baseline["original_attempts"] == 0
    assert baseline["earliest_frozen_candidates"][0] == pair.SCOPE
    activate = A.read(A.checked(start["controller_order"]))
    assert activate["formal_index"] == baseline["fiscal_index"]
    assert activate["prior_fiscal_formal_receipt"] == baseline["prior_formal_receipt"]
    assert accepted_run["predecessors"]["technical_completion"] == activate["technical_completion"]
    previous_attempt = activate["technical_completion"]
    for ref in (previous_attempt["native_wait"], previous_attempt["scheduler_state"],
                previous_attempt["technical_acquisition"], *previous_attempt["phases"].values()):
        A.checked(ref)
    assert A.read(A.checked(start["controller_native_launch"]))["pid"] == parent
    assert A.read(A.checked(start["independent_parent_custody"]))["identity"] == start["parent"]["identity"]
    stage = A.read(pair.STAGING)
    verification = A.pin(pair.HOME / "VERIFICATION.json")
    published = A.read(A.checked(verification))
    assert published["verification_published_under_shared_flock"] is True
    assert published["shared_lock"] == pair.lock_ref() == start["lock"]
    before_native = {name: item["pid"] for name, item in observed["native"].items()}
    readback = read_only_verify(stage)
    assert readback["official_unchanged"] == baseline == published["official_unchanged"]
    assert readback["keys"] == pair.KEYS == 765450
    assert readback["prespecified_samples"] == 5832 and readback["prespecified_differences"] == 0
    assert readback == {k: (readback["at"] if k == "at" else v) for k, v in published.items()
                        if k not in {"verification_published_under_shared_flock", "shared_lock"}}
    assert A.pin(pair.HOME / "VERIFICATION.json") == verification
    assert {name: item["pid"] for name, item in readback["native"].items()} == before_native
    assert all(row["ppid"] == parent for row in readback["native"].values())
    samples = {}
    for month in pair.PERIODS:
        sample = expected_sample(month, stage)
        report = readback["independent_month_reports"][month]
        assert sample["keys"] == report["independent_cases"]
        assert report["finite_exact_matches"] + report["finite_tolerance_matches"] == sample["expected_states"].get("FINITE", 0)
        assert report["difference_count"] == 0 and not report["difference_fields"] and not report["examples"]
        samples[month] = sample | {"actual_b_finite_exact": report["finite_exact_matches"],
                                   "actual_b_finite_tolerance": report["finite_tolerance_matches"],
                                   "actual_b_differences": report["difference_count"]}
    evidence = {
        "at": A.now(), "status": "PASS_NATIVE_TERMINAL_AND_READONLY_VERIFICATION", "scope": pair.SCOPE,
        "terminal_observation": A.pin(watch), "production_verification": verification,
        "observer_readback_code": A.pin(Path(__file__).resolve()),
        "source_readback_code": stage["readback_module"], "native": readback["native"],
        "parent_identity": start["parent"], "lock": start["lock"],
        "lock_openers_after_this_attempt": lock_openers, "this_attempt_released_shared_lock": True,
        "fixed_sample_readback": samples, "prespecified_differences": readback["prespecified_differences"],
        "parquet_files": len(readback["payload_pins"]),
        "committed_buckets": {m: len(refs) for m, refs in readback["commit_pins"].items()},
        "structure": readback["structure"], "keys": readback["keys"],
        "prepared_and_sample_boundary": readback["observed_approved_io"],
        "frozen_controls": readback["staged"], "producer_ready": readback["producer_ready"],
        "producer_result": readback["producer_result"], "check_report": readback["check_report"],
        "official_baseline_from_runner": baseline,
        "actual_admission": start["admission"], "final_live_readback": closed_run_ref,
        "actual_controller_order": start["controller_order"],
        "actual_technical_predecessor": activate["technical_completion"],
        "old_processes_after": A.ps_members({54806, 67237, 67240}),
        "authority": {"recompute_started": False, "check_process_started": False, "shared_lock_acquired": False,
                      "formal_posted": False, "all_keys_independent_arithmetic": False,
                      "strict_publication_PIT_verified": False},
    }
    legacy_members = {str(pid): row for pid, row in evidence["old_processes_after"].items()}
    assert legacy_members == readback["official_unchanged"]["old_processes"]
    assert all(legacy_members[str(pid)]["os_state"].startswith("T") for pid in (54806, 67237, 67240))
    A.save(HOME / "FINAL_VERIFICATION.json", evidence)
    print(json.dumps({k: evidence[k] for k in ("status", "keys", "parquet_files", "committed_buckets",
                                               "prespecified_differences", "this_attempt_released_shared_lock")},
                     ensure_ascii=False))


if __name__ == "__main__":
    if sys.argv[1:] == ["--sample-keys-only"]:
        staged = A.read(pair.STAGING)
        print(json.dumps({period: expected_sample(period, staged) for period in pair.PERIODS},
                         ensure_ascii=False))
    else:
        assert not sys.argv[1:]
        main()

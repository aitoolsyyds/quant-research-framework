"""Collect the genuine 49/2023 route and rehearse the original writer on copies."""
import argparse
from datetime import datetime
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory, mkdtemp
from types import FunctionType
from zoneinfo import ZoneInfo

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
WAVE1 = HERE.parent / "wave1"
sys.path.insert(0, str(WAVE1))
import verify as S

TASK = S.PRIMARY
KEYS, SAMPLES = 73554, 72
CANDIDATE = HERE / "CANDIDATE_49_2023_V2.json"
ROUTE = "OTHER39_DAILY6_V12_ISOLATED_NATIVE_VALIDATION_V1"
MODERATOR_SHA = "de02cb401438d6980e47519621badb2a52ff6a19b6f5e2f0dbddca3fcc633074"


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def output(path, value):
    require(path.resolve().is_relative_to(HERE), "WAVE2_OUTPUT_REQUIRED")
    with path.open("x") as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.write("\n")


def source_proof():
    first_path = WAVE1 / "RESULT.json"
    wave1 = S.read(first_path)["real_candidate"]
    coverage = S.read(S.read(first_path)["coverage"]["path"])
    scope, = [r for r in coverage["missing"] if r["task"] == TASK]
    expected_keys = dict(mode="full", checked=KEYS, expected=KEYS, differences=0)
    expected_sample = dict(mode="prespecified_sample", checked=SAMPLES, expected=SAMPLES, differences=0)
    expected_counts = dict(structure=expected_keys, numeric=expected_sample)
    chain = S.read(WAVE1 / "REPLAY_AND_QUEUE.json")
    S.verify_pins(chain["evidence"])
    require(chain["coverage_byte_identical"] and chain["matching_V12_comparison_byte_identical"],
            "MISSING_WAVE1_REPLAY")

    cross = S.SOURCE_READBACK
    v12 = S.read(wave1["accepted_by_V12"]["path"])
    comparison = v12["receipt"]
    require(comparison == S.pin(cross / "daily6_49_2023_check.json") and comparison["sha256"] == MODERATOR_SHA,
            "EXACT_V12_COMPARISON_PIN")
    v12_run = S.read(cross / "daily6_49_2023_run.json")
    native_run, = [r for r in S.read(cross / "RESULT.json")["runs"]
                   if Path(r["argv"][-1]).name == "check_daily6.py"]
    stderr = native_run["stderr"]
    check_exit = S.pin(cross / "daily6_49_2023.exit")
    v12_pins = [wave1["accepted_by_V12"], comparison, native_run["report"], native_run["code"], stderr, check_exit,
                v12_run["historical_release"], *v12_run["historical_db_snapshot_inputs"]]
    S.verify_pins(v12_pins)
    require(native_run["exit_code"] == int(Path(check_exit["path"]).read_text()) == 0
            and v12_run["receipt"] == comparison and v12_run["historical_task"] == TASK
            and v12["keys"] == KEYS and v12["samples"] == SAMPLES and v12["task_id"] == TASK
            and v12["accepted"] and not v12["legacy_formal_posted"],
            "V12_NATIVE_RUN_AND_ACCEPTANCE_IDENTITY")
    receipt = S.read(comparison["path"])
    observed = receipt["observed"]
    require(v12_run["observed"] == observed
            and receipt["status"] == "passed" and receipt["complete"] is True
            and receipt["scope"]["family"] == "OTHER39-DAILY6" and receipt["scope"]["origin"] == "REAL"
            and receipt["scope"]["serial"] == S.read(scope["plan"]["path"])["scope"]
            and receipt["stage"] == "calculation_correctness_only" and receipt["efficacy_authorized"] is False
            and observed["counts"] == expected_counts
            and receipt["comparison"] == dict(abs=1e-12, rel=1e-12, mode="tolerance", passed=True),
            "V12_COMPARISON_SCOPE_OR_COUNT")
    require(v12["finite_by_method"] == observed["literal_finite"] == {"exact": 45, "tolerance": 23},
            "V12_FIXED_ARITHMETIC_SAMPLE_SUMMARY")
    S.verify_pins(observed["pins"] + [wave1["comparison"], wave1["oracle_replay"], scope["plan"], scope["scope"],
                                    scope["sample_plan"], *wave1["partitions"]])
    require(wave1["comparison"]["sha256"] == comparison["sha256"] and scope["keys"] == KEYS, "WAVE1_SCOPE_OR_HASH")

    old = S.owned_native(TASK)
    attempt = old / "state/attempts" / TASK
    compute = S.read(wave1["historical_compute_exit"]["path"])
    require(wave1["historical_compute_exit"] == S.pin(attempt / "compute-001/exit.json")
            and compute["phase"] == "compute" and compute["reason"] is None
            and type(compute["native_exit"]) is int and type(compute["supervisor_exit"]) is int
            and compute["native_exit"] == compute["supervisor_exit"] == 0
            and compute["pid"] == compute["adapter_pid"] != compute["supervisor_pid"]
            and not compute["reconciled_orphan"], "ORIGINAL_NATIVE_COMPUTE_TERMINAL")
    require(set(compute["proofs"]) == {"worker_launched", "adapter_launched", "worker_completed"},
            "COMPUTE_NATIVE_PROOF_SET")
    S.verify_pins(compute["proofs"].values())
    manifest = S.read(old / "outputs/real_first/RESULT_READY.json")
    require(manifest["pid"] == compute["pid"] and manifest["origin"] == "REAL"
            and manifest["scope"] == receipt["scope"]["serial"]
            and manifest["canonical_key_sha256"] == v12["canonical_key_sha256"]
            and manifest["states"] == observed["states"] and manifest["keys"] == KEYS
            and [p["pin"] for p in manifest["partitions"]] == wave1["partitions"]
            and len(manifest["partitions"]) == 52, "COMPUTED_PARTITION_MANIFEST_BINDING")
    require(all(not Path(p).exists() for p in wave1["missing_legacy_post_inputs"]), "OLD_NATIVE_STATE_HAS_ADVANCED")
    old_check = attempt / "check-001"
    old_launch = S.read(old_check / "worker_launched.json")
    require(old_launch["claim_token"] == S.read(old_check / "adapter_launched.json")["claim_token"],
            "PAUSED_LEGACY_CLAIM_DRIFT")
    oracle = S.read(old / "ORACLE_ROOT_ACCEPTANCE.json")
    S.verify_pins([*oracle["native"], oracle["projection"], oracle["candidate"]])
    oracle_logs = [Path(ref["path"]).with_suffix("").with_suffix(".log")
                   for ref in oracle["native"] if ref["path"].endswith(".exit.json")]
    queue_root = S.GOAL / "daily6_future318_continuation_v2"
    old_wrapper = queue_root / "native" / TASK
    wrapper_receipts = {}
    for phase in ("oracle", "bind", "compile", "scheduler"):
        launch, native_exit, log = [old_wrapper / f"{phase}.{suffix}"
                                    for suffix in ("launch.json", "exit.json", "log")]
        require((native_exit.exists() and S.read(native_exit)["native_exit"] == 0)
                if phase != "scheduler" else not native_exit.exists(), "ORIGINAL_WRAPPER_NATIVE_EXIT_STATE")
        wrapper_receipts[phase] = dict(launch=S.pin(launch), log=S.pin(log),
                                       native_exit=S.pin(native_exit) if native_exit.is_file() else None)
    return dict(
        status="CANDIDATE_AWAITING_FORMAL_CONTROLLER_ADOPTION", provenance_route=ROUTE,
        task_id=TASK, keys=KEYS, samples=SAMPLES, calculation_only=True,
        all_keys_independent_arithmetic=False, efficacy_authorized=False, effects=False,
        scope=scope["scope"], frozen_plan=scope["plan"], fixed_sample_plan=scope["sample_plan"],
        identity=v12_run["historical_task_identity"], canonical_key_sha256=manifest["canonical_key_sha256"],
        production=dict(manifest=S.pin(old / "outputs/real_first/RESULT_READY.json"),
                        version=manifest["version"], states=manifest["states"], partitions=wave1["partitions"],
                        native_exit=wave1["historical_compute_exit"], native_proofs=compute["proofs"],
                        worker_log=S.pin(attempt / "compute-001/worker.log")),
        oracle=dict(root=S.pin(old / "ORACLE_ROOT_ACCEPTANCE.json"), artifacts=oracle,
                    original_logs=[S.pin(p) for p in oracle_logs], wave1_replay=wave1["oracle_replay"]),
        isolated_v12_validation=dict(receipt=comparison, actual_exit=check_exit, report=native_run["report"],
                                     program=native_run["code"], stderr=stderr, moderator=wave1["accepted_by_V12"],
                                     frozen_historical_database=v12_run["historical_db_snapshot_inputs"],
                                     counts=expected_counts, finite_comparisons=observed["literal_finite"]),
        original_queue_wrapper=dict(phases=wrapper_receipts, queue_start=S.pin(queue_root / "STARTED.json"),
                                    root_log=S.pin(queue_root / "ROOT_RUN.log"),
                                    scheduler_status_snapshot=S.pin(old / "state/status.json")),
        original_scheduler_check=dict(receipt=None, native_exit=None, worker_launch=S.pin(old_check / "worker_launched.json"),
                                      adapter_launch=S.pin(old_check / "adapter_launched.json"),
                                      worker_log=S.pin(old_check / "worker.log")),
        wave1_evidence=dict(main=S.pin(first_path), replay=S.pin(WAVE1 / "REPLAY_AND_QUEUE.json")))


def ledger_tools():
    return S.load("wave2_original_daily6_post", S.ORIGINAL_POST)


def changes_for(legacy, candidate_pin):
    """Create the original daily6 event shape with explicit isolated provenance."""
    def changes(_control, snapshot, records):
        ref, = records
        require(ref == candidate_pin and S.pin(CANDIDATE) == ref, "APPROVED_CANDIDATE_PIN_MISMATCH")
        raw = snapshot["raw"]
        progress = json.loads(raw[legacy.PROGRESS])
        metric = progress[S.AXIS]
        events = [json.loads(line) for line in raw[legacy.EVENTS].splitlines()]
        matrix = S.read(S.FROZEN / "ALL_SCOPE_READY.json")
        planned = {r["task"]: r["keys"] for r in matrix["records"]}
        counted = [e for e in events if e.get("event") == S.EVENT]
        slots = {e["task_id"] for e in counted}
        require(len(counted) == len(slots)
                and all(e["slots"] == [e["task_id"]] and e["keys"] == planned.get(e["task_id"])
                        for e in counted)
                and metric["planned_keys"] == matrix["keys"] and metric["planned_bucket_years"] == len(planned)
                and (len(counted), sum(e["keys"] for e in counted)) ==
                (metric["accepted_bucket_years"], metric["accepted_keys"]),
                "DAILY6_LEDGER_INDEX_MISMATCH")
        clashes = [e for e in events if e.get("task_id") == TASK or TASK in (e.get("slots") or [])]
        if clashes:
            require(len(clashes) == 1 and clashes[0].get("event") == S.EVENT and
                    clashes[0].get("evidence") == ref and clashes[0].get("provenance_route") == ROUTE,
                    "BUCKET_YEAR_ALREADY_CLAIMED_BY_ANOTHER_RECEIPT")
            return [], {}
        require(planned[TASK] == KEYS, "FROZEN_BUCKET_KEY_COUNT")
        metric["accepted_keys"] += KEYS
        metric["accepted_bucket_years"] += 1
        metric["percent"] = 100 * metric["accepted_keys"] / metric["planned_keys"]
        metric["receipt"] = str(CANDIDATE)
        event = dict(event=S.EVENT, at=legacy.now(), task_id=TASK, slots=[TASK], keys=KEYS,
                     samples=SAMPLES, evidence=ref, provenance_route=ROUTE, effects=False)
        suffix = (json.dumps(event, ensure_ascii=False, sort_keys=True) + "\n").encode()
        return [TASK], raw | {legacy.EVENTS: raw[legacy.EVENTS] + suffix, legacy.PROGRESS: legacy.wire(progress)}

    return changes


def rehearse(candidate_pin):
    original = ledger_tools()
    legacy = original.L
    changes = changes_for(legacy, candidate_pin)
    transaction = FunctionType(legacy.commit.__code__, legacy.commit.__globals__ | {"changes": changes})
    before = original.S.snapshot(S.CTL)
    raw = before["raw"]
    eligible, expected = changes(S.CTL, before, [candidate_pin])
    require(eligible == [TASK], "EXPECTED_UNBOOKED_SCOPE")
    target_index = legacy.sha(raw[legacy.INDEX])
    events = raw[legacy.EVENTS]
    trials = []

    class Interrupted(Exception):
        pass

    for stopped_file in (legacy.EVENTS, legacy.PROGRESS):
        with TemporaryDirectory(prefix="private-ledger-", dir=HERE) as folder:
            root = Path(folder)
            control, journal = root / "control", root / "journal"
            control.mkdir()
            require(control.resolve().is_relative_to(HERE) and journal.resolve().is_relative_to(HERE),
                    "ONLY_PRIVATE_COPIES_MAY_BE_WRITTEN")
            for name, contents in raw.items():
                legacy.durable(control / name, contents)

            def interrupt(name):
                if name == stopped_file:
                    raise Interrupted(name)

            with legacy.writer(journal):
                try:
                    transaction(control, journal, before, [candidate_pin], before_replace=interrupt)
                except Interrupted:
                    partial = original.S.snapshot(control)["raw"]
                    require((journal / "active.json").is_file() and partial[legacy.PROGRESS] == raw[legacy.PROGRESS]
                            and (partial[legacy.EVENTS] != events) == (stopped_file == legacy.PROGRESS),
                            "EXPECTED_DURABLE_INTERRUPTION")
                else:
                    raise AssertionError("Published without the injected interruption")
                require(legacy.recover(control, journal) == [TASK], "ORIGINAL_RECOVERY_MUST_ADD_ONE")
                after = original.S.snapshot(control)
                require(transaction(control, journal, after, [candidate_pin], before_replace=interrupt) == [],
                        "REPLAY_MUST_NOT_ADD")
                require(original.S.snapshot(control) == after and not (journal / "active.json").exists(),
                        "RECOVERY_REPLAY_STATE_DRIFT")
            final = after["raw"]
            evt, = final[legacy.EVENTS][len(events):].splitlines()
            evt = json.loads(evt)
            require(final[legacy.EVENTS].startswith(events) and evt["evidence"] == candidate_pin
                    and evt["provenance_route"] == ROUTE and final[legacy.PROGRESS] == expected[legacy.PROGRESS]
                    and legacy.sha(final[legacy.INDEX]) == target_index, "RECOVERED_SNAPSHOT_SCOPE_MISMATCH")
            drift = candidate_pin | {"sha256": "0" * 64}
            try:
                changes(control, after, [drift])
            except ValueError as exc:
                require(str(exc) == "APPROVED_CANDIDATE_PIN_MISMATCH", "UNEXPECTED_PIN_REJECTION")
            else:
                raise AssertionError("Drifted evidence was admitted")
            collision = evt | {"event": "OTHER_CLAIM", "evidence": drift}
            composed = raw | {legacy.EVENTS: events + (json.dumps(collision) + "\n").encode()}
            try:
                changes(control, {"raw": composed}, [candidate_pin])
            except ValueError as exc:
                require(str(exc) == "BUCKET_YEAR_ALREADY_CLAIMED_BY_ANOTHER_RECEIPT", "UNEXPECTED_COLLISION_REJECTION")
            else:
                raise AssertionError("Overlapping bucket-year was admitted")
            trials.append(dict(interrupted_before=stopped_file, recovered=[TASK], replay_additions=0,
                               evidence_drift_rejected=True, overlap_rejected=True, index_sha256=target_index,
                               event=evt))
    progress = json.loads(expected[legacy.PROGRESS])
    canonical = json.loads(raw[legacy.PROGRESS])
    axis = progress.pop(S.AXIS)
    canonical.pop(S.AXIS)
    require(progress == canonical and original.S.snapshot(S.CTL)["raw"] == raw, "LIVE_OR_OTHER_AXIS_CHANGED")
    return dict(status="COPY_ADOPTION_REHEARSED", candidate=candidate_pin, proposed_progress=axis, trials=trials,
                official_writes=0, historical_scheduler_writes=0, lock_used_for_heavy_calculation=False,
                original_writer=S.pin(Path(legacy.__file__)), original_writer_scope=S.pin(S.ORIGINAL_POST),
                official_baseline_hashes={name: legacy.sha(contents) for name, contents in raw.items()},
                at=datetime.now(ZoneInfo("Australia/Melbourne")).isoformat())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("collect", "rehearse"))
    args = parser.parse_args()
    record = source_proof()
    if args.mode == "collect":
        if not CANDIDATE.exists():
            output(CANDIDATE, record)
        require(S.read(CANDIDATE) == record, "CANDIDATE_READBACK_DIFFERS")
        print(json.dumps(S.pin(CANDIDATE), ensure_ascii=False))
        return
    require(S.read(CANDIDATE) == record, "CANDIDATE_SOURCE_PROOF_DRIFT")
    result = rehearse(S.pin(CANDIDATE))
    report = HERE / "ADOPTION_REHEARSAL_V2.json"
    if report.exists():
        report = Path(mkdtemp(prefix="replay-", dir=HERE)) / report.name
    output(report, result)
    print(json.dumps(S.pin(report), ensure_ascii=False))


if __name__ == "__main__":
    main()

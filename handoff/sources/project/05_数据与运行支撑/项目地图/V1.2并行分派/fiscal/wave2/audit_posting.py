"""Audit one isolated FISCAL162 recovery and replay the original journal locally."""
from collections import Counter
from copy import deepcopy
from datetime import datetime, timezone
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import re
import subprocess
import sys
from types import FunctionType

WORK = Path(__file__).resolve().parent
FISCAL = WORK.parent
ROOT = FISCAL.parents[3]
FACTOR = ROOT / "因子研究与量化选股"
GOAL = FACTOR / "Goal接手推进_2026-12-03"
PIPE = FACTOR / "本地自动流水线_2026-12-03"
TASK = "fiscal162.201708.201709"
MONTHS = ("201708", "201709")
OLDER = ("fiscal162.201704.201705", "fiscal162.201706.201707")
PRIOR = FISCAL / TASK
RESUME = FISCAL / (TASK + ".resume-002")
OUT = RESUME / "output"
PROGRAM = FISCAL / "resume_pair.py"
PYTHON = ROOT / ".venv-qlib/bin/python"
SOURCE = GOAL / "fiscal201606_201607_target_post_v1/target.py"
spec = spec_from_file_location("_wave2_prior_fiscal_target", SOURCE)
T = module_from_spec(spec)
sys.modules[spec.name] = T
spec.loader.exec_module(T)
L = T.L
E = T.v1.evidence
CTL = E.CTL


def data(path):
    return json.loads(path.read_bytes())


def timestamp(value):
    return datetime.fromisoformat(value)


def pin(path):
    return T.pin(path)


def checked(ref):
    path = Path(ref["path"])
    assert path.resolve() == path and pin(path) == ref, path
    return data(path)


def save(path, value):
    L.durable(path, L.wire(value))


def native(phase):
    launch_ref, exit_ref = [pin(RESUME / f"{phase}.{suffix}.json")
                            for suffix in ("launch", "exit")]
    launch, terminal = [checked(ref) for ref in (launch_ref, exit_ref)]
    planned = [str(PYTHON), "-B", "-u", str(PROGRAM), phase]
    assert (launch["argv"][:5] == planned and len(launch["argv"]) == 6
            and launch["argv"][5].isdigit() and int(launch["argv"][5]) >= 3)
    assert type(launch["pid"]) is int and launch["pid"] > 0
    assert terminal["pid"] == launch["pid"] and type(terminal["exit_code"]) is int
    assert terminal["exit_code"] == 0 and timestamp(launch["at"]) < timestamp(terminal["at"])
    return launch, terminal, dict(launch=launch_ref, exit=exit_ref, pid=launch["pid"],
                                  argv=launch["argv"], native_exit=0)


def output_month(period, result, report, calendar, retained):
    production = result["months"][period]
    assert data(OUT / f"commit_{period}.json") == production
    assert len(production["buckets"]) == 64
    assert production["retained_buckets"] == len(retained)
    assert production["new_buckets"] == 64 - len(retained)
    files = []
    counts = Counter()
    digests = []
    cases = 0
    for bucket, row in enumerate(production["buckets"]):
        ref = row["commit"]
        source = PRIOR / "output" if bucket in retained else OUT
        expected = source / f"period={period}" / f"bucket={bucket:02d}/commit.json"
        assert Path(ref["path"]) == expected
        if bucket in retained:
            assert ref == retained[bucket]
        c = checked(ref)
        assert (row["bucket"] == c["bucket"] == bucket and c["period"] == period
                and c["origin"] == "REAL" and c["status"] == "COLUMNAR_BUCKET_ROUNDTRIP_VERIFIED"
                and c["decision_at"] == calendar["decision_at"])
        assert re.fullmatch("[0-9a-f]{64}", c["key_sha256"])
        assert re.fullmatch("[0-9a-f]{64}", c["typed_rows_sha256"])
        assert c["typed_rows_sha256"] == row["typed_rows_sha256"]
        assert type(c["keys"]) is int and c["keys"] > 0 and c["keys"] == row["keys"]
        assert type(c["samples"]) is int and 0 <= c["samples"] <= c["keys"]
        assert c["samples"] == row["sample_keys"] and sum(c["states"].values()) == c["keys"]
        assert set(c["states"]) <= {"FINITE", "HELD", "SOURCE_NULL"}
        assert all(type(n) is int and n >= 0 for n in c["states"].values())
        assert set(c["files"]) == E.FILES
        for table, member in c["files"].items():
            assert Path(member["path"]) == expected.parent / f"{table}.parquet"
            files.append(member)
        counts.update(c["states"])
        digests.append(c["typed_rows_sha256"])
        cases += c["samples"]
    ordered = sha256(json.dumps(digests, separators=(",", ":")).encode()).hexdigest()
    assert ordered == production["ordered_bucket_digests_sha256"]
    assert cases == report["independent_cases"] == 2916
    assert report["status"] == "PASS_FULL_MONTH_KEYS_WIRE_CLOCKS_AND2916_INDEPENDENT_CASES"
    assert report["period"] == period and report["sources"] == 162 and report["difference_count"] == 0
    assert counts.total() == production["keys"] == calendar["total_keys"] == report["keys"]
    assert counts.total() == report["natives"] * 162
    assert counts == production["states"] == report["states"]
    assert report["all_keys_independent_arithmetic"] is report["strictPIT"] is report["effects"] is False
    summary = dict(keys=counts.total(), prespecified_numeric_cases=cases,
                   state_counts=dict(counts), decision_at=calendar["decision_at"],
                   canonical_buckets_sha256=ordered)
    return summary, files


def mixed_record(base, row):
    assert row["identity"] == base["nodes"][TASK]["identity"]
    assert row["state"] == "pending" and row["compute_attempts"] == row["check_attempts"] == 0
    assert row["pid"] is row["receipt"] is row["result_identity"] is None
    initial = pin(PRIOR / "output/attempt.json")
    initial_launch = pin(PRIOR / "compute.launch.json")
    assert checked(initial)["pid"] == checked(initial_launch)["pid"]
    assert not (PRIOR / "compute.exit.json").exists()
    recovered = pin(RESUME / "preflight.json")
    preflight = checked(recovered)
    policy_ref = preflight["policy"]
    policy = checked(policy_ref)
    registered = base["nodes"][TASK]["task"]
    assert (policy_ref["path"], policy_ref["sha256"]) == tuple(registered["command"][6:8])
    assert list(MONTHS) in policy["fiscal_pairs"]
    assert checked(initial)["plan"] == checked(initial)["release"] == policy_ref
    repair_ref = policy["adapter_controls"]["author_rule_v2_expectations"]
    repair = checked(repair_ref)
    assert repair_ref == preflight["author_rule_map"]
    assert repair["status"] == "VERIFIED_ANNUAL_OVERLAP_EXPECTATION_MAP_V2" and repair["effects"] is False

    cl, ct, compute = native("compute")
    ql, qt, check = native("check")
    assert cl["pid"] != ql["pid"] and ct["pid"] != checked(initial_launch)["pid"]
    assert timestamp(ct["at"]) <= timestamp(ql["at"])
    attempt_ref = pin(OUT / "attempt.json")
    attempt = checked(attempt_ref)
    assert attempt == dict(plan=policy_ref, release=policy_ref, origin="REAL", pid=ct["pid"])
    prior_spec = preflight["resumed_commits"]
    assert prior_spec["attempt"] == initial and Path(prior_spec["directory"]) == PRIOR / "output"
    retained_ref = pin(PRIOR / "interrupted_commits_sha256.json")
    assert retained_ref["sha256"] == "e85051cfdc144d92f7a2d85dbfc261d63a5e63593d90793c1814609f61bc3155"
    retained_rows = checked(retained_ref)["verified_commits"]
    retained = {r["bucket"]: r["commit"] for r in retained_rows}
    assert list(retained) == list(range(45)) and all(r["period"] == "201708" for r in retained_rows)
    assert list(retained.values()) == prior_spec["commits"]["201708"]
    assert sum(r["keys"] for r in retained_rows) == 265680
    assert sum(r["commit"]["bytes"] + sum(p["bytes"] for p in r["members"])
               for r in retained_rows) == prior_spec["committed_bytes"]

    comparison_ref = pin(RESUME / "independent_comparison.json")
    moderator_ref = pin(RESUME / "moderator_final_readback.json")
    comp, moderator = checked(comparison_ref), checked(moderator_ref)
    assert comp["status"] == "independent_check_passed" and comp["compute_exit"] == compute["exit"]
    assert (timestamp(ql["at"]) <= timestamp(comp["at"]) <= timestamp(qt["at"])
            <= timestamp(moderator["at"]))
    assert comp["comparator"] == policy["adapter_controls"]["fiscal_comparator"]
    assert comp["comparator"]["sha256"] == E.CORE_SHA
    assert comp["original_compute_exit_known"] is comp["formal_promotion"] is False
    assert (comp["retained_buckets"], comp["new_buckets"]) == (45, 83)
    assert moderator["status"] == "PASS_ISOLATED_REAL_CALCULATION_AND_INDEPENDENT_SAMPLE"
    assert (moderator["keys"], moderator["independent_cases"], moderator["independent_differences"],
            moderator["parquet_files_verified"], moderator["retained_buckets"],
            moderator["new_buckets"]) == (755892, 5832, 0, 896, 45, 83)

    result_ref = comp["producer_result"]
    assert Path(result_ref["path"]) == OUT / "result.json"
    result = checked(result_ref)
    assert result["status"] == "COMPUTED_PENDING_INDEPENDENT_VALUE_QA"
    assert result["effects"] is False and result["independent_answer_reads"] == result["original_inputs"] == 0
    assert (result["keys"], result["prepared_objects"], result["prepared_bytes"]) == (755892, 709, 350760923)
    assert tuple(result["months"]) == tuple(comp["months"]) == MONTHS
    files, months, expectations, commits, individual = [], {}, {}, {}, {}
    for p in MONTHS:
        ref = repair["months"][p]["ready"]
        exp = checked(ref)
        assert ref == preflight["expectations"][p] and exp["effects"] is False
        assert exp["status"] == "INDEPENDENT_EXPECTATIONS_AUTHOR_RULE_V2"
        expected = exp["months"][p]
        assert (expected["keys"], expected["source_count"], expected["native_count"]) == (2916, 162, 18)
        calendar = base["months"][p]
        assert expected["decision_at"] == calendar["decision_at"] == preflight["decision_at"][p]
        forecasts = pin(Path(expected["expected_rows"]["path"]))
        assert forecasts == expected["expected_rows"]
        expectations[p] = {"ready": ref, "prespecified_body": forecasts}
        individual[p] = pin(RESUME / f"comparison-{p}.json")
        assert checked(individual[p]) == comp["months"][p]
        months[p], refs = output_month(p, result, comp["months"][p], calendar,
                                       retained if p == MONTHS[0] else {})
        files.extend(refs)
        commits[p] = pin(OUT / f"commit_{p}.json")
    assert len(files) == len({p["path"] for p in files}) == 896
    assert sum(m["keys"] for m in months.values()) == 755892
    proof = dict(
        schema_version=1, kind="standalone_mixed_same_task_resume_wait_receipts",
        source_task_state=row["state"], original_sqlite_result_identity=row["result_identity"],
        initial_compute=dict(launch=initial_launch, attempt=initial, native_exit=None, exit_observed=False),
        native=dict(compute=compute, check=check), native_binding="launch_pid_argv_matching_parent_wait_receipts",
        scheduler_worker_claim_proofs_present=False,
        independent_report_stores_checker_pid=False,
        checker_report_binding="exact output path and chronology, two matching monthly reports",
        preflight=recovered, policy=policy_ref, expectations=expectations, author_rule_map=repair_ref,
        comparator=comp["comparator"], independent_check=comparison_ref, independent_months=individual,
        controller_readback=moderator_ref, script_at_review=pin(PROGRAM), attempt=attempt_ref,
        result=result_ref, retained_inventory=retained_ref, month_commit_manifests=commits,
        bucket_commits={p: [r["commit"] for r in result["months"][p]["buckets"]] for p in MONTHS},
        producer_journal=pin(OUT / "ledger.jsonl"),
        retained_buckets=45, new_buckets=83, payload_pins=files,
        all_keys_independent_arithmetic=False, effects=False)
    proof["independent_recovery_identity"] = L.sha(base["core"].encoded(proof))
    return dict(task_id=TASK, identity=row["identity"], sqlite_result_identity=None,
                result_origin="STANDALONE_MIXED_RECOVERY", months=months, structure_keys=755892,
                prespecified_numeric_cases=5832, all_keys_independent_arithmetic=False,
                recovery=proof, effects=False)


def changes_for(record):
    """Add the accepted recovery identity without assigning a scheduler result."""
    def changes(ctl, state, records):
        assert records == [record], "ONLY_EXACT_REVIEWED_MIXED_RECOVERY"
        existing = state["index"]["pairs"].get(TASK)
        assert existing is None or existing == record, "SAME_TASK_DIFFERENT_RECOVERY_PROOF"
        added, after = T.v1.changes(ctl, state, records)
        if added:
            assert added == [TASK]
            prefix, sep, line = after[L.EVENTS].rstrip(b"\n").rpartition(b"\n")
            event = json.loads(line)
            assert sep and event["task_id"] == TASK and event["result_identity"] is None
            event["standalone_recovery"] = record["recovery"]
            after[L.EVENTS] = prefix + sep + json.dumps(event, ensure_ascii=False, sort_keys=True).encode() + b"\n"
            assert len(after[L.EVENTS]) <= 16 << 20
        return added, after
    return changes


def projected_state(ctl, base, candidate):
    """Use the original index checks and the existing standalone event convention."""
    state = T.N["read_ledger"](ctl, base)
    record = state["index"]["pairs"].get(TASK)
    if record is not None:
        assert record == candidate, "EXISTING_MIXED_EVIDENCE_DRIFT"
        events = [json.loads(line) for line in state["raw"][L.EVENTS].splitlines()]
        event, = [r for r in events if r.get("event") == L.EVENT and r.get("task_id") == TASK]
        assert event["standalone_recovery"] == record["recovery"]
    return state


def verify_prior_with_mixed(context, official, candidate):
    """Verify legacy prior records by their original routes and this slot separately."""
    separate = official["index"]["pairs"].get(TASK)
    view = official
    if separate is not None:
        assert separate == candidate, "PRIOR_MIXED_RECOVERY_CHANGED"
        view = deepcopy(official)
        del view["index"]["pairs"][TASK]
    prior, stats, routes = T.verify_prior(context, view, T.N["verify_recovery"](context["base"]))
    if separate is not None:
        prior[TASK] = candidate
        routes[TASK] = "STANDALONE_MIXED_WAIT_RECEIPTS"
    T.closure(candidate, stats)
    assert prior == official["index"]["pairs"]
    return stats, routes


def classify_old(context, rows, official):
    base = context["base"]
    core = base["core"]
    ps = subprocess.check_output(["/bin/ps", "-axo", "pid,ppid,state,command"], text=True)
    processes = {int(v[0]): v for line in ps.splitlines()[1:] if len(v := line.split(None, 3)) == 4}
    facts = {}
    for task in (*OLDER, TASK):
        row = rows[task]
        assert row["identity"] == base["nodes"][task]["identity"]
        assert task not in official["index"]["pairs"] and not set(task.split(".")[1:]).intersection(official["official"])
        assert row["receipt"] is row["result_identity"] is None
        command = base["nodes"][task]["task"]
        out = Path(command["outputs"][0])
        attempts = base["root"] / "attempts" / task
        matching = [json.loads(line) for line in official["raw"][L.EVENTS].splitlines()
                    if L.EVENT.encode() in line and task.encode() in line]
        assert not matching
        facts[task] = dict(state=row["state"], phase=row["phase"], identity=row["identity"],
                           calculated=row["calculated"], receipt=None, sqlite_result_identity=None,
                           commits=len(list(out.glob("period=*/bucket=*/commit.json"))),
                           output_exists=out.is_dir(), official_acceptance_event=False)
        if task in OLDER:
            worker = processes[row["pid"]]
            assert worker[2].startswith("T") and task in worker[3]
            scheduler = processes[int(worker[1])]
            assert scheduler[2].startswith("T") and "fiscal_queue_v2/config.json" in scheduler[3]
            facts[task].update(worker_pid=row["pid"], worker_os_state=worker[2],
                               scheduler_pid=int(scheduler[0]), scheduler_os_state=scheduler[2])
        if task == OLDER[0]:
            terminal, bound = E.native(base["root"], task, row, "compute", command["command"], core)
            ready = data(out / "RESULT_READY.json")
            produced = checked(ready["result"])
            refs, months = E.verify_outputs(out, ready, produced, task.split(".")[1:], base["months"])
            assert len(refs) == 896 and sum(m["keys"] for m in months.values()) == 754596
            payload, _ = E.payload_inventory(out, base["nodes"][task]["work_resource"]["output_bytes"],
                                              refs, core.encoded)
            assert not (attempts / "check-001/exit.json").exists()
            facts[task].update(compute_exit=terminal["native_exit"], compute=bound,
                               check_exit=None, structure_keys=754596, producer_payload=payload,
                               reason="check stopped before receipt and exit")
        elif task == OLDER[1]:
            assert facts[task]["commits"] == 0 and not (attempts / "compute-001/exit.json").exists()
            assert not (out / "RESULT_READY.json").exists()
            facts[task].update(compute_exit=None, reason="compute stopped in prepared input reads")
    return facts


def fail_with(action, message):
    try:
        action()
    except (AssertionError, ValueError) as exc:
        assert message in str(exc), str(exc)
    else:
        raise AssertionError(f"expected rejection: {message}")


def exercise_transaction(destination, context, baseline, candidate, stable_check):
    ctl, work = destination / "ledger_copy", destination / "journal_copy"
    ctl.mkdir()
    for name in L.NAMES:
        L.durable(ctl / name, baseline["raw"][name])
    base = context["base"]
    changes = changes_for(candidate)
    publish = FunctionType(L.commit.__code__, L.commit.__globals__ | {"changes": changes})
    before = projected_state(ctl, base, candidate)
    expected_added, _ = changes(CTL, deepcopy(baseline), [candidate])
    assert expected_added == [TASK]

    def interrupt_second(name):
        stable_check(name)
        if name == L.EVENTS:
            raise ValueError("TEST_INTERRUPT_AFTER_INDEX_REPLACE")

    with L.writer(work):
        fail_with(lambda: publish(ctl, work, before, [candidate], before_replace=interrupt_second),
                  "TEST_INTERRUPT_AFTER_INDEX_REPLACE")
        assert TASK in data(ctl / L.INDEX)["pairs"] and (work / "active.json").is_file()
        assert (ctl / L.EVENTS).read_bytes() == baseline["raw"][L.EVENTS]
        assert (ctl / L.PROGRESS).read_bytes() == baseline["raw"][L.PROGRESS]
        assert L.recover(ctl, work, before_replace=stable_check) == [TASK]
        final = projected_state(ctl, base, candidate)
        initial_raw = dict(final["raw"])
        assert publish(ctl, work, final, [candidate], before_replace=stable_check) == []
        assert projected_state(ctl, base, candidate)["raw"] == initial_raw

    assert final["index"]["pairs"] == baseline["index"]["pairs"] | {TASK: candidate}
    assert final["raw"][L.EVENTS].startswith(baseline["raw"][L.EVENTS])
    suffix = final["raw"][L.EVENTS][len(baseline["raw"][L.EVENTS]):].splitlines()
    assert len(suffix) == 1 and json.loads(suffix[0])["added_keys"] == 755892
    assert final["official"] == baseline["official"] | {p: candidate["months"][p]["keys"] for p in MONTHS}
    old, new = baseline["progress"], final["progress"]
    assert {k: v for k, v in old.items() if k not in (L.AXIS, "at")} == {
        k: v for k, v in new.items() if k not in (L.AXIS, "at")}
    assert new[L.AXIS]["accepted_keys"] == 34694730 and len(final["official"]) == 90
    assert not (work / "active.json").exists()

    conflict = deepcopy(final)
    conflict["index"]["pairs"][TASK]["recovery"]["independent_recovery_identity"] = "0" * 64
    fail_with(lambda: changes(ctl, conflict, [candidate]), "SAME_TASK_DIFFERENT_RECOVERY_PROOF")
    overlap = deepcopy(baseline)
    overlap["official"][MONTHS[0]] = candidate["months"][MONTHS[0]]["keys"]
    fail_with(lambda: changes(ctl, overlap, [candidate]), "PARTIAL_OR_DUPLICATE_PAIR_IN_OFFICIAL_BASELINE")
    post_stats, post_routes = verify_prior_with_mixed(context, final, candidate)
    assert len(post_routes) == 36 and post_routes[TASK] == "STANDALONE_MIXED_WAIT_RECEIPTS"
    T.recheck(post_stats)
    return dict(after_keys=sum(final["official"].values()), after_months=len(final["official"]),
                event_count=1, single_identity_stable=True, journal_resumed_after_first_replace=True,
                replay_added_keys=0, conflicting_proof_rejected=True, overlapping_month_rejected=True,
                existing_pairs_unchanged=len(baseline["index"]["pairs"]), unrelated_progress_unchanged=True,
                post_replay_prior_routes_verified=len(post_routes), mixed_prior_route=post_routes[TASK],
                isolated_ledger={name: pin(ctl / name) for name in L.NAMES})


def main():
    destination = WORK / "proof_final"
    destination.mkdir()
    context, same = T.lc.load()
    base = context["base"]
    current = T.N["read_ledger"](CTL, base)
    assert current["raw"] == same["raw"]
    rows, pause_flag = E.snapshot(base)
    old = classify_old(context, rows, current)
    ordinary = T.N["evidence_v2"]
    fail_with(lambda: ordinary.verify(base, base["nodes"][TASK], rows[TASK]), "PERSISTED_PASS_IDENTITY")
    candidate = mixed_record(base, rows[TASK])
    stats, routes = verify_prior_with_mixed(context, current, candidate)
    for key in (TASK, *OLDER):
        base["core"].recheck_inputs(base["nodes"][key], "compute")
        base["core"].recheck_inputs(base["nodes"][key], "check")

    def check_stable(_name=None):
        assert {n: L.read(CTL / n) for n in L.NAMES} == current["raw"], "LIVE_LEDGER_CHANGED"
        T.recheck(stats)
        newest, _ = E.snapshot(base)
        assert all(newest[k] == rows[k] for k in (TASK, *OLDER)), "SCHEDULER_ROWS_CHANGED"

    check_stable()
    evidence = exercise_transaction(destination, context, current, candidate, check_stable)
    check_stable()
    record_path = destination / "candidate_record.json"
    save(record_path, candidate)
    receipt = dict(
        scope=TASK, old_status=old, historical_db_pause_flag=pause_flag,
        current_accepted_months=len(current["official"]), current_accepted_keys=sum(current["official"].values()),
        original_ordinary_rejection="PERSISTED_PASS_IDENTITY",
        same_formal_slot=TASK, artifact=pin(record_path),
        recovery_identity=candidate["recovery"]["independent_recovery_identity"],
        native=candidate["recovery"]["native"], original_exit=None, scheduler_result_identity=None,
        holder_revalidation={"prior_records": len(routes), "prior_routes": routes, "pins": len(stats)},
        before_official={n: L.sha(raw) for n, raw in current["raw"].items()},
        dry_run=evidence, live_ledger_bytes_matched_after=True, shared_rows_matched_after=True,
        actual_formula_calls=0, official_write=False)
    save(destination / "verification.json", receipt)
    print(json.dumps({"scope": TASK, "formal_current": [88, 33938838], "projected": [90, 34694730],
                      "journal_recovery": True, "replay_added_keys": 0, "live_write": False},
                     ensure_ascii=False))


if __name__ == "__main__":
    assert __debug__ and sys.argv[1:] == ["verify"]
    main()

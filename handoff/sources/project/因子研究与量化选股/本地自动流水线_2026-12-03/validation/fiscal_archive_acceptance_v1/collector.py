"""Accept the retained fiscal output through its separate archive scheduler task."""
from contextlib import closing
from hashlib import sha256
from pathlib import Path
from types import FunctionType
import argparse
import json
import os
import re
import sqlite3
import sys

HERE = Path(__file__).resolve().parent
PIPE = HERE.parents[1]
LEGACY = HERE.with_name("automatic_stage_acceptance_v1")
LEGACY_MANIFEST = "8d771b563e450863caf2e6b0b325c0f1f4e66a9363326ef68c9ef1f8ad527cc3"
PRODUCER = PIPE / "finite_fiscal_commit_adoption_v1"
ORIGINAL = "fiscal162.201202.201203"
ARCHIVE = "fiscal162_archive.201202.201203"
AXIS = {"201202": 381024, "201203": 380052}
KEYS = sum(AXIS.values())
CASES = 5832
INVENTORY = PIPE / "finite_fiscal_broken_pipe_v1/commit_inventory.json"
INV_SHA = "0eeca346e8b11325a961c93250dac7c8fd71655fe58db76eaf9ac5d9eb3d12a1"
FAILURE = PIPE / "controller_checks/fiscal_orphan_broken_pipe_failure.json"
FAILURE_SHA = "45b921722fc6284a483ba66432dddd7be560f7773be087292b598a62c9db5d49"
OLD_PIDS = (55879, 93098)
HEX = re.compile("[0-9a-f]{64}")
BODY_CAP = 128 << 20
BODY_BYTES = 86468044
STATE = PIPE / "runtime/state"
ROOT_ADOPTION = PIPE / "controller_checks/fiscal_archive_queue_root_adoption.json"
ROOT_ADOPTION_SHA = "83aaa3575fcac2b8bf89f77b2ad2ffd657a0f821ec427d86a0585bbd96617ba7"
PRODUCER_MANIFEST_SHA = "61e460a10264cc9d1e87529abaef89df8dbec67c8aaaf09553de866697392a1e"
OLD_OUTPUT = PIPE / "adapters/runs" / ORIGINAL
OUT = PRODUCER / "run_201202_201203"
FAILURE_STATE = ("failed", "compute", 0, 1, 0)
READY_RECORD = ("passed", "check", 1, 1, 1)
COUNTS = dict(structure=dict(mode="full", checked=KEYS, expected=KEYS, differences=0),
              numeric=dict(mode="prespecified_sample", checked=CASES, expected=CASES, differences=0))


def need(ok, reason):
    if not ok:
        raise ValueError(reason)


def pin_code(pin):
    p = Path(pin["path"])
    need(p.resolve() == p and 0 < p.stat().st_size == pin["bytes"] <= 8 << 20, "BOUNDED_CODE_PIN")
    raw = p.read_bytes()
    need(len(raw) == pin["bytes"] and sha256(raw).hexdigest() == pin["sha256"], "CODE_PIN_DRIFT")
    return raw


def legacy_code():
    p = LEGACY / "delivery_manifest.json"
    d = json.loads(pin_code(dict(path=str(p), bytes=p.stat().st_size, sha256=LEGACY_MANIFEST)))
    need({p["path"] for p in d["code_files"]} == {str(LEGACY / (n + ".py")) for n in
         ("collector", "ledger", "evidence")}, "LEGACY_ENTRY_SET")
    for ref in d["code_files"]:
        pin_code(ref)


legacy_code()
sys.path.insert(0, str(LEGACY))
try:
    import collector as previous
    import evidence
    import ledger
finally:
    sys.path.pop(0)
need(Path(previous.__file__) == LEGACY / "collector.py" and Path(ledger.__file__) == LEGACY / "ledger.py"
     and Path(evidence.__file__) == LEGACY / "evidence.py", "FROZEN_LEGACY_MODULES")


def row_state(r):
    return tuple(r[k] for k in ("state", "phase", "calculated", "compute_attempts", "check_attempts"))


def doc(path, pin=None):
    value, observed = evidence.doc(path, pin)
    need(pin is None or pin == observed, "EXACT_CONTROL_PIN")
    return value, observed


def load(binding_path, binding_sha):
    # A's control files name the real commands. This function never starts them.
    cfg, bind = evidence.doc(binding_path, {"sha256": binding_sha})
    need(cfg["status"] == "FISCAL_ARCHIVE_ACCEPTANCE_BINDING_V1" and cfg["stage"] == evidence.STAGE
         and cfg["effects"] is False and cfg["task"] == ARCHIVE, "FIXED_BINDING_SCOPE")
    adopted, adopted_pin = evidence.doc(ROOT_ADOPTION, {"sha256":ROOT_ADOPTION_SHA})
    manifest, manifest_pin = evidence.doc(PRODUCER/"delivery_manifest.json", {"sha256":PRODUCER_MANIFEST_SHA})
    registered = {q["path"]:q for q in manifest["files"]}
    need(adopted["status"] == "ROOT_ADOPTED_EXACT_ARCHIVE_QA_PLUS_ORIGINAL3_PENDING"
         and adopted["manifest_sha256"] == manifest_pin["sha256"] and adopted["task"] == ARCHIVE
         and adopted["original_task"] == ORIGINAL and adopted["original_native_exit"] == 1
         and adopted["same_sqlite"] is adopted["old9_identities_unchanged"] is True
         and adopted["effects"] is False and adopted["archive_scope"]["keys"] == KEYS
         and adopted["archive_scope"]["samples"] == CASES, "ROOT_ADOPTED_ARCHIVE_QUEUE_REQUIRED")
    launch = adopted["actual_dispatch"]
    need(type(launch["native_exit"]) is int and launch["native_exit"] == 0
         and launch["watch_pid"] == 96444 and launch["path"] == str(PRODUCER/"detached_once")
         and launch["actual_queue_resumed"] is True, "ACTUAL_ARCHIVE_DISPATCH_REQUIRED")
    lead = registered[str(PRODUCER/"recovery_queue.py")]
    pin_code(lead)
    for name in ("archive_plan", "queue_config", "queue_registry"):
        need(registered[cfg[name]["path"]] == cfg[name], "ADOPTED_QUEUE_CONTROL_DRIFT")
    plan, _ = doc(PRODUCER / "adoption_plan.json", cfg["archive_plan"])
    for name in ("queue_config", "queue_registry"):
        doc(PRODUCER / (name + ".json"), cfg[name])
    pin_code(plan["adapter"])
    pin_code(plan["immutable_oracle_adapter"])
    base = evidence.load()
    core = base["core"]
    root, _, nodes, _ = core.load_plan(Path(cfg["queue_config"]["path"]), Path(cfg["queue_registry"]["path"]),
                                       verify_inputs=False)
    need(root == base["root"] == STATE and base["bundle"] == cfg["old_bundle"]
         and set(nodes) == set(base["nodes"]) | {ARCHIVE}
         and all(nodes[k] == v for k, v in base["nodes"].items()), "NINE_ORIGINAL_IDENTITIES_OR_STATE_DRIFT")
    node = nodes[ARCHIVE]
    task = node["task"]
    prefix = [str(PIPE.parents[1] / ".venv-qlib/bin/python"), "-B", "-u", str(PRODUCER / "adopt.py")]
    need(task["command"] == prefix + ["finalize", "--output", str(OUT)]
         and task["check_command"] == prefix + ["check", "--output", str(OUT)]
         and task["outputs"] == [str(OUT)] and task["resume_policy"] == "fresh_only"
         and task["family"] == "FISCAL162" and cfg["archive_identity"] == node["identity"], "BOUND_ARCHIVE_COMMANDS")
    original = base["nodes"][ORIGINAL]
    inventory, inv = doc(INVENTORY, plan["original_inventory"])
    fail, fail_pin = evidence.doc(FAILURE, {"sha256": FAILURE_SHA})
    need(inv["sha256"] == INV_SHA and plan["task"] == ARCHIVE and plan["original_task"] == ORIGINAL
         and plan["periods"] == list(AXIS) and plan["full_structure_keys"] == KEYS
         and plan["prespecified_samples"] == CASES and plan["effects"] is False
         and {p: base["months"][p]["total_keys"] for p in AXIS} == AXIS, "EXACT_ARCHIVE_AND_FORMAL_KEYS")
    for phase in ("compute", "check"):
        need(plan["adapter"] in node[phase]["pins"] and plan["immutable_oracle_adapter"] in node[phase]["pins"],
             "PROGRAM_AND_CHECKER_NOT_REGISTERED")
    old_term, _ = doc(STATE / "attempts" / ORIGINAL / "compute-001/worker_completed.json", inventory["actual_native"])
    need(fail["task"] == ORIGINAL and fail["month_commits"] == AXIS and fail["effects"] is False
         and fail["native_completion"] == old_term and type(old_term["native_exit"]) is int and old_term["native_exit"] == 1
         and fail["failure_event"]["why"] == "BrokenPipeError(32, 'Broken pipe')"
         and old_term["argv_sha256"] == core.digest(original["task"]["command"]), "ORIGINAL_FAILURE_CHANGED")
    return dict(base=base, core=core, node=node, plan=plan, inventory=inventory, inventory_pin=inv, failure=fail_pin,
                binding=bind, old_completion=old_term, state=root, cfg=cfg, owner_entry=lead,
                producer_adoption=adopted_pin)


def snapshot(root):
    dbpath = evidence.safe(root / "pipeline.sqlite3")
    with closing(sqlite3.connect(dbpath.as_uri()+"?mode=ro", uri=True, timeout=4)) as conn:
        conn.execute("PRAGMA query_only=ON")
        conn.row_factory = sqlite3.Row
        conn.execute("BEGIN")
        return {row["id"]: dict(row) for row in conn.execute("SELECT * FROM tasks WHERE id IN (?,?)", (ORIGINAL, ARCHIVE))}


def original_state(context, row):
    expected = context["base"]["nodes"][ORIGINAL]["identity"]
    old = context["old_completion"]
    need(row["identity"] == expected and row_state(row) == FAILURE_STATE
         and row["claim_token"] == old["claim_token"] and row["claim_argv_sha256"] == old["argv_sha256"]
         and row["receipt"] is row["result_identity"] is None
         and all(row[k] is None for k in ("pid", "pgid", "start_identity")), "ORIGINAL_FAILED_ROW_MUST_REMAIN_FAILED")


def verify_native(context, row):
    task = context["node"]["task"]
    need(row["identity"] == context["node"]["identity"] and row_state(row) == READY_RECORD
         and row["mode"] == "fresh" and all(row[k] is None for k in ("pid", "pgid", "start_identity"))
         and isinstance(row["result_identity"], str) and HEX.fullmatch(row["result_identity"]),
         "ARCHIVE_SCHEDULER_PASS_AND_EXACT_ATTEMPTS_REQUIRED")
    proofs = {}
    for phase, field in (("compute", "command"), ("check", "check_command")):
        term, proof = evidence.native(context["state"], ARCHIVE, row, phase, task[field], context["core"])
        need(type(term["supervisor_exit"]) is int and term["reconciled_orphan"] is False
             and re.fullmatch("[0-9a-f]{32}", term["claim_token"]), "ARCHIVE_PHASE_NATIVE_WAIT_REQUIRED")
        stamps = {name: doc(Path(ref["path"]), ref)[0] for name, ref in proof["proofs"].items()}
        launch = stamps["worker_launched"]
        need(all(all(x[k] == v for k,v in launch.items()) for x in
                 (stamps["adapter_launched"], stamps["worker_completed"]))
             and type(stamps["worker_completed"]["native_exit"]) is int, "ARCHIVE_NATIVE_PROOF_DRIFT")
        proofs[phase] = proof
    return proofs


def archive_record(context, ready, ready_pin, receipt, receipt_pin, row, proofs):
    plan, inv = context["plan"], context["inventory"]
    expected_periods = {
        p: dict(commit=m["commit"], buckets={str(i): x for i,x in enumerate(m["bucket_commits"])},
                keys=AXIS[p], samples=2916, states=m["states"])
        for p,m in inv["months"].items()
    }
    need(set(expected_periods) == set(AXIS) and all(len(v["buckets"]) == 64 for v in expected_periods.values())
         and ready["status"] == "ARCHIVE_FINALIZATION_PENDING_INDEPENDENT_COMPARISON"
         and ready["task"] == ARCHIVE and ready["original_task"] == ORIGINAL and ready["keys"] == KEYS
         and ready["periods"] == expected_periods and ready["inventory"] == context["inventory_pin"]
         and ready["original_policy"] == plan["policy"] and ready["origin_attempt"] == inv["attempt"]
         and ready["original_worker_completion"] == inv["actual_native"] and ready["original_adapter_exit"] == 1
         and ready["original_scheduler_wait"] is ready["original_wrapper_wait"] is None
         and ready["effects"] is False and ready["payload_opens"] == ready["actual_formula_calls"] == ready["original_input_opens"] == 0,
         "EXACT_NONNUMERICAL_FINALIZATION_AND_128_ORIGINAL_COMMITS")
    scope = dict(stage=evidence.STAGE, family="FISCAL162", scope=ARCHIVE, periods=list(AXIS), efficacy_authorized=False)
    seen = receipt["observed"]
    metric = seen["metrics"]
    oracle_files = plan["finalize_and_check"]["oracle_files"]
    oracle_bytes = sum(r["bytes"] for r in oracle_files)
    expected_pins = [ready_pin, context["inventory_pin"], plan["policy"], inv["actual_native"],
                     *{v["path"]: v for v in plan["oracle_ready"].values()}.values(), context["comparator"]]
    need(receipt["schema_version"] == 1 and receipt["task_id"] == ARCHIVE and receipt["task_identity"] == row["identity"]
         and receipt["status"] == "passed" and receipt["complete"] is True and receipt["scope"] == scope
         and receipt["comparison"] == dict(mode="tolerance", passed=True, abs=1e-12, rel=1e-12)
         and seen["versions"] == dict(archive_adapter=plan["adapter"]["sha256"], original_compute_status="NATIVE_EXIT_1")
         and seen["counts"] == COUNTS and all(type(x[k]) is int for x in seen["counts"].values()
                                              for k in ("checked", "expected", "differences"))
         and len(seen["pins"]) == len(expected_pins) and {r["path"]: r for r in seen["pins"]} ==
         {r["path"]:r for r in expected_pins} and receipt["artifacts"] ==
         [dict(path=ready_pin["path"],sha256=ready_pin["sha256"])]
         and metric["structure"] == COUNTS["structure"] and metric["numeric"] == COUNTS["numeric"]
         and metric["flow"] == "archive_original_commits" and type(metric["original_adapter_exit"]) is int
         and metric["original_adapter_exit"] == 1 and metric["original_scheduler_wait"] is metric["original_wrapper_wait"] is None
         and metric["actual_formula_calls"] == metric["original_input_reopens"] == 0
         and metric["io"] == dict(outputs=896, output_bytes=BODY_BYTES, oracle_files=2,
                                 oracle_bytes=oracle_bytes, total_bytes=BODY_BYTES+oracle_bytes)
         and type(metric["peak_rss_bytes"]) is int and 0 < metric["peak_rss_bytes"] <= 2 << 30,
         "COMPLETE_ARCHIVE_INDEPENDENT_RECEIPT_REQUIRED")
    recovery = dict(schema_version=1, kind="native_failure_retained_independent_archive", task_id=ARCHIVE,
                    task_identity=row["identity"], scheduler_result_identity=row["result_identity"],
                    binding=context["binding"], producer_adoption=context["producer_adoption"], original_failure=context["failure"],
                    original_worker_completion=inv["actual_native"], original_native_exit=1,
                    original_scheduler_wait=None, original_wrapper_wait=None, inventory=context["inventory_pin"],
                    archive_finalization=ready_pin, independent_receipt=receipt_pin, native=proofs,
                    commits=128, physical_payload_files=896, physical_payload_bytes=BODY_BYTES,
                    prespecified_numeric_cases=CASES, effects=False)
    return dict(task_id=ORIGINAL, identity=context["base"]["nodes"][ORIGINAL]["identity"],
                result_origin="ARCHIVE_RECOVERY", sqlite_result_identity=row["result_identity"],
                months={p: dict(keys=k, prespecified_numeric_cases=2916) for p,k in AXIS.items()},
                structure_keys=KEYS, prespecified_numeric_cases=CASES, all_keys_independent_arithmetic=False,
                recovery=recovery)


def verify_archive(context, rows, *, verify_body):
    original_state(context, rows[ORIGINAL])
    row = rows[ARCHIVE]
    native = verify_native(context, row)
    finalized, ready_pin = doc(OUT / "ARCHIVE_FINALIZED.json")
    receipt, receipt_pin = doc(Path(row["receipt"]))
    plan = context["plan"]
    policy, _ = doc(Path(plan["policy"]["path"]), plan["policy"])
    context = context | {"comparator": policy["adapter_controls"]["fiscal_comparator"]}
    record = archive_record(context, finalized, ready_pin, receipt, receipt_pin, row, native)
    context["core"].recheck_inputs(context["node"], "compute")
    context["core"].recheck_inputs(context["node"], "check")
    need(context["core"].checked_receipt(Path(row["receipt"]), context["node"]) == row["result_identity"],
         "SCHEDULER_RESULT_IDENTITY_DRIFT")
    for ref in receipt["observed"]["pins"]:
        context["core"].check_pin(ref)
    return record, verify_body(context["inventory"], plan)


def payload_pins(inv, plan):
    # Derive the exact body set from the frozen commit inventory, never from receipt-supplied paths.
    expected = {str(OLD_OUTPUT / f"period={p}" / f"bucket={n:02}" / (table+".parquet"))
                for p in AXIS for n in range(64) for table in evidence.FILES}
    refs = inv["payload_members"]
    need(len(refs) == len(expected) == 896 and {r["path"] for r in refs} == expected
         and sum(r["bytes"] for r in refs) == BODY_BYTES, "EXACT_896_ORIGINAL_PARQUET_PATHS")
    oracle = plan["finalize_and_check"]["oracle_files"]
    need(len(oracle) == len({r["path"] for r in oracle}) == 2
         and all(Path(r["path"]).name == p + ".ndjson.gz" for p,r in zip(AXIS,oracle,strict=True))
         and sum(p["bytes"] for p in [*refs,*oracle]) <= BODY_CAP, "EXACT_2_FROZEN_ORACLE_PATHS_AND_CAP")
    return [*refs,*oracle]


def verify_payloads(inv, plan):
    refs = payload_pins(inv, plan)
    commits = [r for m in inv["months"].values() for r in [m["commit"], *m["bucket_commits"]]]
    need(len(commits) == len({r["path"] for r in commits}) == 130, "EXACT_128_BUCKET_COMMIT_PINS")
    for pin in commits:
        p = Path(pin["path"])
        need(p.is_relative_to(OLD_OUTPUT) and p.suffix == ".json", "ORIGINAL_COMMIT_PATH")
        doc(p, pin)
    observed = {}
    for pin in refs:
        p = evidence.safe(Path(pin["path"]))
        n = pin["bytes"]
        need(0 < n <= 32 << 20 and p.is_file(), "BOUNDED_PAYLOAD_PIN")
        before = evidence.file_id(p.stat())
        need(before[2] == n, "PHYSICAL_SIZE_DRIFT")
        sha = sha256()
        with p.open("rb") as stream:
            left = n
            while left:
                chunk = stream.read(min(left,1 << 20))
                need(chunk, "TRUNCATED_ARCHIVE_PAYLOAD")
                sha.update(chunk)
                left -= len(chunk)
            need(not stream.read(1) and evidence.file_id(os.fstat(stream.fileno())) == before,
                 "ARCHIVE_PAYLOAD_CHANGED_DURING_READ")
        need(evidence.file_id(p.stat()) == before and sha.hexdigest() == pin["sha256"], "ARCHIVE_PAYLOAD_DRIFT")
        observed[p] = before
    return observed


def changes(ctl, state, records):
    pairs = state["index"]["pairs"]
    selected = [r for r in records if r["task_id"] == ORIGINAL]
    need(len(selected) <= 1, "DUPLICATE_ARCHIVE_PROJECTION")
    if selected:
        (new,) = selected
        existing = pairs.get(ORIGINAL)
        if existing is not None:
            need(existing == new, "RECOVERY_SLOT_EVIDENCE_DRIFT")
        recovery = new.get("recovery", {})
        need(new.get("result_origin") == "ARCHIVE_RECOVERY" and recovery.get("task_id") == ARCHIVE
             and recovery.get("schema_version") == 1 and recovery.get("original_native_exit") == 1
             and recovery["original_scheduler_wait"] is recovery["original_wrapper_wait"] is None
             and recovery.get("scheduler_result_identity") == new["sqlite_result_identity"]
             and new["structure_keys"] == KEYS and new["prespecified_numeric_cases"] == CASES
             and {p:v["keys"] for p,v in new["months"].items()} == AXIS
             and new["all_keys_independent_arithmetic"] is False and recovery["effects"] is False,
             "RECOVERY_SLOT_NEEDS_NEW_TASK_PROOF")
    # The same v1 index keys and counts are kept. Enrich only the new archive event.
    added, after = ledger.changes(ctl, state, records)
    if ORIGINAL in added:
        old, sep, event = after[ledger.EVENTS].rstrip(b"\n").rpartition(b"\n")
        e = json.loads(event)
        need(sep and e["task_id"] == ORIGINAL, "ARCHIVE_EVENT_MUST_BE_LAST")
        e["recovery"] = selected[0]["recovery"]
        after[ledger.EVENTS] = old+sep+json.dumps(e, ensure_ascii=False, sort_keys=True).encode()+b"\n"
        need(len(after[ledger.EVENTS]) <= 16 << 20, "OFFICIAL_EVENT_CAP")
    return added, after


def read_ledger(ctl, base):
    result = ledger.ledger_snapshot(ctl, base)
    entry = result["index"]["pairs"].get(ORIGINAL)
    if entry is not None:
        matching = [e for line in result["raw"][ledger.EVENTS].splitlines()
                    if (e := json.loads(line)).get("event") == ledger.EVENT and e.get("task_id") == ORIGINAL]
        need(len(matching) == 1 and entry.get("result_origin") == "ARCHIVE_RECOVERY" and entry.get("recovery")
             and matching[0].get("recovery") == entry["recovery"], "ARCHIVE_INDEX_EVENT_EVIDENCE_DRIFT")
    return result


def guarded_write(ctl, work, base, records, *, before_replace=lambda _: None):
    # Preserve v1's exact three-file journal, lock and crash recovery.
    publish = FunctionType(ledger.commit.__code__, ledger.commit.__globals__ | {"changes":changes})
    return publish(ctl, work, read_ledger(ctl, base), records, before_replace=before_replace)


def projected_states(normal, archive):
    old = dict(normal["states"])
    if archive:
        old[ORIGINAL] = "accepted_via_archive"
    return old


def collect(context, *, verify_body, existing=None):
    base = context["base"]
    rows = snapshot(context["state"])
    errors = []
    recovered, stats = None, {}
    if rows.get(ARCHIVE, {}).get("state") == "passed":
        recovered, stats = verify_archive(context, rows, verify_body=verify_body)
        need(snapshot(context["state"]) == rows, "ARCHIVE_SQLITE_CLAIM_DRIFT")
    elif rows.get(ARCHIVE, {}).get("state") in {"failed", "blocked"}:
        errors.append(dict(task=ARCHIVE, code="ARCHIVE_NOT_PASSED"))
    # Existing ordinary slots use their stored result identity and v1 metadata verification.
    # Rehash only a newly passed ordinary slot; never rerun its checker or formulas here.
    normal_memo = {k:v for k,v in (existing or {}).items() if k != ORIGINAL}
    normal = previous.collect(base | {"nodes": {k:v for k,v in base["nodes"].items() if k not in {ORIGINAL, evidence.FIRST}}}, normal_memo)
    return dict(verified=normal["verified"] + ([recovered] if recovered else []),
                states=projected_states(normal, recovered), archive_state=rows.get(ARCHIVE, {}).get("state"),
                exceptions=normal["exceptions"] + errors, archive_validated=recovered is not None), stats


def export(context, adoption_sha):
    path = evidence.CTL / "自动财报162归档恢复验收采用_v1.json"
    authority, _ = evidence.doc(path, {"sha256":adoption_sha})
    manifest, pin = evidence.doc(HERE / "delivery_manifest.json")
    need(authority == dict(status="ROOT_ADOPTED_FISCAL_ARCHIVE_ACCEPTANCE_V1", stage=evidence.STAGE, effects=False,
                          binding=context["binding"], collector=pin,
                          allowed_outputs=[str(evidence.CTL/n) for n in ledger.NAMES]),
         "EXACT_COLLECTOR_ADOPTION_REQUIRED")
    (entry,) = manifest["code_files"]
    need(entry["path"] == str(HERE / "collector.py"), "ADOPTED_COLLECTOR_ENTRY")
    pin_code(entry)
    ctl, work = evidence.CTL, previous.WORK
    with ledger.writer(work):
        need(all(context["core"].process_identity(pid) is None for pid in OLD_PIDS), "PREVIOUS_WRITER_STILL_PRESENT")
        replay = ledger.recover(ctl, work)
        state = read_ledger(ctl, context["base"])
        current, stats = collect(context, verify_body=verify_payloads, existing=state["index"]["pairs"])
        passed = {r["task_id"]:r for r in current["verified"]}
        need(all(k in passed and r["sqlite_result_identity"] == passed[k]["sqlite_result_identity"]
                 for k,r in state["index"]["pairs"].items()) and not current["exceptions"],
             "EXISTING_ACCEPTANCE_NOT_REPRODUCIBLE")
        need(all(evidence.file_id(p.stat()) == before for p,before in stats.items()),
             "ARCHIVE_PAYLOAD_CHANGED_BEFORE_PUBLICATION")
        added = guarded_write(ctl, work, context["base"], current["verified"])
        final = read_ledger(ctl, context["base"])
        return current | dict(replayed=replay or [], added=added,
                              old_nine_logically_accepted=set(final["index"]["pairs"]) ==
                              set(context["base"]["nodes"]) - {evidence.FIRST})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("plan", "dry-run", "export"))
    parser.add_argument("binding", type=Path)
    parser.add_argument("binding_sha")
    parser.add_argument("--adoption-sha")
    a = parser.parse_args()
    try:
        context = load(a.binding, a.binding_sha)
        if a.action == "plan":
            result = dict(task=ARCHIVE, slot=ORIGINAL, planned_structure_keys=KEYS, prespecified_sample_keys=CASES,
                          original_exit=1, body_read=0, binding=context["binding"], effects=False, pid=os.getpid())
        elif a.action == "dry-run":
            state = read_ledger(evidence.CTL, context["base"])
            result, _ = collect(context, verify_body=verify_payloads, existing=state["index"]["pairs"])
        else:
            need(a.adoption_sha, "EXACT_COLLECTOR_ADOPTION_REQUIRED")
            result = export(context, a.adoption_sha)
        print(json.dumps(result, ensure_ascii=False, sort_keys=True))
        return int(bool(result.get("exceptions", [])))
    except (ValueError, OSError, sqlite3.Error, KeyError, TypeError) as exc:
        print(json.dumps(dict(status="REJECTED", reason=str(exc), effects=False),ensure_ascii=False))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())

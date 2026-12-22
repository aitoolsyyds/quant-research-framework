"""Replay the MONTH61 dual-source evidence contract v1. No posting entry point."""
import argparse
from collections import Counter
from difflib import unified_diff
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from types import ModuleType

HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parent
ROOT = HERE.parents[4]
PROJECT = ROOT / "因子研究与量化选股"
PIPE = PROJECT / "本地自动流水线_2026-12-03"
GC = PROJECT / "Goal接手推进_2026-12-03/month61_gc_execution_v1"
POST = PIPE / "validation/month61_annual_posting_v2/post.py"
SCHEMA = "MONTH61_DUAL_SOURCE_EVIDENCE_V1"
CASES = {
    "41_2012": ("mixed_source_candidate_v1", "compute-003", "moderator-b-20261208T1922",
                "moderator-1931", 21716, 2928, 14),
    "54_2019": ("", "compute-002", "moderator-b-1936", "moderator-1950", 24949, 3660, 16),
}


def need(condition, message):
    if not condition:
        raise ValueError(message)


def wire(value):
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, allow_nan=False,
                       separators=(",", ":")) + "\n").encode()


def write(path, value):
    with path.open("xb") as file:
        file.write(wire(value))


def pin(path, raw=None):
    path = Path(path)
    need(path.resolve() == path and path.is_file(), "EXACT_CANONICAL_FILE:" + str(path))
    if raw is None:
        raw = path.read_bytes()
    return dict(path=str(path), bytes=len(raw), sha256=sha256(raw).hexdigest())


def read(path):
    return json.loads(path.read_bytes())


def checked(ref):
    path = Path(ref["path"])
    raw = path.read_bytes()
    need(pin(path, raw) == ref, "SOURCE_PIN_DRIFT:" + str(path))
    return raw


def refusal(call, reason):
    try:
        call()
    except ValueError as exc:
        need(str(exc) == reason, "UNEXPECTED_REFUSAL:" + str(exc))
        return str(exc)
    raise ValueError("MISSING_REFUSAL:" + reason)


def import_path(name, path, source=None, **bindings):
    target = ModuleType(name)
    target.__file__ = str(path)
    vars(target).update(bindings)
    if source is None:
        source = path.read_bytes()
    exec(compile(source, str(path), "exec"), vars(target))
    return target


def replace_once(source, old, new):
    need(source.count(old) == 1, "UPSTREAM_ADAPTER_ANCHOR_DRIFT:" + old)
    return source.replace(old, new, 1)


def record_diff(run, name, path, original, modified):
    diff = "".join(unified_diff(original.splitlines(keepends=True), modified.splitlines(keepends=True),
                                fromfile=str(path), tofile="private replay in memory"))
    dest = run / name
    with dest.open("x") as file:
        file.write(diff)
    return pin(dest)


def unique_rows(rows):
    result = {}
    for row in rows:
        key = tuple(row["key"])
        need(key not in result, "DUPLICATE_EVIDENCE_KEY")
        result[key] = row
    return result


def exact_keys(actual, expected):
    need(actual == expected, "FROZEN_KEY_SET_DRIFT")


def load_supplement(directory):
    result = read(directory / "RESULT.json")
    exit = read(directory.with_suffix(".exit.json"))
    selection = read(directory / "SELECTION.json")
    need(exit["exit"] == 0 and exit["pid"] == result["pid"]
         and result["status"] == "PASS_SUPPLEMENTAL_INDEPENDENT_VALUES_AND_STATES"
         and result["original_frozen_B_sample_delta"] == selection["old_B_sample_overlap"] == 0
         and selection["old_B_sample_count"] == 1464, "SUPPLEMENTAL_TERMINAL_OR_DENOMINATOR")
    expected = unique_rows(map(json.loads, checked(result["independent_expected_before_candidate_bytes"]).splitlines()))
    comparisons = unique_rows(read(directory / "COMPARISONS.json"))
    exact_keys(set(expected), set(comparisons))
    return result, selection, expected, comparisons


def original_admission(frozen, case, work, original_b_report):
    sys.path.insert(0, str(GC))
    from gc_common import job
    from collect import collect_scope

    node, logical = job(frozen.SID)
    driver = import_path("_month61_original_gc_driver", GC / "run.py")
    check = import_path("_month61_original_checkpoint", Path(case["original_checkpoint_guard"]["path"]),
                        checked(case["original_checkpoint_guard"]))
    attempt = frozen.ATTEMPT
    stamp = json.loads(checked(case["native_attempt_stamp"]))
    launch_pins = check.prior_native({"directory": attempt}, stamp)
    need(launch_pins == case["original_attempt_proof"], "ORIGINAL_FIRST_LAUNCH_DRIFT")
    need(node["mode"] == "fresh" and node["attempt"] == node["task"]["max_attempts"] == 1
         and node["retained_keys"] == 0 and case["original_native_exit"] is None
         and not (attempt / "exit.json").exists(), "ORIGINAL_ATTEMPT_STATE_CHANGED")
    front = refusal(lambda: driver.scope_front(frozen.SID, node), "UNOWNED_OR_FAILED_TARGET_ATTEMPT_PRESERVED")
    native = refusal(lambda: check.prior_native({"directory": attempt}, stamp, for_check=True),
                     "FINAL_ADAPTER_NATIVE_EXIT_MISSING")
    collector = collect_scope(frozen.SID)
    need(collector["status"] == "WAIT_REAL_NATIVE_TERMINAL" and collector["eligible"] is False,
         "ORIGINAL_COLLECTOR_BEHAVIOR_CHANGED")
    publisher = import_path("_month61_original_publisher", POST)
    posting = refusal(lambda: publisher.verify(original_b_report, pin(original_b_report)["sha256"]),
                      "EXACT_MONTH61_ROOT_ACCEPTANCE_PATH")
    binding = json.loads(checked(case["compute_binding"]))
    scope_doc = json.loads(checked(case["scope_ref"]))
    need(binding["plan"] == case["plan"] and binding["adoption"] == logical["execution_scope"]
         and binding["expected_ready"] == case["frozen_expected_ready"]
         and stamp["scope"] == case["scope_ref"] and scope_doc["task_identity"] == logical["identity"],
         "ORIGINAL_LAUNCH_PLAN_OR_EXPECTATION_DRIFT")
    write(work / "ORIGINAL_ADMISSION.json", dict(
        scope=frozen.SID, first_attempt={"mode": node["mode"], "number": node["attempt"],
                                         "runtime_identity": node["identity"], "logical_identity": logical["identity"],
                                         "start": case["native_attempt_stamp"], "launch": launch_pins,
                                         "bridge": pin(attempt / "RUNTIME_LOGICAL_BRIDGE.json"),
                                         "terminal_exit": None, "native_exit_path": str(attempt / "exit.json")},
        original_gc_front=front, original_checkpoint_for_check=native, original_gc_collector=collector,
        original_posting_verify=posting, original_posting_candidate=pin(original_b_report),
        original_plan=case["plan"], original_compute_binding=case["compute_binding"],
        original_scope=case["scope_ref"], frozen_expectation=case["frozen_expected_ready"],
        original_b_single_owner=read(original_b_report)["original_B_wrapper_single_owner_rejections"]))


def worker(case_name, run):
    sub, attempt, past_b, supplement_run, old_keys, new_keys, part_count = CASES[case_name]
    lane = MONTHLY / ("checkpoint_recovery_" + case_name)
    source = lane / sub
    work = run / case_name
    supp_dir = lane / "supplemental_numeric_independent"
    report_path = source / past_b / "MIXED_B_COMPARISON.json"
    upstream = read(report_path)
    manifest = read(HERE / "SOURCES.json")
    refs = {ref["path"]: ref for ref in manifest["references"]}
    for path in (lane / "audit.py", source / "check_mixed.py", supp_dir / "verify.py"):
        checked(refs[str(path)])
    supp, selection, expected, comparisons = load_supplement(supp_dir / supplement_run)
    need(len(expected) == new_keys, "SUPPLEMENTAL_COUNT_DRIFT")

    # Use only the historical comparison reader. Preserve its input and resource
    # gates. Route its writes into this invocation and observe decoded rows in flight.
    audit_path = lane / "audit.py"
    original_audit = checked(refs[str(audit_path)]).decode()
    patched_audit = original_audit.replace("is_relative_to(HERE)", "is_relative_to(WRITE_ROOT)")
    need(original_audit.count("is_relative_to(HERE)") == 2, "AUDIT_WRITE_ANCHOR_DRIFT")
    audit = import_path("audit", audit_path, patched_audit, WRITE_ROOT=run)
    sys.modules["audit"] = audit
    supp_source = checked(refs[str(supp_dir / "verify.py")]).decode()
    # Compile the frozen comparison functions without running their dataset/setup code.
    import ast
    function, = (node for node in ast.parse(supp_source).body
                 if isinstance(node, ast.FunctionDef) and node.name == "compare_row")
    constants = {}
    for node in ast.parse(supp_source).body:
        if isinstance(node, ast.Assign) and any(isinstance(target, ast.Name)
                and target.id in {"VALUE_METADATA", "UNOBSERVED_DATES"} for target in node.targets):
            exec(compile(ast.Module(body=[node], type_ignores=[]), str(supp_dir / "verify.py"), "exec"), constants)
    exec(compile(ast.Module(body=[function], type_ignores=[]), str(supp_dir / "verify.py"), "exec"), constants)
    compare_row = constants["compare_row"]
    seen = set()
    replay = {}
    negative = {}

    def observe(part, subset, rows, key_of, validate_expected, numeric_equal, original_samples):
        if part not in selection["keys_by_part"]:
            return
        exact_keys(set(subset), {tuple(k) for k in selection["keys_by_part"][part]})
        need(not (set(subset) & original_samples), "SUPPLEMENT_OVERLAPS_FROZEN_B_SAMPLE")
        counts = Counter()
        for row in rows:
            key = key_of(row)
            need(key not in seen and key in subset, "DUPLICATE_OR_MISOWNED_DECODED_KEY")
            seen.add(key)
            want, past = expected[key], comparisons[key]
            validate_expected(want)
            differences = compare_row(row, want, numeric_equal)
            need(past["part"] == part and not past["differences"] and not differences
                 and past["expected_raw"] == want["raw_value"] and past["actual_raw"] == row["raw_value"]
                 and past["expected_state"] == want["state"] and past["actual_state"] == row["state"]
                 and past["actual_reason"] == row.get("reason"), "SUPPLEMENTAL_COMPARISON_DRIFT:" + str(key))
            counts[row["state"]] += 1
            counts["diagnostic_differences"] += row.get("reason") != want["reason"]
            if row["state"] == "FINITE" and part not in negative:
                corrupted = row | {"raw_value": want["raw_value"] + max(1, abs(want["raw_value"]))}
                need("raw_value" in compare_row(corrupted, want, numeric_equal), "VALUE_NEGATIVE_CONTROL_FAILED")
                negative[part] = "out_of_tolerance_rejected"
        replay[part] = dict(counts)

    check_path = source / "check_mixed.py"
    original = checked(refs[str(check_path)]).decode()
    patch = replace_once(original, "work = HERE / label", "work = PRIVATE_WORK")
    patch = replace_once(patch, "work.parent == compute.parent == HERE",
                         "work.parent == PRIVATE_WORK.parent and compute.parent == HERE")
    patch = replace_once(patch, '            if holder == "candidate":\n',
                         '            if holder == "candidate":\n'
                         '                observe(part, keys, rows, b66.key, core.check_expected, core.numeric_equal, profile["sample"])\n')
    diffs = [record_diff(run, case_name + "-audit.diff", audit_path, original_audit, patched_audit),
             record_diff(run, case_name + "-comparison.diff", check_path, original, patch)]
    checker = import_path("_month61_replayed_mixed", check_path, patch, PRIVATE_WORK=work, observe=observe)
    args = ([attempt, work.name] if case_name == "41_2012" else ["compute-001", attempt, work.name])
    sys.argv[:] = [str(check_path), *args]
    checker.main()
    exact_keys(seen, set(expected))
    exact_keys(set(replay), set(negative))
    report = read(work / "MIXED_B_COMPARISON.json")
    year = report["whole_year"]
    need(report == upstream and year["full_keys"] == old_keys + new_keys and year["numerical_keys"] == 1464
         and len(year["part_receipts"]) == part_count and not any(report["sample_keys_in_new_parts"].values())
         and not year["structural_differences"] and not year["independent_sample_differences"],
         "ANNUAL_B_REPORT_OR_FROZEN_DENOMINATOR_DRIFT")
    if case_name == "41_2012":
        source_cases = read(MONTHLY / "wave28/checkpoint_review/CHECKPOINT_READBACK.json")["checkpoint_cases"]
        case, = (item for item in source_cases if item["scope"] == report["scope"])
    else:
        preflight = read(lane / "PREFLIGHT.json")
        native = read(lane / "NATIVE_ENTRY_READBACK_002.json")
        need(native["original_exit_present"] is False, "ORIGINAL_CHECKPOINT_EXIT_STATE_DRIFT")
        case = audit.load_case() | {
            "original_checkpoint_guard": preflight["provenance"]["a92_code_and_b_oracle"]["checkpoint"],
            "frozen_expected_ready": preflight["provenance"]["original_B_ready"],
            "original_attempt_proof": native["original_launch_pins"],
            "original_native_exit": None,
        }
    original_admission(audit, case, work, report_path)
    graph = [item for item in report["exact_mixed_data_reads"] if Path(item["path"]).name == "graphs.parquet"]
    need(len(graph) == part_count, "GRAPH_PAYLOAD_CLOSURE")
    write(work / "EVIDENCE.json", dict(schema=SCHEMA, scope=report["scope"], retained_keys=old_keys,
          supplemental_keys=new_keys, full_keys=year["full_keys"], frozen_sample_keys=1464,
          axis=report["expected_sample_axis"], actual_owners=report["custody_by_part"],
          full_comparison=pin(work / "MIXED_B_COMPARISON.json"), exact_frozen_readset=report["exact_mixed_data_reads"],
          prior_full_comparison=pin(report_path), original_admission=pin(work / "ORIGINAL_ADMISSION.json"),
          actual_supplemental_exit=pin(supp_dir / (supplement_run + ".exit.json")),
          actual_supplemental_result=pin(supp_dir / supplement_run / "RESULT.json"),
          supplemental_counts=replay, supplemental_negatives=negative,
          graph_payloads=graph, independent_supplemental_graph_digest=supp["independent_dependency_trace_digest"],
          graph_limits="Frozen B sampled dependency comparison and full modeled leaf clock/structure replayed. "
                       "Independent graph equality for supplemental keys and other unsampled keys is unproven.",
          original_failure_artifacts=[ref for ref in manifest["failure_references"]
                                      if Path(ref["path"]).is_relative_to(lane)],
          unresolved_original_evidence=["原全年计算 RESULT_READY 与成功终态", "原年度 B 原生回执与退出",
              "原中断前整次 A92 实际读取／资源终态", "冻结 B 样本以外的独立依赖图等价"],
          unobserved_timestamps=["实际历史供应商发布", "实际历史供应商可用", "项目历史接收", "实际资格发布时间"],
          routing_diffs=diffs, formal_acceptance=False, formal_credit_delta=0))


def guard(event, args):
    paths = {"os.mkdir": 1, "os.rmdir": 1, "os.rename": 2, "os.remove": 1, "os.link": 2, "os.symlink": 2}
    if event == "socket.connect":
        raise ValueError("NO_NETWORK")
    if event in paths:
        need(all(Path(p).resolve().is_relative_to(HERE) for p in args[:paths[event]]), "OUTSIDE_PRIVATE_MUTATION")
    if event == "open" and not isinstance(args[0], int):
        path = Path(os.fsdecode(args[0])).resolve()
        need(path.name not in {"run.lock", "queue.lock", "export.lock", "v12-heavy.lock"}
             and "v12-heavy" not in path.name, "LOCK_OPEN_FORBIDDEN")
        if args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
            need(path.is_relative_to(HERE), "OUTSIDE_PRIVATE_WRITE")


def formal_readback():
    original = import_path("_month61_posting_snapshot", POST)
    snap = original.shared.snapshot(original.shared.CTL)
    state = json.loads(snap["raw"][original.L.PROGRESS])[original.shared.AXIS]
    need((state["total_bucket_years"], state["total_keys"]) == original.shared.TOTAL, "FORMAL_AXIS_DENOMINATOR_DRIFT")
    scopes = {"month61." + name.replace("_", ".") for name in CASES}
    entries = list(map(json.loads, snap["raw"][original.L.EVENTS].splitlines()))
    matches = [entry for entry in entries if scopes.intersection(entry.get("slots") or [])
               or entry.get("task_id") in scopes]
    need(not matches, "ALREADY_OFFICIALLY_POSTED")
    positive_path = MONTHLY / "wave28/formal_receive_candidate/CANDIDATE_B_RECORD.json"
    positive = read(positive_path)
    prior, = [entry for entry in entries if entry.get("event") == original.EVENT
              and entry.get("slots") == [positive["scope"]]]
    need(prior["evidence"] == positive and set(positive["native"]) == {"compute", "check"},
         "FORMAL_REFERENCE_TRANSACTION_DRIFT")
    return dict(totals=state, target_events=len(matches), actual_formal_example=pin(positive_path),
                files=[pin(original.shared.CTL / name, raw) for name, raw in snap["raw"].items()])


def replay(run):
    manifest_path = HERE / "SOURCES.json"
    statuses = {}
    try:
        manifest_pin = pin(manifest_path)
        implementation = pin(Path(__file__).resolve())
        manifest = json.loads(checked(manifest_pin))
        for ref in [*manifest["references"], *manifest["failure_references"]]:
            checked(ref)
        start = formal_readback()
        for name in CASES:
            command = [sys.executable, "-B", "-u", str(Path(__file__).resolve()), run.name, "--worker", name]
            with (run / (name + ".log")).open("xb") as log:
                child = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT)
                code = child.wait()
            statuses[name] = dict(pid=child.pid, returncode=code, argv=command, log=pin(run / (name + ".log")))
            need(code == 0, "PRIVATE_REPLAY_FAILED:" + name)
        end = formal_readback()
        need(start == end, "FORMAL_SNAPSHOT_CHANGED_CONCURRENTLY")
        for ref in [*manifest["references"], *manifest["failure_references"]]:
            checked(ref)
        for ref in (manifest_pin, implementation):
            checked(ref)
        evidence = [pin(run / case / "EVIDENCE.json") for case in CASES]
        stable = {}
        for ref in evidence:
            item = read(Path(ref["path"]))
            stable[item["scope"]] = dict(axis=item["axis"], owners=item["actual_owners"],
                                         supplemental=item["supplemental_counts"], graphs=item["graph_payloads"],
                                         b_sha256=item["full_comparison"]["sha256"])
        write(run / "RESULT.json", dict(schema=SCHEMA, status="PRIVATE_EVIDENCE_REPLAY_PASSED", native_replay=statuses,
              evidence=evidence, sources=manifest_pin, implementation=implementation,
              compatibility_details={"original_publisher_cli": "EXACT_MONTH61_ROOT_ACCEPTANCE_PATH",
                  "existing_36_2016_moderated_transaction": "Original native compute/check closure and B receipt required",
                  "legacy_partial_transfer_v2": "Limited to bucket 12/13; rewrites output references under one owner"},
              stable_evidence_sha256=sha256(wire(stable)).hexdigest(),
              formal_snapshot_before=start, formal_snapshot_after=end,
              compatibility="Original GC, checkpoint, annual B and posting admission rejected",
              approved=False, formal_posted=False, formal_credit_delta=0, repackaged=False))
    except Exception as exc:
        write(run / "RESULT.json", dict(schema=SCHEMA, status="REPLAY_BLOCKED", reason=str(exc),
              native_replay=statuses, approved=False, formal_posted=False, formal_credit_delta=0))
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("label")
    parser.add_argument("--worker", choices=list(CASES))
    args = parser.parse_args()
    need(re.fullmatch(r"[a-z0-9][a-z0-9-]{0,59}", args.label), "SIMPLE_PRIVATE_RUN_LABEL_REQUIRED")
    run = HERE / args.label
    need(run == run.resolve(), "NO_SYMLINKED_RUN")
    sys.dont_write_bytecode = True
    sys.addaudithook(guard)
    if args.worker:
        need(run.is_dir(), "PRIVATE_RUN_PARENT_REQUIRED")
        worker(args.worker, run)
    else:
        run.mkdir()
        replay(run)


if __name__ == "__main__":
    main()

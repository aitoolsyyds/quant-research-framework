"""Exact Wave24 frozen lease preflight. Emits evidence without opening a lock."""
from collections import Counter
from contextlib import closing, redirect_stdout
from datetime import datetime, time
import importlib.util
from io import StringIO
import json
import re
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
W23 = HERE.with_name("wave23_candidate")
SOURCE = W23 / "stage.py"
SOURCE_SHA = "85c58437addbd0d65d03c417022cb51f4cecfd1f9f82f91678782dd90ab4e2f7"
spec = importlib.util.spec_from_file_location("_frozen_wave23_readonly", SOURCE)
previous = importlib.util.module_from_spec(spec)
spec.loader.exec_module(previous)
P = previous
P.require(P.pin(SOURCE)["sha256"] == SOURCE_SHA, "WAVE23_FINISHED_READONLY_SOURCE_DRIFT")
SCOPE, PERIODS = "fiscal162.202002.202003", ["202002", "202003"]
OLD_ID, TASK_ID = "f19043f9aab7215c77e9c3b4c0abbcc1b0016a77200e72542818be7839ae0212", "3e3f3af67a9e4217441b62b7569e470d09a0cf66cfee23a1dc28111af74dbd6f"
ANCHOR = W23 / "STAGING.json"
ANCHOR_SHA = "0669a87f4c775168fff14e677f52a3cad53ee5e2b2627acba98aeaa1b82cb0d2"
ORACLE_SHA = "db79b66aa0e377a59e5568a3010cadd46a2a6e174cd62f2545d96f14a81d34b3"
MONTH = {"202002": (391068, "2020-02-28", "2020-03-02T21:00:01+00:00"),
         "202003": (390096, "2020-03-31", "2020-04-01T20:00:01+00:00")}
KEYS, SAMPLES = sum(row[0] for row in MONTH.values()), 5832
CONTROL = P.FACTOR / "中控/新中控接手_2026-12-01"
BOOKS = ("阶段进度百分比_当前.json", "验收记录.jsonl", "自动财报162阶段验收索引_v1.json")
JOURNAL = P.ADAPTER.parent / "validation/automatic_stage_acceptance_v1/export_work"
CROSS = P.LANES / "cross26/wave16_frozen_176_184_candidate"
CROSS_TASK = "cross26.00.2016.segment.176_184"
CROSS_CODE = {
    "managed.py": "e61bbfd11cfc51d62e3a46f291ee3586023e0555f24e683bbf0e6d320cda0023",
    "custody.py": "579c31c1527274391ea59f8259977af8391b56123db1a75724e9e4b51b7738af",
    "predecessors.py": "92834346512826222fc8268064edc0fa7cab5c3301e73cd673ee0b624eade1f8",
}
FINAL = W23 / "adoption_candidate/FINAL_READBACK.json"
ACTIVE = W23 / "attempt-001"
LOCAL_LICENSE = P.FACTOR / "研究数据/Sharadar全历史_2026-12-01"
NEEDS = {"authorization_issued": False, "production_started": False, "formal_written": False, "lock_opened": False}


def bound(ref):
    return P.exact(Path(ref["path"]), ref)


def guard(event, args):
    P.guard(event, args)
    if event == "subprocess.Popen":
        argv = args[1]
        own_cross_review = (argv[:5] == [sys.executable, "-I", "-B", str(Path(__file__).resolve()), "_cross"]
                            and argv[5:] in (["attempt-001"], ["attempt-002"]))
        memory = argv in (["/usr/sbin/sysctl", "-n", "hw.memsize"], ["/usr/bin/memory_pressure", "-Q"])
        P.require(own_cross_review or memory or argv == ["lsof", "-nP", "-Fp", str(P.LOCK)],
                  "WAVE24_READONLY_STATUS_OR_CROSS_REVIEW_ONLY")


def original_queue():
    ready = P.read(P.FACTOR / "Goal接手推进_2026-12-03/fiscal_queue_v2/READY.json")
    current, original = (bound(ready[n]) for n in ("config", "original_config"))
    changed = ready["changed79"]
    order = [t["id"] for t in current["tasks"] if t["id"] in changed]
    original_order = [t["id"] for t in original["tasks"] if t["id"] in changed]
    P.require(order == original_order and len(set(order)) == 79 and order.index(SCOPE) == 44
              and order[43:46] == [P.SCOPE, SCOPE, "fiscal162.202004.202005"]
              and changed[SCOPE] == {"old": OLD_ID, "new": TASK_ID}, "WAVE24_FROZEN_QUEUE_ORDER_OR_RELEASE_DRIFT")
    name, = [t for t in current["tasks"] if t["id"] == SCOPE]
    with closing(sqlite3.connect((P.LIVE / "pipeline.sqlite3").as_uri() + "?mode=ro", uri=True, timeout=5)) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA query_only=ON")
        row = dict(db.execute("SELECT * FROM tasks WHERE id=?", (SCOPE,)).fetchone())
    P.require((row["state"], row["phase"], row["identity"]) == ("pending", "compute", TASK_ID)
              and row["compute_attempts"] == row["check_attempts"] == row["calculated"] == 0
              and all(row[k] is None for k in ("pid", "claim_token", "receipt", "result_identity")),
              "WAVE24_ORIGINAL_OWNER_NOT_FRESH")
    out, = map(Path, name["outputs"])
    attempt = P.LIVE / "attempts" / SCOPE
    P.require(name["dependencies"] == [] and name["resume_policy"] == "fresh_only" and name["max_attempts"] == 1
              and out == P.ADAPTER / "runs" / SCOPE and out.resolve() == out and not out.exists()
              and attempt.resolve() == attempt and not attempt.exists(), "WAVE24_ORIGINAL_OUTPUT_ALREADY_OWNED")
    inputs = [P.pin(Path(row["path"])) for row in name["inputs"]]
    P.require(all(ref.items() <= seen.items() for ref, seen in zip(name["inputs"], inputs, strict=True)),
              "WAVE24_FROZEN_QUEUE_INPUT_DRIFT")
    return {"current": ready["config"], "original": ready["original_config"], "order_index_zero_based": 44,
            "neighbors": order[43:46], "identity": TASK_ID, "previous_identity": OLD_ID,
            "scheduler_row": row, "registered_task": name, "approved_metadata_inputs": inputs,
            "original_output_present": out.is_dir(), "original_attempt": str(attempt),
            "original_attempt_present": attempt.is_dir()}


def license_refs(oracle_c119):
    picks = {"local_vendor_purchase_handoff": LOCAL_LICENSE / "DATA_HANDOFF.md",
             "local_vendor_terms_snapshot": LOCAL_LICENSE / "source_docs/terms.html",
             "local_vendor_controller_acceptance": LOCAL_LICENSE / "controller_acceptance.json",
             "D91_prepared_shape_receipt": CONTROL / "D91共享财报全177接口中控结构限定验收_v1.json",
             "original_2020_reference_acceptance": CONTROL / "C119财报独立预期2020年度中控限定验收_v1.json"}
    refs = {label: P.pin(path) for label, path in picks.items()}
    text = picks["local_vendor_purchase_handoff"].read_text()
    d91 = bound(refs["D91_prepared_shape_receipt"])
    c119 = bound(oracle_c119)
    year = bound(refs["original_2020_reference_acceptance"])
    P.require("已购买 Full History Bundle" in text and "停订后 30 日内" in text and d91["combined_parts"] == 177
              and d91["combined_retained_rows"] == 874071 and refs["original_2020_reference_acceptance"] in c119["year_receipts"]
              and year["year"] == "2020" and [year["months"][p]["keys"] for p in PERIODS] == [2916, 2916],
              "WAVE24_ADOPTED_LOCAL_DATA_OR_ANNUAL_EXPECTATION_EVIDENCE_DRIFT")
    return refs


def original_preflight(approved):
    audit, opened = P.input_guard(approved, Path(approved["prior_same_readset_trace"]["path"]))
    native_open_guard_active = True

    def native_opens(event, args):
        if native_open_guard_active:
            audit(event, args)

    sys.addaudithook(native_opens)
    sys.path.insert(0, str(P.WRAPPER.parent))
    import versioned
    context = versioned.install()
    ref, policy = versioned.original.config(P.POLICY, approved["policy"]["sha256"], execution=True)
    batch, _, runtime, plans, _, handle = context(policy, PERIODS, execution=True)
    plan = handle["calculation_plan"]
    source_ref = runtime.provider.pins["D89_sources"]
    source_body = bound(source_ref)
    cards = source_body["all_162_individual_rows"]
    grid = bound(runtime.plan["qualification_grid"])
    c110 = bound(plan["inputs"]["sample_schedule"])
    expected_source_ids = {card["source_id"] for card in cards}
    P.require(source_body["status"] == "EXACT_FORMAL_SCHEDULE_METADATA_ONLY"
              and len(cards) == len(expected_source_ids) == len(c110["source_ids"]) == 162
              and expected_source_ids == set(c110["source_ids"])
              and grid["strict_PIT"] is False and grid["actual_source_publication"] is None
              and cards == runtime.plan["operator_cards"]
              and all(runtime.stack.d51.base.UNITS[source]["components"] == ["raw_exact"] for source in expected_source_ids),
              "WAVE24_D89_FROZEN_RAW_EXACT_OR_PIT_SCOPE_DRIFT")
    P.require(plan["inputs"] == approved["metadata_inputs"] and plan["prepared"] == approved["prepared_manifest"]
              and len(plan["prepared"]) == 709 and plan["month_keys"] == KEYS and handle["effects"] is False
              and sum(item["bytes"] for item in plan["prepared"]) == plan["read_once_prepared_bytes"] == 350760923
              and plan["independent_answer_body_reads"] == 0, "WAVE24_D111_PREPARED_READSET_DRIFT")
    for item in plan["prepared"]:
        path = Path(item["path"])
        P.require(path.is_relative_to(P.ROOT) and path.resolve() == path and path.stat().st_size == item["bytes"],
                  "WAVE24_PREPARED_INPUT_METADATA_DRIFT:" + path.name)
    annual = P.WRAPPER.with_name("expected_2020.json")
    year_ref = P.pin(annual)
    year = P.exact(annual, year_ref)
    P.require(year_ref["sha256"] == ORACLE_SHA and handle["independent_ready"] == dict.fromkeys(PERIODS, year_ref)
              and year["status"] == "INDEPENDENT_EXPECTATIONS_AUTHOR_RULE_V2" and year["effects"] is False,
              "WAVE24_MUST_USE_ORIGINAL_2020_ONLY")
    per_month = {}
    for period, (keys, observed_day, clock) in MONTH.items():
        row, oracle = plan["months"][period], year["months"][period]
        local = datetime.fromisoformat(clock).astimezone(ZoneInfo("America/New_York"))
        counts = Counter(int(item.split(":")[1]) % 64 for item in row["targets"])
        assert expected_source_ids == set(plans[period]["sources"])
        P.require(row["total_keys"] == keys == len(row["targets"]) * 162
                  and len(row["targets"]) == len(set(row["targets"])) == row["eligible_natives"]
                  and row["source_observation_day"] == observed_day and row["next_session_date"] == local.date().isoformat()
                  and local.time() == time(16, 0, 1) and oracle["decision_at"] == row["decision_at"] == clock
                  and (oracle["source_count"], oracle["native_count"], oracle["keys"]) == (162, 18, 2916)
                  and sum(oracle["states"].values()) == 2916
                  and oracle["expected_key_sha256"] == row["sample_key_sha256"] == batch.sample_digest(runtime, plans[period])
                  and len(counts) == 64 and len(set(row["sample_natives"])) == 18, "WAVE24_FROZEN_MONTH_OR_SAMPLE_DRIFT:" + period)
        body = Path(oracle["expected_rows"]["path"])
        P.require(body.is_relative_to(P.ROOT) and body.resolve() == body
                  and body.name == period + ".ndjson.gz" and body.stat().st_size == oracle["expected_rows"]["bytes"],
                  "WAVE24_ORACLE_BODY_OBJECT_METADATA_DRIFT:" + period)
        per_month[period] = {"source_observation_day": observed_day, "decision_at": clock,
            "decision_at_new_york": local.isoformat(), "keys": keys, "native_ids": row["eligible_natives"],
            "unknown_excluded": row["unknown_outside_required_axis"],
            "transition_included": row["included_transition_uncertain"], "full_key_sha256": row["key_sha256"],
            "keys_by_bucket": {f"{n:02}": counts[n] * 162 for n in range(64)},
            "permission": {"adopted_policy": ref, "prepared_max_full_passes": 1, "source_components": 162,
                           "component": "raw_exact", "shared_pair_readset": True},
            "independent": {"year": 2020, "ready": year_ref, "expected_rows": oracle["expected_rows"],
                            "expected_key_sha256": oracle["expected_key_sha256"], "keys": 2916,
                            "states": oracle["states"], "c110_native_sample_count": 18}}
    cmd = [str(P.WRAPPER), "preflight", SCOPE, str(P.POLICY), ref["sha256"]]
    sys.argv = cmd
    buffer = StringIO()
    with redirect_stdout(buffer):
        versioned.original.main()
    cli = json.loads(buffer.getvalue())
    P.require(cli == {"scope": SCOPE, "periods": PERIODS, "keys": KEYS,
                    "ready": dict.fromkeys(PERIODS, year_ref), "prepared_bytes": 350760923,
                    "numeric_body_opens": 0, "effects": False}, "WAVE24_ORIGINAL_VERSIONED_CLI_DRIFT")
    native_open_guard_active = False
    return {"A_metadata": {"D111_code": handle["factory_d111_code"], "D111_entry": handle["frozen_d111_entry"],
                           "D89_card_register": source_ref, "source_groups": dict(Counter(c["group"] for c in cards)),
                           "frozen_members": plan["prepared"], "frozen_member_count": 709,
                           "bytes": 350760923, "source_body_reads": 0, "original_manifest": plan["inputs"],
                           "monthly_cutoff_limit": plan["max_pruning_cutoff"]},
            "B_metadata": {"annual_2020": year_ref, "approved_c119": handle["c119_acceptance"],
                           "monthly_expected_only": True, "oracle_body_reads": 0},
            "per_month": per_month, "native_preflight": {"exit": 0, "stdout": cli,
                "argv": [sys.executable, "-B", *cmd], "audited_open_counts": dict(opened)}}


def books_snapshot():
    P.require(not (JOURNAL / "active.json").exists(), "WAVE24_ACTIVE_FORMAL_TRANSACTION_PRESENT")
    refs = {name: P.pin(CONTROL / name) for name in BOOKS}
    progress, index = (bound(refs[BOOKS[i]]) for i in (0, 2))
    fiscal = progress["FISCAL162_formal_axis_current"]
    accepted = fiscal["accepted_periods"]
    keys = fiscal["accepted_keys"]
    events_bytes = (CONTROL / BOOKS[1]).read_bytes()
    events = [entry for line in events_bytes.splitlines() if (entry := json.loads(line)).get("task_id") in (P.SCOPE, SCOPE)]
    P.require(SCOPE not in index["pairs"] and set(PERIODS).isdisjoint(accepted)
              and not any(event["task_id"] == SCOPE for event in events)
              and refs == {name: P.pin(CONTROL / name) for name in BOOKS}
              and not (JOURNAL / "active.json").exists(), "WAVE24_FORMAL_STATE_CHANGED_OR_ALREADY_PRESENT")
    return refs, (len(accepted), keys), events


def check_inode(ref):
    stat = P.LOCK.stat()
    shape = {"path": str(P.LOCK), "device": stat.st_dev, "inode": stat.st_ino}
    P.require(shape == ref and P.LOCK.resolve() == P.LOCK, "WAVE24_SHARED_INODE_NEEDS_REQUALIFICATION")
    lsof = subprocess.run(["lsof", "-nP", "-Fp", str(P.LOCK)], capture_output=True, check=False, text=True, timeout=6)
    P.require(lsof.returncode in (0, 1) and not lsof.stderr.strip(), "WAVE24_SHARED_DESCRIPTOR_OBSERVATION_REFUSED")
    pids = sorted({int(line[1:]) for line in lsof.stdout.splitlines() if line.startswith("p")})
    P.require(bool(pids) == (lsof.returncode == 0) and (P.LOCK.stat().st_dev, P.LOCK.stat().st_ino) ==
              (ref["device"], ref["inode"]), "WAVE24_SHARED_DESCRIPTOR_OR_INODE_CHANGED_DURING_READBACK")
    return {"same_inode": shape, "current_open_pids": pids, "descriptor_acquired": False}


def fiscal_predecessor(refs, totals, events):
    path = ACTIVE / "controller_launch/WAIT.json"
    if path.is_file():
        wait = P.read(path)
        P.require(wait["source"] == "ACTUAL_PARENT_WAIT" and wait["scope"] == P.SCOPE
                  and type(wait["native_exit"]) is int, "WAVE23_WRONG_ACTUAL_WAIT")
        if wait["native_exit"] != 0:
            raise ValueError("WAVE23_FAILED_ORIGINAL_OWNER_MUST_BE_PRESERVED")
    if not FINAL.is_file():
        P.require(totals == (120, 46181664) or totals == (122, 46961532), "FISCAL_WAVE24_UNEXPECTED_BASELINE")
        return {"status": "WAIT_WAVE23_ACTUAL_FORMAL122_FINAL_READBACK", "final_path": str(FINAL),
                "current_native_parent_wait": P.pin(path) if path.is_file() else None}
    final_ref = P.pin(FINAL)
    final = bound(final_ref)
    formal = P.exact(FINAL.with_name("FORMAL_ACCEPTANCE.json"), final["formal_receipt"])
    posted = bound(final["post_wait"])
    P.require(final["status"] == "WAVE23_FISCAL122_READBACK" and final["scope"] == formal["scope"] == formal["task"] == P.SCOPE
              and formal["status"] == "PASS_FISCAL_201912_202001_OFFICIAL"
              and (formal["official_months"], formal["official_keys"]) == totals == (122, 46961532)
              and formal["added"] == [P.SCOPE] and formal["repeat_added"] == 0
              and final["formal_books"] == refs and formal["formal_index"] == refs[BOOKS[2]]
              and final["formal_event"] in events and type(posted["exit"]) is int and posted["exit"] == 0
              and posted["source"] == "ACTUAL_PARENT_WAIT" and posted["role"] == "FORMAL_FISCAL_POST"
              and final["native_wait"] == P.pin(path) and path.is_file(), "WAVE24_WRONG_WAVE23_FORMAL122_CHAIN")
    return {"status": "WAVE23_FORMAL122_READBACK_OBSERVED", "final": final_ref,
            "formal_wait": final["post_wait"], "formal_at": final["at"]}


def cross_paths(attempt):
    folder = CROSS / attempt
    board = folder / "continuation_wait"
    return folder, board, board / "WAIT.json", board / "SAME_INODE_RELEASE.json"


def cross_review(attempt):
    """Only invoke the original read-only review method in a clean namespace."""
    sys.addaudithook(P.guard)
    P.require(attempt in {"attempt-001", "attempt-002"}
              and all(P.pin(CROSS / filename)["sha256"] == expected for filename, expected in CROSS_CODE.items()),
              "WAVE24_CROSS16_READBACK_SOURCE_DRIFT")
    sys.path.insert(0, str(CROSS))
    import managed
    P.require(managed.g.TASK == CROSS_TASK and Path(managed.__file__).resolve() == CROSS / "managed.py",
              "WAVE24_ORIGINAL_CROSS16_EXPECTED")
    result = managed.Candidate(attempt).review()
    print(json.dumps(result, ensure_ascii=False))


def cross_predecessor(fiscal, inode):
    current = []
    for attempt in ("attempt-001", "attempt-002"):
        folder, board, wait_path, release_path = cross_paths(attempt)
        if wait_path.is_file():
            ref = P.pin(wait_path)
            wait = P.exact(wait_path, ref)
            P.require(wait["source"] == "ACTUAL_PARENT_WAIT" and type(wait["native_exit"]) is int,
                      "WAVE24_INVALID_CROSS16_ACTUAL_PARENT_WAIT")
            current.append((attempt, folder, board, ref, wait, release_path))
    if fiscal["status"] != "WAVE23_FORMAL122_READBACK_OBSERVED" or not current:
        return {"status": "WAIT_CROSS16_AFTER_ACTUAL_FORMAL122", "expected_scope": CROSS_TASK,
                "first_actual_wait_path": str(cross_paths("attempt-001")[2])}
    P.require(current[0][0] == "attempt-001" and (len(current) == 1 or current[0][4]["native_exit"] != 0),
              "WAVE24_CROSS16_MULTIPLE_OR_MISSING_FIRST_ATTEMPT")
    attempt, folder, board, wait_ref, wait, release_path = current[-1]
    if wait["native_exit"] != 0:
        return {"status": "WAIT_ORIGINAL_CROSS16_FAILURE_PRESERVED", "wait": wait_ref}
    if not release_path.is_file():
        return {"status": "WAIT_CROSS16_SAME_INODE_RELEASE", "wait": wait_ref, "release_path": str(release_path)}
    launch = P.exact(board / "LAUNCH.json", wait["launch"])
    slot = P.exact(folder / "COORDINATOR_SLOT.json", launch["slot"])
    result_ref = P.pin(folder / "NATIVE_RESULT.json")
    result = bound(result_ref)
    closed_ref = P.pin(release_path)
    closed = bound(closed_ref)
    shape = {k: closed[k] for k in ("path", "device", "inode")}
    P.require(launch["scope"] == slot["task"] == result["task"] == CROSS_TASK
              and launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["pid"] == wait["pid"]
              and slot["prerequisites"]["fiscal"]["final"] == fiscal["final"]
              and (result["keys"], result["fixed_state_samples"], result["formal_credit"]) == (16640, 13, 0)
              and closed["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
              and closed["acquired"] is closed["closed"] is True and shape == inode["same_inode"]
              and closed["native_parent_wait"] == wait_ref and closed["verification"] == result_ref,
              "WAVE24_NEEDS_ACTUAL_CROSS16_RESULT_WITH_FORMAL122_AND_SAME_INODE")
    for phase in ("compute", "check"):
        ref, = result["native_terminals"][phase]
        evidence = P.exact(folder / "native" / CROSS_TASK / f"{phase}.exit.json", ref)
        P.require(evidence["source"] == "OWN_SUBPROCESS_WAIT" and type(evidence["native_exit"]) is int
                  and evidence["native_exit"] == 0, "WAVE24_CROSS16_ORIGINAL_PHASE_NOT_PASSED:" + phase)
    clocks = [fiscal["formal_at"], launch["at"], wait["at"], closed["acquired_at"], closed["closed_at"]]
    ordered = [datetime.fromisoformat(value) for value in clocks]
    P.require(all(value.utcoffset() is not None for value in ordered) and sorted(ordered) == ordered,
              "WAVE24_FORMAL122_CROSS16_CLOCK_ORDER_DRIFT")
    argv = [sys.executable, "-I", "-B", str(Path(__file__).resolve()), "_cross", attempt]
    proc = subprocess.run(argv, capture_output=True, text=True, check=False, timeout=150, cwd=P.ROOT)
    P.require(proc.returncode == 0, "WAVE24_ORIGINAL_CROSS16_READBACK_REFUSED:" + proc.stderr.strip()[-2000:])
    review = json.loads(proc.stdout)
    P.require(review["actual_parent_wait"] == wait_ref and review["original_result"] == result_ref
              and review["native_terminals"] == result["native_terminals"] and review["keys"] == 16640
              and review["fixed_state_samples"] == 13 and review["formal_credit"] == 0,
              "WAVE24_CROSS16_ORIGINAL_REVIEW_DRIFT")
    return {"status": "CROSS16_ACTUAL_PARENT_A_B_AND_SAME_INODE_CLOSED",
            "wait": wait_ref, "result": result_ref, "release": closed_ref,
            "native_phases": result["native_terminals"], "closed_at": closed["closed_at"]}



def capacity(caps):
    total = int(subprocess.check_output(["/usr/sbin/sysctl", "-n", "hw.memsize"], text=True, timeout=5))
    pressure = subprocess.check_output(["/usr/bin/memory_pressure", "-Q"], text=True, timeout=5)
    match = re.search(r"System-wide memory free percentage:\s*(\d+)%", pressure)
    P.require(match, "WAVE24_HOST_MEMORY_READBACK_FAILED")
    memory = total * int(match.group(1)) // 100
    disk = shutil.disk_usage(HERE).free
    return {"available_memory_bytes": memory, "available_disk_bytes": disk,
            "production_memory_floor": caps["rss_bytes"],
            "production_disk_floor": caps["disk_reserve_bytes"] + caps["output_bytes"],
            "headroom_passed": memory >= caps["rss_bytes"] and disk >= caps["disk_reserve_bytes"] + caps["output_bytes"]}

def execute():
    sys.addaudithook(guard)
    approved_ref = P.pin(ANCHOR)
    P.require(approved_ref["sha256"] == ANCHOR_SHA, "WAVE23_ORIGINAL_SHARED_READSET_ANCHOR_DRIFT")
    approved = P.exact(ANCHOR, approved_ref)
    queue = original_queue()
    formal_refs, official, events = books_snapshot()
    inode = check_inode(approved["shared_lock"])
    fiscal = fiscal_predecessor(formal_refs, official, events)
    cross = cross_predecessor(fiscal, inode)
    c119 = CONTROL / "C119财报剩余188月独立预期全批中控限定验收_v1.json"
    evidence = license_refs(P.pin(c119))
    release = original_preflight(approved)
    P.require(P.pin(c119) == release["B_metadata"]["approved_c119"],
              "WAVE24_LIVE_ANNUAL_EXPECTATION_ACCEPTANCE_DRIFT")
    P.require([P.pin(CONTROL / name) for name in BOOKS] == [formal_refs[name] for name in BOOKS],
              "WAVE24_FORMAL_SNAPSHOT_CHANGED_DURING_PREFLIGHT")
    inode = check_inode(approved["shared_lock"])
    headroom = capacity(approved["caps"])
    complete = (fiscal["status"] == "WAVE23_FORMAL122_READBACK_OBSERVED"
                and cross["status"] == "CROSS16_ACTUAL_PARENT_A_B_AND_SAME_INODE_CLOSED"
                and not inode["current_open_pids"] and headroom["headroom_passed"])
    return dict(status="WAVE24_UNSIGNED_PREDECESSORS_VERIFIED" if complete else "WAVE24_FROZEN_PRECHECK_PASSED_AWAITING_PREDECESSORS",
                captured_at=datetime.now().astimezone().isoformat(), scope=SCOPE, periods=PERIODS,
                queue=queue, frozen_anchor=approved_ref, original_approvals=evidence,
                formal_books=formal_refs, official={"months": official[0], "keys": official[1]},
                expected_after_formal_adoption={"months": 124, "keys": 46961532 + KEYS},
                technical_sequence_authorization="ONLY_ACTIVE_COORDINATOR_CONFIRMS_ANY_INTERVENING_LANE",
                fiscal_predecessor=fiscal, cross_predecessor=cross, inode_observation=inode,
                expected_keys=KEYS, fixed_samples=SAMPLES, threads=2, caps=approved["caps"],
                capacity=headroom,
                strict_publication_pit_confirmed=False, b_independent_arithmetic_completed=False,
                current_vendor_subscription_and_redistribution_verified=False,
                **release, **NEEDS)


if __name__ == "__main__":
    P.require(sys.flags.optimize == 0, "UNOPTIMIZED_OWNER_REQUIRED")
    if len(sys.argv) == 3 and sys.argv[1] == "_cross":
        cross_review(sys.argv[2])
    else:
        mode = sys.argv[1:] or ["preflight"]
        P.require(mode in (["preflight"], ["signature-preflight"]), "WAVE24_READONLY_MODE_REQUIRED")
        answer = execute()
        print(json.dumps(answer, ensure_ascii=False, indent=2))
        if mode == ["signature-preflight"] and answer["status"] != "WAVE24_UNSIGNED_PREDECESSORS_VERIFIED":
            raise SystemExit(75)

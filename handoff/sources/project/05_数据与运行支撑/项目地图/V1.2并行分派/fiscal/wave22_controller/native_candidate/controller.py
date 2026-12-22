"""Wave22 bindings for the original supervised fiscal producer and independent check."""

from datetime import datetime
from functools import cache
from hashlib import sha256
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
from types import FunctionType, SimpleNamespace

HERE = Path(__file__).resolve().parent
WAVE = HERE.parent
LANES = WAVE.parents[1]
FISCAL21 = LANES / "fiscal/wave21/controller_candidate"
MONTH32 = LANES / "monthly/wave32_candidate"
PRE32 = LANES / "fiscal/next_after_wave32_readonly_candidate/readonly-8bjymdh6/RESULT.json"
READINESS = WAVE / "READINESS.json"
PRIOR_FORMAL = FISCAL21 / "FORMAL_ACCEPTANCE.json"
SCOPE = "fiscal162.201910.201911"
PERIODS = ["201910", "201911"]
KEYS, SAMPLES = 779868, 5832
EXPECTED = {month: 389934 for month in PERIODS}
BASELINE = (118, 45401796)
ORDER_SCHEMA = "WAVE22_FISCAL_CONTROLLER_ORDER_V1"
MONTH_SCOPE = "month61.36.2017"
DAY_SCOPE = "other39-daily6.63.2023"
WAVE32_EVENT_KINDS = ["MONTH61_INDEPENDENT_ANNUAL_ACCEPTED_V2", "OTHER39_DAILY6_REAL_BUCKETYEAR_ACCEPTED_V1"]
MONTH_AXIS = "MONTH61_formal_axis_current"
DAY_AXIS = "OTHER39_daily6_formal_axis_current"
COUNTS = {MONTH_AXIS: [660, 19017543], DAY_AXIS: [902, 53831898]}
TECH_FIELDS = {"technical_native_wait": "native_parent_wait", "technical_supplement": "supplements",
               "technical_same_inode_release": "same_inode_release"}
LOCK_FIELDS = ("path", "device", "inode")
INHERITED = ("save", "frozen_controls", "resources", "available", "staged", "compare_baseline", "verify_stage",
             "order_binding", "check_order", "read_order", "fresh_output", "pre_admission", "child",
             "actual_dispatch", "run", "dispatch", "terminal_readback", "controller_release", "main")


def load(name, path, search=False):
    if search:
        sys.path.insert(0, str(path.parent))
    try:
        spec = importlib.util.spec_from_file_location(name, path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module
    finally:
        if search:
            sys.path.remove(str(path.parent))


prior = load("_wave22_original_wave21", FISCAL21 / "wave21_run.py", search=True)
arrival = load("_wave22_coordinator_readiness", WAVE / "readiness.py")
A, R, GUARD, ENGINE = prior.A, prior.R, prior.GUARD, prior.ENGINE
ISSUER, JOURNAL, need = prior.ISSUER, prior.JOURNAL, prior.need
book_names = GUARD.NAMES


def exact(ref, path):
    return arrival.pinned_json(ref, path)


def at(value):
    clock = datetime.fromisoformat(value)
    need(clock.utcoffset() is not None, "WAVE22_TIMESTAMP_ZONE_REQUIRED")
    return clock


def inode(record):
    return {key: record[key] for key in LOCK_FIELDS}


def wave32_release(pair_ref, wait_ref, release_ref, wait, release, shared, formal):
    need(formal["pair"] == pair_ref and formal["parent_actual_wait"] == wait_ref
         and formal["same_inode_release"] == release_ref
         and type(wait["native_exit"]) is int and wait["native_exit"] == 0
         and wait["source"] == "ACTUAL_PARENT_WAIT"
         and release["parent_actual_wait"] == wait_ref and release["pair_result"] == pair_ref
         and release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
         and release["acquired"] is release["closed"] is True and inode(release) == shared
         and at(wait["at"]) <= at(release["acquired_at"]) <= at(release["closed_at"]),
         "WAVE32_ACTUAL_PARENT_SAME_INODE_RELEASE_REQUIRED")


def native_predecessors(fiscal_ref, job):
    """Reuse the original two read-only native verifiers in their own module namespace."""
    script = """
import json, sys
from pathlib import Path
folder, job = map(Path, sys.argv[1:3])
sys.path.insert(0, str(folder))
import fiscal_gate
fiscal_gate.no_shared_access()
import review
fiscal = fiscal_gate.exact(json.loads(sys.argv[3]), fiscal_gate.FORMAL)
pair, wait, result, lease = review.original_functions()["native_waits"](
    job, {"daily": review.DAY, "month": review.MONTH})
lock = {"path": lease["lock"], "device": lease["device"], "inode": lease["inode"]}
technical = fiscal_gate.technical_waits(lock, fiscal)
print(json.dumps({"pair": result, "wait": wait, "lock": lock, "technical": technical, "pair_acquired_at": lease["at"]}))
"""
    result = subprocess.run([str(A.PYTHON), "-I", "-B", "-c", script, str(MONTH32), str(job),
                             json.dumps(fiscal_ref)], cwd=A.ROOT, capture_output=True, text=True,
                            timeout=30, check=False)
    need(result.returncode == 0, f"WAVE32_OR_TECHNICAL_NATIVE_RECEIPTS_REFUSED:{result.stderr.strip()[-600:]}")
    return json.loads(result.stdout)


def formal_wait(final_ref, formal_ref, job):
    state = Path(final_ref["path"]).parent
    wait_ref = A.pin(state / "POST_WAIT.json")
    wait = exact(wait_ref, state / "POST_WAIT.json")
    launch = exact(wait["launch"], state / "POST_LAUNCH.json")
    intent = exact(launch["intent"], state / "POST_INTENT.json")
    plan_ref = A.pin(state / "FORMAL_PLAN.json")
    plan = exact(plan_ref, state / "FORMAL_PLAN.json")
    grant_path = MONTH32 / "admission/MODERATOR_WAVE32_ACTUAL_PAIR_GRANT.json"
    grant = exact(intent["grant"], grant_path)
    stdout = A.checked(wait["stdout"])
    need(stdout == state / "post.stdout" and A.checked(wait["stderr"]) == state / "post.stderr"
         and wait["source"] == "ACTUAL_PARENT_WAIT" and type(wait["native_exit"]) is int
         and wait["native_exit"] == 0 and wait["pid"] == launch["pid"]
         and at(intent["at"]) <= at(launch["at"]) <= at(wait["at"])
         and grant == plan
         and intent["argv"][4:] == [str(MONTH32 / "admission/adopt.py"), "post-for-coordinator", "--job", job,
                                    "--grant", str(grant_path), "--grant-sha256", intent["grant"]["sha256"]],
         "WAVE32_ACTUAL_FORMAL_PARENT_WAIT_REQUIRED")
    raw = stdout.read_bytes()
    need(len(raw) == wait["stdout"]["bytes"] and sha256(raw).hexdigest() == wait["stdout"]["sha256"],
         "WAVE32_FORMAL_CHILD_STDOUT_DRIFT")
    result = json.loads(raw.strip().splitlines()[-1])
    need(result["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED" and result["formal_post"] == formal_ref
         and result["repeat_added"] == 0, "WAVE32_FORMAL_CHILD_READBACK_DRIFT")
    return wait_ref, wait["at"], plan_ref, plan


def ready():
    need(READINESS.is_file(), "WAITING_FOR_WAVE32_FINAL_READBACK_AND_COORDINATOR_READINESS")
    ready_ref = A.pin(READINESS)
    saved = exact(ready_ref, READINESS)
    final_ref, final = arrival.formal()
    formal_ref = final["formal_post"]
    formal = exact(formal_ref, arrival.FORMAL)
    preview_path = Path(saved["readonly_precheck"]["path"])
    need(preview_path.parents[1] == PRE32.parents[1] and preview_path.name == "RESULT.json",
         "WAVE22_READ_ONLY_PRECHECK_OWNER_MISMATCH")
    preview = exact(saved["readonly_precheck"], preview_path)
    need(saved["status"] == "READY_FOR_FISCAL_COORDINATOR_STAGING"
         and saved["scope"] == preview["scope"] == SCOPE and saved["keys"] == KEYS
         and saved["wave32_final"] == final_ref and saved["wave32_formal"] == formal_ref
         and saved["authorization_issued"] is saved["production_started"] is saved["formal_written"] is False
         and (preview["current_formal_months"], preview["current_formal_keys"]) == BASELINE
         and preview["production_lock_opened_or_acquired"] is preview["production_started"]
         is preview["formal_written"] is False
         and formal["counts"] == COUNTS, "WAVE22_EXACT_READINESS_REQUIRED")
    fiscal_ref = A.pin(PRIOR_FORMAL)
    job = MONTH32 / "controller_runs" / arrival.JOB
    post_wait, post_at, plan_ref, plan = formal_wait(final_ref, formal_ref, job.name)
    live = native_predecessors(fiscal_ref, job)
    wait = exact(live["wait"], job / "WAIT.json")
    release_ref = A.pin(job / "SAME_INODE_RELEASE.json")
    release = exact(release_ref, job / "SAME_INODE_RELEASE.json")
    wave32_release(live["pair"], live["wait"], release_ref, wait, release, live["lock"], formal)
    technical = live["technical"]
    claims = preview["predecessors"]["downstream_predecessor_records"]
    need(formal["technical_handoff"] == technical and claims["wave32_formal_joint_post"] == formal_ref
         and all(claims[key] == technical[field] for key, field in TECH_FIELDS.items())
         and at(technical["technical_closed_at"]) <= at(live["pair_acquired_at"])
         and all(at(release["closed_at"]) <= at(event["at"]) <= at(post_at) for event in formal["events"])
         and [event["event"] for event in formal["events"]] == WAVE32_EVENT_KINDS
         and plan["pair"] == [DAY_SCOPE, MONTH_SCOPE],
         "WAVE22_WAVE32_TECHNICAL_OR_FORMAL_TIME_DRIFT")
    custody = dict(readiness=ready_ref, wave32_final=final_ref, wave32_formal=formal_ref,
                   wave32_parent_wait=live["wait"], wave32_same_inode_release=release_ref,
                   wave32_formal_wait=post_wait, wave32_formal_plan=plan_ref, technical=technical,
                   original_inode=live["lock"],
                   # The original controller uses this field as the lower bound of order.start_at.
                   cross_release_at=post_at)
    return custody, preview, formal


def prior_baseline(fiscal_ref, fixed, index, fiscal):
    row = exact(fiscal_ref, PRIOR_FORMAL)
    terminal = exact(row["actual_native_terminal"], FISCAL21 / "NATIVE_TERMINAL_READBACK.json")
    release_ref = terminal["release"]
    release = exact(release_ref, prior.BOARD / "SAME_INODE_RELEASE.json")
    previous = prior.SCOPE
    need(row["status"] == "PASS_FISCAL_201908_201909_OFFICIAL" and row["scope"] == previous
         and (row["official_months"], row["official_keys"]) == BASELINE
         and row["repeat_added"] == 0 and row["formal_index"] == fixed[GUARD.INDEX]
         and (len(fiscal["accepted_periods"]), fiscal["accepted_keys"]) == BASELINE
         and not set(PERIODS) & set(fiscal["accepted_periods"]) and SCOPE not in index["pairs"]
         and (terminal["keys"], terminal["fixed_samples"], terminal["parent_exit_code"]) == (778248, 5832, 0)
         and terminal["scope"] == previous and terminal["production_verification"] == release["production_verification"]
         and release["native_parent_wait"] == terminal["parent_actual_wait"]
         and release["acquired"] is release["closed"] is True
         and inode(release) == terminal["published_under_same_inode"], "REAL_FISCAL118_BASELINE_DRIFT")
    return row, terminal, release_ref


def exact_appends(old_ref, raw, formal):
    end = old_ref["bytes"]
    prior_events, added = raw[:end], raw[end:]
    need(sha256(prior_events).hexdigest() == old_ref["sha256"]
         and [json.loads(line) for line in added.splitlines()] == formal["events"],
         "ONLY_EXACT_TWO_WAVE32_FORMAL_EVENTS_ALLOWED")
    return [json.loads(line) for line in prior_events.splitlines()]


def read_baseline(custody, preview, formal):
    frozen = exact(A.pin(PRE32), PRE32)
    need(A.pin(PRE32)["sha256"] == "f8496e57075f1c9889c77977282de6726a5c9ad3813c3c8c408c352f9d4fea40",
         "ORIGINAL_FISCAL118_BEFORE_WAVE32_RECEIPT_DRIFT")
    before = frozen["formal_three_books_at_readback"]
    plan_ref = custody["wave32_formal_plan"]
    plan = exact(plan_ref, Path(plan_ref["path"]))
    need(plan["books"] == before, "WAVE32_FORMAL_PLAN_DID_NOT_BIND_ORIGINAL_FISCAL118_BOOKS")
    files = {name: A.pin(Path(before[name]["path"])) for name in book_names}
    need(files == preview["formal_three_books_at_readback"] and files[GUARD.INDEX] == before[GUARD.INDEX],
         "WAVE22_FISCAL_INDEX_OR_POST_WAVE32_THREE_BOOKS_DRIFT")
    books = dict(fiscal_transaction_files=files, fiscal_index=files[GUARD.INDEX])
    raw = GUARD.capture(books, JOURNAL)
    index, progress = json.loads(raw[GUARD.INDEX]), json.loads(raw[GUARD.PROGRESS])
    fiscal = progress["FISCAL162_formal_axis_current"]
    fiscal_ref = A.pin(PRIOR_FORMAL)
    row, terminal, release = prior_baseline(fiscal_ref, before, index, fiscal)
    need(fiscal_ref == frozen["predecessors"]["last_fiscal_confirmed"]
         and release == frozen["predecessors"]["last_fiscal_same_inode_release"],
         "FROZEN_WAVE21_ACTUAL_REFERENCE_DRIFT")
    accepted = index["pairs"][prior.SCOPE]["recovery"]
    old_events = exact_appends(before[GUARD.EVENTS], raw[GUARD.EVENTS], formal)
    last, = [event for event in old_events if event.get("task_id") == prior.SCOPE]
    need(last == preview["previous_fiscal_event"] == frozen["previous_fiscal_event"]
         and last["standalone_recovery"] == accepted and last["accepted_keys"] == BASELINE[1]
         and terminal["production_verification"] == accepted["verification"]
         and all([progress[axis]["accepted_bucket_years"], progress[axis]["accepted_keys"]] == values
                 for axis, values in COUNTS.items()), "WAVE22_FISCAL118_OR_WAVE32_COUNTER_BINDING_DRIFT")
    previous = A.read(prior.STAGING)["baseline"]
    old_processes = {str(pid): state for pid, state in A.ps_members({54806, 67237, 67240}).items()}
    need(old_processes == previous["old_processes"], "PREEXISTING_PAUSED_OWNER_DRIFT")
    identities = previous["previously_accepted"] | {prior.SCOPE: accepted["independent_recovery_identity"]}
    need(all(index["pairs"][key]["recovery"]["independent_recovery_identity"] == value
             for key, value in identities.items()), "FROZEN_FISCAL_STANDALONE_IDENTITIES_DRIFT")
    owner = prior.rebound(prior.previous.preflight.source_scope, PERIODS=PERIODS, SCOPE=SCOPE,
                          previous=SimpleNamespace(SCOPE=prior.SCOPE))(fiscal)
    queue = preview["original_queue"]
    need(queue == frozen["original_queue"] and owner["original_row"] == queue["task"]
         and owner["frozen_queue"] == queue["frozen_queue"] and owner["native_inputs"] == queue["native_input_refs"]
         and owner["original_output"] == queue["original_output"] and owner["original_attempt"] == queue["original_attempt"]
         and owner["index_zero_based"] == queue["whitelist_index"] == 42,
         "WAVE22_ORIGINAL_QUEUE_ORDER_OR_OWNER_DRIFT")
    meta = dict(**books, official_months=BASELINE[0], official_keys=BASELINE[1],
                planned_months=previous["planned_months"], planned_keys=previous["planned_keys"],
                fiscal_events=files[GUARD.EVENTS]["path"], prior_pair_formal=True, prior_formal_receipt=fiscal_ref,
                prior_terminal_readback=row["actual_native_terminal"], prior_same_lock_release=release,
                prior_pair_formal_identity=identities[prior.SCOPE], task_identity=owner["identity"],
                original_state=owner["original_row"]["state"], original_attempts=owner["original_row"]["compute_attempts"],
                original_output=owner["original_output"], original_attempt=owner["original_attempt"],
                old_processes=old_processes, previously_accepted=identities)
    return meta, raw, {"formal_pair": custody["wave32_formal"], "exact_appends": [MONTH_SCOPE, DAY_SCOPE]}


def frozen_inputs(preview):
    fresh, native = prior.rebound(prior.previous.preflight.inputs, PERIODS=PERIODS, SCOPE=SCOPE, KEYS=KEYS,
                                  PRIOR_SNAPSHOT=prior.STAGING,
                                  PRIOR_VERIFICATION=prior.HOME / "VERIFICATION.json")()
    expected = preview["precheck"]
    need(native["stdout"] == expected["native"] and native["stdout_sha256"] == expected["native_stdout_sha256"]
         and fresh["policy"] == expected["policy"]
         and {key: row["keys"] for key, row in fresh["calendar"].items()} == EXPECTED
         and all(row["frozen_sample_count"] == 2916 for row in fresh["expected"].values()),
         "WAVE22_FROZEN_INPUT_OR_INDEPENDENT_B_SCOPE_DRIFT")
    return fresh, native


def cold_retry(first, before_code, scope, pin, load_pin, identity, python):
    board = first / "controller_launch"
    needed = (board / "WAIT.json", board / "LAUNCH.json", first / "STAGING.json", first / "CONTROLLER_ORDER.json")
    need(all(path.is_file() and not path.is_symlink() for path in needed)
         and first.resolve() == first and not (first / "VERIFICATION.json").exists(),
         "COLD_RETRY_REQUIRES_PRESERVED_ACTUAL_FAILED_ATTEMPT")
    waited, launched, stage, order = (pin(path) for path in needed)
    wait, launch = (load_pin(ref) for ref in (waited, launched))
    need(wait["scope"] == launch["scope"] == scope and wait["source"] == "ACTUAL_PARENT_WAIT"
         and type(wait["native_exit"]) is int and wait["native_exit"] != 0
         and launch["source"] == "ACTUAL_CHILD_LAUNCH" and wait["launch"] == launched
         and launch["staged"] == stage and launch["order"] == order
         and launch["argv"] == [str(python), "-B", "-u", str(before_code), "run", stage["sha256"], order["sha256"]]
         and launch["pid"] == wait["pid"] and identity(wait["pid"]) != tuple(launch["identity"])
         and at(launch["at"]) <= at(wait["at"])
         and wait["stdout"] == pin(board / "native.stdout") and wait["stderr"] == pin(board / "native.stderr"),
         "COLD_RETRY_ACTUAL_FAILED_WAIT_BINDING_DRIFT")
    runs = list(first.glob("run-*"))
    need(len(runs) <= 1 and all(run.name == "run-001" and run.resolve() == run and run.is_dir() for run in runs),
         "COLD_RETRY_UNKNOWN_PRIOR_OUTPUT_OWNER")
    for run in runs:
        need(all(path.name in {"admission.json", "admitted_progress.json"} and not path.is_symlink()
                 and path.is_file() for path in run.iterdir()), "COLD_RETRY_PRESERVE_PARTIAL_NATIVE_OUTPUT_OR_PHASE")
    return {"failed_wait": waited, "original_launch": launched, "original_stage": stage, "original_order": order}


def phase_runtime(entry, code, attempt):
    home = HERE / f"attempt-{attempt:03}"
    run, board = home / "run-001", home / "controller_launch"
    claim = home / "STAGING.json"
    queue = [prior.SCOPE, *map(str, (196163, 196419)), MONTH_SCOPE, DAY_SCOPE, SCOPE]

    def code_pins():
        files = (code, Path(__file__).resolve(), WAVE / "readiness.py", MONTH32 / "fiscal_gate.py",
                 MONTH32 / "review.py", MONTH32 / "contract.py", PRE32, FISCAL21 / "wave21_run.py")
        return prior.code_pins() | {str(path): A.pin(path) for path in files}

    def previous_attempt():
        return (cold_retry(HERE / "attempt-001", HERE / "run.py", SCOPE, A.pin, prior.source.bound,
                           A.process_identity, A.PYTHON) if attempt == 2 else None)

    def terminal(_source, live):
        custody, _, _ = ready()
        need(custody["original_inode"] == live["shared_lock"], "WAVE22_ACTUAL_INODE_REPLACED")
        return custody

    def baseline():
        return read_baseline(*ready())

    def stage_value():
        custody, preview, formal = ready()
        meta, _, known = read_baseline(custody, preview, formal)
        frozen, native = frozen_inputs(preview)
        return dict(**frozen, scope=SCOPE, periods=PERIODS, expected_keys=KEYS, expected_samples=SAMPLES,
                    implementation=A.pin(code), source_preflight=custody["readiness"], code=code_pins(),
                    shared_lock=custody["original_inode"], baseline=meta, known_official_appends=known,
                    predecessors=custody, caps=A.read(prior.STAGING)["caps"], native_preflight=native,
                    readback_module=A.pin(Path(ENGINE.__file__)), cold_retry=previous_attempt(),
                    effects=False, formal_write=False)

    bindings = dict(CODE=code, HERE=HERE, ROOT=HERE, HOME=home, RUN=run, BOARD=board, OUT=run / "output",
                    STAGING=claim, ORDER=home / "CONTROLLER_ORDER.json",
                    SCOPE=SCOPE, PERIODS=PERIODS, KEYS=KEYS, SAMPLES=SAMPLES, BASELINE=BASELINE,
                    ORDER_SCHEMA=ORDER_SCHEMA,
                    source=SimpleNamespace(bound=prior.source.bound, EXPECTED=EXPECTED),
                    predecessor=SimpleNamespace(terminal=terminal, CHAIN=queue, ISSUER=ISSUER),
                    code_pins=code_pins, stage_value=stage_value, baseline=baseline)
    runtime = prior.main.__globals__ | entry | bindings
    entry.update(runtime)
    for name in INHERITED:
        origin = getattr(prior, name)
        if name == "frozen_controls":
            origin = origin.__wrapped__
        rebound = FunctionType(origin.__code__, runtime, name, origin.__defaults__, origin.__closure__)
        rebound.__kwdefaults__ = origin.__kwdefaults__
        runtime[name] = entry[name] = cache(rebound) if name == "frozen_controls" else rebound
    runtime["check"] = entry["check"] = prior.rebound(prior.check, frozen_controls=runtime["frozen_controls"],
                                                   RUN=run, OUT=bindings["OUT"], SCOPE=SCOPE, KEYS=KEYS, PERIODS=PERIODS)
    return runtime, previous_attempt


def run_cli(argv, entry, code, attempt):
    need(__debug__, "UNOPTIMIZED_PYTHON_REQUIRED")
    rt, previous_attempt = phase_runtime(entry, code, attempt)
    if argv == ["handoff-draft"]:
        result = dict(status="UNSIGNED_REQUIREMENTS_ONLY", scope=SCOPE, periods=PERIODS, keys=KEYS, samples=SAMPLES,
                      stage_order_schema=ORDER_SCHEMA, attempt=str(rt["HOME"]), readiness=str(READINESS),
                      final=str(arrival.FINAL), formal=str(arrival.FORMAL), production_started=False, lock_acquired=False)
    elif argv == ["verify-readiness"]:
        custody, preview, formal = ready()
        meta, _, _ = read_baseline(custody, preview, formal)
        result = dict(status="WAVE22_READ_ONLY_READY", scope=SCOPE, keys=KEYS,
                      predecessors=custody, fiscal_index=meta["fiscal_index"], cold_retry=previous_attempt(),
                      production_started=False, lock_acquired=False)
    elif argv == ["stage"]:
        need(os.environ.get("CODEX_THREAD_ID") == ISSUER, "EXACT_CONTROLLER_CHAT_REQUIRED")
        value = rt["stage_value"]()
        rt["fresh_output"]()
        rt["HOME"].mkdir(exist_ok=True)
        result = rt["save"](rt["STAGING"], value)
    elif argv == ["final-readback"]:
        proof = rt["terminal_readback"]()
        release_path = rt["BOARD"] / "SAME_INODE_RELEASE.json"
        ref = A.pin(release_path)
        settled = exact(ref, release_path)
        wait_ref = proof["parent_actual_wait"]
        wait = exact(wait_ref, rt["BOARD"] / "WAIT.json")
        need(settled["native_parent_wait"] == wait_ref
             and settled["production_verification"] == proof["production_verification"]
             and settled["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
             and settled["acquired"] is settled["closed"] is True
             and inode(settled) == proof["published_under_same_inode"]
             and at(wait["at"]) <= at(settled["acquired_at"]) <= at(settled["closed_at"]),
             "WAVE22_ACTUAL_SAME_INODE_FINAL_READBACK_REQUIRED")
        path = rt["BOARD"] / "NATIVE_TERMINAL_READBACK.json"
        value = proof | {"release": ref}
        if path.is_file():
            result = A.pin(path)
            need(exact(result, path) == value, "PRESERVE_DIFFERENT_EXISTING_TERMINAL_READBACK")
        else:
            need(os.environ.get("CODEX_THREAD_ID") == ISSUER, "EXACT_CONTROLLER_CHAT_REQUIRED")
            result = rt["save"](path, value)
    else:
        if argv[:1] in (["dispatch"], ["run"], ["controller-release"]):
            need(os.environ.get("CODEX_THREAD_ID") == ISSUER, "EXACT_CONTROLLER_CHAT_REQUIRED")
        return rt["main"](argv)
    print(json.dumps(result, ensure_ascii=False))
    return 0


def cli(entry, code, attempt):
    try:
        return run_cli(sys.argv[1:], entry, code, attempt)
    except (AssertionError, KeyError, OSError, RuntimeError, TypeError, ValueError,
            subprocess.SubprocessError) as error:
        print(json.dumps({"status": "PENDING_OR_REFUSED", "scope": SCOPE, "reason": str(error)},
                         ensure_ascii=False), file=sys.stderr)
        return 75

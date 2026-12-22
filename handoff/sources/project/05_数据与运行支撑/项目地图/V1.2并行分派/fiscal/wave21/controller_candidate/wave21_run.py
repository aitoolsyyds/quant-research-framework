"""Bind Wave20's native A/B controller to the frozen 2019 August/September pair."""

from functools import cache
from hashlib import sha256
import json
import os
from pathlib import Path
import sys
from types import FunctionType, SimpleNamespace


CODE = Path(__file__).resolve()
ROOT = CODE.parent
WAVE = ROOT.parent
WAVE20 = WAVE.with_name("wave20")
sys.path.insert(0, str(WAVE20))
import wave20_run as previous
import handoff


A, R, GUARD, ENGINE = previous.A, previous.R, previous.GUARD, previous.ENGINE
need = previous.need
HOME = ROOT / "production_candidate_resume_002"
STAGING, ORDER = HOME / "STAGING.json", HOME / "CONTROLLER_ORDER.json"
RUN, BOARD = HOME / "run-001", HOME / "controller_launch"
OUT = RUN / "output"
PREVIEW = WAVE / "MODERATOR_SUCCESSOR_READ_ONLY_1796734553002247000.json"
BASE = ROOT / "BASELINE116.json"
SCOPE, PERIODS = handoff.CHAIN[-1], ["201908", "201909"]
EXPECTED = {"201908": 388800, "201909": 389448}
KEYS, SAMPLES = sum(EXPECTED.values()), 5832
BASELINE = (116, 44623548)
ISSUER, JOURNAL = previous.ISSUER, previous.JOURNAL
ORDER_SCHEMA = "WAVE21_FISCAL_CONTROLLER_ORDER_V1"
source = SimpleNamespace(bound=previous.checked, EXPECTED=EXPECTED)
MONTH_AXIS = "MONTH61_formal_axis_current"
DAY_AXIS = "OTHER39_daily6_formal_axis_current"


def rebound(original, **overrides):
    call = FunctionType(original.__code__, original.__globals__ | overrides, original.__name__,
                        original.__defaults__, original.__closure__)
    call.__kwdefaults__ = original.__kwdefaults__
    return call


def hash_bytes(data):
    return sha256(data).hexdigest()


def code_pins():
    paths = (CODE, ROOT / "handoff.py", ROOT / "wave21_adopt.py", ROOT / "follow_adoption.py", PREVIEW, BASE,
             handoff.CROSS / "handoff144.py", handoff.MONTH / "pair_controller_candidate/handoff.py",
             WAVE20 / "adoption_candidate/wave20_adopt.py")
    return previous.code_pins() | {str(p): A.pin(p) for p in paths}


def frozen_preflight():
    archive = A.read(PREVIEW)
    need(A.pin(PREVIEW)["sha256"] == "8d67e4f7d412cde65edb54e1845c1419889f45b6e3378e9e3e7f1bb034563bad"
         and archive["scope"] == SCOPE and archive["keys"] == KEYS
         and archive["fixed_samples"] == SAMPLES and archive["prepared_parts"] == 709
         and archive["original_owner_absent"] is True and archive["production_started"] is False,
         "EXACT_MODERATOR_SUCCESSOR_PREFLIGHT_REQUIRED")
    fresh, native = rebound(previous.preflight.inputs, PERIODS=PERIODS, SCOPE=SCOPE, KEYS=KEYS,
                             PRIOR_SNAPSHOT=previous.STAGING,
                             PRIOR_VERIFICATION=previous.HOME / "VERIFICATION.json")()
    need(native == archive["native_preflight"] and fresh["calendar"] == archive["calendar"]
         and fresh["policy"] == archive["license_policy"]
         and {key: row["keys"] for key, row in fresh["calendar"].items()} == EXPECTED
         and sum(row["frozen_sample_count"] for row in fresh["expected"].values()) == SAMPLES,
         "FROZEN_WAVE21_NATIVE_SCOPE_DRIFT")
    return fresh, native


def frozen_owner(fiscal):
    owner = rebound(previous.preflight.source_scope, SCOPE=SCOPE, PERIODS=PERIODS,
                    previous=SimpleNamespace(SCOPE=previous.SCOPE))(fiscal)
    archive = A.read(PREVIEW)
    full_queue = [task["id"] for task in source.bound(owner["frozen_queue"])["tasks"]]
    need(owner["original_row"] == archive["original_scheduler_state"]
         and owner["native_inputs"] == archive["native_input_refs"]
         and owner["original_output"] == archive["original_output"]
         and owner["frozen_queue"] == archive["queue"]
         and full_queue.index(SCOPE) == archive["queue_index_zero_based"]
         and owner["previous"] == previous.SCOPE, "WAVE21_ORIGINAL_QUEUE_OWNER_CHANGED")
    return owner


def check_known_appends(fixed, raw, formal):
    length = fixed["books"][GUARD.EVENTS]["bytes"]
    prefix = raw[GUARD.EVENTS][:length]
    suffix = raw[GUARD.EVENTS][length:]
    need(hash_bytes(prefix) == fixed["books"][GUARD.EVENTS]["sha256"]
         and [json.loads(line) for line in suffix.splitlines()] == formal["events"],
         "ONLY_EXACT_WAVE31_FORMAL_APPEND_ALLOWED")
    original, updated = fixed["progress"], json.loads(raw[GUARD.PROGRESS])
    axes = {MONTH_AXIS, DAY_AXIS}
    need({k: v for k, v in original.items() if k not in axes}
         == {k: v for k, v in updated.items() if k not in axes}
         and set(formal["counts"]) == axes, "UNRELATED_PROGRESS_MOVEMENT")
    for axis, delta in ((MONTH_AXIS, handoff.SCOPES["month"][1]), (DAY_AXIS, handoff.SCOPES["daily"][1])):
        prior, after = original[axis], updated[axis]
        counters = [after["accepted_bucket_years"], after["accepted_keys"]]
        need(counters == formal["counts"][axis] == [prior["accepted_bucket_years"] + 1, prior["accepted_keys"] + delta],
             "WAVE31_FORMAL_PAIR_TOTALS_DRIFT")


def baseline(require_pair=True):
    fixed = A.read(BASE)
    formal = source.bound(fixed["official"])
    need(fixed["official"] == A.pin(handoff.FISCAL) and (formal["official_months"], formal["official_keys"]) == BASELINE
         and formal["scope"] == previous.SCOPE and formal["repeat_added"] == 0
         and formal["formal_index"] == fixed["books"][GUARD.INDEX], "WAVE20_FORMAL116_REQUIRED")
    root = Path(formal["formal_index"]["path"]).parent
    files = {name: A.pin(root / name) for name in GUARD.NAMES}
    need(files[GUARD.INDEX] == fixed["books"][GUARD.INDEX], "FISCAL116_INDEX_DRIFT")
    snapshot = dict(fiscal_transaction_files=files, fiscal_index=files[GUARD.INDEX])
    raw = GUARD.capture(snapshot, JOURNAL)
    official, current = json.loads(raw[GUARD.INDEX]), json.loads(raw[GUARD.PROGRESS])
    fiscal = current["FISCAL162_formal_axis_current"]
    need((len(fiscal["accepted_periods"]), fiscal["accepted_keys"]) == BASELINE
         and not set(PERIODS) & set(fiscal["accepted_periods"]) and SCOPE not in official["pairs"],
         "FISCAL116_BOUNDARY_OR_PRIOR_TARGET_DRIFT")
    if require_pair:
        proof = A.read(handoff.REFS)["pair_formal"]
        pair = handoff.bounded(proof, within=(handoff.MONTH,), names=("FORMAL_POST.json",))
        check_known_appends(fixed, raw, pair)
        appends = {"formal_pair": proof, "exact_appends": [handoff.MONTH_SCOPE, handoff.DAILY_SCOPE]}
    else:
        need(files == fixed["books"], "BASELINE116_STALE_READ_ONLY_SNAPSHOT")
        appends = {}
    event, = [row for line in raw[GUARD.EVENTS].splitlines() if previous.SCOPE.encode() in line
              and (row := json.loads(line)).get("task_id") == previous.SCOPE]
    accepted = official["pairs"][previous.SCOPE]
    terminal = source.bound(formal["actual_native_terminal"])
    need(event == fixed["fiscal_event"] and event["accepted_keys"] == BASELINE[1]
         and event["standalone_recovery"] == accepted["recovery"]
         and terminal["production_verification"] == accepted["recovery"]["verification"]
         and (terminal["keys"], terminal["fixed_samples"], terminal["parent_exit_code"]) == (778086, 5832, 0),
         "FISCAL116_PREVIOUS_REAL_ATTESTATION_DRIFT")
    previous_baseline = A.read(previous.STAGING)["baseline"]
    old = {str(pid): state for pid, state in A.ps_members({54806, 67237, 67240}).items()}
    need(old == previous_baseline["old_processes"], "PAUSED_ORIGINAL_PROCESS_TREE_CHANGED")
    identities = previous_baseline["previously_accepted"] | {
        previous.SCOPE: accepted["recovery"]["independent_recovery_identity"]}
    need(all(official["pairs"][key]["recovery"]["independent_recovery_identity"] == value
             for key, value in identities.items()), "FROZEN_PRIOR_FISCAL_RECOVERIES_DRIFT")
    owner = frozen_owner(fiscal)
    meta = dict(**snapshot, official_months=BASELINE[0], official_keys=BASELINE[1],
                planned_months=previous_baseline["planned_months"], planned_keys=previous_baseline["planned_keys"],
                fiscal_events=files[GUARD.EVENTS]["path"], prior_pair_formal=True, prior_formal_receipt=fixed["official"],
                prior_terminal_readback=formal["actual_native_terminal"], prior_same_lock_release=terminal["release"],
                prior_pair_formal_identity=identities[previous.SCOPE], task_identity=owner["identity"],
                original_state=owner["original_row"]["state"], original_attempts=owner["original_row"]["compute_attempts"],
                original_output=owner["original_output"], original_attempt=owner["original_attempt"],
                old_processes=old, previously_accepted=identities)
    return meta, raw, appends


def terminal(_source, live):
    return handoff.predecessor(live)


predecessor = SimpleNamespace(terminal=terminal, CHAIN=handoff.CHAIN, ISSUER=ISSUER)


def stage_value():
    custody = terminal(source, resources())
    meta, _, appends = baseline()
    bindings, native = frozen_preflight()
    return dict(**bindings, scope=SCOPE, periods=PERIODS, expected_keys=KEYS, expected_samples=SAMPLES,
                implementation=A.pin(CODE), source_preflight=A.pin(PREVIEW), code=code_pins(),
                shared_lock=custody["original_inode"], baseline=meta, known_official_appends=appends,
                predecessors=custody, caps=A.read(previous.STAGING)["caps"], native_preflight=native,
                readback_module=A.pin(Path(ENGINE.__file__)), effects=False, formal_write=False)


# Exact Wave20 supervisor functions with only controller paths, scope and predecessor bindings changed.
runtime = previous.main.__globals__ | globals()
for name in ("save", "frozen_controls", "resources", "available", "staged", "compare_baseline", "verify_stage",
             "order_binding", "check_order", "read_order", "fresh_output", "pre_admission", "child", "actual_dispatch",
             "run", "dispatch", "terminal_readback", "controller_release", "main"):
    original = getattr(previous, name)
    if name == "frozen_controls":
        original = original.__wrapped__
    call = FunctionType(original.__code__, runtime, name, original.__defaults__, original.__closure__)
    call.__kwdefaults__ = original.__kwdefaults__
    runtime[name] = globals()[name] = cache(call) if name == "frozen_controls" else call
check = rebound(previous.check, frozen_controls=frozen_controls, RUN=RUN, OUT=OUT, SCOPE=SCOPE, KEYS=KEYS, PERIODS=PERIODS)
runtime["check"] = check


def cli(argv):
    if argv == ["source-preflight"]:
        meta, _, _ = baseline(require_pair=False)
        frozen, native = frozen_preflight()
        result = dict(status="SOURCE_PREFLIGHT_PASSED_PENDING_NATIVE_PREDECESSORS", scope=SCOPE, keys=KEYS,
                      fixed_samples=SAMPLES, materials=len(frozen["prepared_manifest"]), calendar=frozen["calendar"],
                      approved_baseline=meta, native=native, production_started=False, lock_acquired=False)
    elif argv == ["handoff-draft"]:
        pair_home = handoff.MONTH / "pair_controller_candidate"
        result = dict(status="UNSIGNED_REQUIREMENTS_ONLY", stage_order_schema=ORDER_SCHEMA, scope=SCOPE,
                      queue_order=handoff.CHAIN, baseline=A.pin(BASE), preview=A.pin(PREVIEW),
                      exact_handoff_reference_paths={
                          "cross_release": str(handoff.CROSS / "continuation_wait/SAME_INODE_RELEASE.json"),
                          "pair_wait": str(pair_home / "controller_runs/<job>/WAIT.json"),
                          "pair_result": str(pair_home / "controller_runs/<job>/RESULT.json"),
                          "pair_release": str(pair_home / "controller_runs/<job>/SAME_INODE_RELEASE.json"),
                          "pair_formal": str(handoff.PAIR_FORMAL)},
                      reference_fields=["path", "bytes", "sha256"], production_started=False, lock_acquired=False)
    elif argv == ["slot-template"]:
        staged_doc = stage_value()
        stage = A.pin(STAGING)
        need(staged_doc == source.bound(stage), "WAVE21_SAVED_STAGE_REQUIRED")
        result = order_binding(staged_doc, stage)
    elif argv == ["stage"]:
        staged_doc = stage_value()
        need(os.environ.get("CODEX_THREAD_ID") == ISSUER, "EXACT_CONTROLLER_CHAT_REQUIRED")
        fresh_output()
        HOME.mkdir(exist_ok=True)
        result = save(STAGING, staged_doc)
    else:
        # The original phase supervisor deliberately filters the environment. A phase child authenticates
        # the already authorized live parent, its immutable order, and the inherited production lock.
        if argv[:1] in (["dispatch"], ["run"], ["controller-release"]):
            need(os.environ.get("CODEX_THREAD_ID") == ISSUER, "EXACT_CONTROLLER_CHAT_REQUIRED")
        return main(argv)
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    assert __debug__
    try:
        raise SystemExit(cli(sys.argv[1:]))
    except (ValueError, OSError, KeyError, RuntimeError, AssertionError) as error:
        print(json.dumps(dict(status="PENDING_OR_REFUSED", reason=str(error), scope=SCOPE), ensure_ascii=False),
              file=sys.stderr)
        raise SystemExit(75)

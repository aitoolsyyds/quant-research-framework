"""Rebind the original Wave30 supervisor to the exact task 52 and retry002 close."""

from collections import Counter
from datetime import datetime, timezone
from functools import cache
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import inspect
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from types import CodeType, FunctionType, SimpleNamespace


CODE = Path(__file__).resolve()
HERE = CODE.parent
FAMILY = HERE.parent
FISCAL = FAMILY.parent
OLD = FAMILY / "managed_candidate"
OLD_HOME = OLD / "attempt-001"
OLD_BOARD = OLD_HOME / "controller_launch"
OLD_FAILED = OLD / "controller_wave31_run_001/FAILED_PARENT_NO_PRODUCTION_READBACK.json"
OLD_FAILED_SHA = "7782bfcac8fbccd47cd3a6b549989d80a56245c5990ace3fc4c92556bdb58e5a"
OLD_DRIVER_SHA = "ba92721d7946e2609d83fd39e3f0baf1b5eb44835b10d405d8f9334ec506e236"
RETRY002 = FAMILY / "managed_retry002"
RETRY002_HOME = RETRY002 / "attempt-002"
RETRY002_BOARD = RETRY002_HOME / "controller_launch"
RETRY002_RUN = RETRY002_HOME / "run-001"
RETRY002_FAILED = RETRY002 / "controller_wave31_retry002_001/FAILED_COMPUTE_NO_OUTPUT_READBACK.json"
RETRY002_FAILED_SHA = "171d9b8e23d5af03d9e2af6f89a4815b3373e6fcebc4aef82acd5125412ac8ec"
RETRY002_DRIVER_SHA = "ae0e7331e95f9d2e092778142d28c0679bce311300597a21ec104f15ee9a19b2"
W30 = FISCAL / "wave30_202103_202104_readonly_candidate/managed_candidate"
W30_CODE = W30 / "managed.py"
W30_SHA = "f98178869a2bb4e684d3877bb9f1cde522fd736a7abd4ef3a4f585cf6363b3df"
W30_RELEASE_SHA = "8641dc74e3a701b1b2e758f7c72e1110f05d4156add85ee2c98df8826959faad"
W30_STAGE_SHA = "ce10c94f192a74ebb2853c85591685ab5ad6ad0bbf3f7a2cc3ba02a4194498b3"
FROZEN_SHA = "bb1a6690d1511df34be8e894aad87655f25c4914cd0938bab633aaf222a63a45"
PIN = FAMILY / "ACTUAL_PREFLIGHT_V2.json"
HOME = HERE / "attempt-003"
RUN, BOARD = HOME / "run-001", HOME / "controller_launch"
OUT, STAGING, ORDER = RUN / "output", HOME / "STAGING.json", HOME / "CONTROLLER_ORDER.json"
SCOPE, BEFORE, KEYS, SAMPLES = "fiscal162.202105.202106", (136, 52692606), 951264, 5832
PERIODS, EXPECTED = ["202105", "202106"], {"202105": 471582, "202106": 479682}
PREVIOUS, BASELINE = "fiscal162.202103.202104", BEFORE
DAY, MONTH = "other39-daily6.05.2024", "month61.29.2019"
CHAIN = [PREVIOUS, "cross26.00.2017.segment.064_072", "day05-month29-after-cross064-072-retry002", SCOPE]
ORDER_SCHEMA = "WAVE31_FISCAL_CONTROLLER_ORDER_RETRY003_V1"
FISCAL_EVENT = "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1"


def load_source(name, path, digest):
    if path.resolve() != path or sha256(path.read_bytes()).hexdigest() != digest:
        raise ValueError("WAVE31_PINNED_SOURCE_DRIFT:" + str(path))
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


W = load_source("_wave31_exact_wave30_managed_runtime", W30_CODE, W30_SHA)
P = W.P
for name in ("INHERITED", "readiness", "WINDOW", "staged_source", "OLD_CODE", "OLD_SHA", "BORROW", "BORROW_SHA"):
    globals()[name] = getattr(W, name)

# Use the original supervisor methods with exactly the new owner and scope globals.
def reuse(fn):
    def relabel(value):
        if isinstance(value, CodeType):
            return value.replace(co_consts=relabel(value.co_consts))
        if isinstance(value, tuple):
            return tuple(relabel(item) for item in value)
        if isinstance(value, str):
            return value.replace("WAVE30_", "WAVE31_").replace("wave30_scope", "wave31_scope")
        return value

    result = FunctionType(relabel(fn.__code__), globals(), fn.__name__, fn.__defaults__, fn.__closure__)
    result.__kwdefaults__ = fn.__kwdefaults__
    return result


for name in W.donor.prior_runtime.W27.W26.W25.W24.BORROWED:
    if name not in {"runtime", "pinned_module"}:
        globals()[name] = reuse(getattr(W, name))
verify_month_buckets = reuse(W.verify_month_buckets)
original_runtime = reuse(W.original_runtime)
base_runtime = cache(reuse(W.runtime.__wrapped__))
pinned_module = load_source
original_owner = W.original_owner


def exact_rewrite(function, namespace, changes):
    source = inspect.getsource(function)
    for before, after in changes:
        need(source.count(before) == 1, "RETRY002_ARGV_REWRITE_SITE_CHANGED:" + function.__name__ + ":" + before)
        source = source.replace(before, after, 1)
    exec(compile(source, inspect.getsourcefile(function), "exec"), namespace)
    return namespace[function.__name__]


saved_parent = exact_rewrite(saved_parent, globals(), (
    ('[str(python), "-B", "-u",', '[str(python), "-I", "-B", "-u",'),
))


@cache
def runtime():
    ns = base_runtime()
    parent = ('[str(A.PYTHON), "-B", "-u", str(CODE), "run",',
              '[str(A.PYTHON), "-I", "-B", "-u", str(CODE), "run",')
    for name in ("dispatch", "terminal_readback"):
        exact_rewrite(ns[name], ns, (parent,))
    exact_rewrite(ns["actual_dispatch"], ns, ((
        'and launch["staged"] == staged_ref and launch["order"] == order_ref,',
        'and launch["staged"] == staged_ref and launch["order"] == order_ref\n'
        '         and launch["argv"] == [str(A.PYTHON), "-I", "-B", "-u", str(CODE), "run",\n'
        '                                staged_ref["sha256"], order_ref["sha256"]],',
    ),))
    original_load = ns["load"]

    def load_phase(name, path, digest):
        module = original_load(name, path, digest)
        if name == "_wave18_original_phase_supervisor":
            need(path == ns["SUPERVISOR"] and digest == ns["PINNED_CODE"][path],
                 "RETRY002_EXACT_ORIGINAL_PHASE_SUPERVISOR_REQUIRED")
            exact_rewrite(module.launch, vars(module), ((
                '[str(A.PYTHON), "-B", "-u", str(CODE), "child",',
                '[str(A.PYTHON), "-I", "-B", "-u", str(CODE), "child",',
            ),))
        return module

    ns["load"] = load_phase
    original_engine = ns["ENGINE"]
    engine_scope = vars(original_engine).copy()
    exact_rewrite(original_engine.read_proof, engine_scope, (
        ('cmd[:6] == [str(A.PYTHON), "-B", "-u",', 'cmd[:7] == [str(A.PYTHON), "-I", "-B", "-u",'),
        ('len(cmd) == 8 and cmd[6].isdigit() and cmd[7]', 'len(cmd) == 9 and cmd[7].isdigit() and cmd[8]'),
    ))
    for name in ("verify_completed", "publish"):
        function = getattr(original_engine, name)
        engine_scope[name] = FunctionType(function.__code__, engine_scope, name, function.__defaults__, function.__closure__)
    ns["ENGINE"] = SimpleNamespace(**engine_scope)
    return ns


def sealed(path, digest):
    ref = P.pin(path)
    need(path.resolve() == path and ref["sha256"] == digest, "WAVE31_SEALED_SOURCE_DRIFT:" + path.name)
    return ref


def source_contract():
    ref = sealed(PIN, FROZEN_SHA)
    frozen = bound(ref)
    native = frozen["native"] | {"scheduler_row": frozen["scheduler"], "original_output_absent": frozen["existing_output_absent"],
                                "original_attempt_absent": frozen["existing_attempt_absent"]}
    changed = frozen["queue"]
    need(frozen["scope"] == SCOPE and changed["ordinal"] == 52 and frozen["expected_total_keys"] == KEYS
         and frozen["original_plan_preflight_exit"] == frozen["numeric_body_opens"] == 0
         and all(frozen[key] is False for key in ("issued", "formal_written", "production_started", "production_lock_opened")),
         "WAVE31_FROZEN_TASK52_REQUIRED")
    return frozen | {"native_metadata": native}, ref


OWNER = source_contract()[0]["queue"]["identity"]["new"]


def code_pins(previous):
    release = sealed(W30 / "RELEASE.json", W30_RELEASE_SHA)
    phase = sealed(W30 / "attempt-001/STAGING.json", W30_STAGE_SHA)
    need(bound(release)["files"]["managed.py"] == sealed(W30_CODE, W30_SHA), "ORIGINAL_WAVE30_MANAGED_RELEASE_DRIFT")
    refs = [P.pin(CODE), release, phase, sealed(PIN, FROZEN_SHA)]
    refs += [P.pin(OLD / name) for name in ("chain.py", "input_replay.py", "PROGRESS_AT_FISCAL136.json")]
    refs += [sealed(OLD / "managed.py", OLD_DRIVER_SHA), sealed(OLD_FAILED, OLD_FAILED_SHA)]
    refs += [sealed(RETRY002 / "managed.py", RETRY002_DRIVER_SHA), sealed(RETRY002_FAILED, RETRY002_FAILED_SHA)]
    refs.append(P.pin(FAMILY / "preflight.py"))
    return W.code_pins(previous) | {item["path"]: item for item in refs}


def readonly_child(entry, time_limit):
    child = subprocess.run([sys.executable, "-I", "-B", str(OLD / entry)], cwd=P.ROOT, capture_output=True,
                           text=True, timeout=time_limit, check=False)
    need(child.returncode in (0, 75) and not child.stderr, "WAVE31_READONLY_PROBE_REFUSED:" + (child.stdout or child.stderr)[-1600:])
    return json.loads(child.stdout), child.returncode


def live_preflight():
    chain, rc = readonly_child("chain.py", 55)
    need(chain["scope"] == SCOPE and all(chain[name] is False for name in
         ("issued", "production_started", "production_lock_opened", "formal_written")), "WAVE31_PREDECESSOR_RESPONSE_DRIFT")
    if rc == 75:
        raise readiness.Waiting(chain["status"])
    need(chain["status"] == "ACTUAL_RETRY002_FORMAL_CHAIN_VERIFIED", "WAVE31_ACTUAL_FORMAL_PAIR_REQUIRED")
    fresh, rc = readonly_child("input_replay.py", 100)
    frozen, _ = source_contract()
    need(rc == 0 and fresh["native"]["scope"] == SCOPE and fresh["native"]["keys"] == KEYS
         and fresh["formal_books_unchanged"] == chain["joint"]["formal_books"]
         and fresh["scheduler"] == frozen["scheduler"], "WAVE31_CURRENT_D111_OWNER_OR_THREE_BOOKS_CHANGED")
    return chain, fresh


def failed_attempt_custody(chain, frozen):
    ref = sealed(OLD_FAILED, OLD_FAILED_SHA)
    old = bound(ref)
    stage, order, launch, wait = (bound(old[key]) for key in ("stage", "order", "launch", "wait"))
    old_refs = {"stage": OLD_HOME / "STAGING.json", "order": OLD_HOME / "CONTROLLER_ORDER.json",
                "launch": OLD_BOARD / "LAUNCH.json", "wait": OLD_BOARD / "WAIT.json",
                "isolated_mode_native_rejection": OLD_BOARD / "native.stderr"}
    need(all(P.pin(path) == old[key] for key, path in old_refs.items())
         and old["scope"] == stage["scope"] == order["scope"] == launch["scope"] == wait["scope"] == SCOPE
         and old["status"] == "WAVE31_PARENT_FAILED_BEFORE_ORIGINAL_LEASE_AND_EFFECTS"
         and old["observed_by_original_coordinator"] == original_owner().ISSUER
         and old["actual_parent_pid"] == launch["pid"] == wait["pid"] == 71903
         and old["actual_parent_exit"] == wait["native_exit"] == 1
         and launch["source"] == "ACTUAL_CHILD_LAUNCH" and wait["source"] == "ACTUAL_PARENT_WAIT"
         and launch["staged"] == old["stage"] and launch["order"] == old["order"] and wait["launch"] == old["launch"]
         and launch["argv"] == [str(P.ROOT / ".venv-qlib/bin/python"), "-B", "-u", str(OLD / "managed.py"), "run",
                                old["stage"]["sha256"], old["order"]["sha256"]]
         and wait["stderr"] == old["isolated_mode_native_rejection"] and wait["stdout"] == P.pin(OLD_BOARD / "native.stdout")
         and b"USE_ORIGINAL_ISOLATED_RUNTIME" in (OLD_BOARD / "native.stderr").read_bytes()
         and old["same_inode"] == stage["shared_lock"] == chain["same_inode"]
         and old["formal_books"] == stage["baseline"]["fiscal_transaction_files"] == chain["joint"]["formal_books"]
         and old["failed_attempt_had_acquisition"] is old["failed_attempt_had_A_or_B"] is old["formal_write"] is False
         and old["live_openers_after"] == [], "RETRY002_EXPECTED_ORIGINAL_NO_PRODUCTION_FAILURE_REQUIRED")
    need({path.name for path in OLD_BOARD.iterdir()} == {"LAUNCH.json", "WAIT.json", "native.stderr", "native.stdout"}
         and not any(OLD_HOME.glob("run-*")) and not (OLD_HOME / "VERIFICATION.json").exists()
         and all(not Path(frozen[key]).exists() for key in ("existing_output_absent", "existing_attempt_absent")),
         "RETRY002_OLD_PRODUCTION_FOOTPRINT_CHANGED_PRESERVE")
    readiness.ordered(chain["joint"]["earliest_start"], launch["at"], wait["at"],
                      old["independent_exclusive_reacquire_at"], old["independent_release_at"])
    return {"witness": ref, "stage": old["stage"], "order": old["order"], "launch": old["launch"], "wait": old["wait"],
            "same_inode": old["same_inode"], "observed_released_at": old["independent_release_at"]}


def retry002_failed_custody(chain, first, frozen):
    ref = sealed(RETRY002_FAILED, RETRY002_FAILED_SHA)
    failed = bound(ref)
    files = failed["source_files"]
    locations = {
        "LAUNCH.json": RETRY002_BOARD / "LAUNCH.json", "WAIT.json": RETRY002_BOARD / "WAIT.json",
        "STAGING.json": RETRY002_HOME / "STAGING.json", "CONTROLLER_ORDER.json": RETRY002_HOME / "CONTROLLER_ORDER.json",
        **{name: RETRY002_RUN / name for name in ("admission.json", "compute.launch.json", "compute.exit.json",
                                                  "compute.identity.json", "compute.log")},
    }
    need(set(files) == set(locations) and all(P.pin(path) == files[name] for name, path in locations.items()),
         "RETRY003_ORIGINAL_RETRY002_FAILURE_PINS_CHANGED")
    checks = {name: bound(files[name]) for name in files if name.endswith(".json")}
    stage, order = checks["STAGING.json"], checks["CONTROLLER_ORDER.json"]
    launch, wait, admission = (checks[name] for name in ("LAUNCH.json", "WAIT.json", "admission.json"))
    start, stop, identity = (checks["compute." + name + ".json"] for name in ("launch", "exit", "identity"))
    inode = chain["same_inode"]
    python = str(P.ROOT / ".venv-qlib/bin/python")
    argv = [python, "-I", "-B", "-u", str(RETRY002 / "managed.py")]
    need(failed["status"] == "WAVE31_RETRY002_COMPUTE_FAILED_BEFORE_FACTOR_PRODUCER"
         and failed["scope"] == stage["scope"] == order["scope"] == launch["scope"] == wait["scope"] == SCOPE
         and failed["observed_by_original_coordinator"] == original_owner().ISSUER
         and failed["terminal_pids"] == {"parent": 73000, "compute": 73499}
         and failed["actual_exit"] == {"parent": 1, "compute": 1}
         and launch["pid"] == wait["pid"] == admission["pid"] == identity["ppid"] == 73000
         and start["pid"] == stop["pid"] == identity["pid"] == identity["pgid"] == 73499
         and launch["source"] == "ACTUAL_CHILD_LAUNCH" and wait["source"] == "ACTUAL_PARENT_WAIT"
         and stop["source"] == "OWN_SUBPROCESS_WAIT" and wait["native_exit"] == stop["exit_code"] == 1
         and launch["staged"] == admission["staged"] == files["STAGING.json"]
         and launch["order"] == admission["predecessors"]["controller_order_receipt"] == files["CONTROLLER_ORDER.json"]
         and wait["launch"] == files["LAUNCH.json"] and stop["launched"] == files["compute.launch.json"]
         and launch["argv"] == argv + ["run", files["STAGING.json"]["sha256"], files["CONTROLLER_ORDER.json"]["sha256"]]
         and start["argv"] == stop["argv"] and start["argv"][:7] == argv + ["child", "compute"]
         and start["argv"][7].isdigit() and start["argv"][8:] == [files["STAGING.json"]["sha256"]]
         and identity["staged_sha256"] == files["STAGING.json"]["sha256"]
         and (admission["lock_device"], admission["lock_inode"]) ==
         (identity["inherited_lock_device"], identity["inherited_lock_inode"]) == (inode["device"], inode["inode"])
         and failed["same_inode"] == stage["shared_lock"] == first["same_inode"] == inode
         and failed["formal_books"] == stage["baseline"]["fiscal_transaction_files"] == chain["joint"]["formal_books"]
         and failed["output_created"] is failed["check_launched"] is failed["formal_write"] is False
         and not failed["live_openers_after"], "RETRY003_EXACT_RETRY002_FAILURE_CUSTODY_REQUIRED")
    need(b"NameError: name 'Counter' is not defined" in locations["compute.log"].read_bytes()
         and not (RETRY002_RUN / "output").exists() and not tuple(RETRY002_RUN.glob("check.*"))
         and not (RETRY002_HOME / "VERIFICATION.json").exists()
         and all(not Path(frozen[key]).exists() for key in ("existing_output_absent", "existing_attempt_absent")),
         "RETRY003_OLDER_PRODUCTION_OR_COMPARISON_FOOTPRINT_CHANGED")
    readiness.ordered(first["observed_released_at"], launch["at"], admission["at"], start["at"], identity["at"],
                      stop["at"], wait["at"], failed["independent_exclusive_reacquire_at"], failed["independent_release_at"])
    return {"witness": ref, "original_stage": files["STAGING.json"], "original_order": files["CONTROLLER_ORDER.json"],
            "original_parent_wait": files["WAIT.json"], "original_compute_wait": files["compute.exit.json"],
            "same_inode": inode, "observed_released_at": failed["independent_release_at"]}


def stage_custody(chain):
    joint = chain["joint"]
    frozen, _ = source_contract()
    need(joint["known_official_appends"] == [MONTH, DAY], "WAVE31_WRONG_FORMAL_EVENT_ORDER")
    failed = failed_attempt_custody(chain, frozen)
    retry002 = retry002_failed_custody(chain, failed, frozen)
    return {"fiscal136": {"final": chain["wave30_formal"], "release": chain["wave30_release"]},
            "cross064": {"readback": chain["cross_readback"], "terminal": chain["cross_terminal"],
                         "release": chain["cross_release"]},
            "day05_month29_native": chain["native_pair"], "day05_month29_formal": joint["formal"],
            "day05_month29_formal_wait": joint["post_wait"], "adoption_release": joint["adoption_release"],
            "latest_release": chain["native_release"], "same_inode": chain["same_inode"],
            "cross_release_at": retry002["observed_released_at"], "retry002_failed_predecessor": failed,
            "retry003_failed_predecessor": retry002,
            "current_bookkeeping": {"books": joint["formal_books"]},
            "queue": frozen["queue"] | {"prior": PREVIOUS, "task_identity": frozen["queue"]["identity"]}}


def baseline_view(predecessors, guard, journal):
    source = inspect.getsource(W.baseline_view)
    replacements = (("fiscal134", "fiscal136"), ("day04_month43_formal", "day05_month29_formal"),
                    ("declared_scheduler_dependencies", "declared_D111_dependencies"), ("(51, PREVIOUS, OWNER, [])", "(52, PREVIOUS, OWNER, [])"),
                    ("WAVE30_BASELINE134", "WAVE31_BASELINE136"))
    for old, new in replacements:
        need(source.count(old) == 1, "WAVE31_ORIGINAL_BASELINE_BINDING_SITE_CHANGED:" + old)
        source = source.replace(old, new)
    env = globals().copy()
    exec(compile(source, str(W30_CODE), "exec"), env)
    return env["baseline_view"](predecessors, guard, journal)


def stage_value(chain, fresh, previous):
    frozen, ref = source_contract()
    records = frozen["native_metadata"]
    old_stage = bound(sealed(W30 / "attempt-001/STAGING.json", W30_STAGE_SHA))
    prior = stage_custody(chain)
    baseline, _, appends = baseline_view(prior, previous.GUARD, previous.JOURNAL)
    materials = old_stage["prepared_manifest"]
    need((len(materials), sum(item["bytes"] for item in materials)) == (709, 350760923)
         and records["prepared_bytes"] == 350760923
         and old_stage["metadata_inputs"] == records["prepared_manifest_source"]
         and all(value["ready"] == records["B_annual_2021"] for value in old_stage["expected"].values()),
         "WAVE31_ORIGINAL_WAVE30_PREPARED_OR_B_RECEIPT_CHANGED")
    calendar, expected = {}, {}
    for month, row in records["per_month"].items():
        calendar[month] = {key: row[key] for key in ("keys", "keys_by_bucket", "full_key_sha256")} | {
            "decision_at": row["modeled_decision_at"]}
        expected[month] = {"ready": records["B_annual_2021"], "expected_rows": row["expected_rows_ref_metadata_only"],
                           "year": 2021, "states": row["states"], "frozen_key_sha256": row["sample_key_sha256"],
                           "frozen_sample_count": row["samples"]}
    need(list(expected) == PERIODS and {key: row["keys"] for key, row in calendar.items()} == EXPECTED
         and all(len(row["keys_by_bucket"]) == 64 for row in calendar.values())
         and all(row["frozen_sample_count"] == 2916 for row in expected.values()),
         "WAVE31_64_BUCKET_AND_FIXED_B_SCOPE_DRIFT")
    argv = list(old_stage["native_preflight"]["argv"])
    need(argv[4] == PREVIOUS and fresh["native"]["numeric_body_opens"] == 0
         and fresh["native"]["ready"] == {month: records["B_annual_2021"] for month in PERIODS},
         "WAVE31_ORIGINAL_D111_METADATA_BINDING_CHANGED")
    argv[4] = SCOPE
    controls = {key: old_stage[key] for key in ("policy", "wrapper", "producer", "independent_adapter", "comparator", "caps")}
    return controls | {"scope": SCOPE, "periods": PERIODS, "expected_keys": KEYS, "expected_samples": SAMPLES,
        "source_preflight": ref, "expected": expected, "calendar": calendar, "prepared_manifest": materials,
        "metadata_inputs": old_stage["metadata_inputs"], "predecessors": prior, "shared_lock": prior["same_inode"],
        "baseline": baseline, "known_official_appends": appends, "implementation": P.pin(CODE), "code": code_pins(previous),
        "native_preflight": {"argv": argv, "exit": 0, "stdout": fresh["native"]},
        "readback_module": P.pin(Path(previous.ENGINE.__file__)), "cold_retry": None, "effects": False, "formal_write": False}


def native_stage(previous):
    chain, fresh = live_preflight()
    value = stage_value(chain, fresh, previous)
    resources = runtime()["resources"]()
    need(resources["shared_lock"] == value["shared_lock"] and resources["lock_acquisition_attempted"] is False,
         "WAVE31_SAME_PRODUCTION_INODE_REQUIRED")
    runtime()["available"](resources, value)
    return value


def preview():
    try:
        value = native_stage(original_owner())
    except readiness.Waiting as error:
        result, status = {"status": "WAVE31_PENDING", "reason": str(error)}, 75
    except (AssertionError, OSError, ValueError, RuntimeError, TypeError, KeyError, subprocess.SubprocessError) as error:
        result, status = {"status": "WAVE31_REFUSED_PRESERVE", "reason": str(error)}, 2
    else:
        result, status = {"status": "WAVE31_READ_ONLY_SELECTED_PREDECESSORS_VERIFIED",
                          "predecessors": value["predecessors"], "frozen": value["source_preflight"],
                          "stage_shape": sorted(value)}, 0
    print(json.dumps(result | {"scope": SCOPE, "scope_keys": KEYS, "fixed_samples": SAMPLES, "issued": False,
         "production_started": False, "production_lock_opened": False, "formal_written": False}, ensure_ascii=False))
    return status


if __name__ == "__main__":
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "USE_ORIGINAL_ISOLATED_RUNTIME")
    raise SystemExit(preview() if sys.argv[1:] == ["candidate-preview"] else main())

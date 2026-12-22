"""Wave23's managed A/B owner. The coordinator alone can supply an actual order."""
from datetime import timedelta
from functools import cache
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
from types import FunctionType, SimpleNamespace

import controller as readiness
import stage as staged_source

CODE = Path(__file__).resolve()
HERE = CODE.parent
HOME = HERE / "attempt-001"
RUN, BOARD = HOME / "run-001", HOME / "controller_launch"
OUT = RUN / "output"
STAGING, ORDER = HOME / "STAGING.json", HOME / "CONTROLLER_ORDER.json"
SCOPE, PERIODS, KEYS, SAMPLES = staged_source.SCOPE, staged_source.PERIODS, staged_source.KEYS, staged_source.SAMPLES
EXPECTED = {"201912": 389286, "202001": 390582}
ORDER_SCHEMA = "WAVE23_FISCAL_CONTROLLER_ORDER_V1"
WINDOW = timedelta(minutes=10)
CHAIN = [staged_source.PRIOR, readiness.CROSS_SCOPE, *map(str, readiness.NATIVES), SCOPE]
OLD_CODE = staged_source.OLD / "native_candidate/controller.py"
OLD_SHA = "ca0f282eeab42f2d152926755ce3eb899c87f954b6bce8e3f1556387b523513a"
SOURCE_STAGE = "0669a87f4c775168fff14e677f52a3cad53ee5e2b2627acba98aeaa1b82cb0d2"
INHERITED = ("save", "resources", "available", "staged", "compare_baseline", "verify_stage",
             "order_binding", "read_order", "pre_admission", "child", "actual_dispatch", "run",
             "dispatch", "terminal_readback", "controller_release")


def need(valid, reason):
    staged_source.require(valid, reason)


def coordinator(issuer):
    need(os.environ.get("CODEX_THREAD_ID") == issuer, "EXACT_CONTROLLER_CHAT_REQUIRED")


def bound(ref):
    return staged_source.exact(Path(ref["path"]), ref)


def pinned_module(name, path, digest):
    need(staged_source.pin(path)["sha256"] == digest, "PINNED_WAVE22_RUNTIME_CHANGED")
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def observed_readiness():
    cmd = [sys.executable, "-B", str(HERE / "controller.py"), "readiness", SOURCE_STAGE]
    proc = subprocess.run(cmd, cwd=staged_source.ROOT, capture_output=True, text=True, timeout=190, check=False)
    if proc.returncode == 75:
        raise readiness.Waiting(json.loads(proc.stdout)["reason"])
    need(proc.returncode == 0, "WAVE23_ORIGINAL_CHAIN_REFUSED:" + proc.stderr.strip())
    state = json.loads(proc.stdout)
    need(state["status"] == "WAVE23_PREDECESSORS_VERIFIED_AWAIT_SIGNER"
         and state["staging"]["sha256"] == SOURCE_STAGE and state["scope"] == SCOPE
         and all(state[k] is v for k, v in readiness.HALT.items()), "WAVE23_WRONG_READINESS_RESPONSE")
    return state


def retained_refs(value):
    """Verify immutable evidence for the same preflight chain after the lease is held."""
    if isinstance(value, dict):
        if {"path", "bytes", "sha256"} <= value.keys():
            path = Path(value["path"])
            need(staged_source.pin(path).items() <= value.items(), "WAVE23_PREDECESSOR_EVIDENCE_DRIFT:" + path.name)
            return
        for item in value.values():
            retained_refs(item)
    elif isinstance(value, list):
        for item in value:
            retained_refs(item)


def order_window(original, order, saved, ref, *, now=None, admitted_at=None):
    original(order, saved, ref, now=now, admitted_at=admitted_at)
    oldest = readiness.instant(order["start_at"])
    closes = readiness.instant(order["end_at"])
    need(closes - oldest <= WINDOW, "WAVE23_APPROVAL_WINDOW_EXCEEDS_TEN_MINUTES")


def saved_parent(board, code, python, staged_ref, order_ref, process_identity):
    """Read the one dispatched attempt. Keep partial and failed attempts in place."""
    wait_path = board / "WAIT.json"
    if not wait_path.is_file():
        raise readiness.Waiting("ACTUAL_PARENT_WAIT_MISSING_PRESERVE_ATTEMPT")
    wait_ref = staged_source.pin(wait_path)
    wait = staged_source.exact(wait_path, wait_ref)
    launch = staged_source.exact(board / "LAUNCH.json", wait["launch"])
    argv = [str(python), "-B", "-u", str(code), "run", staged_ref["sha256"], order_ref["sha256"]]
    need(launch["source"] == "ACTUAL_CHILD_LAUNCH" and wait["source"] == "ACTUAL_PARENT_WAIT"
         and launch["scope"] == wait["scope"] == SCOPE and launch["argv"] == argv
         and launch["staged"] == staged_ref and launch["order"] == order_ref
         and launch["pid"] == wait["pid"] and process_identity(wait["pid"]) != tuple(launch["identity"])
         and type(wait["native_exit"]) is int
         and wait["stdout"] == staged_source.pin(board / "native.stdout")
         and wait["stderr"] == staged_source.pin(board / "native.stderr"), "WAVE23_ACTUAL_PARENT_CUSTODY_MISMATCH")
    readiness.ordered(launch["at"], wait["at"])
    return wait_ref, wait


def observed_release(path, proof):
    ref = staged_source.pin(path)
    value = staged_source.exact(path, ref)
    need(value["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
         and value["acquired"] is value["closed"] is True
         and readiness.inode(value) == proof["published_under_same_inode"]
         and value["native_parent_wait"] == proof["parent_actual_wait"]
         and value["production_verification"] == proof["production_verification"],
         "WAVE23_RELEASE_NOT_OF_THE_SAME_REAL_ATTEMPT")
    readiness.ordered(bound(proof["parent_actual_wait"])["at"], value["acquired_at"], value["closed_at"])
    return ref


def baseline_view(predecessors, guard, journal):
    originals = predecessors["Wave22"]["formal_books"]
    formal = bound(predecessors["Wave22"]["formal"])
    queue = staged_source.source_queue()
    base = dict(fiscal_transaction_files=originals, fiscal_index=originals[guard.INDEX],
                official_months=120, official_keys=46181664, task_identity=queue["identity"],
                original_state=queue["original_row"]["state"],
                original_attempts=queue["original_row"]["compute_attempts"],
                original_output=queue["original_output"], original_attempt=queue["original_attempt"],
                prior_formal_receipt=predecessors["Wave22"]["formal"])
    raw = guard.capture(base, journal)
    index = json.loads(raw[guard.INDEX])
    fiscal = json.loads(raw[guard.PROGRESS])["FISCAL162_formal_axis_current"]
    events = [event for line in raw[guard.EVENTS].splitlines()
              if (event := json.loads(line)).get("task_id") == SCOPE]
    need(formal["formal_index"] == base["fiscal_index"] and SCOPE not in index["pairs"]
         and (len(fiscal["accepted_periods"]), fiscal["accepted_keys"]) == (120, 46181664)
         and set(fiscal["accepted_periods"]).isdisjoint(PERIODS) and not events,
         "WAVE23_120_MONTH_FORMAL_BASELINE_CHANGED")
    return base, raw, {}


def native_stage(previous):
    state = observed_readiness()
    frozen = staged_source.exact(readiness.PIN, state["staging"])
    precursor = state["predecessors"]
    for key in ("expected", "calendar", "prepared_manifest", "metadata_inputs", "policy",
                "wrapper", "producer", "independent_adapter", "comparator", "caps"):
        need(key in frozen, "WAVE23_FROZEN_FIELD_MISSING:" + key)
    need(precursor["same_inode"] == frozen["shared_lock"] and frozen["calendar"] == state["calendar"]
         and {name: meta["keys"] for name, meta in frozen["calendar"].items()} == EXPECTED
         and len(frozen["prepared_manifest"]) == 709
         and all(frozen[k] is v for k, v in readiness.HALT.items()), "WAVE23_FROZEN_CUSTODY_DRIFT")
    meta, _, appends = baseline_view(precursor, previous.GUARD, previous.JOURNAL)
    clocks = precursor["clocks"]
    # Original order field retained. Wave23's actual minimum is the later dual
    # technical supplement/release observation, after Cross15 has closed.
    predecessors = precursor | {"cross_release_at": clocks[2]["finished"]}
    return {**frozen, "baseline": meta, "known_official_appends": appends, "predecessors": predecessors,
            "implementation": staged_source.pin(CODE), "source_preflight": state["staging"],
            "code": code_pins(previous), "readback_module": staged_source.pin(Path(previous.ENGINE.__file__)),
            "cold_retry": None, "effects": False, "formal_write": False}


def code_pins(previous):
    runtime = previous.prior.main.__globals__
    paths = (CODE, HERE / "controller.py", HERE / "stage.py", OLD_CODE,
             Path(previous.prior.__file__), Path(runtime["SUPERVISOR"]),
             Path(previous.GUARD.__file__), Path(previous.ENGINE.__file__), Path(previous.R.CODE))
    return {str(path): staged_source.pin(path) for path in paths}


def rebind(fn, namespace):
    new = FunctionType(fn.__code__, namespace, fn.__name__, fn.__defaults__, fn.__closure__)
    new.__kwdefaults__ = fn.__kwdefaults__
    return new


@cache
def runtime():
    old = pinned_module("_wave23_pinned_wave22_controller", OLD_CODE, OLD_SHA)
    inherited = old.prior
    A, R = old.A, old.R
    ns = inherited.main.__globals__ | dict(
        A=A, R=R, GUARD=old.GUARD, ENGINE=old.ENGINE, CODE=CODE, HOME=HOME, RUN=RUN, BOARD=BOARD, OUT=OUT,
        STAGING=STAGING, ORDER=ORDER, SCOPE=SCOPE, PERIODS=PERIODS, KEYS=KEYS, SAMPLES=SAMPLES,
        BASELINE=(120, 46181664), ORDER_SCHEMA=ORDER_SCHEMA,
        source=SimpleNamespace(bound=bound, EXPECTED=EXPECTED), code_pins=lambda: code_pins(old),
        stage_value=lambda: native_stage(old),
    )
    # The original engine receives sys.modules[__name__] and a real inherited
    # descriptor. The bindings below keep that module the unique physical owner.
    ns["__name__"] = __name__
    for name in INHERITED:
        ns[name] = rebind(getattr(inherited, name), ns)

    @cache
    def frozen_controls():
        ref, policy, old_batch, plan = rebind(inherited.frozen_controls.__wrapped__, ns)()
        saved = staged_source.read(STAGING)
        need(ref == saved["policy"] and plan["independent_ready"] == {m: p["ready"] for m, p in saved["expected"].items()}
             and plan["calculation_plan"]["months"].keys() == saved["calendar"].keys()
             and all(plan["calculation_plan"]["months"][p]["total_keys"] == EXPECTED[p] for p in PERIODS)
             and plan["calculation_plan"]["prepared"] == saved["prepared_manifest"],
             "WAVE23_NATIVE_CROSSYEAR_B_OR_PREPARED_PLAN_DRIFT")
        return ref, policy, old_batch, plan

    def baseline():
        saved = staged_source.read(STAGING)
        return baseline_view(saved["predecessors"], old.GUARD, old.JOURNAL)

    def terminal(_source, live):
        saved = staged_source.read(STAGING)
        value = saved["predecessors"]
        need(live["shared_lock"] == value["same_inode"] == saved["shared_lock"]
             and live["open_descriptor_pids"] == [os.getpid()], "WAVE23_UNIQUE_LIVE_PARENT_LEASE_REQUIRED")
        retained_refs(value)
        return value

    def fresh_output():
        need(not any(HOME.glob("run-*")) and not (HOME / "VERIFICATION.json").exists()
             and HOME.resolve() == HOME, "WAVE23_PREVIOUS_ATTEMPT_OR_OUTPUT_EXISTS_PRESERVE")

    original_order = rebind(inherited.check_order, ns)
    ns.update(frozen_controls=frozen_controls, baseline=baseline, fresh_output=fresh_output,
              check_order=lambda order, saved, ref, **kw: order_window(original_order, order, saved, ref, **kw),
              predecessor=SimpleNamespace(terminal=terminal, CHAIN=CHAIN, ISSUER=old.ISSUER))
    ns["check"] = rebind(inherited.check, inherited.check.__globals__ | dict(
        RUN=RUN, OUT=OUT, SCOPE=SCOPE, KEYS=KEYS, PERIODS=PERIODS, frozen_controls=frozen_controls,
    ))
    # Publish just the attributes required by the original physical readback API.
    globals().update(A=A, R=R)
    return ns


def publish_stage(ns):
    coordinator(ns["predecessor"].ISSUER)
    value = ns["stage_value"]()
    if STAGING.is_file():
        ref = staged_source.pin(STAGING)
        need(staged_source.exact(STAGING, ref) == value, "WAVE23_PRESERVE_NONMATCHING_EXISTING_STAGE")
        return ref
    ns["fresh_output"]()
    need(not BOARD.exists() and not ORDER.exists(), "WAVE23_UNEXPECTED_PRIOR_DISPATCH_OR_ORDER")
    HOME.mkdir(exist_ok=True)
    return ns["save"](STAGING, value)


def real_terminal(ns):
    base, A = ns["predecessor"], ns["A"]
    stage_ref, order_ref = staged_source.pin(STAGING), staged_source.pin(ORDER)
    saved, stage_ref = ns["staged"](stage_ref["sha256"])
    order, order_ref = ns["read_order"](order_ref["sha256"])
    wait_ref, wait = saved_parent(BOARD, CODE, A.PYTHON, stage_ref, order_ref, A.process_identity)
    need(wait["native_exit"] == 0, "WAVE23_FAILED_PARENT_PRESERVE_ATTEMPT")
    claim = staged_source.read(RUN / "admission.json")
    need(order["issuer_chat"] == base.ISSUER, "WAVE23_TERMINAL_ORDER_ISSUER_DRIFT")
    ns["check_order"](order, saved, stage_ref, admitted_at=claim["at"])
    proof = ns["terminal_readback"]()
    need(proof["parent_actual_wait"] == wait_ref and proof["published_under_same_inode"] == saved["shared_lock"]
         and proof["keys"] == KEYS and proof["fixed_samples"] == SAMPLES,
         "WAVE23_TERMINAL_COUNTS_OR_ORDER_CUSTODY_DRIFT")
    return proof, stage_ref, order_ref


def collect(ns, publish):
    proof, stage_ref, order_ref = real_terminal(ns)
    release = observed_release(BOARD / "SAME_INODE_RELEASE.json", proof)
    value = proof | {"release": release, "order": order_ref, "staging": stage_ref,
                     "wave23_scope": SCOPE, "formal_posted": False}
    path = BOARD / "NATIVE_TERMINAL_READBACK.json"
    if path.is_file():
        ref = staged_source.pin(path)
        need(staged_source.exact(path, ref) == value, "WAVE23_PRESERVE_DIFFERENT_TERMINAL")
        return ref
    if publish:
        coordinator(ns["predecessor"].ISSUER)
        return ns["save"](path, value)
    return value


def execute(argv):
    ns = runtime()
    issuer = ns["predecessor"].ISSUER
    match argv:
        case ["stage"]:
            return publish_stage(ns), 0
        case ["verify-stage", stage_sha]:
            saved, ref = ns["verify_stage"](stage_sha)
            return {"status": "WAVE23_REVIEW_ONLY_UNSIGNED", "order_binding": ns["order_binding"](saved, ref),
                    "max_minutes": 10, "production_started": False}, 0
        case ["controller-preflight", stage_sha, order_sha]:
            _, _, _, order = ns["pre_admission"](stage_sha, order_sha)
            return {"status": "WAVE23_AUTHORIZED_PREFLIGHT_ONLY", "order": order, "lock_attempted": False}, 0
        case ["dispatch", stage_sha, order_sha]:
            coordinator(issuer)
            if BOARD.exists():
                _, s = ns["staged"](stage_sha)
                _, o = ns["read_order"](order_sha)
                ref, wait = saved_parent(BOARD, CODE, ns["A"].PYTHON, s, o, ns["A"].process_identity)
                return ({"status": "WAVE23_PREVIOUS_ACTUAL_PARENT_PRESERVED", "wait": ref},
                        wait["native_exit"])
            return None, ns["dispatch"](stage_sha, order_sha)
        case ["run", stage_sha, order_sha]:
            coordinator(issuer)
            return None, ns["run"](stage_sha, order_sha)
        case ["child", phase, descriptor, stage_sha]:
            # The original supervisor deliberately does not pass CODEX_THREAD_ID.
            # Its admitted live parent identity and inherited inode authorize only this child.
            ns["child"](phase, int(descriptor), stage_sha)
            return None, 0
        case ["controller-release"]:
            coordinator(issuer)
            proof, _, _ = real_terminal(ns)
            path = BOARD / "SAME_INODE_RELEASE.json"
            return (observed_release(path, proof) if path.is_file() else ns["controller_release"]()), 0
        case ["terminal-readback"]:
            return collect(ns, False), 0
        case ["final-readback"]:
            return collect(ns, True), 0
        case _:
            raise ValueError("WAVE23_ACTION_AND_REQUIRED_DIGESTS")


def main():
    try:
        need(sys.flags.optimize == 0, "UNOPTIMIZED_OWNER_REQUIRED")
        result, exit_code = execute(sys.argv[1:])
    except (AssertionError, OSError, RuntimeError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as issue:
        print(json.dumps({"status": "WAVE23_PENDING_OR_REFUSED", "scope": SCOPE, "reason": str(issue)},
                         ensure_ascii=False), file=sys.stderr)
        return 75
    if result is not None:
        print(json.dumps(result, ensure_ascii=False))
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())

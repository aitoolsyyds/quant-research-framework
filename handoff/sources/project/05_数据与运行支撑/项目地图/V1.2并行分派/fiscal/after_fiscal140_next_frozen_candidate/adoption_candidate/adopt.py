"""Independently review original D111 task 54 native evidence and reuse the proven fiscal journal."""
from contextlib import contextmanager
from functools import cache
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from types import CodeType, FunctionType, SimpleNamespace

DRIVER = Path(__file__).resolve()
HERE, WAVE = DRIVER.parent, DRIVER.parents[1]
MANAGED = WAVE / "managed_candidate"
MANAGED_SHA = "e553070eee514bc9ad6850ac1c591df5043019ecc06dbd56f5f34d90113bd5ac"
PREVIEW = MANAGED / "ACTUAL_MANAGED_PREVIEW_001.json"
PREVIEW_SHA = "e49ea0d169ced2ff14bcbaa65623cce1ee4c05e654ff0bdf3be28d651397ee0f"
STAGE_SHA = "6ef18f2b2bafcc3bd5ef8399e81d23d3e9ffe0bd47c97b24e7b38a446978b7ae"
ORDER_SHA = "52e1a739d8628176be9cfddc8bc2bef8ba40d0b6af7788e68b242706504e86e7"
LAUNCH_SHA = "da0ecb84268d4175bd1b526bdeb903be37f80d85012869ec48e6b47d65b84396"
PREVIOUS_HOME = WAVE.with_name("wave32_202107_202108_readonly_candidate") / "adoption_candidate"
PREVIOUS_CODE = PREVIOUS_HOME / "adopt.py"
PREVIOUS_CODE_SHA = "265d5b5b2d80abf9ea28b4ae7a9fb31a60d74470b040591dca2d3769f81993bd"
PREVIOUS_FINAL, PREVIOUS_FORMAL = PREVIOUS_HOME / "FINAL_READBACK.json", PREVIOUS_HOME / "FORMAL_ACCEPTANCE.json"
PREVIOUS_FINAL_SHA = "50729e8244560a3e883e50503acbb4730dae597c12511381abf2a0697984a668"
JOINT_SHA = "63ff4c54ba721e5190379a8598419fbe2fbf88be05ef26a1ade17ba854ed58a3"
LOCATOR_SHA = "0269a891a7380e93d4c10bfb245eca510b7ac6769166b4d381231ef209ebe3a5"
COMPUTE_PID, PARENT_PID = 493, 423
RESULT_NAME = "PASS_FISCAL_202109_202110_OFFICIAL"
REVIEW_NAME = "PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE33_EVIDENCE"
POST_ROLE = "FORMAL_FISCAL_POST"
FINAL, FORMAL = HERE / "FINAL_READBACK.json", HERE / "FORMAL_ACCEPTANCE.json"
BINDING, REVIEW = HERE / "ADOPTION_BINDING.json", HERE / "INDEPENDENT_REVIEW.json"
TERMINAL = HERE / "NATIVE_TERMINAL_READBACK.json"


@contextmanager
def isolate_prior_modules():
    aliases = ("managed", "preflight", "custody")
    previous = {name: sys.modules.pop(name, None) for name in aliases}
    search = sys.path[:]
    try:
        yield
    finally:
        for name, module in previous.items():
            if module is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = module
        sys.path[:] = search


def load(name, path, digest):
    if path.resolve() != path or sha256(path.read_bytes()).hexdigest() != digest:
        raise ValueError("WAVE32_PINNED_ADOPTION_OR_MANAGED_SOURCE_DRIFT:" + str(path))
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


managed = load("managed", MANAGED / "managed.py", MANAGED_SHA)
need, read, pin, exact = managed.need, managed.P.read, managed.P.pin, managed.P.exact
with isolate_prior_modules():
    older = load("_wave33_actual_wave32_adoption", PREVIOUS_CODE, PREVIOUS_CODE_SHA)
SCOPE, PERIOD_KEYS, SAMPLES = managed.SCOPE, managed.EXPECTED, managed.SAMPLES
BEFORE, AFTER = managed.BASELINE, (142, 55_629_828)
PREVIOUS, OWNER, NATIVE_OWNER = managed.PREVIOUS, older.OWNER, managed.HOME.name
native = SimpleNamespace(**vars(managed) | {"SOURCE_STAGE": managed.FROZEN_SHA,
                                          "frozen": SimpleNamespace(TASK_ID=managed.OWNER)})


class Waiting(ValueError):
    pass


def reuse(fn):
    def rename(value):
        if isinstance(value, CodeType):
            return value.replace(co_consts=rename(value.co_consts))
        if isinstance(value, tuple):
            return tuple(rename(item) for item in value)
        if isinstance(value, str):
            return (value.replace("WAVE32_FISCAL140", "WAVE33_FISCAL142").replace("WAVE32_", "WAVE33_")
                    .replace("ATTEMPT_003_REQUIRED", "ATTEMPT_001_REQUIRED"))
        return value
    clone = FunctionType(rename(fn.__code__), globals(), fn.__name__, fn.__defaults__, fn.__closure__)
    clone.__kwdefaults__ = fn.__kwdefaults__
    return clone


# The original Wave32 managed receipt keeps the proven supervisor's wave31_scope field.
base_native_custody = reuse(older.base_native_custody)
verify_commit_layout = reuse(older.verify_commit_layout)


def phase_argv(role, argv):
    need(role in ("compute", "check") and len(argv) == 9
         and argv[:7] == [sys.executable, "-I", "-B", "-u", str(managed.CODE), "child", role]
         and argv[7].isdigit() and int(argv[7]) >= 3 and argv[8] == STAGE_SHA,
         "WAVE32_EXACT_ISOLATED_NATIVE_ARGV_REQUIRED:" + role)


def verify_staged_predecessors(stage):
    trail = stage["predecessors"]
    preview = exact(PREVIEW, managed.sealed(PREVIEW, PREVIEW_SHA))
    final = exact(PREVIOUS_FINAL, managed.sealed(PREVIOUS_FINAL, PREVIOUS_FINAL_SHA))
    baseline, previous, cross = stage["baseline"], trail["fiscal140"], trail["cross096"]
    joint = managed.bound(trail["day07_month33_formal"])
    frozen, freeze = managed.source_contract()
    need(preview["status"] == "WAVE33_READONLY_PREVIEW_READY_FOR_CONTROLLER"
         and preview["predecessors"] == trail and trail["same_inode"] == stage["shared_lock"]
         and stage["scope"] == SCOPE and stage["periods"] == list(PERIOD_KEYS)
         and (stage["expected_keys"], stage["expected_samples"]) == (1005696, 5832)
         and stage["implementation"] == pin(managed.CODE) and stage["source_preflight"] == freeze
         and (baseline["official_months"], baseline["official_keys"]) == BEFORE
         and baseline["task_identity"] == managed.OWNER
         and previous["formal"] == pin(PREVIOUS_FINAL) and previous["same_inode_release"] == final["same_inode_release"]
         and previous["actual_formal_wait"] == final["post_wait"] and previous["actual_parent"] == final["native_wait"]
         and baseline["prior_formal_receipt"] == final["formal_receipt"] == pin(PREVIOUS_FORMAL)
         and trail["day07_month33_formal"]["sha256"] == JOINT_SHA
         and trail["insertion_chain_locator"] == managed.sealed(WAVE.parents[1] / "monthly/next_after_day909_month667_candidate/managed_day07_month33_candidate" / "PREDECESSORS.json", LOCATOR_SHA)
         and joint["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED" and joint["scope"] == [managed.DAY, managed.MONTH]
         and joint["counts"] == {"OTHER39_daily6_formal_axis_current": [910, 54333654],
                                 "MONTH61_formal_axis_current": [668, 19224333]}
         and joint["formal_books"] == trail["current_bookkeeping"]["books"] == baseline["fiscal_transaction_files"]
         and joint["formal_books"][managed.original_owner().GUARD.INDEX] ==
         final["formal_books"][managed.original_owner().GUARD.INDEX]
         and joint["cross_predecessor"] == cross
         and joint["same_inode_release"] == trail["latest_release"]
         and joint["native_readback"] == trail["day07_month33_actual_native"]
         and joint["native_wait"] == trail["day07_month33_actual_native_wait"]
         and joint["post_wait"] == trail["day07_month33_actual_formal_wait"]
         and joint["at"] == trail["cross_release_at"]
         and stage["known_official_appends"] == {"formal_pair": trail["day07_month33_formal"],
                                                 "exact_appends": [managed.MONTH, managed.DAY]}
         and (trail["queue"]["effective_ordinal"], trail["queue"]["prior"], trail["queue"]["task_identity"]["new"]) ==
         (54, PREVIOUS, managed.OWNER), "WAVE33_EXACT_STAGE_FISCAL140_CROSS096_JOINT910_668_REQUIRED")
    records = frozen["verified_original_inputs"]["per_month"]
    need(all(stage["calendar"][p] == {"keys": count, "keys_by_bucket": records[p]["keys_by_bucket"],
                                      "full_key_sha256": records[p]["full_key_sha256"],
                                      "decision_at": records[p]["modeled_decision_at"]}
             and stage["expected"][p]["frozen_key_sha256"] == records[p]["sample_key_sha256"]
             and stage["expected"][p]["frozen_sample_count"] == 2916 for p, count in PERIOD_KEYS.items()),
         "WAVE32_EXACT_STAGED_MONTHS_OR_FROZEN_SAMPLE_DRIFT")
    managed.retained_refs({key: value for key, value in trail.items() if key != "current_bookkeeping"})


def stage_contract():
    stage_ref = managed.sealed(managed.STAGING, STAGE_SHA)
    stage = exact(managed.STAGING, stage_ref)
    order_ref = managed.sealed(managed.ORDER, ORDER_SHA)
    launch_path = managed.BOARD / "LAUNCH.json"
    if not launch_path.is_file():
        raise Waiting("WAIT_WAVE32_ACTUAL_PARENT_LAUNCH")
    launch_ref = managed.sealed(launch_path, LAUNCH_SHA)
    launch = exact(launch_path, launch_ref)
    need(NATIVE_OWNER == "attempt-001" and managed.HOME == MANAGED / NATIVE_OWNER
         and launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["scope"] == SCOPE and launch["pid"] == PARENT_PID
         and launch["staged"] == stage_ref and launch["order"] == order_ref
         and launch["argv"] == [sys.executable, "-I", "-B", "-u", str(managed.CODE), "run", STAGE_SHA, ORDER_SHA],
         "WAVE32_EXACT_SIGNED_ATTEMPT_001_PARENT_REQUIRED")
    verify_staged_predecessors(stage)
    return stage, stage_ref, order_ref, launch_ref


def signed_readback():
    stage, stage_ref, order_ref, launch_ref = stage_contract()
    admission_path = managed.RUN / "admission.json"
    launch_path = managed.RUN / "compute.launch.json"
    identity_path = managed.RUN / "compute.identity.json"
    if not all(path.is_file() for path in (admission_path, launch_path, identity_path)):
        raise Waiting("WAIT_WAVE32_ACTUAL_COMPUTE_ADMISSION")
    admission, launch, identity = map(read, (admission_path, launch_path, identity_path))
    original_order = exact(managed.ORDER, order_ref)
    managed.runtime()["check_order"](original_order, stage, stage_ref, admitted_at=admission["at"])
    phase_argv("compute", launch["argv"])
    need((admission["pid"], identity["ppid"], launch["pid"], identity["pid"]) == (PARENT_PID, PARENT_PID, COMPUTE_PID, COMPUTE_PID)
         and admission["staged"] == stage_ref and admission["predecessors"]["controller_order_receipt"] == order_ref
         and admission["predecessors"]["queue_predecessors"] == stage["predecessors"]
         and launch["observed_process_identity"] == [identity["pid"], identity["start_identity"]]
         and (identity["inherited_lock_device"], identity["inherited_lock_inode"]) ==
         (stage["shared_lock"]["device"], stage["shared_lock"]["inode"]), "WAVE32_EXACT_ACTUAL_COMPUTE_ADMISSION_REQUIRED")
    return {"status": "WAVE33_SIGNED_ORIGINAL_PARENT_AND_COMPUTE_READ_ONLY",
            "scope": SCOPE, "stage": stage_ref, "order": order_ref, "launch": launch_ref,
            "compute_launch": pin(launch_path), "compute_identity": pin(identity_path), "admission": pin(admission_path),
            "formal_write": False, "production_lock_opened": False}


def native_custody():
    stage, stage_ref, order_ref, launch_ref = stage_contract()
    wait_path = managed.BOARD / "WAIT.json"
    if not wait_path.is_file():
        raise Waiting("WAIT_ACTUAL_WAVE33_PARENT_A_B_AND_SAME_INODE_RELEASE")
    parent = exact(wait_path, pin(wait_path))
    need(parent["pid"] == PARENT_PID and parent["launch"] == launch_ref
         and parent["source"] == "ACTUAL_PARENT_WAIT" and managed.readiness.zero(parent["native_exit"]),
         "WAVE32_ACTUAL_PARENT_FAILED_PRESERVE")
    required = [managed.HOME / "VERIFICATION.json", managed.BOARD / "NATIVE_TERMINAL_READBACK.json",
                managed.BOARD / "SAME_INODE_RELEASE.json"]
    required += [managed.RUN / name for name in ("compute.exit.json", "check.exit.json", "independent_comparison.json",
                                                "publication_baseline.json")]
    if not all(path.is_file() for path in required):
        raise Waiting("WAIT_WAVE33_NATIVE_TERMINAL_AND_ACTUAL_SAME_INODE_RELEASE")
    observed = base_native_custody()
    proof = exact(managed.HOME / "VERIFICATION.json", observed["verification"])
    terminal = exact(managed.BOARD / "NATIVE_TERMINAL_READBACK.json", observed["native_readback"])
    donor_stage = managed.bound(managed.sealed(managed.DONOR_STAGE, managed.DONOR_STAGE_SHA))
    need(observed["stage"] == stage_ref and observed["order"] == order_ref
         and proof["task_identity"] == managed.OWNER
         and proof["strict_publication_PIT_verified"] is proof["all_keys_independent_arithmetic"] is False
         and stage["prepared_manifest"] == donor_stage["prepared_manifest"] and len(stage["prepared_manifest"]) == 709
         and terminal["native"]["compute"]["pid"] == COMPUTE_PID,
         "WAVE32_EXACT_PREPARED_SCOPE_OR_REAL_COMPUTE_CHANGED")
    for role, row in terminal["native"].items():
        phase_launch = exact(managed.RUN / (role + ".launch.json"), row["launch"])
        phase_wait = exact(managed.RUN / (role + ".exit.json"), row["wait"])
        phase_argv(role, phase_launch["argv"])
        need(phase_launch["argv"] == phase_wait["argv"], "WAVE32_PHASE_LAUNCH_WAIT_ARGV_CHANGED:" + role)
    verify_commit_layout(stage, proof, managed.OUT)
    return observed


@cache
def previous_engine():
    final_ref = managed.sealed(PREVIOUS_FINAL, PREVIOUS_FINAL_SHA)
    final = exact(PREVIOUS_FINAL, final_ref)
    formal = exact(PREVIOUS_FORMAL, final["formal_receipt"])
    with isolate_prior_modules():
        sys.modules["managed"] = older.managed
        proofset = older.checked_review()
        proof = proofset[3]
        board = Path(final["post_wait"]["path"]).parent
        need(board.parent == PREVIOUS_HOME and board.name in {"post-001", "post-002"},
             "WAVE32_ORIGINAL_WAVE32_FORMAL_PARENT_REQUIRED")
        wait_ref, waited = older.checked_post_wait(board, older.post_command(*proofset[:2]), proofset)
        prior = older.engine()
        terminal = prior["terminal"]()
    need(final["status"] == "WAVE32_FISCAL140_READBACK" and final["scope"] == PREVIOUS
         and formal["status"] == "PASS_FISCAL_202107_202108_OFFICIAL" and formal["added"] == [PREVIOUS]
         and (formal["official_months"], formal["official_keys"]) == BEFORE and formal["repeat_added"] == 0
         and terminal["scope"] == PREVIOUS and terminal["production_verification"] == proof["verification"]
         and terminal["parent_actual_wait"] == proof["wait"] and terminal["keys"] == 980262
         and final["native_wait"] == proof["wait"] and final["native_readback"] == proof["native_readback"]
         and final["same_inode_release"] == proof["release"] and final["post_wait"] == wait_ref
         and managed.readiness.zero(waited["exit"]), "WAVE32_ORIGINAL_WAVE32_PRIOR_CUSTODY_DRIFT")
    return prior, proof


@cache
def source_engine():
    with isolate_prior_modules():
        sys.modules["managed"] = older.managed
        return older.source_engine()


def adapted_source(origin):
    source = older.adapted_source(origin)
    left = '               "prior_release": stage["predecessors"]["fiscal138"]["same_inode_release"],'
    right = '               "native_final_readback": gate["native_readback"],'
    need(source.count(left) == source.count(right) == 1 and source.index(left) < source.index(right),
         "WAVE32_PROVEN_TEMPLATE_CUSTODY_BINDING_CHANGED")
    source = source[:source.index(left)] + '''               "prior_release": stage["predecessors"]["fiscal140"]["same_inode_release"],
               "wave32_final": stage["predecessors"]["fiscal140"]["formal"],
               "wave32_actual_post": stage["predecessors"]["fiscal140"]["actual_formal_wait"],
               "cross26_final": stage["predecessors"]["cross096"]["native_terminal"],
               "cross26_exclusive_release": stage["predecessors"]["cross096"]["same_inode_release"],
               "cross26_independent": stage["predecessors"]["cross096"]["independent_readback"],
               "daily_month_formal": stage["predecessors"]["day07_month33_formal"],
               "daily_month_actual_post": stage["predecessors"]["day07_month33_actual_formal_wait"],
               "daily_month_same_inode": stage["predecessors"]["latest_release"],
               "daily_month_actual_native": stage["predecessors"]["day07_month33_actual_native"],
               "predecessor_locator": stage["predecessors"]["insertion_chain_locator"],
''' + source[source.index(right):]
    prior_delta = 'event["added_keys"] == 951_264'
    need(source.count(prior_delta) == 1
         and source.count('len(compute["argv"]) == 9 and compute["argv"][7].isdigit()') == 1,
         "WAVE32_PROVEN_ISOLATED_ARGV_OR_FISCAL_DELTA_SOURCE_CHANGED")
    return (source.replace(prior_delta, 'event["added_keys"] == 980_262')
            .replace("202107_202108", "202109_202110").replace("WAVE32_", "WAVE33_")
            .replace("FISCAL_138_MONTH_BASELINE_MOVED", "FISCAL_140_MONTH_BASELINE_MOVED"))


@cache
def engine():
    observed = native_custody()
    prior, prior_proof = previous_engine()
    source = source_engine()
    facade = SimpleNamespace(**managed.runtime())
    facade.ISSUER, facade.previous = OWNER, SimpleNamespace(SCOPE=PREVIOUS)
    need(facade.HOME == managed.HOME == MANAGED / "attempt-001", "WAVE32_EXACT_NATIVE_OWNER_REQUIRED")
    context = dict(__file__=str(DRIVER), __name__="_wave33_original_three_book_engine",
                   settings=(HERE, managed.HOME, facade), previous_adoption=source.accepted_engine,
                   PREVIOUS=PREVIOUS, original_prior_receipts=prior["PRIOR"], OLD_FORMAL=PREVIOUS_FORMAL,
                   previous_accepted_adapter=lambda: prior["adapter_for"](prior_proof["verification"]),
                   BEFORE=BEFORE, AFTER=AFTER, PERIOD_KEYS=PERIOD_KEYS, FROZEN_SAMPLES=SAMPLES,
                   gate=observed, bound=managed.bound)
    exec(compile(adapted_source(source), str(DRIVER), "exec"), context)
    input_evidence, terminal, review = (context[key] for key in ("input_evidence", "terminal", "review"))

    @cache
    def actual_inputs():
        stage, admission, launch, phase, refs = input_evidence()
        verify_staged_predecessors(stage)
        need(refs["prior_formal"] == pin(PREVIOUS_FORMAL)
             and refs["prior_terminal"] == read(PREVIOUS_FORMAL)["actual_native_terminal"],
             "WAVE32_ACTUAL_FORMAL_PREDECESSOR_DRIFT")
        return stage, admission, launch, phase, refs | {"accepted_wave32_adoption_driver": pin(PREVIOUS_CODE),
                                                         "managed_actual_preview": pin(PREVIEW)}

    @cache
    def actual_terminal():
        value = terminal()
        receipt = exact(managed.BOARD / "NATIVE_TERMINAL_READBACK.json", observed["native_readback"])
        common = {key: item for key, item in value.items() if key not in {"original_launch", "publication_baseline"}}
        need(receipt == common | {"order": observed["order"], "staging": observed["stage"], "wave31_scope": SCOPE},
             "WAVE32_ORIGINAL_NATIVE_TERMINAL_REPLAY_DRIFT")
        return value

    def independent_review():
        actual_terminal()
        state = context["read_baseline"](context["load_context"]()["base"])
        snapshot = context["FIXTURE"] / "admission-baseline/control"
        if not snapshot.exists():
            context["copy_to"](snapshot.parent, state["raw"])
        need(context["raw_book"](snapshot) == state["raw"], "WAVE32_PRIVATE_ADMISSION_BASELINE_DRIFT")
        return review()

    context.update(input_evidence=actual_inputs, terminal=actual_terminal, review=independent_review)
    return context


for name in ("post_command", "checked_review", "review_once", "checked_post_wait", "require_actual_post",
             "ledger_readback", "final_readback", "start_post"):
    globals()[name] = reuse(getattr(older, name))
original_main = reuse(older.original_main)


def main(argv):
    need(sys.flags.dont_write_bytecode and __debug__ and argv and argv[0] == NATIVE_OWNER,
         "WAVE32_EXPLICIT_ONLY_ATTEMPT_001_REQUIRED")
    if argv[1:] == ["signed-readback"]:
        return signed_readback(), 0
    if argv[1:] == ["plan"]:
        native_custody()
        if not (HERE / "REVIEW_PROCESS_WAIT.json").is_file():
            raise Waiting("WAIT_WAVE32_REAL_INDEPENDENT_REVIEW")
        binding, review, _, proof = checked_review()
        return {"status": "WAVE33_READ_ONLY_PLAN_READY_FOR_CONTROLLER_POST", "scope": SCOPE,
                "binding": binding, "review": review, "native": proof["native_readback"],
                "controller_argv": [sys.executable, "-B", str(DRIVER), NATIVE_OWNER, "post-once",
                                    binding["sha256"], review["sha256"]],
                "before": BEFORE, "after": AFTER, "formal_write": False}, 0
    return original_main(argv)


if __name__ == "__main__":
    try:
        result, rc = main(sys.argv[1:])
    except Waiting as issue:
        result, rc = {"status": "WAVE33_ADOPTION_WAITING_FOR_ACTUAL_EVIDENCE", "scope": SCOPE,
                      "reason": str(issue), "formal_write": False, "production_lock_opened": False}, 75
    except (AssertionError, KeyError, OSError, RuntimeError, ValueError, TypeError, IndexError, subprocess.SubprocessError) as issue:
        result, rc = {"status": "WAVE33_ADOPTION_REFUSED_PRESERVE", "scope": SCOPE, "reason": str(issue), "formal_write": False}, 2
    print(json.dumps(result, ensure_ascii=False))
    raise SystemExit(rc)

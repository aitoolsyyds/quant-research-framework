"""Independently review original D111 task 56 native evidence and reuse the proven fiscal journal."""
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
MANAGED_SHA = "0dc9ced80cb2539e76b4f6fa1d95b084f971b8cab8835043d34dec3abb09c062"
CHAIN_READBACK = HERE / "ACTUAL_PREDECESSORS_001.json"
CHAIN_SHA = "545c40017719df7d1df0caf100ff059b8217092161dfe6f07224c42bc3af935f"
STAGE_SHA = "4ca7723221fd739f8ad11761850f24eaee9cfbaee4bf411f5c32db020d0ed333"
ORDER_SHA = "88c5d5bc29354496e7dfbece943dd41e37d79548bbd863c21c0dc9c553c7b9d6"
LAUNCH_SHA = "05c2859fea246c4b4d5b33f202c758a6f859611bc3378035b828f92fd19ad7f6"
PREVIOUS_HOME = WAVE.with_name("after_fiscal142_next_frozen_candidate") / "adoption_candidate"
PREVIOUS_CODE = PREVIOUS_HOME / "adopt.py"
PREVIOUS_CODE_SHA = "7c5670b7de6bbc1e7332640124e6697966055785e2fab8fe7d0fbb7d4154e8d4"
PREVIOUS_FINAL, PREVIOUS_FORMAL = PREVIOUS_HOME / "FINAL_READBACK.json", PREVIOUS_HOME / "FORMAL_ACCEPTANCE.json"
PREVIOUS_FINAL_SHA = "934359481765a3fc37c068ca861039e96942352adf6ae6831f4098cc8a3ae8fc"
JOINT_SHA = "a3006fa8225ae6835196c19fab305f9d18df5534c5a6718c1c5140b646ad953e"
LOCATOR_SHA = "31a1c9fe12c4ed96892770c2cb9e23145b439658f54e298e19f04afac9982780"
COMPUTE_PID, PARENT_PID = 31394, 31366
RESULT_NAME = "PASS_FISCAL_202201_202202_OFFICIAL"
REVIEW_NAME = "PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE35_EVIDENCE"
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


managed = load("managed", MANAGED / "managed_v2.py", MANAGED_SHA)
need, read, pin, exact = managed.need, managed.P.read, managed.P.pin, managed.P.exact
with isolate_prior_modules():
    older = load("_wave35_actual_wave34_adoption", PREVIOUS_CODE, PREVIOUS_CODE_SHA)
SCOPE, PERIOD_KEYS, SAMPLES = managed.SCOPE, managed.EXPECTED, managed.SAMPLES
BEFORE, AFTER = managed.BASELINE, (146, 57_716_226)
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
            return (value.replace("WAVE34_FISCAL144", "WAVE35_FISCAL146").replace("WAVE34_", "WAVE35_")
                    .replace("ATTEMPT_003_REQUIRED", "ATTEMPT_001_REQUIRED"))
        return value
    clone = FunctionType(rename(fn.__code__), globals(), fn.__name__, fn.__defaults__, fn.__closure__)
    clone.__kwdefaults__ = fn.__kwdefaults__
    return clone


# The original Wave34 managed receipt keeps the proven supervisor's wave31_scope field.
base_native_custody = reuse(older.base_native_custody)
verify_commit_layout = reuse(older.verify_commit_layout)


def phase_argv(role, argv):
    need(role in ("compute", "check") and len(argv) == 9
         and argv[:7] == [sys.executable, "-I", "-B", "-u", str(managed.CODE), "child", role]
         and argv[7].isdigit() and int(argv[7]) >= 3 and argv[8] == STAGE_SHA,
         "WAVE32_EXACT_ISOLATED_NATIVE_ARGV_REQUIRED:" + role)


def verify_staged_predecessors(stage):
    trail = stage["predecessors"]
    chain = exact(CHAIN_READBACK, managed.sealed(CHAIN_READBACK, CHAIN_SHA))
    final = exact(PREVIOUS_FINAL, managed.sealed(PREVIOUS_FINAL, PREVIOUS_FINAL_SHA))
    baseline, previous, cross = stage["baseline"], trail["fiscal144"], trail["cross128"]
    joint = managed.bound(trail["day10_month43_formal"])
    frozen, freeze = managed.source_contract()
    need(chain["status"] == "ACTUAL_SELECTED_FISCAL144_CROSS128_JOINT912_670_VERIFIED"
         and managed.stage_custody(chain) == trail and trail["same_inode"] == stage["shared_lock"]
         and stage["scope"] == SCOPE and stage["periods"] == list(PERIOD_KEYS)
         and (stage["expected_keys"], stage["expected_samples"]) == (1056726, 5832)
         and stage["implementation"] == pin(managed.CODE) and stage["source_preflight"] == freeze
         and (baseline["official_months"], baseline["official_keys"]) == BEFORE
         and baseline["task_identity"] == managed.OWNER
         and previous["formal"] == pin(PREVIOUS_FINAL) and previous["same_inode_release"] == final["same_inode_release"]
         and previous["actual_formal_wait"] == final["post_wait"] and previous["actual_parent"] == final["native_wait"]
         and baseline["prior_formal_receipt"] == final["formal_receipt"] == pin(PREVIOUS_FORMAL)
         and trail["day10_month43_formal"]["sha256"] == JOINT_SHA
         and trail["insertion_chain_locator"] == managed.sealed(WAVE.parents[1] / "monthly/after_day911_month669_cross128_candidate/managed_candidate" / "PREDECESSORS.json", LOCATOR_SHA)
         and joint["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED" and joint["scope"] == [managed.DAY, managed.MONTH]
         and joint["counts"] == {"OTHER39_daily6_formal_axis_current": [912, 54457836],
                                 "MONTH61_formal_axis_current": [670, 19277952]}
         and joint["formal_books"] == trail["current_bookkeeping"]["books"] == baseline["fiscal_transaction_files"]
         and joint["formal_books"][managed.original_owner().GUARD.INDEX] ==
         final["formal_books"][managed.original_owner().GUARD.INDEX]
         and joint["cross_predecessor"] == cross
         and joint["same_inode_release"] == trail["latest_release"]
         and joint["native_readback"] == trail["day10_month43_actual_native"]
         and joint["native_wait"] == trail["day10_month43_actual_native_wait"]
         and joint["post_wait"] == trail["day10_month43_actual_formal_wait"]
         and joint["at"] == trail["cross_release_at"]
         and stage["known_official_appends"] == {"formal_pair": trail["day10_month43_formal"],
                                                 "exact_appends": [managed.MONTH, managed.DAY]}
         and (trail["queue"]["ordinal"], trail["queue"]["prior"], trail["queue"]["task_identity"]["new"]) ==
         (56, PREVIOUS, managed.OWNER), "WAVE35_EXACT_STAGE_FISCAL144_CROSS128_JOINT912_670_REQUIRED")
    records = frozen["verified_original_inputs"]["per_month"]
    need(all(stage["calendar"][p] == {"keys": count, "keys_by_bucket": records[p]["keys_by_bucket"],
                                      "full_key_sha256": records[p]["full_key_sha256"],
                                      "decision_at": records[p]["modeled_decision_at"]}
             and stage["expected"][p]["year"] == 2022
             and stage["expected"][p]["ready"] == frozen["verified_original_inputs"]["B_annual_2022"]
             and stage["expected"][p]["expected_rows"] == records[p]["expected_rows_ref_metadata_only"]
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
    return {"status": "WAVE35_SIGNED_ORIGINAL_PARENT_AND_COMPUTE_READ_ONLY",
            "scope": SCOPE, "stage": stage_ref, "order": order_ref, "launch": launch_ref,
            "compute_launch": pin(launch_path), "compute_identity": pin(identity_path), "admission": pin(admission_path),
            "formal_write": False, "production_lock_opened": False}


def native_custody():
    stage, stage_ref, order_ref, launch_ref = stage_contract()
    wait_path = managed.BOARD / "WAIT.json"
    if not wait_path.is_file():
        raise Waiting("WAIT_ACTUAL_WAVE35_PARENT_A_B_AND_SAME_INODE_RELEASE")
    parent = exact(wait_path, pin(wait_path))
    need(parent["pid"] == PARENT_PID and parent["launch"] == launch_ref
         and parent["source"] == "ACTUAL_PARENT_WAIT" and managed.readiness.zero(parent["native_exit"]),
         "WAVE32_ACTUAL_PARENT_FAILED_PRESERVE")
    required = [managed.HOME / "VERIFICATION.json", managed.BOARD / "NATIVE_TERMINAL_READBACK.json",
                managed.BOARD / "SAME_INODE_RELEASE.json"]
    required += [managed.RUN / name for name in ("compute.exit.json", "check.exit.json", "independent_comparison.json",
                                                "publication_baseline.json")]
    if not all(path.is_file() for path in required):
        raise Waiting("WAIT_WAVE35_NATIVE_TERMINAL_AND_ACTUAL_SAME_INODE_RELEASE")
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
    need(final["status"] == "WAVE34_FISCAL144_READBACK" and final["scope"] == PREVIOUS
         and formal["status"] == "PASS_FISCAL_202111_202112_OFFICIAL" and formal["added"] == [PREVIOUS]
         and (formal["official_months"], formal["official_keys"]) == BEFORE and formal["repeat_added"] == 0
         and terminal["scope"] == PREVIOUS and terminal["production_verification"] == proof["verification"]
         and terminal["parent_actual_wait"] == proof["wait"] and terminal["keys"] == 1029672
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
    left = '               "prior_release": stage["predecessors"]["fiscal142"]["same_inode_release"],'
    right = '               "native_final_readback": gate["native_readback"],'
    need(source.count(left) == source.count(right) == 1 and source.index(left) < source.index(right),
         "WAVE32_PROVEN_TEMPLATE_CUSTODY_BINDING_CHANGED")
    source = source[:source.index(left)] + '''               "prior_release": stage["predecessors"]["fiscal144"]["same_inode_release"],
               "wave34_final": stage["predecessors"]["fiscal144"]["formal"],
               "wave34_actual_post": stage["predecessors"]["fiscal144"]["actual_formal_wait"],
               "cross26_final": stage["predecessors"]["cross128"]["native_terminal"],
               "cross26_exclusive_release": stage["predecessors"]["cross128"]["same_inode_release"],
               "cross26_independent": stage["predecessors"]["cross128"]["independent_readback"],
               "daily_month_formal": stage["predecessors"]["day10_month43_formal"],
               "daily_month_actual_post": stage["predecessors"]["day10_month43_actual_formal_wait"],
               "daily_month_same_inode": stage["predecessors"]["latest_release"],
               "daily_month_actual_native": stage["predecessors"]["day10_month43_actual_native"],
               "predecessor_locator": stage["predecessors"]["insertion_chain_locator"],
''' + source[source.index(right):]
    prior_delta = 'event["added_keys"] == 1_005_696'
    need(source.count(prior_delta) == 1
         and source.count('len(compute["argv"]) == 9 and compute["argv"][7].isdigit()') == 1,
         "WAVE32_PROVEN_ISOLATED_ARGV_OR_FISCAL_DELTA_SOURCE_CHANGED")
    return (source.replace(prior_delta, 'event["added_keys"] == 1_029_672')
            .replace("202111_202112", "202201_202202").replace("WAVE34_", "WAVE35_")
            .replace("FISCAL_142_MONTH_BASELINE_MOVED", "FISCAL_144_MONTH_BASELINE_MOVED"))


@cache
def engine():
    observed = native_custody()
    prior, prior_proof = previous_engine()
    source = source_engine()
    facade = SimpleNamespace(**managed.runtime())
    facade.ISSUER, facade.previous = OWNER, SimpleNamespace(SCOPE=PREVIOUS)
    need(facade.HOME == managed.HOME == MANAGED / "attempt-001", "WAVE32_EXACT_NATIVE_OWNER_REQUIRED")
    context = dict(__file__=str(DRIVER), __name__="_wave35_original_three_book_engine",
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
        return stage, admission, launch, phase, refs | {"accepted_wave34_adoption_driver": pin(PREVIOUS_CODE),
                                                         "managed_actual_predecessors": pin(CHAIN_READBACK)}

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
        return {"status": "WAVE35_READ_ONLY_PLAN_READY_FOR_CONTROLLER_POST", "scope": SCOPE,
                "binding": binding, "review": review, "native": proof["native_readback"],
                "controller_argv": [sys.executable, "-B", str(DRIVER), NATIVE_OWNER, "post-once",
                                    binding["sha256"], review["sha256"]],
                "before": BEFORE, "after": AFTER, "formal_write": False}, 0
    return original_main(argv)


if __name__ == "__main__":
    try:
        result, rc = main(sys.argv[1:])
    except Waiting as issue:
        result, rc = {"status": "WAVE35_ADOPTION_WAITING_FOR_ACTUAL_EVIDENCE", "scope": SCOPE,
                      "reason": str(issue), "formal_write": False, "production_lock_opened": False}, 75
    except (AssertionError, KeyError, OSError, RuntimeError, ValueError, TypeError, IndexError, subprocess.SubprocessError) as issue:
        result, rc = {"status": "WAVE35_ADOPTION_REFUSED_PRESERVE", "scope": SCOPE, "reason": str(issue), "formal_write": False}, 2
    print(json.dumps(result, ensure_ascii=False))
    raise SystemExit(rc)

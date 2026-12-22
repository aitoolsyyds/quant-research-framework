"""Bind the accepted fiscal writer and independent review to the signed Wave31 retry003."""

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


sys.dont_write_bytecode = True
DRIVER = Path(__file__).resolve()
HERE, WAVE = DRIVER.parent, DRIVER.parents[1]
MANAGED = WAVE / "managed_retry003"
MANAGED_SHA = "be20626116ea90efc8f68072f6ccbefc736d0f753b6226251c06f7c7525a91ee"
PREVIEW_SHA = "c5c51f00997bc45b62f74fac3448714b301f1f539ff2547895d3585b6b2d9045"
STAGE_SHA = "57aed694dda52756f65b2ca7a053dc7da53ba37b2d55f0231343d5caf80dbf02"
ORDER_SHA = "718f1b5335e86e28dde6d8837544870098fa2056c1850152d3d696bc0ae01c01"
LAUNCH_SHA = "b82c7f4852d2de6eed5e3f97d7da759dbfb00c9a6dbe50cb05c60362f92ed2c4"
PREVIOUS_HOME = WAVE.with_name("wave30_202103_202104_readonly_candidate") / "adoption_candidate"
PREVIOUS_CODE = PREVIOUS_HOME / "adopt.py"
PREVIOUS_CODE_SHA = "81e3c295ae2d92edd5e09f2922ca0271342992e102f5aea3e5628332104b529e"
PREVIOUS_FINAL, PREVIOUS_FORMAL = PREVIOUS_HOME / "FINAL_READBACK.json", PREVIOUS_HOME / "FORMAL_ACCEPTANCE.json"
PREVIOUS_FINAL_SHA = "645f1ecea777262b47e29b5821170cda88153013495c3c543282c58ea2f785bc"
RESULT_NAME = "PASS_FISCAL_202105_202106_OFFICIAL"
REVIEW_NAME = "PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE31_EVIDENCE"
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
        raise ValueError("WAVE31_PINNED_ADOPTION_OR_MANAGED_SOURCE_DRIFT:" + str(path))
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


managed = load("managed", MANAGED / "managed.py", MANAGED_SHA)
need, read, pin, exact = managed.need, managed.P.read, managed.P.pin, managed.P.exact
with isolate_prior_modules():
    older = load("_wave31_actual_wave30_adoption", PREVIOUS_CODE, PREVIOUS_CODE_SHA)
SCOPE, PERIOD_KEYS, SAMPLES = managed.SCOPE, managed.EXPECTED, managed.SAMPLES
BEFORE, AFTER = managed.BASELINE, (138, 53_643_870)
PREVIOUS, OWNER, NATIVE_OWNER = managed.PREVIOUS, older.OWNER, managed.HOME.name
LOCK = managed.staged_source.LOCK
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
            return (value.replace("WAVE30_FISCAL136", "WAVE31_FISCAL138").replace("WAVE30_", "WAVE31_")
                    .replace("wave30_scope", "wave31_scope").replace("ATTEMPT_001_REQUIRED", "ATTEMPT_003_REQUIRED"))
        return value
    clone = FunctionType(rename(fn.__code__), globals(), fn.__name__, fn.__defaults__, fn.__closure__)
    clone.__kwdefaults__ = fn.__kwdefaults__
    return clone


base_native_custody = reuse(older.base_native_custody)
verify_commit_layout = reuse(older.verify_commit_layout)


def stage_contract():
    stage_ref = managed.sealed(managed.STAGING, STAGE_SHA)
    stage = exact(managed.STAGING, stage_ref)
    order_ref = managed.sealed(managed.ORDER, ORDER_SHA)
    launch_ref = managed.sealed(managed.BOARD / "LAUNCH.json", LAUNCH_SHA)
    launch = exact(managed.BOARD / "LAUNCH.json", launch_ref)
    need(NATIVE_OWNER == "attempt-003" and managed.HOME == MANAGED / NATIVE_OWNER
         and launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["scope"] == SCOPE and launch["pid"] == 75103
         and launch["staged"] == stage_ref and launch["order"] == order_ref
         and launch["argv"] == [sys.executable, "-I", "-B", "-u", str(managed.CODE), "run", STAGE_SHA, ORDER_SHA],
         "WAVE31_EXACT_SIGNED_RETRY003_LAUNCH_REQUIRED")
    verify_staged_predecessors(stage)
    return stage, stage_ref, order_ref, launch_ref


def verify_staged_predecessors(stage):
    trail = stage["predecessors"]
    preview_ref = managed.sealed(MANAGED / "ACTUAL_RECOVERY_PREVIEW.json", PREVIEW_SHA)
    preview = exact(MANAGED / "ACTUAL_RECOVERY_PREVIEW.json", preview_ref)
    fiscal_final = exact(PREVIOUS_FINAL, managed.sealed(PREVIOUS_FINAL, PREVIOUS_FINAL_SHA))
    joint = managed.bound(trail["day05_month29_formal"])
    cross = managed.bound(trail["cross064"]["terminal"])
    need(preview["status"] == "WAVE31_READ_ONLY_SELECTED_PREDECESSORS_VERIFIED"
         and preview["predecessors"] == trail and trail["same_inode"] == stage["shared_lock"]
         and stage["scope"] == SCOPE and stage["periods"] == list(PERIOD_KEYS)
         and (stage["expected_keys"], stage["expected_samples"]) == (951264, 5832)
         and stage["implementation"] == pin(managed.CODE) and stage["source_preflight"]["sha256"] == managed.FROZEN_SHA
         and (stage["baseline"]["official_months"], stage["baseline"]["official_keys"]) == BEFORE
         and trail["fiscal136"]["final"] == pin(PREVIOUS_FINAL) and trail["fiscal136"]["release"] == fiscal_final["same_inode_release"]
         and stage["baseline"]["prior_formal_receipt"] == fiscal_final["formal_receipt"] == pin(PREVIOUS_FORMAL)
         and joint["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED" and joint["scope"] == [managed.DAY, managed.MONTH]
         and joint["counts"] == {"OTHER39_daily6_formal_axis_current": [908, 54214608],
                                 "MONTH61_formal_axis_current": [666, 19173093]}
         and joint["formal_books"] == trail["current_bookkeeping"]["books"] == stage["baseline"]["fiscal_transaction_files"]
         and joint["formal_books"][managed.original_owner().GUARD.INDEX] ==
         fiscal_final["formal_books"][managed.original_owner().GUARD.INDEX]
         and joint["cross_predecessor"]["terminal"] == trail["cross064"]["terminal"]
         and cross["same_inode_release"] == joint["cross_predecessor"]["release"] == trail["cross064"]["release"]
         and joint["same_inode_release"] == trail["latest_release"]
         and trail["retry003_failed_predecessor"]["witness"] == managed.sealed(managed.RETRY002_FAILED, managed.RETRY002_FAILED_SHA)
         and trail["retry003_failed_predecessor"]["observed_released_at"] == trail["cross_release_at"]
         and stage["known_official_appends"] == {"formal_pair": trail["day05_month29_formal"],
                                                 "exact_appends": [managed.MONTH, managed.DAY]}
         and (trail["queue"]["ordinal"], trail["queue"]["prior"], trail["queue"]["task_identity"]["new"]) ==
         (52, PREVIOUS, managed.OWNER), "WAVE31_EXACT_RETRY003_STAGE_AND_136_908_666_PREDECESSORS_REQUIRED")
    managed.retained_refs({key: value for key, value in trail.items() if key != "current_bookkeeping"})


def native_custody():
    stage, stage_ref, order_ref, launch_ref = stage_contract()
    wait_path = managed.BOARD / "WAIT.json"
    if not wait_path.is_file():
        raise Waiting("WAIT_ACTUAL_RETRY003_PARENT_A_B_AND_SAME_INODE_RELEASE")
    parent = exact(wait_path, pin(wait_path))
    need(parent["pid"] == 75103 and parent["launch"] == launch_ref
         and parent["source"] == "ACTUAL_PARENT_WAIT" and managed.readiness.zero(parent["native_exit"]),
         "WAVE31_RETRY003_FAILED_PARENT_PRESERVE")
    required = [managed.HOME / "VERIFICATION.json", managed.BOARD / "NATIVE_TERMINAL_READBACK.json",
                managed.BOARD / "SAME_INODE_RELEASE.json"]
    required += [managed.RUN / name for name in ("compute.exit.json", "check.exit.json", "independent_comparison.json",
                                                "publication_baseline.json")]
    if not all(path.is_file() for path in required):
        raise Waiting("WAIT_RETRY003_NATIVE_TERMINAL_AND_ACTUAL_SAME_INODE_RELEASE")
    observed = base_native_custody()
    proof = exact(managed.HOME / "VERIFICATION.json", observed["verification"])
    terminal = exact(managed.BOARD / "NATIVE_TERMINAL_READBACK.json", observed["native_readback"])
    frozen, freeze = managed.source_contract()
    records = frozen["native_metadata"]["per_month"]
    need(observed["stage"] == stage_ref and observed["order"] == order_ref and
         stage["source_preflight"] == freeze and proof["task_identity"] == managed.OWNER
         and proof["strict_publication_PIT_verified"] is proof["all_keys_independent_arithmetic"] is False
         and stage["prepared_manifest"] == managed.bound(managed.sealed(
             managed.W30 / "attempt-001/STAGING.json", managed.W30_STAGE_SHA))["prepared_manifest"]
         and len(stage["prepared_manifest"]) == 709
         and all(stage["calendar"][p]["keys_by_bucket"] == records[p]["keys_by_bucket"]
                 and stage["calendar"][p]["full_key_sha256"] == records[p]["full_key_sha256"]
                 and stage["expected"][p]["frozen_key_sha256"] == records[p]["sample_key_sha256"]
                 and stage["expected"][p]["frozen_sample_count"] == 2916 for p in PERIOD_KEYS)
         and terminal["native"]["compute"]["pid"] == 75129,
         "WAVE31_RETRY003_FROZEN_MONTHS_OR_ORIGINAL_COMPUTE_CHANGED")
    for phase, row in terminal["native"].items():
        phase_launch = exact(managed.RUN / (phase + ".launch.json"), row["launch"])
        phase_wait = exact(managed.RUN / (phase + ".exit.json"), row["wait"])
        argv = phase_launch["argv"]
        need(argv[:7] == [sys.executable, "-I", "-B", "-u", str(managed.CODE), "child", phase]
             and len(argv) == 9 and argv[7].isdigit() and argv[8] == STAGE_SHA
             and argv == phase_wait["argv"], "WAVE31_RETRY003_NATIVE_ISOLATED_ARGV_REQUIRED:" + phase)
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
             "WAVE31_ORIGINAL_WAVE30_FORMAL_PARENT_REQUIRED")
        wait_ref, waited = older.checked_post_wait(board, older.post_command(*proofset[:2]), proofset)
        prior = older.engine()
        old = prior["terminal"]()
    need(final["status"] == "WAVE30_FISCAL136_READBACK" and final["scope"] == PREVIOUS
         and formal["status"] == "PASS_FISCAL_202103_202104_OFFICIAL" and formal["added"] == [PREVIOUS]
         and (formal["official_months"], formal["official_keys"]) == BEFORE and formal["repeat_added"] == 0
         and old["scope"] == PREVIOUS and old["production_verification"] == proof["verification"]
         and old["parent_actual_wait"] == proof["wait"] and old["keys"] == 910116
         and final["native_wait"] == proof["wait"] and final["native_readback"] == proof["native_readback"]
         and final["same_inode_release"] == proof["release"] and final["post_wait"] == wait_ref
         and managed.readiness.zero(waited["exit"]), "WAVE31_ORIGINAL_WAVE30_PRIOR_CUSTODY_DRIFT")
    return prior, proof


@cache
def source_engine():
    with isolate_prior_modules():
        sys.modules["managed"] = older.managed
        return older.source_engine()


def adapted_source(origin):
    source = older.adapted_source(origin)
    left = '               "prior_release": stage["predecessors"]["fiscal134"]["release"],'
    right = '               "native_final_readback": gate["native_readback"],'
    need(source.count(left) == source.count(right) == 1, "WAVE31_ORIGINAL_WAVE30_TEMPLATE_BINDING_SITE_REQUIRED")
    source = source[:source.index(left)] + '''               "prior_release": stage["predecessors"]["fiscal136"]["release"],
               "wave30_final": stage["predecessors"]["fiscal136"]["final"],
               "wave30_actual_post": bound(stage["predecessors"]["fiscal136"]["final"])["post_wait"],
               "cross26_final": stage["predecessors"]["cross064"]["terminal"],
               "cross26_exclusive_release": stage["predecessors"]["cross064"]["release"],
               "daily_month_formal": stage["predecessors"]["day05_month29_formal"],
               "daily_month_actual_post": stage["predecessors"]["day05_month29_formal_wait"],
               "daily_month_same_inode": stage["predecessors"]["latest_release"],
               "retry002_failed_release": stage["predecessors"]["retry003_failed_predecessor"]["witness"],
''' + source[source.index(right):]
    edits = [('event["added_keys"] == 861_516', 'event["added_keys"] == 910_116'),
             ('[str(A.PYTHON), "-B", "-u", str(w.CODE), "run",', '[str(A.PYTHON), "-I", "-B", "-u", str(w.CODE), "run",'),
             ('[str(A.PYTHON), "-B", "-u", str(w.CODE), "child",', '[str(A.PYTHON), "-I", "-B", "-u", str(w.CODE), "child",'),
             ('len(compute["argv"]) == 8 and compute["argv"][6].isdigit() and int(compute["argv"][6]) >= 3',
              'len(compute["argv"]) == 9 and compute["argv"][7].isdigit() and int(compute["argv"][7]) >= 3'),
             ('compute["argv"][6], STAGE_SHA]', 'compute["argv"][7], STAGE_SHA]')]
    for old, new in edits:
        need(source.count(old) == 1, "WAVE31_EXACT_TEMPLATE_REBINDING_SITE_REQUIRED:" + old)
        source = source.replace(old, new)
    return (source.replace("202103_202104", "202105_202106").replace("WAVE30_", "WAVE31_")
            .replace("FISCAL_134_MONTH_BASELINE_MOVED", "FISCAL_136_MONTH_BASELINE_MOVED"))


@cache
def engine():
    observed = native_custody()
    prior, prior_proof = previous_engine()
    source = source_engine()
    facade = SimpleNamespace(**managed.runtime())
    facade.ISSUER, facade.previous = OWNER, SimpleNamespace(SCOPE=PREVIOUS)
    need(facade.HOME == managed.HOME == MANAGED / "attempt-003", "WAVE31_EXACT_NATIVE_OWNER_REQUIRED")
    context = dict(__file__=str(DRIVER), __name__="_wave31_original_three_book_engine",
        settings=(HERE, managed.HOME, facade), previous_adoption=source.accepted_engine,
        PREVIOUS=PREVIOUS, original_prior_receipts=prior["PRIOR"], OLD_FORMAL=PREVIOUS_FORMAL,
        previous_accepted_adapter=lambda: prior["adapter_for"](prior_proof["verification"]),
        BEFORE=BEFORE, AFTER=AFTER, PERIOD_KEYS=PERIOD_KEYS, FROZEN_SAMPLES=SAMPLES, gate=observed, bound=managed.bound)
    exec(compile(adapted_source(source), str(DRIVER), "exec"), context)
    input_evidence, terminal, review = (context[key] for key in ("input_evidence", "terminal", "review"))

    @cache
    def actual_inputs():
        stage, admission, launch, phase, refs = input_evidence()
        verify_staged_predecessors(stage)
        need(refs["prior_formal"] == pin(PREVIOUS_FORMAL)
             and refs["prior_terminal"] == read(PREVIOUS_FORMAL)["actual_native_terminal"],
             "WAVE31_ACTUAL_FORMAL_PREDECESSOR_DRIFT")
        return stage, admission, launch, phase, refs | {"accepted_wave30_adoption_driver": pin(PREVIOUS_CODE),
                                                         "managed_recovery_preview": pin(MANAGED/"ACTUAL_RECOVERY_PREVIEW.json")}

    @cache
    def actual_terminal():
        value = terminal()
        receipt = exact(managed.BOARD / "NATIVE_TERMINAL_READBACK.json", observed["native_readback"])
        common = {key: item for key, item in value.items() if key not in {"original_launch", "publication_baseline"}}
        need(receipt == common | {"order": observed["order"], "staging": observed["stage"], "wave31_scope": SCOPE},
             "WAVE31_RETRY003_ACTUAL_TERMINAL_REPLAY_DRIFT")
        return value

    def independent_review():
        actual_terminal()
        state = context["read_baseline"](context["load_context"]()["base"])
        snapshot = context["FIXTURE"] / "admission-baseline/control"
        if not snapshot.exists():
            context["copy_to"](snapshot.parent, state["raw"])
        need(context["raw_book"](snapshot) == state["raw"], "WAVE31_PRIVATE_ADMISSION_BASELINE_DRIFT")
        return review()

    context.update(input_evidence=actual_inputs, terminal=actual_terminal, review=independent_review)
    return context


for name in ("post_command", "checked_review", "review_once", "checked_post_wait", "require_actual_post",
             "ledger_readback", "final_readback", "start_post", "main"):
    globals()[name] = reuse(getattr(older, name))


if __name__ == "__main__":
    try:
        result, rc = main(sys.argv[1:])
    except Waiting as issue:
        result, rc = {"status": "WAVE31_ADOPTION_WAITING_FOR_ACTUAL_NATIVE_TERMINAL",
                      "scope": SCOPE, "reason": str(issue), "formal_write": False,
                      "production_lock_opened": False}, 75
    except (AssertionError, KeyError, OSError, RuntimeError, ValueError, TypeError, subprocess.SubprocessError) as issue:
        result, rc = {"status": "WAVE31_ADOPTION_REFUSED_PRESERVE", "scope": SCOPE,
                      "reason": str(issue), "formal_write": False}, 2
    print(json.dumps(result, ensure_ascii=False))
    raise SystemExit(rc)

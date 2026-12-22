"""Reuse the actual Wave29 adoption for the original Wave30 fiscal output and three books."""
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
MANAGED = WAVE / "managed_candidate"
MANAGED_SHA = "f98178869a2bb4e684d3877bb9f1cde522fd736a7abd4ef3a4f585cf6363b3df"
MANAGED_RELEASE_SHA = "8641dc74e3a701b1b2e758f7c72e1110f05d4156add85ee2c98df8826959faad"
W29 = WAVE.with_name("wave29_next_frozen_candidate") / "adoption_candidate"
W29_CODE, W29_HASH = W29 / "adopt.py", "87ed8a7bed13022d522c8070e9d494eac6ccf6b25d7ebe21026fc73895ddefb0"
W29_FINAL, W29_FORMAL = W29 / "FINAL_READBACK.json", W29 / "FORMAL_ACCEPTANCE.json"
W29_FINAL_SHA = "e4d4ec0d4027af367d61513298e412dbef0c5a18612872cc6b2665b738d26866"
RESULT_NAME = "PASS_FISCAL_202103_202104_OFFICIAL"
REVIEW_NAME = "PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE30_EVIDENCE"
POST_ROLE = "FORMAL_FISCAL_POST"
FINAL, FORMAL = HERE / "FINAL_READBACK.json", HERE / "FORMAL_ACCEPTANCE.json"
BINDING, REVIEW = HERE / "ADOPTION_BINDING.json", HERE / "INDEPENDENT_REVIEW.json"
TERMINAL = HERE / "NATIVE_TERMINAL_READBACK.json"


@contextmanager
def isolate_prior_modules():
    aliases = ("managed", "preflight", "custody")
    existing = {name: sys.modules.pop(name, None) for name in aliases}
    search = sys.path[:]
    try:
        yield
    finally:
        for name, module in existing.items():
            if module is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = module
        sys.path[:] = search


def load(name, path, digest):
    if path.resolve() != path or sha256(path.read_bytes()).hexdigest() != digest:
        raise ValueError("WAVE30_PINNED_ADOPTION_OR_MANAGED_SOURCE_DRIFT:" + str(path))
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


managed = load("managed", MANAGED / "managed.py", MANAGED_SHA)
need, read, pin, exact = managed.need, managed.P.read, managed.P.pin, managed.P.exact
with isolate_prior_modules():
    older = load("_wave30_actual_wave29_adoption", W29_CODE, W29_HASH)
SCOPE, PERIOD_KEYS, SAMPLES = managed.SCOPE, managed.EXPECTED, managed.SAMPLES
BEFORE, AFTER = managed.BASELINE, (136, 52_692_606)
PREVIOUS, OWNER, NATIVE_OWNER = managed.PREVIOUS, older.OWNER, managed.HOME.name
LOCK = managed.staged_source.LOCK
native = SimpleNamespace(**vars(managed) | {"SOURCE_STAGE": managed.FROZEN_SHA,
                                          "frozen": SimpleNamespace(TASK_ID=managed.OWNER)})


def reuse(fn):
    def rename(value):
        if isinstance(value, CodeType):
            return value.replace(co_consts=rename(value.co_consts))
        if isinstance(value, tuple):
            return tuple(rename(item) for item in value)
        if isinstance(value, str):
            return (value.replace("WAVE29_FISCAL134", "WAVE30_FISCAL136").replace("WAVE29_", "WAVE30_")
                    .replace("wave29_scope", "wave30_scope"))
        return value
    clone = FunctionType(rename(fn.__code__), globals(), fn.__name__, fn.__defaults__, fn.__closure__)
    clone.__kwdefaults__ = fn.__kwdefaults__
    return clone


base_native_custody = reuse(older.base_native_custody)
verify_commit_layout = reuse(older.verify_commit_layout)


def checked_sources():
    path = MANAGED / "RELEASE.json"
    ref = pin(path)
    need(ref["sha256"] == MANAGED_RELEASE_SHA, "WAVE30_EXACT_MANAGED_RELEASE_SHA_REQUIRED")
    release = exact(path, ref)
    need(release["status"] == "WAVE30_NATIVE_MANAGED_CANDIDATE_READY_FOR_MAIN_CONTROLLER" and release["scope"] == SCOPE
         and release["production_started"] is release["formal_issued"] is release["formal_written"] is False
         and release["candidate_terminal_scope_field"] == "wave30_scope"
         and all(release["files"][name] == pin(MANAGED / name)
                 for name in ("managed.py", "selected_chain.py", "ACTUAL_FINAL_PREVIEW.json", "ACTUAL_SELECTED_CHAIN.json")),
         "WAVE30_EXACT_RETAINED_MANAGED_CANDIDATE_REQUIRED")
    return release


def verify_staged_predecessors(stage):
    trail = stage["predecessors"]
    ref = checked_sources()["files"]["ACTUAL_FINAL_PREVIEW.json"]
    preview = exact(MANAGED / "ACTUAL_FINAL_PREVIEW.json", ref)
    need(preview["status"] == "WAVE30_READ_ONLY_SELECTED_PREDECESSORS_VERIFIED"
         and trail == preview["predecessors"] and trail["same_inode"] == stage["shared_lock"]
         and stage["scope"] == SCOPE and stage["periods"] == list(PERIOD_KEYS)
         and (stage["expected_keys"], stage["expected_samples"]) == (sum(PERIOD_KEYS.values()), SAMPLES),
         "WAVE30_EXACT_ACTUAL_134_CROSS048_DAY04_MONTH43_CHAIN_REQUIRED")
    fiscal, cross, day_ref = (trail[key] for key in ("fiscal134", "cross048", "day04_month43_formal"))
    day = managed.bound(day_ref)
    final = exact(W29_FINAL, fiscal["final"])
    need(fiscal["final"]["sha256"] == W29_FINAL_SHA and final["formal_receipt"] == pin(W29_FORMAL)
         and fiscal["release"] == final["same_inode_release"]
         and fiscal["actual_native"] == final["native_readback"] and fiscal["actual_native_wait"] == final["native_wait"]
         and stage["baseline"]["prior_formal_receipt"] == final["formal_receipt"]
         and (stage["baseline"]["official_months"], stage["baseline"]["official_keys"]) == BEFORE
         and day["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED" and day["scope"] == [managed.DAY, managed.MONTH]
         and day["counts"] == {"OTHER39_daily6_formal_axis_current": [907, 54154740],
                               "MONTH61_formal_axis_current": [665, 19146924]}
         and set(day["cross_predecessor"]) == set(cross) | {"reader"}
         and {key: day["cross_predecessor"][key] for key in cross} == cross
         and day["same_inode_release"] == trail["latest_release"]
         and day["formal_books"] == trail["current_bookkeeping"]["books"] == stage["baseline"]["fiscal_transaction_files"]
         and day["at"] == trail["cross_release_at"]
         and stage["known_official_appends"] == {"formal_pair": day_ref, "exact_appends": [managed.MONTH, managed.DAY]}
         and (trail["queue"]["ordinal"], trail["queue"]["prior"], trail["queue"]["task_identity"]["new"]) ==
         (51, PREVIOUS, managed.OWNER) and stage["implementation"] == pin(managed.CODE),
         "WAVE30_EXACT_STAGE_BOOKS_SCOPE_OR_PREDECESSORS_DRIFT")
    reader = day["cross_predecessor"]["reader"]
    need(pin(Path(reader["path"])) == reader, "WAVE30_ORIGINAL_CROSS048_READER_DRIFT")
    cross_receipt = managed.bound(cross["terminal"])
    need(cross_receipt["status"] == "ACTUAL_CROSS26_2017_00_048_056_PARENT_AND_AB_SAME_INODE_CLOSED"
         and cross_receipt["same_inode_release"] == cross["release"]
         and cross_receipt["native_wait"] == cross["parent"],
         "WAVE30_EXACT_CROSS048_NATIVE_RELEASE_REQUIRED")
    managed.retained_refs({name: value for name, value in trail.items() if name != "current_bookkeeping"})


def native_custody():
    checked_sources()
    observed = base_native_custody()
    stage = exact(managed.STAGING, observed["stage"])
    proof = exact(managed.HOME / "VERIFICATION.json", observed["verification"])
    frozen, freeze = managed.source_contract()
    frozen_members = managed.donor.source_contract()["A_metadata"]["frozen_members"]
    records = frozen["native_metadata"]["per_month"]
    need(stage["source_preflight"] == freeze and proof["task_identity"] == managed.OWNER
         and proof["strict_publication_PIT_verified"] is False and proof["all_keys_independent_arithmetic"] is False
         and stage["prepared_manifest"] == frozen_members and len(frozen_members) == 709
         and all(stage["calendar"][month]["keys_by_bucket"] == records[month]["keys_by_bucket"]
                 and stage["calendar"][month]["full_key_sha256"] == records[month]["full_key_sha256"]
                 and stage["expected"][month]["frozen_key_sha256"] == records[month]["sample_key_sha256"]
                 and stage["expected"][month]["frozen_sample_count"] == 2916
                 for month in PERIOD_KEYS), "WAVE30_FROZEN_MONTH_KEY_COUNT_OR_PIT_SCOPE_DRIFT")
    verify_staged_predecessors(stage)
    verify_commit_layout(stage, proof, managed.OUT)
    return observed


@cache
def previous_engine():
    final_ref = pin(W29_FINAL)
    need(final_ref["sha256"] == W29_FINAL_SHA, "ACTUAL_WAVE29_FINAL_READBACK_SHA_CHANGED")
    final = exact(W29_FINAL, final_ref)
    formal = exact(W29_FORMAL, final["formal_receipt"])
    with isolate_prior_modules():
        proofset = older.checked_review()
        proof = proofset[3]
        board = Path(final["post_wait"]["path"]).parent
        need(board.parent == W29 and board.name in {"post-001", "post-002"}, "WAVE30_WRONG_PRIOR_FORMAL_OWNER")
        wait_ref, wait = older.checked_post_wait(board, older.post_command(*proofset[:2]), proofset)
        sys.modules["managed"] = older.managed
        prior = older.engine()
        historical = prior["terminal"]()
        need(historical["scope"] == PREVIOUS and historical["production_verification"] == proof["verification"]
             and historical["parent_actual_wait"] == proof["wait"] and historical["keys"] == formal["keys_this_pair"],
             "WAVE30_PRIOR_TERMINAL_OWNER_OR_PROOF_MISMATCH")
    need(final["status"] == "WAVE29_FISCAL134_READBACK" and final["scope"] == PREVIOUS
         and formal["status"] == "PASS_FISCAL_202101_202102_OFFICIAL" and formal["added"] == [PREVIOUS]
         and (formal["official_months"], formal["official_keys"]) == BEFORE and formal["repeat_added"] == 0
         and final["native_wait"] == proof["wait"] and final["native_readback"] == proof["native_readback"]
         and final["same_inode_release"] == proof["release"] and final["post_wait"] == wait_ref
         and managed.readiness.zero(wait["exit"]), "WAVE30_PRIOR_FISCAL134_ACTUAL_CUSTODY_DRIFT")
    return prior, proof


@cache
def source_engine():
    with isolate_prior_modules():
        return older.source_engine()


def adapted_source(origin):
    source = older.adapted_source(origin)
    start_text = '               "prior_release": stage["predecessors"]["fiscal132"]["release"],'
    end_text = '               "native_final_readback": gate["native_readback"],'
    need(source.count(start_text) == source.count(end_text) == 1, "WAVE30_PINNED_TEMPLATE_SOURCE_CUSTODY_DRIFT")
    start, end = source.index(start_text), source.index(end_text)
    refs = '''               "prior_release": stage["predecessors"]["fiscal134"]["release"],
               "wave29_final": stage["predecessors"]["fiscal134"]["final"],
               "wave29_actual_post": bound(stage["predecessors"]["fiscal134"]["final"])["post_wait"],
               "cross26_final": stage["predecessors"]["cross048"]["terminal"],
               "cross26_exclusive_release": stage["predecessors"]["cross048"]["release"],
               "daily_month_formal": stage["predecessors"]["day04_month43_formal"],
               "daily_month_actual_post": bound(stage["predecessors"]["day04_month43_formal"])["post_wait"],
               "daily_month_same_inode": stage["predecessors"]["latest_release"],
'''
    source = source[:start] + refs + source[end:]
    previous_delta = 'event["added_keys"] == 818_262'
    need(source.count(previous_delta) == 1, "WAVE30_ORIGINAL_PRIOR_FORMAL_DELTA_SITE_DRIFT")
    return (source.replace(previous_delta, 'event["added_keys"] == 861_516')
            .replace("202101_202102", "202103_202104").replace("WAVE29_", "WAVE30_")
            .replace("FISCAL_132_MONTH_BASELINE_MOVED", "FISCAL_134_MONTH_BASELINE_MOVED"))


@cache
def engine():
    observed = native_custody()
    prior, prior_proof = previous_engine()
    source = source_engine()
    facade = SimpleNamespace(**managed.runtime())
    facade.ISSUER, facade.previous = OWNER, SimpleNamespace(SCOPE=PREVIOUS)
    need(facade.HOME == managed.HOME == MANAGED / "attempt-001", "WAVE30_EXACT_NATIVE_OWNER_REQUIRED")
    context = dict(__file__=str(DRIVER), __name__="_wave30_original_three_book_engine",
        settings=(HERE, managed.HOME, facade), previous_adoption=source.accepted_engine,
        PREVIOUS=PREVIOUS, original_prior_receipts=prior["PRIOR"], OLD_FORMAL=W29_FORMAL,
        previous_accepted_adapter=lambda: prior["adapter_for"](prior_proof["verification"]),
        BEFORE=BEFORE, AFTER=AFTER, PERIOD_KEYS=PERIOD_KEYS, FROZEN_SAMPLES=SAMPLES, gate=observed, bound=managed.bound)
    exec(compile(adapted_source(source), str(DRIVER), "exec"), context)
    input_evidence, terminal, review = (context[key] for key in ("input_evidence", "terminal", "review"))

    @cache
    def actual_inputs():
        stage, admission, launch, phase, refs = input_evidence()
        verify_staged_predecessors(stage)
        need(refs["prior_formal"] == pin(W29_FORMAL) and refs["prior_terminal"] == read(W29_FORMAL)["actual_native_terminal"],
             "WAVE30_ACTUAL_FORMAL_PREDECESSOR_DRIFT")
        return stage, admission, launch, phase, refs | {"accepted_wave29_adoption_driver": pin(W29_CODE),
                                                         "managed_candidate_release": pin(MANAGED/"RELEASE.json")}

    @cache
    def actual_terminal():
        value = terminal()
        receipt = exact(managed.BOARD / "NATIVE_TERMINAL_READBACK.json", observed["native_readback"])
        common = {key: item for key, item in value.items() if key not in {"original_launch", "publication_baseline"}}
        need(receipt == common | {"order": observed["order"], "staging": observed["stage"], "wave30_scope": SCOPE},
             "WAVE30_ACTUAL_TERMINAL_REPLAY_DRIFT")
        return value

    def independent_review():
        actual_terminal()
        state = context["read_baseline"](context["load_context"]()["base"])
        snapshot = context["FIXTURE"] / "admission-baseline/control"
        if not snapshot.exists():
            context["copy_to"](snapshot.parent, state["raw"])
        need(context["raw_book"](snapshot) == state["raw"], "WAVE30_PRIVATE_ADMISSION_BASELINE_DRIFT")
        return review()

    context.update(input_evidence=actual_inputs, terminal=actual_terminal, review=independent_review)
    return context


for name in ("post_command", "checked_review", "review_once", "checked_post_wait", "require_actual_post",
             "ledger_readback", "final_readback", "start_post", "main"):
    globals()[name] = reuse(getattr(older, name))


if __name__ == "__main__":
    try:
        result, code = main(sys.argv[1:])
        print(json.dumps(result, ensure_ascii=False))
        raise SystemExit(code)
    except (AssertionError, KeyError, OSError, RuntimeError, ValueError, TypeError, subprocess.SubprocessError) as issue:
        print(json.dumps({"status": "WAVE30_ADOPTION_PENDING_OR_REFUSED", "scope": SCOPE, "reason": str(issue)},
                         ensure_ascii=False), file=sys.stderr)
        raise SystemExit(75)

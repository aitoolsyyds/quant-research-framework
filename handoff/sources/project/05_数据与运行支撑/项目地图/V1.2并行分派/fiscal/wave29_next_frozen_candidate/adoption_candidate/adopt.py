"""Apply the original fiscal acceptance only after this Wave29 native attempt is independently verified."""
from contextlib import contextmanager
from functools import cache
from hashlib import sha256
import importlib.util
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
W28 = WAVE.with_name("wave28_next_frozen_candidate") / "adoption_candidate"
W28_CODE, W28_HASH = W28 / "adopt.py", "4549742db7a1691707e13e7e5eb4eeef0d431c5ed63950e6f61976d765d41c83"
W28_FINAL, W28_FORMAL = W28 / "FINAL_READBACK.json", W28 / "FORMAL_ACCEPTANCE.json"
RESULT_NAME = "PASS_FISCAL_202101_202102_OFFICIAL"
REVIEW_NAME = "PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE29_EVIDENCE"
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


def load_managed():
    spec = importlib.util.spec_from_file_location("managed", MANAGED / "managed.py")
    managed = importlib.util.module_from_spec(spec)
    sys.modules["managed"] = managed
    spec.loader.exec_module(managed)
    return managed


managed = load_managed()
need, read, pin, exact = managed.need, managed.P.read, managed.P.pin, managed.P.exact
with isolate_prior_modules():
    older = managed.load_source("_wave28_actual_wave27_adoption_driver", W28_CODE, W28_HASH)
SCOPE, PERIOD_KEYS, SAMPLES = managed.SCOPE, managed.EXPECTED, managed.SAMPLES
BEFORE, AFTER = managed.BASELINE, (134, 51_782_490)
PREVIOUS, OWNER, NATIVE_OWNER = managed.PREVIOUS, managed.custody.ISSUER, managed.HOME.name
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
            return (value.replace("WAVE28_FISCAL132", "WAVE29_FISCAL134").replace("WAVE28_", "WAVE29_")
                    .replace("wave28_scope", "wave29_scope"))
        return value
    clone = FunctionType(rename(fn.__code__), globals(), fn.__name__, fn.__defaults__, fn.__closure__)
    clone.__kwdefaults__ = fn.__kwdefaults__
    return clone


base_native_custody = reuse(older.base_native_custody)
verify_commit_layout = reuse(older.verify_commit_layout)


def checked_sources():
    release = read(MANAGED / "RELEASE.json")
    need(release["status"] == "WAVE29_MANAGED_NATIVE_CANDIDATE_READBACK_SEALED" and release["scope"] == SCOPE
         and release["production_started"] is release["formal_written"] is False
         and all(release["files"][name] == pin(MANAGED / name) for name in ("managed.py", "custody.py")),
         "WAVE29_EXACT_RETAINED_MANAGED_CANDIDATE_REQUIRED")
    return release


def verify_staged_predecessors(stage):
    trail = stage["predecessors"]
    fiscal, month29, day, cross = (trail[key] for key in ("fiscal132", "month29", "daily_month", "cross26"))
    need(trail["same_inode"] == stage["shared_lock"]
         and fiscal["formal"] == pin(W28_FINAL)
         and fiscal["official"] == pin(W28_FORMAL)
         and stage["baseline"]["prior_formal_receipt"] == fiscal["official"]
         and (stage["baseline"]["official_months"], stage["baseline"]["official_keys"]) == BEFORE
         and trail["queue"]["scheduler_row"]["identity"] == managed.OWNER
         and trail["queue"]["native_task"]["id"] == SCOPE and trail["queue"]["ordinal"] == 50
         and stage["implementation"] == pin(managed.CODE)
         and trail["cross_release_at"] == day["minimum_next_slot"] and cross["month29_release"] == month29["same_inode_release"],
         "WAVE29_EXACT_STAGED_132_MONTH29_CROSS_DAY_MONTH_CHAIN_REQUIRED")
    all_immutable = {name: value for name, value in trail.items() if name != "current_bookkeeping"}
    managed.retained_refs(all_immutable)
    exact(managed.custody.MONTH_RUN / "SAME_INODE_RELEASE.json", month29["same_inode_release"])
    need(day["outer"]["path"] == str(managed.custody.DAY_OUTER / "RESULT.json")
         and cross["terminal"]["path"].endswith("/wave19_2017_00_032_040_after_month29_candidate/attempt-001/NATIVE_TERMINAL_READBACK.json"),
         "WAVE29_EXACT_DAY_CROSS_OWNER_REQUIRED")


def native_custody():
    checked_sources()
    observed = base_native_custody()
    stage = exact(managed.STAGING, observed["stage"])
    proof = exact(managed.HOME / "VERIFICATION.json", observed["verification"])
    frozen = exact(managed.PIN, stage["source_preflight"])
    need(stage["source_preflight"]["sha256"] == managed.FROZEN_SHA and proof["task_identity"] == managed.OWNER
         and proof["strict_publication_PIT_verified"] is False and proof["all_keys_independent_arithmetic"] is False
         and stage["prepared_manifest"] == frozen["A_metadata"]["frozen_members"] and len(stage["prepared_manifest"]) == 709
         and all(stage["calendar"][month]["keys_by_bucket"] == frozen["per_month"][month]["keys_by_bucket"]
                 and stage["calendar"][month]["full_key_sha256"] == frozen["per_month"][month]["full_key_sha256"]
                 and stage["expected"][month]["frozen_key_sha256"] == frozen["per_month"][month]["expected_fixed_key_sha256"]
                 for month in PERIOD_KEYS), "WAVE29_FROZEN_MONTH_KEY_COUNT_OR_PIT_SCOPE_DRIFT")
    verify_staged_predecessors(stage)
    verify_commit_layout(stage, proof, managed.OUT)
    return observed


@cache
def previous_engine():
    final = exact(W28_FINAL, pin(W28_FINAL))
    formal = exact(W28_FORMAL, final["formal_receipt"])
    with isolate_prior_modules():
        proofset = older.checked_review()
        proof = proofset[3]
        board = Path(final["post_wait"]["path"]).parent
        need(board.parent == W28 and board.name in ("post-001", "post-002"), "WAVE29_WRONG_PRIOR_FORMAL_OWNER")
        wait_ref, wait = older.checked_post_wait(board, older.post_command(*proofset[:2]), proofset)
        sys.modules["managed"] = older.managed
        prior = older.engine()
        historical = prior["terminal"]()
        need(historical["scope"] == PREVIOUS
             and historical["production_verification"] == proof["verification"]
             and historical["parent_actual_wait"] == proof["wait"]
             and historical["keys"] == formal["keys_this_pair"],
             "WAVE29_PRIOR_TERMINAL_OWNER_OR_PROOF_MISMATCH")
    need(final["status"] == "WAVE28_FISCAL132_READBACK" and final["scope"] == PREVIOUS
         and formal["status"] == "PASS_FISCAL_202010_202011_OFFICIAL" and formal["added"] == [PREVIOUS]
         and (formal["official_months"], formal["official_keys"]) == BEFORE and formal["repeat_added"] == 0
         and final["native_wait"] == proof["wait"] and final["native_readback"] == proof["native_readback"]
         and final["same_inode_release"] == proof["release"] and final["post_wait"] == wait_ref
         and managed.readiness.zero(wait["exit"]), "WAVE29_PRIOR_FISCAL132_ACTUAL_CUSTODY_DRIFT")
    return prior, proof


@cache
def source_engine():
    with isolate_prior_modules():
        return older.source_engine()


def adapted_source(origin):
    source = older.adapted_source(origin)
    marker_start = '               "prior_release": stage["predecessors"]["fiscal130"]["release"],'
    marker_end = '               "native_final_readback": gate["native_readback"],'
    need(source.count(marker_start) == 1 and source.count(marker_end) == 1, "WAVE29_PINNED_TEMPLATE_SOURCE_CUSTODY_DRIFT")
    start, end = source.index(marker_start), source.index(marker_end)
    refs = {
        "prior_release": ("fiscal132", "release"), "wave28_final": ("fiscal132", "formal"),
        "wave28_actual_post": ("fiscal132", "formal_parent"),
        "month29_final": ("month29", "terminal"), "month29_lease_release": ("month29", "same_inode_release"),
        "cross26_final": ("cross26", "terminal"), "cross26_exclusive_release": ("cross26", "same_inode_release"),
        "daily_month_formal": ("daily_month", "formal"), "daily_month_actual_post": ("daily_month", "formal_parent"),
        "daily_month_same_inode": ("daily_month", "release"),
    }
    bind = "".join(f'               "{name}": stage["predecessors"]["{key}"]["{field}"],\n'
                   for name, (key, field) in refs.items())
    source = source[:start] + bind + source[end:]
    old = 'event["added_keys"] == 797_040'
    need(source.count(old) == 1, "WAVE29_WRONG_PRIOR_FORMAL_DELTAS_SOURCE")
    return (source.replace(old, 'event["added_keys"] == 818_262')
            .replace("202010_202011", "202101_202102").replace("WAVE28_", "WAVE29_")
            .replace("FISCAL_130_MONTH_BASELINE_MOVED", "FISCAL_132_MONTH_BASELINE_MOVED"))


@cache
def engine():
    observed = native_custody()
    prior, prior_proof = previous_engine()
    source = source_engine()
    facade = SimpleNamespace(**managed.runtime())
    facade.ISSUER, facade.previous = OWNER, SimpleNamespace(SCOPE=PREVIOUS)
    need(facade.HOME == managed.HOME == MANAGED / "attempt-001", "WAVE29_EXACT_NATIVE_OWNER_REQUIRED")
    context = dict(__file__=str(DRIVER), __name__="_wave28_original_three_book_engine",
        settings=(HERE, managed.HOME, facade), previous_adoption=source.accepted_engine,
        PREVIOUS=PREVIOUS, original_prior_receipts=prior["PRIOR"], OLD_FORMAL=W28_FORMAL,
        previous_accepted_adapter=lambda: prior["adapter_for"](prior_proof["verification"]),
        BEFORE=BEFORE, AFTER=AFTER, PERIOD_KEYS=PERIOD_KEYS, FROZEN_SAMPLES=SAMPLES, gate=observed, bound=managed.bound)
    exec(compile(adapted_source(source), str(DRIVER), "exec"), context)
    input_evidence, terminal, review = (context[key] for key in ("input_evidence", "terminal", "review"))

    @cache
    def actual_inputs():
        stage, admission, launch, phase, refs = input_evidence()
        verify_staged_predecessors(stage)
        need(refs["prior_formal"] == pin(W28_FORMAL) and refs["prior_terminal"] == read(W28_FORMAL)["actual_native_terminal"],
             "WAVE29_ACTUAL_FORMAL_PREDECESSOR_DRIFT")
        return stage, admission, launch, phase, refs | {"accepted_wave28_adoption_driver": pin(W28_CODE)}

    @cache
    def actual_terminal():
        value = terminal()
        receipt = exact(managed.BOARD / "NATIVE_TERMINAL_READBACK.json", observed["native_readback"])
        common = {key: item for key, item in value.items() if key not in {"original_launch", "publication_baseline"}}
        need(receipt == common | {"order": observed["order"], "staging": observed["stage"], "wave29_scope": SCOPE},
             "WAVE29_ACTUAL_TERMINAL_REPLAY_DRIFT")
        return value

    def independent_review():
        actual_terminal()
        state = context["read_baseline"](context["load_context"]()["base"])
        snapshot = context["FIXTURE"] / "admission-baseline/control"
        if not snapshot.exists():
            context["copy_to"](snapshot.parent, state["raw"])
        need(context["raw_book"](snapshot) == state["raw"], "WAVE29_PRIVATE_ADMISSION_BASELINE_DRIFT")
        return review()

    context.update(input_evidence=actual_inputs, terminal=actual_terminal, review=independent_review)
    return context


for name in ("post_command", "checked_review", "review_once", "require_actual_post", "ledger_readback",
             "final_readback", "start_post", "main"):
    globals()[name] = reuse(getattr(older, name))
checked_post_wait = reuse(older.checked_post_wait)


if __name__ == "__main__":
    try:
        result, code = main(sys.argv[1:])
        print(json.dumps(result, ensure_ascii=False))
        raise SystemExit(code)
    except (AssertionError, KeyError, OSError, RuntimeError, ValueError, TypeError, subprocess.SubprocessError) as issue:
        print(json.dumps({"status": "WAVE29_ADOPTION_PENDING_OR_REFUSED", "scope": SCOPE, "reason": str(issue)},
                         ensure_ascii=False), file=sys.stderr)
        raise SystemExit(75)

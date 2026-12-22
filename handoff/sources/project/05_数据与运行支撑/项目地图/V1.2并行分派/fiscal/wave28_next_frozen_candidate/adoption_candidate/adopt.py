"""Apply the original fiscal acceptance only after this Wave28 native attempt is independently verified."""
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
W27 = WAVE.with_name("wave27_next_frozen_candidate") / "adoption_candidate"
W27_CODE, W27_HASH = W27 / "adopt.py", "f72a4c0cbca793f1792188c88f2bf8ccad49410de8bc9a4e6551f7fb60076a8d"
W27_FINAL, W27_FORMAL = W27 / "FINAL_READBACK.json", W27 / "FORMAL_ACCEPTANCE.json"
W27_FINAL_SHA = "f0a43642b37fbc743350dd6916f0dbb660d19632bbc5a07ad038c2437195adf6"
RESULT_NAME = "PASS_FISCAL_202010_202011_OFFICIAL"
REVIEW_NAME = "PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE28_EVIDENCE"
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
    older = managed.load_source("_wave28_actual_wave27_adoption_driver", W27_CODE, W27_HASH)
SCOPE, PERIOD_KEYS, SAMPLES = managed.SCOPE, managed.EXPECTED, managed.SAMPLES
BEFORE, AFTER = managed.BASELINE, (132, 50_920_974)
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
            return (value.replace("WAVE27_FISCAL130", "WAVE28_FISCAL132").replace("WAVE27_", "WAVE28_")
                    .replace("wave24_scope", "wave28_scope").replace("WAVE28_FISCAL124", "WAVE28_FISCAL132"))
        return value
    clone = FunctionType(rename(fn.__code__), globals(), fn.__name__, fn.__defaults__, fn.__closure__)
    clone.__kwdefaults__ = fn.__kwdefaults__
    return clone


base_native_custody = reuse(older.base_native_custody)
verify_commit_layout = reuse(older.verify_commit_layout)


def checked_sources():
    release = read(MANAGED / "RELEASE.json")
    need(release["status"] == "WAVE28_MANAGED_NATIVE_CANDIDATE_READBACK_SEALED" and release["scope"] == SCOPE
         and release["production_started"] is release["formal_written"] is False
         and all(release["files"][name] == pin(MANAGED / name) for name in ("managed.py", "custody.py")),
         "WAVE28_EXACT_RETAINED_MANAGED_CANDIDATE_REQUIRED")
    return release


def verify_staged_predecessors(stage):
    trail = stage["predecessors"]
    fiscal, tech, day, cross = (trail[key] for key in ("fiscal130", "tech265", "daily_month", "cross26"))
    need(trail["same_inode"] == stage["shared_lock"]
         and fiscal["final"] == pin(W27_FINAL) and fiscal["final"]["sha256"] == W27_FINAL_SHA
         and fiscal["official"] == pin(W27_FORMAL)
         and stage["baseline"]["prior_formal_receipt"] == fiscal["official"]
         and (stage["baseline"]["official_months"], stage["baseline"]["official_keys"]) == BEFORE
         and trail["queue"]["scheduler"]["identity"] == managed.OWNER
         and trail["queue"]["task"]["id"] == SCOPE and trail["queue"]["ordinal"] == 49
         and stage["implementation"] == pin(managed.CODE)
         and tech["priority_satisfied"] is True and trail["cross_release_at"] == tech["closed_at"],
         "WAVE28_EXACT_STAGED_130_CROSS_DAY_TECH_CHAIN_REQUIRED")
    all_immutable = {name: value for name, value in trail.items() if name != "current_bookkeeping"}
    managed.retained_refs(all_immutable)
    exact(managed.custody.TECH / "attempt-001/controller_launch/SAME_INODE_RELEASE.json", tech["release"])
    need(day["actual_outer_controller_result"]["path"].endswith("/controller_after_cross_run_002/RESULT.json")
         and cross["terminal"]["path"].endswith("/wave18_2017_00_016_024_after_fiscal_candidate/attempt-001/NATIVE_TERMINAL_READBACK.json"),
         "WAVE28_EXACT_DAY_CROSS_OWNER_REQUIRED")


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
                 and stage["expected"][month]["frozen_key_sha256"] == frozen["per_month"][month]["independent"]["expected_key_sha256"]
                 for month in PERIOD_KEYS), "WAVE28_FROZEN_MONTH_KEY_COUNT_OR_PIT_SCOPE_DRIFT")
    verify_staged_predecessors(stage)
    verify_commit_layout(stage, proof, managed.OUT)
    return observed


@cache
def previous_engine():
    final = exact(W27_FINAL, pin(W27_FINAL))
    formal = exact(W27_FORMAL, final["formal_receipt"])
    with isolate_prior_modules():
        proofset = older.checked_review()
        proof = proofset[3]
        board = Path(final["post_wait"]["path"]).parent
        need(board.parent == W27 and board.name in ("post-001", "post-002"), "WAVE28_WRONG_PRIOR_FORMAL_OWNER")
        wait_ref, wait = older.checked_post_wait(board, older.post_command(*proofset[:2]), proofset)
        prior = older.engine()
        # The historical verifier resolves its physical owner through this name.
        # Read its terminal while its own managed module is bound, then use
        # that checked cached result in the later recursive three-book review.
        sys.modules["managed"] = older.managed
        historical = prior["terminal"]()
        need(historical["scope"] == PREVIOUS
             and historical["production_verification"] == proof["verification"]
             and historical["parent_actual_wait"] == proof["wait"]
             and historical["keys"] == formal["keys_this_pair"],
             "WAVE28_PRIOR_TERMINAL_OWNER_OR_PROOF_MISMATCH")
    need(pin(W27_FINAL)["sha256"] == W27_FINAL_SHA
         and final["status"] == "WAVE27_FISCAL130_READBACK" and final["scope"] == PREVIOUS
         and formal["status"] == "PASS_FISCAL_202008_202009_OFFICIAL" and formal["added"] == [PREVIOUS]
         and (formal["official_months"], formal["official_keys"]) == BEFORE and formal["repeat_added"] == 0
         and final["native_wait"] == proof["wait"] and final["native_readback"] == proof["native_readback"]
         and final["same_inode_release"] == proof["release"] and final["post_wait"] == wait_ref
         and managed.readiness.zero(wait["exit"]), "WAVE28_PRIOR_FISCAL130_ACTUAL_CUSTODY_DRIFT")
    return prior, proof


@cache
def source_engine():
    with isolate_prior_modules():
        return older.source_engine()


def adapted_source(origin):
    source = older.adapted_source(origin)
    marker_start = '               "prior_release": stage["predecessors"]["fiscal128"]["release"],'
    marker_end = '               "native_final_readback": gate["native_readback"],'
    need(source.count(marker_start) == 1 and source.count(marker_end) == 1, "WAVE28_PINNED_TEMPLATE_SOURCE_CUSTODY_DRIFT")
    start, end = source.index(marker_start), source.index(marker_end)
    refs = {
        "prior_release": ("fiscal130", "release"), "wave27_final": ("fiscal130", "final"),
        "cross26_final": ("cross26", "terminal"), "cross26_exclusive_release": ("cross26", "release"),
        "daily_month_formal": ("daily_month", "formal"), "daily_month_actual_post": ("daily_month", "actual_formal_parent"),
        "daily_month_same_inode": ("daily_month", "same_inode_release"),
        "tech265_actual_parent": ("tech265", "native_wait"), "tech265_exclusive_release": ("tech265", "release"),
        "tech265_final": ("tech265", "terminal"),
    }
    bind = "".join(f'               "{name}": stage["predecessors"]["{key}"]["{field}"],\n'
                   for name, (key, field) in refs.items())
    source = source[:start] + bind + source[end:]
    old = 'event["added_keys"] == 784_080'
    need(source.count(old) == 1, "WAVE28_WRONG_PRIOR_FORMAL_DELTAS_SOURCE")
    return (source.replace(old, 'event["added_keys"] == 797_040')
            .replace("202008_202009", "202010_202011").replace("WAVE27_", "WAVE28_")
            .replace("FISCAL_128_MONTH_BASELINE_MOVED", "FISCAL_130_MONTH_BASELINE_MOVED"))


@cache
def engine():
    observed = native_custody()
    prior, prior_proof = previous_engine()
    source = source_engine()
    facade = SimpleNamespace(**managed.runtime())
    facade.ISSUER, facade.previous = OWNER, SimpleNamespace(SCOPE=PREVIOUS)
    need(facade.HOME == managed.HOME == MANAGED / "attempt-001", "WAVE28_EXACT_NATIVE_OWNER_REQUIRED")
    context = dict(__file__=str(DRIVER), __name__="_wave28_original_three_book_engine",
        settings=(HERE, managed.HOME, facade), previous_adoption=source.accepted_engine,
        PREVIOUS=PREVIOUS, original_prior_receipts=prior["PRIOR"], OLD_FORMAL=W27_FORMAL,
        previous_accepted_adapter=lambda: prior["adapter_for"](prior_proof["verification"]),
        BEFORE=BEFORE, AFTER=AFTER, PERIOD_KEYS=PERIOD_KEYS, FROZEN_SAMPLES=SAMPLES, gate=observed, bound=managed.bound)
    exec(compile(adapted_source(source), str(DRIVER), "exec"), context)
    input_evidence, terminal, review = (context[key] for key in ("input_evidence", "terminal", "review"))

    @cache
    def actual_inputs():
        stage, admission, launch, phase, refs = input_evidence()
        verify_staged_predecessors(stage)
        need(refs["prior_formal"] == pin(W27_FORMAL) and refs["prior_terminal"] == read(W27_FORMAL)["actual_native_terminal"],
             "WAVE28_ACTUAL_FORMAL_PREDECESSOR_DRIFT")
        return stage, admission, launch, phase, refs | {"accepted_wave27_adoption_driver": pin(W27_CODE)}

    @cache
    def actual_terminal():
        value = terminal()
        receipt = exact(managed.BOARD / "NATIVE_TERMINAL_READBACK.json", observed["native_readback"])
        common = {key: item for key, item in value.items() if key not in {"original_launch", "publication_baseline"}}
        need(receipt == common | {"order": observed["order"], "staging": observed["stage"], "wave28_scope": SCOPE},
             "WAVE28_ACTUAL_TERMINAL_REPLAY_DRIFT")
        return value

    def independent_review():
        actual_terminal()
        state = context["read_baseline"](context["load_context"]()["base"])
        snapshot = context["FIXTURE"] / "admission-baseline/control"
        if not snapshot.exists():
            context["copy_to"](snapshot.parent, state["raw"])
        need(context["raw_book"](snapshot) == state["raw"], "WAVE28_PRIVATE_ADMISSION_BASELINE_DRIFT")
        return review()

    context.update(input_evidence=actual_inputs, terminal=actual_terminal, review=independent_review)
    return context


for name in ("post_command", "checked_review", "review_once", "require_actual_post", "ledger_readback",
             "final_readback", "start_post", "main"):
    globals()[name] = reuse(getattr(older, name))
checked_post_wait = reuse(older.original_checked_post_wait)


if __name__ == "__main__":
    try:
        result, code = main(sys.argv[1:])
        print(json.dumps(result, ensure_ascii=False))
        raise SystemExit(code)
    except (AssertionError, KeyError, OSError, RuntimeError, ValueError, TypeError, subprocess.SubprocessError) as issue:
        print(json.dumps({"status": "WAVE28_ADOPTION_PENDING_OR_REFUSED", "scope": SCOPE, "reason": str(issue)},
                         ensure_ascii=False), file=sys.stderr)
        raise SystemExit(75)

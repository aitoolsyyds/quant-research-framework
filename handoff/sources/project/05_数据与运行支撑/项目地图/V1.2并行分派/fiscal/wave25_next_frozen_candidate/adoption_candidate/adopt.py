"""Wave25 real A/B custody and original Wave24 fiscal three-book transaction."""
from functools import cache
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
sys.path.insert(0, str(WAVE))
import managed as native

SCOPE, PERIOD_KEYS, SAMPLES = native.SCOPE, native.EXPECTED, native.SAMPLES
BEFORE, AFTER = (124, 47742696), (126, 48521592)
PREVIOUS = native.F.PRIOR
OWNER = "REF_REDACTED"
W24 = native.F.W24
W24_DIR = W24 / "adoption_candidate"
W24_CODE = W24_DIR / "adopt.py"
W24_SHA = "3241ce8493d54520a644eeccaccdb8803f04ead1143c80656b9243db28213810"
W24_FINAL, W24_FORMAL = W24_DIR / "FINAL_READBACK.json", W24_DIR / "FORMAL_ACCEPTANCE.json"
MANAGED_HASH = "6d4970c5ba79f435bae5c31f70784433119929e2e35db3889aa5c5eef900803a"
NATIVE_OWNER = native.HOME.name
RESULT_NAME = "PASS_FISCAL_202004_202005_OFFICIAL"
REVIEW_NAME = "PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE25_EVIDENCE"
POST_ROLE = "FORMAL_FISCAL_POST"
FINAL, FORMAL = HERE / "FINAL_READBACK.json", HERE / "FORMAL_ACCEPTANCE.json"
BINDING, REVIEW = HERE / "ADOPTION_BINDING.json", HERE / "INDEPENDENT_REVIEW.json"
TERMINAL = HERE / "NATIVE_TERMINAL_READBACK.json"
LOCK = native.staged_source.LOCK
need, read, pin, exact = native.need, native.P.read, native.P.pin, native.P.exact


@cache
def prior_driver():
    need(pin(W24_CODE)["sha256"] == W24_SHA, "WAVE24_ORIGINAL_ADOPTION_DRIVER_CHANGED")
    original = native.W24
    managed = sys.modules["managed"]
    sys.modules[original.__name__] = original
    try:
        sys.modules["managed"] = original
        spec = spec_from_file_location("_wave25_prior_w24_adoption", W24_CODE)
        module = module_from_spec(spec)
        spec.loader.exec_module(module)
    finally:
        sys.modules["managed"] = managed
    return module


@cache
def source_engine():
    need(pin(native.CODE)["sha256"] == MANAGED_HASH, "WAVE25_MANAGED_RELEASE_DRIFT")
    return prior_driver().source_engine()


@cache
def previous_engine():
    previous = prior_driver()
    final = exact(W24_FINAL, pin(W24_FINAL))
    formal = exact(W24_FORMAL, final["formal_receipt"])
    batch = previous.checked_review()
    proof = batch[3]
    board = Path(final["post_wait"]["path"]).parent
    need(board.parent == W24_DIR and board.name in ("post-001", "post-002"), "EXACT_W24_FORMAL_OWNER_REQUIRED")
    wait_ref, wait = previous.checked_post_wait(board, previous.post_command(*batch[:2]), batch)
    need(final["status"] == "WAVE24_FISCAL124_READBACK" and final["scope"] == PREVIOUS
         and formal["status"] == "PASS_FISCAL_202002_202003_OFFICIAL"
         and (formal["official_months"], formal["official_keys"]) == BEFORE and formal["added"] == [PREVIOUS]
         and final["native_wait"] == proof["wait"] and final["native_readback"] == proof["native_readback"]
         and final["same_inode_release"] == proof["release"] and final["post_wait"] == wait_ref
         and native.readiness.zero(wait["exit"]) and formal["repeat_added"] == 0,
         "ACTUAL_W24_FORMAL124_OR_ORIGINAL_APPROVAL_CHANGED")
    return previous.engine(), proof


def adapted_source(origin):
    source = prior_driver().adapted_source(origin)
    source = source.replace("202002_202003", "202004_202005").replace("WAVE24", "WAVE25")
    source = source.replace("FISCAL_122_MONTH_BASELINE_MOVED", "FISCAL_124_MONTH_BASELINE_MOVED")
    changes = (
        ('"prior_release": stage["predecessors"]["Wave23"]["release"],',
         '"prior_release": stage["predecessors"]["wave24_release"],'),
        ('"cross16_parent_wait": stage["predecessors"]["Cross16"]["wait"],\n'
         '               "cross16_exclusive_release": stage["predecessors"]["Cross16"]["release"],\n'
         '               "wave23_formal_parent": stage["predecessors"]["Wave23"]["formal_wait"],\n'
         '               "wave23_final": stage["predecessors"]["Wave23"]["final"],',
         '"cross26_parent_wait": stage["predecessors"]["last_actual_parent_wait"],\n'
         '               "cross26_exclusive_release": stage["predecessors"]["last_same_inode_release"],\n'
         '               "cross26_formal_parent": stage["predecessors"]["last_formal_wait"],\n'
         '               "cross26_final": stage["predecessors"]["last_final_readback"],'),
        ('event["added_keys"] == 779_868', 'event["added_keys"] == 781_164'),
    )
    for old, new in changes:
        need(source.count(old) == 1, "ORIGINAL_ADOPTION_EVIDENCE_ADDRESS_CHANGED:" + old)
        source = source.replace(old, new)
    return source


def reuse(fn):
    def relabel(value):
        if isinstance(value, str):
            # The sealed Wave25 native terminal still names this field wave24_scope.
            return value.replace("WAVE24_", "WAVE25_").replace(
                "WAVE25_FISCAL124_READBACK", "WAVE25_FISCAL126_READBACK").replace("WAVE24_FISCAL124", "WAVE25_FISCAL126")
        if isinstance(value, CodeType):
            return value.replace(co_consts=tuple(relabel(item) for item in value.co_consts))
        return value
    result = FunctionType(relabel(fn.__code__), globals(), fn.__name__, fn.__defaults__, fn.__closure__)
    result.__kwdefaults__ = fn.__kwdefaults__
    return result


@cache
def engine():
    observed = native_custody()
    origin = source_engine()
    previous, prior_proof = previous_engine()
    facade = SimpleNamespace(**native.runtime())
    facade.ISSUER, facade.previous = OWNER, SimpleNamespace(SCOPE=PREVIOUS)
    need(pin(native.PIN)["sha256"] == native.FROZEN_SHA and facade.HOME == native.HOME == WAVE / "attempt-001",
         "WAVE25_EXACT_NATIVE_AND_FROZEN_OWNER_REQUIRED")
    context = dict(__file__=str(DRIVER), __name__="_wave25_original_three_book_engine",
                   settings=(HERE, native.HOME, facade), previous_adoption=origin.accepted_engine,
                   PREVIOUS=PREVIOUS, original_prior_receipts=previous["PRIOR"], OLD_FORMAL=W24_FORMAL,
                   previous_accepted_adapter=lambda: previous["adapter_for"](prior_proof["verification"]),
                   BEFORE=BEFORE, AFTER=AFTER, PERIOD_KEYS=PERIOD_KEYS, FROZEN_SAMPLES=SAMPLES, gate=observed,
                   bound=native.bound)
    exec(compile(adapted_source(origin), str(DRIVER), "exec"), context)
    inputs, terminal, review = (context[key] for key in ("input_evidence", "terminal", "review"))

    @cache
    def source_inputs():
        stage, admission, launch, phase, refs = inputs()
        predecessors = stage["predecessors"]
        retained = {key: v for key, v in predecessors.items() if key != "current_bookkeeping"}
        native.retained_refs(retained)
        need(predecessors["wave24_fiscal_receipt"] == pin(W24_FORMAL)
             and refs["prior_terminal"] == native.bound(refs["prior_formal"])["actual_native_terminal"],
             "WAVE25_W24_ACTUAL_FORMAL_EVIDENCE_CHANGED")
        return stage, admission, launch, phase, refs | {"accepted_wave24_adoption_driver": pin(W24_CODE)}

    @cache
    def original_terminal():
        value = terminal()
        receipt = exact(native.BOARD / "NATIVE_TERMINAL_READBACK.json", observed["native_readback"])
        common = {key: v for key, v in value.items() if key not in {"original_launch", "publication_baseline"}}
        need(receipt == common | {"order": observed["order"], "staging": observed["stage"],
                                  "wave24_scope": SCOPE}, "WAVE25_REAL_TERMINAL_REPLAY_CHANGED")
        return value

    def independent_review():
        original_terminal()
        state = context["read_baseline"](context["load_context"]()["base"])
        snapshot = context["FIXTURE"] / "admission-baseline/control"
        if not snapshot.exists():
            context["copy_to"](snapshot.parent, state["raw"])
        need(context["raw_book"](snapshot) == state["raw"], "WAVE25_PRIVATE_BASELINE_DRIFT")
        return review()

    context.update(input_evidence=source_inputs, terminal=original_terminal, review=independent_review)
    return context


# Supply the field names used by the original driver without editing the sealed native module.
older = prior_driver()
for name in ("native_custody", "post_command", "checked_review", "review_once", "checked_post_wait",
             "require_actual_post", "ledger_readback", "final_readback", "start_post", "main"):
    globals()[name] = reuse(getattr(older, name))

native = SimpleNamespace(**vars(native) | {"SOURCE_STAGE": native.FROZEN_SHA,
    "frozen": SimpleNamespace(TASK_ID=native.F.ID)})


if __name__ == "__main__":
    try:
        result, code = main(sys.argv[1:])
        print(json.dumps(result, ensure_ascii=False))
        raise SystemExit(code)
    except (AssertionError, KeyError, OSError, RuntimeError, ValueError, TypeError, subprocess.SubprocessError) as issue:
        print(json.dumps({"status": "WAVE25_ADOPTION_PENDING_OR_REFUSED", "scope": SCOPE, "reason": str(issue)},
                         ensure_ascii=False), file=sys.stderr)
        raise SystemExit(75)

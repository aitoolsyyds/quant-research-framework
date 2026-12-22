"""Wave26 original independent review and recoverable three-book fiscal transaction."""
from contextlib import contextmanager
from functools import cache
from importlib.util import module_from_spec, spec_from_file_location
from inspect import getsource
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
BEFORE, AFTER = native.F.EXPECTED_BASE, native.F.AFTER
PREVIOUS = native.F.PRIOR
OWNER = native.custody.OWNER
W25_DIR = native.F.W25_ADOPT
W25_CODE = W25_DIR / "adopt.py"
W25_SHA = "0afab8a3bb94bb00050bba2228d9ce0a1497a1e8dfe1257f02b6a30546a9b4ff"
W25_FINAL, W25_FORMAL = W25_DIR / "FINAL_READBACK.json", W25_DIR / "FORMAL_ACCEPTANCE.json"
MANAGED_HASH = "67a5cfbed8760e4830d94270fa1748a7f4564be2561b22401401cb861e1fa325"
NATIVE_OWNER = native.HOME.name
RESULT_NAME = "PASS_FISCAL_202006_202007_OFFICIAL"
REVIEW_NAME = "PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE26_EVIDENCE"
POST_ROLE = "FORMAL_FISCAL_POST"
FINAL, FORMAL = HERE / "FINAL_READBACK.json", HERE / "FORMAL_ACCEPTANCE.json"
BINDING, REVIEW = HERE / "ADOPTION_BINDING.json", HERE / "INDEPENDENT_REVIEW.json"
TERMINAL = HERE / "NATIVE_TERMINAL_READBACK.json"
LOCK = native.staged_source.LOCK
need, read, pin, exact = native.need, native.P.read, native.P.pin, native.P.exact


@cache
def prior_driver():
    need(pin(W25_CODE)["sha256"] == W25_SHA, "WAVE25_ORIGINAL_ADOPTION_DRIVER_CHANGED")
    original = native.W25
    for module, path, digest in ((original, native.W25_CODE, native.W25_SHA),
                                 (original.W24, original.W24_CODE, original.W24_SHA)):
        need(Path(module.__file__).resolve() == path and pin(path)["sha256"] == digest,
             "WAVE26_ORIGINAL_PREDECESSOR_MODULE_CHANGED")
        need(sys.modules.setdefault(module.__name__, module) is module,
             "WAVE26_ORIGINAL_PREDECESSOR_MODULE_NAME_COLLISION")
    managed = sys.modules["managed"]
    spec = spec_from_file_location("_wave26_prior_w25_adoption", W25_CODE)
    module = module_from_spec(spec)
    try:
        sys.modules["managed"] = original
        spec.loader.exec_module(module)
    finally:
        sys.modules["managed"] = managed
    return module


@contextmanager
def original_custody_import():
    # Wave22 historically imports its own local module by the bare name custody.
    current = sys.modules.pop("custody", None)
    try:
        yield
    finally:
        sys.modules.pop("custody", None)
        if current is not None:
            sys.modules["custody"] = current


@cache
def source_engine():
    need(pin(native.CODE)["sha256"] == MANAGED_HASH, "WAVE26_MANAGED_RELEASE_DRIFT")
    with original_custody_import():
        return prior_driver().source_engine()


def adapted_source(origin):
    source = prior_driver().adapted_source(origin)
    source = source.replace("202004_202005", "202006_202007").replace("WAVE25", "WAVE26")
    before = (
        '"prior_release": stage["predecessors"]["wave24_release"],\n'
        '               "cross26_parent_wait": stage["predecessors"]["last_actual_parent_wait"],\n'
        '               "cross26_exclusive_release": stage["predecessors"]["last_same_inode_release"],\n'
        '               "cross26_formal_parent": stage["predecessors"]["last_formal_wait"],\n'
        '               "cross26_final": stage["predecessors"]["last_final_readback"],'
    )
    after = (
        '"prior_release": stage["predecessors"]["fiscal126"]["release"],\n'
        '               "wave25_formal_wait": stage["predecessors"]["fiscal126"]["post_wait"],\n'
        '               "wave25_final": stage["predecessors"]["fiscal126"]["final"],\n'
        '               "price77_formal_wait": stage["predecessors"]["price77_64"]["post_wait"],\n'
        '               "price77_exclusive_release": stage["predecessors"]["price77_64"]["formal_same_inode_release"],\n'
        '               "price77_final": stage["predecessors"]["price77_64"]["final"],'
    )
    for old, new in ((before, after), ('event["added_keys"] == 781_164', 'event["added_keys"] == 778_896'),
                     ("FISCAL_110_MONTH_BASELINE_MOVED", "FISCAL_126_MONTH_BASELINE_MOVED")):
        need(source.count(old) == 1, "WAVE25_EXACT_ADOPTION_TEMPLATE_CHANGED:" + old)
        source = source.replace(old, new)
    return source


def use_exact_historical_producer_identity():
    """Keep the sealed orphan evidence and identify its former writer by launch identity."""
    module = sys.modules["_fiscal606607_orphan_api_v1"]
    path = Path(module.__file__).resolve()
    need(path.name == "api.py" and path.parent.name == "fiscal201606_201607_orphan_readback_v1"
         and pin(path)["sha256"] == "c3ea2fd5bfd0d6a14b49f779cb6b7afddfdfde553eaf359cf738dc8863f7b277",
         "WAVE26_ORPHAN_VERIFIER_REFERENCE_CHANGED")
    original = getsource(module.disappeared)
    old = "v.process_identity(29543)is None"
    fixed = "v.process_identity(29543) != tuple(p['target_identity'])"
    need(original.count(old) == 1, "WAVE26_ORPHAN_PRODUCER_CONDITION_CHANGED")
    namespace = module.disappeared.__globals__.copy()
    exec(compile(original.replace(old, fixed), str(path) + ":exact_historical_producer_identity", "exec"), namespace)
    module.disappeared = namespace["disappeared"]


def reuse(fn):
    def label(value):
        if isinstance(value, str):
            return value.replace("WAVE25_", "WAVE26_").replace(
                "WAVE26_FISCAL126", "WAVE26_FISCAL128")
        if isinstance(value, CodeType):
            return value.replace(co_consts=tuple(label(item) for item in value.co_consts))
        return value

    result = FunctionType(label(fn.__code__), globals(), fn.__name__, fn.__defaults__, fn.__closure__)
    result.__kwdefaults__ = fn.__kwdefaults__
    return result


def verify_commit_layout(stage, proof, root):
    need(list(proof["commit_pins"]) == list(PERIOD_KEYS) and list(stage["calendar"]) == list(PERIOD_KEYS),
         "WAVE26_WRONG_ADOPTION_MONTHS")
    unique = set()
    for period, pins in proof["commit_pins"].items():
        frozen = stage["calendar"][period]
        need(len(pins) == len(frozen["keys_by_bucket"]) == 64, "WAVE26_WRONG_ADOPTION_BUCKET_CARDINALITY")
        for bucket, ref in enumerate(pins):
            path = root / f"period={period}" / f"bucket={bucket:02}" / "commit.json"
            need(ref["path"] == str(path) and ref["path"] not in unique, "WAVE26_CROSS_BUCKET_OR_OLD_COMMIT_REFERENCE")
            row = exact(path, ref)
            need(row["bucket"] == bucket and row["period"] == period and row["origin"] == "REAL"
                 and row["status"] == "COLUMNAR_BUCKET_ROUNDTRIP_VERIFIED"
                 and row["keys"] == frozen["keys_by_bucket"][f"{bucket:02}"]
                 and row["decision_at"] == frozen["decision_at"], "WAVE26_BUCKET_COMMIT_CONTENT_DRIFT")
            unique.add(ref["path"])


def verify_staged_predecessors(stage):
    trail = stage["predecessors"]
    last = trail["price77_64"]
    fiscal = trail["fiscal126"]
    lock = stage["shared_lock"]
    C, F = native.custody, native.F
    need(trail["same_inode"] == lock and trail["queue"]["scheduler_row"]["identity"] == F.ID
         and trail["queue"]["native_task"]["id"] == SCOPE and len(stage["prepared_manifest"]) == 709
         and last["formal_axis_counts"] == [64, 277130, 2590, 5180]
         and fiscal["final"] == pin(W25_FINAL) and fiscal["formal"] == pin(W25_FORMAL)
         and stage["baseline"]["prior_formal_receipt"] == fiscal["formal"], "WAVE26_WRONG_PREDECESSOR_STAGE_SOURCE")
    # PRICE77 is still the same fixed-endpoint axis after the new fiscal append.
    # Only use current coherent books here to read the unchanged PRICE77 axis.
    latest = {name: pin(F.CONTROL / name) for name in F.BOOKS}
    observed_price = C.price77_final({"formal_books": latest}, fiscal, lock)
    need(observed_price == last and last["formal_post_wait_at"] == trail["cross_release_at"],
         "WAVE26_PRICE77_ORIGINAL_FORMAL64_NOT_THE_ADMITTED_PREDECESSOR")
    need(latest == {name: pin(F.CONTROL / name) for name in F.BOOKS}, "WAVE26_BOOKS_CHANGED_DURING_PRICE77_READBACK")


older = prior_driver()
base_native_custody = reuse(older.native_custody)


def native_custody():
    need(pin(native.CODE)["sha256"] == MANAGED_HASH, "WAVE26_EVIDENCE_WRONG_MANAGED_RELEASE")
    observed = base_native_custody()
    stage = exact(native.STAGING, observed["stage"])
    proof = exact(native.HOME / "VERIFICATION.json", observed["verification"])
    frozen = exact(native.PIN, stage["source_preflight"])
    need(stage["source_preflight"]["sha256"] == native.FROZEN_SHA
         and proof["task_identity"] == native.F.ID and proof["strict_publication_PIT_verified"] is False
         and proof["all_keys_independent_arithmetic"] is False
         and stage["prepared_manifest"] == frozen["A_metadata"]["frozen_members"]
         and all(stage["calendar"][m]["keys_by_bucket"] == frozen["per_month"][m]["keys_by_bucket"]
                 and stage["calendar"][m]["full_key_sha256"] == frozen["per_month"][m]["full_key_sha256"]
                 and stage["expected"][m]["frozen_key_sha256"] == frozen["per_month"][m]["independent"]["expected_key_sha256"]
                 for m in PERIOD_KEYS), "WAVE26_FROZEN_A_B_KEYS_OR_PUBLICATION_FLAG_DRIFT")
    verify_staged_predecessors(stage)
    verify_commit_layout(stage, proof, native.OUT)
    return observed


@cache
def previous_engine():
    final = exact(W25_FINAL, pin(W25_FINAL))
    formal = exact(W25_FORMAL, final["formal_receipt"])
    with original_custody_import():
        checked = older.checked_review()
        proof = checked[3]
        board = Path(final["post_wait"]["path"]).parent
        need(board.parent == W25_DIR and board.name in ("post-001", "post-002"), "EXACT_WAVE25_FORMAL_OWNER_REQUIRED")
        wait_ref, wait = older.checked_post_wait(board, older.post_command(*checked[:2]), checked)
        previous = older.engine()
    need(final["status"] == "WAVE25_FISCAL126_READBACK" and final["scope"] == PREVIOUS
         and formal["status"] == "PASS_FISCAL_202004_202005_OFFICIAL"
         and (formal["official_months"], formal["official_keys"]) == BEFORE and formal["added"] == [PREVIOUS]
         and final["native_wait"] == proof["wait"] and final["native_readback"] == proof["native_readback"]
         and final["same_inode_release"] == proof["release"] and final["post_wait"] == wait_ref
         and native.readiness.zero(wait["exit"]) and formal["repeat_added"] == 0,
         "ACTUAL_WAVE25_FORMAL126_ORIGINAL_APPROVAL_CHANGED")
    return previous, proof


@cache
def engine():
    observed = native_custody()
    origin = source_engine()
    previous, prior_proof = previous_engine()
    use_exact_historical_producer_identity()
    facade = SimpleNamespace(**native.runtime())
    facade.ISSUER, facade.previous = OWNER, SimpleNamespace(SCOPE=PREVIOUS)
    need(pin(native.PIN)["sha256"] == native.FROZEN_SHA and facade.HOME == native.HOME == WAVE / "attempt-001",
         "WAVE26_EXACT_NATIVE_AND_FROZEN_OWNER_REQUIRED")
    context = dict(__file__=str(DRIVER), __name__="_wave26_original_three_book_engine",
        settings=(HERE, native.HOME, facade), previous_adoption=origin.accepted_engine,
        PREVIOUS=PREVIOUS, original_prior_receipts=previous["PRIOR"], OLD_FORMAL=W25_FORMAL,
        previous_accepted_adapter=lambda: previous["adapter_for"](prior_proof["verification"]),
        BEFORE=BEFORE, AFTER=AFTER, PERIOD_KEYS=PERIOD_KEYS, FROZEN_SAMPLES=SAMPLES, gate=observed, bound=native.bound)
    exec(compile(adapted_source(origin), str(DRIVER), "exec"), context)
    inputs, terminal, review = (context[key] for key in ("input_evidence", "terminal", "review"))

    @cache
    def source_inputs():
        stage, admission, launch, phase, refs = inputs()
        retained = {key: v for key, v in stage["predecessors"].items() if key != "current_bookkeeping"}
        native.retained_refs(retained)
        need(refs["prior_formal"] == pin(W25_FORMAL) and refs["prior_terminal"] == native.bound(refs["prior_formal"])["actual_native_terminal"],
             "WAVE26_WAVE25_ACTUAL_FORMAL_EVIDENCE_CHANGED")
        return stage, admission, launch, phase, refs | {"accepted_wave25_adoption_driver": pin(W25_CODE)}

    @cache
    def original_terminal():
        value = terminal()
        receipt = exact(native.BOARD / "NATIVE_TERMINAL_READBACK.json", observed["native_readback"])
        common = {key: v for key, v in value.items() if key not in {"original_launch", "publication_baseline"}}
        need(receipt == common | {"order": observed["order"], "staging": observed["stage"], "wave24_scope": SCOPE},
             "WAVE26_REAL_TERMINAL_REPLAY_CHANGED")
        return value

    def independent_review():
        original_terminal()
        state = context["read_baseline"](context["load_context"]()["base"])
        snapshot = context["FIXTURE"] / "admission-baseline/control"
        if not snapshot.exists():
            context["copy_to"](snapshot.parent, state["raw"])
        need(context["raw_book"](snapshot) == state["raw"], "WAVE26_PRIVATE_BASELINE_DRIFT")
        return review()

    context.update(input_evidence=source_inputs, terminal=original_terminal, review=independent_review)
    return context


for name in ("post_command", "checked_review", "review_once", "checked_post_wait", "require_actual_post",
             "ledger_readback", "final_readback", "start_post", "main"):
    globals()[name] = reuse(getattr(older, name))

native = SimpleNamespace(**vars(native) | {"SOURCE_STAGE": native.FROZEN_SHA,
    "frozen": SimpleNamespace(TASK_ID=native.F.ID)})


if __name__ == "__main__":
    try:
        result, code = main(sys.argv[1:])
        print(json.dumps(result, ensure_ascii=False))
        raise SystemExit(code)
    except (AssertionError, KeyError, OSError, RuntimeError, ValueError, TypeError, subprocess.SubprocessError) as issue:
        print(json.dumps({"status": "WAVE26_ADOPTION_PENDING_OR_REFUSED", "scope": SCOPE, "reason": str(issue)},
                         ensure_ascii=False), file=sys.stderr)
        raise SystemExit(75)

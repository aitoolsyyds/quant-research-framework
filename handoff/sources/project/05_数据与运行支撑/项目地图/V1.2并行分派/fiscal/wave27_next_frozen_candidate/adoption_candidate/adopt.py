"""Review the actual Wave27 pair and reuse the accepted three-book fiscal transaction."""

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
MANAGED_HASH = "8edf5cd39974c935cba33fc6d9bf64739e901bb98afe2d2db19e5b6ef78f8620"
CUSTODY_HASH = "ab341437b478cc5aa2adb80198b942060c7410b5a7c99c092af9b9413b3e35d7"
MANAGED_RELEASE_HASH = "4725369d5ece0ed28ee2ebe9d291d6052d7662bb8dc9841eb9a2370039e3765e"
W26_DIR = WAVE.with_name("wave26_next_frozen_candidate") / "adoption_candidate"
W26_CODE = W26_DIR / "adopt.py"
W26_HASH = "bcdc53befee688046e2ade05041f411f4a3d6cfd321c10bcc8f09a27ea8f462b"
W26_FINAL, W26_FORMAL = W26_DIR / "FINAL_READBACK.json", W26_DIR / "FORMAL_ACCEPTANCE.json"


def load(name, file, digest):
    if file.resolve() != file or sha256(file.read_bytes()).hexdigest() != digest:
        raise ValueError("WAVE27_PINNED_CODE_OR_RELEASE_DRIFT:" + str(file))
    spec = spec_from_file_location(name, file)
    module = module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def checked_sources():
    release_path = MANAGED / "RELEASE.json"
    if sha256(release_path.read_bytes()).hexdigest() != MANAGED_RELEASE_HASH:
        raise ValueError("WAVE27_MANAGED_RELEASE_CHANGED")
    release = json.loads(release_path.read_bytes())
    if release["status"] != "WAVE27_MANAGED_A_B_CANDIDATE_READBACK_SEALED":
        raise ValueError("WAVE27_MANAGED_RELEASE_NOT_ACCEPTED")
    for name, digest in (("managed.py", MANAGED_HASH), ("custody.py", CUSTODY_HASH)):
        path = MANAGED / name
        ref = release["files"][name]
        if ref != {"path": str(path), "bytes": path.stat().st_size, "sha256": digest} or sha256(path.read_bytes()).hexdigest() != digest:
            raise ValueError("WAVE27_MANAGED_RELEASE_CHILD_CHANGED:" + name)
    return release


checked_sources()
sys.path.insert(0, str(MANAGED))
managed = load("managed", MANAGED / "managed.py", MANAGED_HASH)
SCOPE, PERIOD_KEYS, SAMPLES = managed.SCOPE, managed.EXPECTED, managed.SAMPLES
BEFORE, AFTER = managed.BASELINE, (130, 50_102_712)
PREVIOUS, OWNER = managed.F.PREREQUISITE, managed.custody.ISSUER
NATIVE_OWNER = managed.HOME.name
RESULT_NAME = "PASS_FISCAL_202008_202009_OFFICIAL"
REVIEW_NAME = "PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE27_EVIDENCE"
POST_ROLE = "FORMAL_FISCAL_POST"
FINAL, FORMAL = HERE / "FINAL_READBACK.json", HERE / "FORMAL_ACCEPTANCE.json"
BINDING, REVIEW = HERE / "ADOPTION_BINDING.json", HERE / "INDEPENDENT_REVIEW.json"
TERMINAL = HERE / "NATIVE_TERMINAL_READBACK.json"
LOCK = managed.staged_source.LOCK
need, read, pin, exact = managed.need, managed.P.read, managed.P.pin, managed.P.exact


@contextmanager
def prior_imports():
    names = ("managed", "custody")
    present = {name: sys.modules.pop(name, None) for name in names}
    try:
        sys.modules["managed"] = managed.W26
        yield
    finally:
        for name, module in present.items():
            if module is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = module


@cache
def prior_driver():
    with prior_imports():
        return load("_wave27_prior_actual_wave26_adoption", W26_CODE, W26_HASH)


@cache
def source_engine():
    with prior_imports():
        return prior_driver().source_engine()


def adapted_source(origin):
    source = prior_driver().adapted_source(origin)
    prior_trail = (
        '"prior_release": stage["predecessors"]["fiscal126"]["release"],\n'
        '               "wave25_formal_wait": stage["predecessors"]["fiscal126"]["post_wait"],\n'
        '               "wave25_final": stage["predecessors"]["fiscal126"]["final"],\n'
        '               "price77_formal_wait": stage["predecessors"]["price77_64"]["post_wait"],\n'
        '               "price77_exclusive_release": stage["predecessors"]["price77_64"]["formal_same_inode_release"],\n'
        '               "price77_final": stage["predecessors"]["price77_64"]["final"],'
    )
    new_trail = (
        '"prior_release": stage["predecessors"]["fiscal128"]["release"],\n'
        '               "wave26_formal_wait": stage["predecessors"]["fiscal128"]["formal_parent"],\n'
        '               "wave26_final": stage["predecessors"]["fiscal128"]["final"],\n'
        '               "daily_month_formal": stage["predecessors"]["daily_month"],\n'
        '               "cross26_final": stage["predecessors"]["cross26"]["final"],\n'
        '               "cross26_exclusive_release": stage["predecessors"]["cross26"]["same_inode_release"],\n'
        '               "tech265_actual_parent": stage["predecessors"]["tech265"]["parent"],\n'
        '               "tech265_exclusive_release": stage["predecessors"]["tech265"]["release"],\n'
        '               "tech265_release_wait": stage["predecessors"]["tech265"]["release_wait"],'
    )
    for old, new in ((prior_trail, new_trail), ('event["added_keys"] == 778_896', 'event["added_keys"] == 784_080'),
                     ("FISCAL_126_MONTH_BASELINE_MOVED", "FISCAL_128_MONTH_BASELINE_MOVED")):
        need(source.count(old) == 1, "WAVE26_ACCEPTED_ADOPTION_TEMPLATE_CHANGED:" + old)
        source = source.replace(old, new)
    return source.replace("202006_202007", "202008_202009").replace("WAVE26", "WAVE27")


def reuse(fn):
    def replace(value):
        if isinstance(value, str):
            # The sealed native writer retains this historical JSON field name.
            # The actual scope is still compared with this batch on every read.
            return value.replace("WAVE26_FISCAL128", "WAVE27_FISCAL130").replace("WAVE26_", "WAVE27_")
        if isinstance(value, CodeType):
            return value.replace(co_consts=tuple(replace(item) for item in value.co_consts))
        return value

    result = FunctionType(replace(fn.__code__), globals(), fn.__name__, fn.__defaults__, fn.__closure__)
    result.__kwdefaults__ = fn.__kwdefaults__
    return result


older = prior_driver()
base_native_custody = reuse(older.base_native_custody)
verify_commit_layout = reuse(older.verify_commit_layout)


def verify_staged_predecessors(stage):
    preview_ref = checked_sources()["files"]["ACTUAL_PREVIEW.json"]
    preview = exact(MANAGED / "ACTUAL_PREVIEW.json", preview_ref)
    chain = stage["predecessors"]
    immutable = {key: value for key, value in chain.items() if key != "current_bookkeeping"}
    expected = {key: value for key, value in preview["predecessors"].items() if key != "current_bookkeeping"}
    need(immutable == expected and immutable["same_inode"] == stage["shared_lock"]
         and immutable["fiscal128"]["final"] == pin(W26_FINAL) and immutable["fiscal128"]["official"] == pin(W26_FORMAL)
         and stage["baseline"]["prior_formal_receipt"] == immutable["fiscal128"]["official"]
         and (stage["baseline"]["official_months"], stage["baseline"]["official_keys"]) == BEFORE
         and immutable["queue"]["scheduler_row"]["identity"] == managed.F.OWNER
         and immutable["queue"]["native_task"]["id"] == SCOPE
         and stage["implementation"] == pin(managed.CODE)
         and immutable["cross_release_at"] == immutable["tech265"]["last_predecessor_at"],
         "WAVE27_EXACT_STAGED_FISCAL128_DAILY_CROSS_TECH_CHAIN_REQUIRED")
    managed.retained_refs(immutable)


def native_custody():
    checked_sources()
    observed = base_native_custody()
    stage = exact(managed.STAGING, observed["stage"])
    proof = exact(managed.HOME / "VERIFICATION.json", observed["verification"])
    frozen = exact(managed.PIN, stage["source_preflight"])
    need(stage["source_preflight"]["sha256"] == managed.FROZEN_SHA and proof["task_identity"] == managed.F.OWNER
         and proof["strict_publication_PIT_verified"] is False and proof["all_keys_independent_arithmetic"] is False
         and stage["prepared_manifest"] == frozen["A_metadata"]["frozen_members"] and len(stage["prepared_manifest"]) == 709
         and all(stage["calendar"][month]["keys_by_bucket"] == frozen["per_month"][month]["keys_by_bucket"]
                 and stage["calendar"][month]["full_key_sha256"] == frozen["per_month"][month]["full_key_sha256"]
                 and stage["expected"][month]["frozen_key_sha256"] == frozen["per_month"][month]["independent"]["expected_key_sha256"]
                 for month in PERIOD_KEYS), "WAVE27_FROZEN_MONTH_A_B_KEY_AND_PIT_SCOPE_DRIFT")
    verify_staged_predecessors(stage)
    verify_commit_layout(stage, proof, managed.OUT)
    return observed


@cache
def previous_engine():
    final = exact(W26_FINAL, pin(W26_FINAL))
    formal = exact(W26_FORMAL, final["formal_receipt"])
    with prior_imports():
        checked = older.checked_review()
        proof = checked[3]
        board = Path(final["post_wait"]["path"]).parent
        need(board.parent == W26_DIR and board.name in ("post-001", "post-002"), "EXACT_WAVE26_APPROVED_BOOK_OWNER_REQUIRED")
        wait_ref, wait = older.checked_post_wait(board, older.post_command(*checked[:2]), checked)
        # The accepted engine retains the PID identity, registered predecessor modules, and time import corrections.
        previous = older.engine()
    need(final["status"] == "WAVE26_FISCAL128_READBACK" and final["scope"] == PREVIOUS
         and formal["status"] == "PASS_FISCAL_202006_202007_OFFICIAL"
         and (formal["official_months"], formal["official_keys"]) == BEFORE and formal["added"] == [PREVIOUS]
         and final["native_wait"] == proof["wait"] and final["native_readback"] == proof["native_readback"]
         and final["same_inode_release"] == proof["release"] and final["post_wait"] == wait_ref
         and managed.readiness.zero(wait["exit"]) and formal["repeat_added"] == 0,
         "WAVE27_ACTUAL_WAVE26_FORMAL128_ORIGINAL_APPROVAL_CHANGED")
    return previous, proof


@cache
def engine():
    observed = native_custody()
    source = source_engine()
    previous, prior_proof = previous_engine()
    facade = SimpleNamespace(**managed.runtime())
    facade.ISSUER, facade.previous = OWNER, SimpleNamespace(SCOPE=PREVIOUS)
    need(facade.HOME == managed.HOME == MANAGED / "attempt-001", "WAVE27_EXACT_MANAGED_ATTEMPT_OWNER_REQUIRED")
    context = dict(__file__=str(DRIVER), __name__="_wave27_original_three_book_engine",
                   settings=(HERE, managed.HOME, facade), previous_adoption=source.accepted_engine,
                   PREVIOUS=PREVIOUS, original_prior_receipts=previous["PRIOR"], OLD_FORMAL=W26_FORMAL,
                   previous_accepted_adapter=lambda: previous["adapter_for"](prior_proof["verification"]),
                   BEFORE=BEFORE, AFTER=AFTER, PERIOD_KEYS=PERIOD_KEYS, FROZEN_SAMPLES=SAMPLES, gate=observed,
                   bound=managed.bound)
    exec(compile(adapted_source(source), str(DRIVER), "exec"), context)
    inputs, terminal, review = (context[key] for key in ("input_evidence", "terminal", "review"))

    @cache
    def actual_inputs():
        stage, admission, launch, phase, refs = inputs()
        verify_staged_predecessors(stage)
        need(refs["prior_formal"] == pin(W26_FORMAL) and refs["prior_terminal"] == read(W26_FORMAL)["actual_native_terminal"],
             "WAVE27_WAVE26_FORMAL_NATIVE_CHAIN_DRIFT")
        return stage, admission, launch, phase, refs | {"accepted_wave26_adoption_driver": pin(W26_CODE)}

    @cache
    def actual_terminal():
        value = terminal()
        receipt = exact(managed.BOARD / "NATIVE_TERMINAL_READBACK.json", observed["native_readback"])
        common = {key: item for key, item in value.items() if key not in {"original_launch", "publication_baseline"}}
        need(receipt == common | {"order": observed["order"], "staging": observed["stage"], "wave24_scope": SCOPE},
             "WAVE27_ACTUAL_TERMINAL_REPLAY_DRIFT")
        return value

    def independent_review():
        actual_terminal()
        state = context["read_baseline"](context["load_context"]()["base"])
        snapshot = context["FIXTURE"] / "admission-baseline/control"
        if not snapshot.exists():
            context["copy_to"](snapshot.parent, state["raw"])
        need(context["raw_book"](snapshot) == state["raw"], "WAVE27_PRIVATE_ADMISSION_BASELINE_DRIFT")
        return review()

    context.update(input_evidence=actual_inputs, terminal=actual_terminal, review=independent_review)
    return context


for name in ("post_command", "checked_review", "review_once", "checked_post_wait", "require_actual_post",
             "ledger_readback", "final_readback", "start_post", "main"):
    globals()[name] = reuse(getattr(older, name))

original_checked_post_wait = checked_post_wait


def checked_post_wait(board, command, evidence):
    if board != HERE / "post-001" or (board / "POST_LAUNCH.json").exists():
        return original_checked_post_wait(board, command, evidence)
    # This failed attempt actually returned before the formal child got a launch
    # marker. Preserve that absence. Only its exact retained failure can precede
    # a newly reviewed normal post-resume, whose launch is checked above.
    recovery = MANAGED / "moderator_follow/actual_release_argument_recovery"
    earlier = recovery / "review_before_post_parent_import_repair/ARCHIVE_CROSSWALK.json"
    earlier_ref = pin(earlier)
    need(earlier_ref["sha256"] == "c3c58c4989c92bb73e4d5fb2ae19f5c3e841ec70d68e9db20fce75230c5b08ad",
         "WAVE27_EXACT_ABORTED_FIRST_POST_CUSTODY_REQUIRED")
    archived = exact(earlier, earlier_ref)
    outer_path = recovery / "continued_controllers/fiscal_and_cross/01-fiscal-post-once.WAIT.json"
    outer = exact(outer_path, archived["actual_outer_failure"])
    outer_launch_path = outer_path.with_name("01-fiscal-post-once.LAUNCH.json")
    outer_launch = exact(outer_launch_path, outer["launch"])
    wait_path = board / "POST_WAIT.json"
    ref = pin(wait_path)
    wait = exact(wait_path, archived["actual_first_post_wait"])
    intent = exact(board / "POST_INTENT.json", wait["intent"])
    historical = archived["old_file_references"]
    previous_binding = historical["ADOPTION_BINDING.json"]
    previous_review = historical["INDEPENDENT_REVIEW.json"]
    for name, token in (("ADOPTION_BINDING.json", previous_binding), ("INDEPENDENT_REVIEW.json", previous_review)):
        need(pin(earlier.parent / name)["sha256"] == token["sha256"], "WAVE27_PRESERVED_PRIOR_REVIEW_DIGEST_CHANGED")
    stderr = json.loads((board / "post.stderr").read_bytes())
    need(stderr == {"status": "WAVE27_ADOPTION_PENDING_OR_REFUSED", "scope": SCOPE,
                    "reason": "WAVE27_FORMAL_ACTUAL_DISPATCH_REQUIRED"}
         and wait["launch"] is None and wait["source"] == "ACTUAL_PARENT_WAIT"
         and wait["scope"] == intent["scope"] == SCOPE and wait["role"] == intent["role"] == POST_ROLE
         and wait["exit"] == 75 and (board / "post.stdout").read_bytes() == b""
         and wait["stdout"] == pin(board / "post.stdout") and wait["stderr"] == pin(board / "post.stderr")
         and intent["argv"] == [*command[:-2], previous_binding["sha256"], previous_review["sha256"]]
         and intent["binding"] == previous_binding and intent["review"] == previous_review
         and intent["native_readback"] == evidence[3]["native_readback"]
         and outer["pid"] == outer_launch["pid"] and outer["exit"] == 1 and not outer["stdout"]
         and outer_launch["argv"][-4:] == ["attempt-001", "post-once", previous_binding["sha256"], previous_review["sha256"]]
         and "NameError: name 'os' is not defined" in outer["stderr"]
         and native.runtime()["A"].process_identity(wait["pid"]) is None,
         "WAVE27_PRIOR_FORMAL_FAILURE_WITHOUT_LAUNCH_NOT_PROVEN")
    native.readiness.ordered(outer_launch["at"], intent["at"], wait["at"], outer["at"])
    return ref, wait


native = SimpleNamespace(**vars(managed) | {"SOURCE_STAGE": managed.FROZEN_SHA, "frozen": SimpleNamespace(TASK_ID=managed.F.OWNER)})


if __name__ == "__main__":
    try:
        result, code = main(sys.argv[1:])
        print(json.dumps(result, ensure_ascii=False))
        raise SystemExit(code)
    except (AssertionError, KeyError, OSError, RuntimeError, ValueError, TypeError, subprocess.SubprocessError) as issue:
        print(json.dumps({"status": "WAVE27_ADOPTION_PENDING_OR_REFUSED", "scope": SCOPE, "reason": str(issue)},
                         ensure_ascii=False), file=sys.stderr)
        raise SystemExit(75)

"""Wave23 physical evidence review and the original recoverable fiscal journal."""
from functools import cache
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from types import SimpleNamespace

DRIVER = Path(__file__).resolve()
HERE = DRIVER.parent
WAVE = HERE.parent
sys.path.insert(0, str(WAVE))
import managed as native

SCOPE = native.SCOPE
PERIOD_KEYS = native.EXPECTED
SAMPLES = native.SAMPLES
BEFORE, AFTER = (120, 46181664), (122, 46961532)
PREVIOUS = native.staged_source.PRIOR
OWNER = "REF_REDACTED"
W22 = native.staged_source.OLD
W22_DIR = W22 / "adoption_candidate"
W22_CODE = W22_DIR / "adopt.py"
W22_HASH = "6942c901fadbfc0dd2544e94b69c200ba1d1da24d81a60d57a9634494cc17931"
W22_CUSTODY_HASH = "0f7dde8d1d0555123e7bcc333176307be5d3affc3e867377a5c2e50628f611e0"
MANAGED_HASH = "93d3e603aaab00f7ba1b531b675e05a97bf10c1e1e52f4caf1979b86bac2aef8"
W22_FINAL = W22 / "attempt-001-finish/FINAL_READBACK.json"
NATIVE_OWNER = native.HOME.name
RESULT_NAME = "PASS_FISCAL_201912_202001_OFFICIAL"
REVIEW_NAME = "PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE23_EVIDENCE"
POST_ROLE = "FORMAL_FISCAL_POST"
FINAL = HERE / "FINAL_READBACK.json"
FORMAL = HERE / "FORMAL_ACCEPTANCE.json"
BINDING = HERE / "ADOPTION_BINDING.json"
REVIEW = HERE / "INDEPENDENT_REVIEW.json"
TERMINAL = HERE / "NATIVE_TERMINAL_READBACK.json"
LOCK = native.staged_source.LOCK
need, read, pin, exact = (native.need, native.staged_source.read, native.staged_source.pin,
                          native.staged_source.exact)


@cache
def source_engine():
    need(pin(native.CODE)["sha256"] == MANAGED_HASH, "WAVE23_MANAGED_RELEASE_DRIFT")
    need(pin(W22_DIR / "custody.py")["sha256"] == W22_CUSTODY_HASH, "WAVE22_ACCEPTED_CUSTODY_DRIFT")
    sys.path.insert(0, str(W22_DIR))
    try:
        w22 = native.pinned_module("_wave23_pinned_wave22_adoption", W22_CODE, W22_HASH)
    finally:
        sys.path.remove(str(W22_DIR))
    return w22


@cache
def previous_engine():
    origin = source_engine()
    previous = exact(W22_FINAL, pin(W22_FINAL))
    scope = origin.Scope(W22 / "native_candidate/attempt-001")
    proof = origin.native_chain(scope)
    need(previous["status"] == "WAVE22_FISCAL120_READBACK" and previous["scope"] == PREVIOUS
         and previous["parent_wait"] == proof["wait"] and previous["terminal"] == proof["native_readback"]
         and previous["formal_receipt"] == pin(W22_DIR / "FORMAL_ACCEPTANCE.json"),
         "WAVE22_ACTUAL_ACCEPTED_PREDECESSOR_DRIFT")
    context = origin.engine(scope, proof, inspect=False)
    return context, proof


def native_custody():
    """Require native actual exits before any full-output re-read or review."""
    watch = native.BOARD / "WAIT.json"
    need(watch.is_file(), "WAVE23_NATIVE_ACTUAL_PARENT_WAIT_REQUIRED")
    wait_ref = pin(watch)
    wait = exact(watch, wait_ref)
    need(wait["source"] == "ACTUAL_PARENT_WAIT" and wait["scope"] == SCOPE
         and native.readiness.zero(wait["native_exit"]), "WAVE23_NATIVE_PARENT_FAILED_PRESERVE")
    launch = exact(native.BOARD / "LAUNCH.json", wait["launch"])
    stage = exact(native.STAGING, launch["staged"])
    order = exact(native.ORDER, launch["order"])
    proof_path = native.HOME / "VERIFICATION.json"
    proof_ref = pin(proof_path)
    proof = exact(proof_path, proof_ref)
    terminal_path = native.BOARD / "NATIVE_TERMINAL_READBACK.json"
    terminal_ref = pin(terminal_path)
    terminal = exact(terminal_path, terminal_ref)
    release = native.observed_release(native.BOARD / "SAME_INODE_RELEASE.json", terminal)
    need(frozenset(proof["native"]) == {"compute", "check"}
         and terminal["native"] == proof["native"] and terminal["parent_actual_wait"] == wait_ref
         and terminal["production_verification"] == proof_ref and terminal["release"] == release
         and terminal["staging"] == launch["staged"] and terminal["order"] == launch["order"]
         and terminal["wave23_scope"] == terminal["scope"] == proof["scope"] == order["scope"] == SCOPE
         and terminal["formal_posted"] is False and proof["verification_published_under_shared_flock"] is True
         and native.readiness.zero(terminal["parent_exit_code"])
         and terminal["keys"] == proof["keys"] == sum(PERIOD_KEYS.values())
         and terminal["fixed_samples"] == proof["prespecified_samples"] == SAMPLES
         and native.readiness.zero(proof["prespecified_differences"])
         and terminal["published_under_same_inode"] == proof["shared_lock"] == stage["shared_lock"] == order["shared_lock"]
         and {month: row["keys"] for month, row in proof["structure"].items()} == PERIOD_KEYS
         and proof["expected"] == stage["expected"] and stage["source_preflight"]["sha256"] == native.SOURCE_STAGE,
         "WAVE23_EXACT_NATIVE_AND_FROZEN_MONTHS_REQUIRED")
    for phase, meta in proof["native"].items():
        stopped = exact(native.RUN / f"{phase}.exit.json", meta["wait"])
        identity = exact(native.RUN / f"{phase}.identity.json", meta["identity"])
        exact(native.RUN / f"{phase}.launch.json", meta["launch"])
        need(stopped["source"] == "OWN_SUBPROCESS_WAIT" and native.readiness.zero(stopped["exit_code"])
             and native.readiness.zero(meta["exit_code"]) and meta["ppid"] == identity["ppid"] == wait["pid"]
             and stopped["pid"] == identity["pid"] == meta["pid"], "WAVE23_ORIGINAL_PHASE_CUSTODY_FAILED:" + phase)
    a, b = proof["native"]["compute"], proof["native"]["check"]
    need(len({wait["pid"], a["pid"], b["pid"]}) == 3, "WAVE23_DISTINCT_PARENT_A_B_REQUIRED")
    native.readiness.ordered(stage["predecessors"]["cross_release_at"], launch["at"], a["started"],
                             a["exited"], b["started"], b["exited"], proof["at"], wait["at"],
                             native.bound(release)["closed_at"])
    return dict(wait=wait_ref, verification=proof_ref, native_readback=terminal_ref, release=release,
                stage=launch["staged"], order=launch["order"])


def adapted_source(origin):
    source = origin.rebound_source(origin.accepted_engine().source)
    source = source.replace("201910_201911", "201912_202001").replace("WAVE22", "WAVE23")
    source = source.replace("FISCAL_118_MONTH_BASELINE_MOVED", "FISCAL_120_MONTH_BASELINE_MOVED")
    replacements = (
        ('STAGE_SHA = w.A.read(LAUNCH)["staged"]["sha256"]', 'STAGE_SHA = gate["stage"]["sha256"]'),
        ('ORDER_SHA = w.A.read(LAUNCH)["order"]["sha256"]', 'ORDER_SHA = gate["order"]["sha256"]'),
        ('PRIOR = previous_adoption().PRIOR | {PREVIOUS: PRIOR_ADOPTION.parent / "FORMAL_ACCEPTANCE.json"}',
         'PRIOR = original_prior_receipts | {PREVIOUS: OLD_FORMAL}'),
        ('return previous_adoption().adapter_for(pin(WAVE21_NATIVE))', 'return previous_accepted_adapter()'),
        ('"prior_terminal": stage["baseline"]["prior_terminal_readback"],\n'
         '               "prior_release": stage["baseline"]["prior_same_lock_release"],',
         '"prior_terminal": bound(stage["baseline"]["prior_formal_receipt"])["actual_native_terminal"],\n'
         '               "prior_release": stage["predecessors"]["Wave22"]["native"]["release"],'),
        ('"wave32_final": stage["predecessors"]["wave32_final"],\n'
         '               "wave32_formal": stage["predecessors"]["wave32_formal"],\n'
         '               "wave32_plan": gate["wave32"]["wave32_formal_plan"],\n'
         '               "wave32_formal_parent": gate["wave32"]["wave32_formal_wait"],\n'
         '               "wave32_parent": stage["predecessors"]["wave32_parent_wait"],\n'
         '               "wave32_exclusive_release": stage["predecessors"]["wave32_same_inode_release"],',
         '"cross15_parent_wait": stage["predecessors"]["Cross15"]["wait"],\n'
         '               "cross15_exclusive_release": stage["predecessors"]["Cross15"]["release"],\n'
         '               "technical_parent_wait": stage["predecessors"]["technical"]["proof"]["wait"],\n'
         '               "technical_supplement": stage["predecessors"]["technical"]["supplement"],\n'
         '               "technical_exclusive_release": stage["predecessors"]["technical"]["release"],\n'
         '               "wave22_final": stage["predecessors"]["Wave22"]["final"],'),
        ('event["added_keys"] == 778_248', 'event["added_keys"] == 779_868'),
        ('require(prior_readback(state)["recovery_identity"] == stage["baseline"]["prior_pair_formal_identity"],\n'
         '            "WAVE19_FORMAL_IDENTITY_CHANGED")\n'
         '    identities = stage["baseline"]["previously_accepted"]',
         'accepted_prior = prior_readback(state)\n'
         '    identities = {key: state["index"]["pairs"][key]["recovery"]["independent_recovery_identity"] for key in PRIOR}\n'
         '    require(accepted_prior["recovery_identity"] == identities[w.previous.SCOPE], '
         '"WAVE23_PRIOR_FORMAL_IDENTITY_CHANGED")'),
    )
    for old, new in replacements:
        need(source.count(old) == 1, "ACCEPTED_TEMPLATE_BINDING_DRIFT:" + old)
        source = source.replace(old, new)
    return source


@cache
def engine():
    observed = native_custody()
    source = source_engine()
    previous, previous_proof = previous_engine()
    facade = SimpleNamespace(**native.runtime())
    facade.ISSUER, facade.previous = OWNER, SimpleNamespace(SCOPE=PREVIOUS)
    raw_prefix = native.readiness.PIN
    need(pin(raw_prefix)["sha256"] == native.SOURCE_STAGE and facade.HOME == native.HOME == WAVE / "attempt-001",
         "WAVE23_UNIQUE_ACTUAL_NATIVE_OWNER")
    context = dict(__file__=str(DRIVER), __name__="_wave23_accepted_journal_engine",
                   settings=(HERE, native.HOME, facade), previous_adoption=source.accepted_engine,
                   PREVIOUS=PREVIOUS, original_prior_receipts=previous["PRIOR"], OLD_FORMAL=W22_DIR / "FORMAL_ACCEPTANCE.json",
                   previous_accepted_adapter=lambda: previous["adapter_for"](previous_proof["verification"]),
                   BEFORE=BEFORE, AFTER=AFTER, PERIOD_KEYS=PERIOD_KEYS, FROZEN_SAMPLES=SAMPLES, gate=observed,
                   bound=native.bound)
    exec(compile(adapted_source(source), str(DRIVER), "exec"), context)
    inputs, terminal, review = (context[key] for key in ("input_evidence", "terminal", "review"))

    @cache
    def source_inputs():
        stage, admission, launch, phase, refs = inputs()
        native.retained_refs({k: v for k, v in stage["predecessors"].items() if k != "Wave22"})
        need(stage["predecessors"]["Wave22"]["formal"] == pin(W22_DIR / "FORMAL_ACCEPTANCE.json")
             and refs["prior_terminal"] == native.bound(refs["prior_formal"])["actual_native_terminal"],
             "WAVE23_PREDECESSOR_PROOF_REF_DRIFT")
        return stage, admission, launch, phase, refs | {"accepted_wave22_adoption_driver": pin(W22_CODE)}

    @cache
    def original_terminal():
        value = terminal()
        receipt = exact(native.BOARD / "NATIVE_TERMINAL_READBACK.json", observed["native_readback"])
        common = {k: v for k, v in value.items() if k not in {"original_launch", "publication_baseline"}}
        need(receipt == common | {"order": observed["order"], "staging": observed["stage"],
                                  "wave23_scope": SCOPE}, "WAVE23_PUBLISHED_TERMINAL_REPLAY_DRIFT")
        return value

    def independent_review():
        original_terminal()
        state = context["read_baseline"](context["load_context"]()["base"])
        snapshot = context["FIXTURE"] / "admission-baseline/control"
        if not snapshot.exists():
            context["copy_to"](snapshot.parent, state["raw"])
        need(context["raw_book"](snapshot) == state["raw"], "WAVE23_PRIVATE_ADMISSION_BASELINE_DRIFT")
        return review()

    context.update(input_evidence=source_inputs, terminal=original_terminal, review=independent_review)
    return context


def post_command(binding_ref, review_ref):
    return [sys.executable, "-B", str(DRIVER), NATIVE_OWNER, "post", binding_ref["sha256"], review_ref["sha256"]]


def checked_review():
    marker = HERE / "REVIEW_INVOCATION.json"
    wait_path = HERE / "REVIEW_PROCESS_WAIT.json"
    wait = exact(wait_path, pin(wait_path))
    invocation = exact(marker, wait["invocation"])
    need(wait["source"] == "ACTUAL_PARENT_WAIT" and native.readiness.zero(wait["native_exit"])
         and invocation["argv"] == [sys.executable, "-B", str(DRIVER), NATIVE_OWNER, "review"]
         and wait["stdout"] == pin(HERE / "review.stdout") and wait["stderr"] == pin(HERE / "review.stderr"),
         "ORIGINAL_ACTUAL_WAVE23_REVIEW_WAIT_REQUIRED")
    native.readiness.ordered(invocation["at"], wait["at"])
    rr, br, tr = map(pin, (REVIEW, BINDING, TERMINAL))
    review, binding, terminal = (exact(p, ref) for p, ref in ((REVIEW, rr), (BINDING, br), (TERMINAL, tr)))
    owner = native_custody()
    need(review["status"] == REVIEW_NAME and review["scope"] == binding["task_id"] == terminal["scope"] == SCOPE
         and review["binding"] == br and review["driver"] == pin(DRIVER)
         and review["original_terminals"] == binding["terminal"] == tr
         and binding["verification"] == terminal["production_verification"] == owner["verification"]
         and terminal["parent_actual_wait"] == owner["wait"] and terminal["release"] == owner["release"]
         and binding["scope"] == list(PERIOD_KEYS) and binding["frozen_keys"] == sum(PERIOD_KEYS.values())
         and binding["task_identity"] == native.staged_source.OWNER_ID
         and native.readiness.zero(terminal["parent_exit_code"]) and terminal["fixed_samples"] == SAMPLES
         and native.readiness.zero(review["official_added"]), "EXACT_PRIVATE_WAVE23_REVIEW_REQUIRED")
    return br, rr, tr, owner


def review_once():
    context = engine()
    origin = source_engine().review_runner()
    source = Path(origin.__file__).read_text()
    snippet = source[source.index("def review_once("):source.index("def verified_native_release(")]
    old = 'str(entry), "review"'
    need(snippet.count(old) == 1 and origin.review_once.__defaults__ == (600,),
         "ACCEPTED_REVIEW_ONCE_COMMAND_DRIFT")
    snippet = snippet.replace(old, f'str(entry), "{NATIVE_OWNER}", "review"')
    local = origin.review_once.__globals__ | {
        "recorded_post": lambda *_: post_command(*checked_review()[:2]),
    }
    exec(compile(snippet, str(origin.__file__), "exec"), local)
    sys.addaudithook(context["audit"])
    return local["review_once"](HERE, DRIVER, context["A"].PYTHON)


def checked_post_wait(board, command, evidence):
    wait_path = board / "POST_WAIT.json"
    need(wait_path.is_file(), "WAVE23_FORMAL_PARENT_WAIT_MISSING_PRESERVE_ATTEMPT")
    ref = pin(wait_path)
    wait = exact(wait_path, ref)
    launch = exact(board / "POST_LAUNCH.json", wait["launch"])
    intent = exact(board / "POST_INTENT.json", wait["intent"])
    need(launch["source"] == "ACTUAL_CHILD_LAUNCH" and wait["source"] == "ACTUAL_PARENT_WAIT"
         and wait["scope"] == launch["scope"] == intent["scope"] == SCOPE
         and wait["role"] == launch["role"] == intent["role"] == POST_ROLE
         and wait["pid"] == launch["pid"] and launch["intent"] == wait["intent"]
         and launch["argv"] == intent["argv"] == command and launch["identity"][0] == launch["pid"]
         and intent["binding"] == evidence[0] and intent["review"] == evidence[1]
         and intent["native_readback"] == evidence[3]["native_readback"]
         and type(wait["exit"]) is int and wait["stdout"] == pin(board / "post.stdout")
         and wait["stderr"] == pin(board / "post.stderr")
         and native.runtime()["A"].process_identity(wait["pid"]) != tuple(launch["identity"]),
         "WAVE23_FORMAL_REAL_WAIT_OR_BINDING_REQUIRED")
    native.readiness.ordered(intent["at"], launch["at"], wait["at"])
    return ref, wait


def require_actual_post(command, evidence):
    stop = time.monotonic() + 10
    while time.monotonic() < stop:
        for ordinal in (1, 2):
            board = HERE / f"post-{ordinal:03}"
            path = board / "POST_LAUNCH.json"
            if not path.is_file():
                continue
            launch = exact(path, pin(path))
            if launch["pid"] != os.getpid():
                continue
            intent = exact(board / "POST_INTENT.json", launch["intent"])
            need(launch["source"] == "ACTUAL_CHILD_LAUNCH"
                 and launch["dispatcher_pid"] == os.getppid()
                 and launch["identity"] == list(native.runtime()["A"].process_identity(os.getpid()))
                 and launch["scope"] == intent["scope"] == SCOPE and launch["role"] == intent["role"] == POST_ROLE
                 and launch["argv"] == intent["argv"] == command and intent["binding"] == evidence[0]
                 and intent["review"] == evidence[1] and intent["native_readback"] == evidence[3]["native_readback"],
                 "WAVE23_FORMAL_ACTUAL_PARENT_IDENTITY_MISMATCH")
            return
        time.sleep(0.05)
    raise ValueError("WAVE23_FORMAL_ACTUAL_DISPATCH_REQUIRED")


def ledger_readback(proof, context):
    formal_ref = pin(FORMAL)
    formal = exact(FORMAL, formal_ref)
    br, rr, tr, n = proof
    L, T, ctl, journal = (context[x] for x in ("L", "T", "CTL", "JOURNAL"))
    need(formal["status"] == RESULT_NAME and formal["scope"] == formal["task"] == SCOPE
         and formal["added"] == [SCOPE] and formal["repeat_added"] == 0
         and (formal["official_months"], formal["official_keys"]) == AFTER
         and (formal["keys_this_pair"], formal["samples_this_pair"]) == (sum(PERIOD_KEYS.values()), SAMPLES)
         and formal["original_journal_review"] == rr and formal["actual_native_terminal"] == tr
         and formal["formal_index"] == pin(ctl / L.INDEX) and not (journal / "active.json").exists(),
         "WAVE23_EXISTING_FORMAL_RECEIPT_DRIFT")
    base = context["load_context"]()["base"]
    adapter, record, _ = context["real_candidate"](base)
    state = adapter.read_ledger(T, ctl, base)
    need(context["prior"].shared.totals(state) == AFTER
         and state["index"]["pairs"][SCOPE] == record
         and all(state["official"][p] == keys for p, keys in PERIOD_KEYS.items())
         and context["raw_book"](ctl) == state["raw"] and not (journal / "active.json").exists(),
         "WAVE23_FISCAL122_THREE_BOOKS_DRIFT")
    event, = [row for line in state["raw"][L.EVENTS].splitlines()
              if (row := json.loads(line)).get("task_id") == SCOPE and row["event"] == L.EVENT]
    books = {name: pin(ctl / name) for name in L.NAMES}
    need((event["added_keys"], event["accepted_keys"], event["prespecified_numeric_cases"])
         == (sum(PERIOD_KEYS.values()), AFTER[1], SAMPLES)
         and event["periods"] == list(PERIOD_KEYS) and event["standalone_recovery"] == record["recovery"]
         and record["recovery"]["verification"] == n["verification"] and formal["formal_index"] == books[L.INDEX]
         and {key: value["sha256"] for key, value in books.items()} == context["book_hashes"](state["raw"])
         and not (journal / "active.json").exists(),
         "WAVE23_FISCAL122_EXACTLY_ONCE_FORMAL_EVENT_OR_BOOK_HASH_DRIFT")
    return formal_ref, formal, books, event


def final_readback(commit_receipt=False):
    evidence = checked_review()
    command = post_command(*evidence[:2])
    waits = [checked_post_wait(path, command, evidence) for index in (1, 2)
             if (path := HERE / f"post-{index:03}").exists()]
    need(waits and native.readiness.zero(waits[-1][1]["exit"])
         and (len(waits) == 1 or waits[0][1]["exit"] != 0), "WAVE23_NO_UNIQUE_SUCCESSFUL_FORMAL_PARENT")
    post_ref, post = waits[-1]
    formal_ref, formal, books, event = ledger_readback(evidence, engine())
    out = Path(post["stdout"]["path"]).read_bytes()
    need(pin(Path(post["stdout"]["path"])) == post["stdout"], "WAVE23_FORMAL_CHILD_STDOUT_CHANGED")
    returned = json.loads(out.strip().splitlines()[-1])
    need(returned == formal_ref or returned.get("receipt") == formal_ref,
         "WAVE23_ACTUAL_FORMAL_CHILD_WRONG_RETURNED_RECEIPT")
    br, rr, _, n = evidence
    handoff = dict(status="WAVE23_FISCAL122_READBACK", scope=SCOPE, formal_receipt=formal_ref,
                   native_readback=n["native_readback"], native_wait=n["wait"], same_inode_release=n["release"],
                   post_wait=post_ref, independent_review=rr, adoption_binding=br, formal_books=books,
                   formal_event=event, at=post["at"])
    native.readiness.ordered(native.bound(n["release"])["closed_at"], event["at"], formal["at"], post["at"])
    if FINAL.is_file():
        need(exact(FINAL, pin(FINAL)) == handoff, "WAVE23_FORMAL_HANDOFF_ALREADY_EXISTS_DIFFERENT")
    elif commit_receipt:
        native.coordinator(OWNER)
        engine()["save"](FINAL, handoff)
    return handoff


def start_post(ordinal, requested_digests):
    native.coordinator(OWNER)
    evidence = checked_review()
    command = post_command(*evidence[:2])
    need(requested_digests == command[-2:], "WAVE23_EXACT_REVIEW_BINDING_DIGEST_PAIR_REQUIRED")
    old = HERE / "post-001"
    target = HERE / f"post-{ordinal:03}"
    if target.exists():
        wait_ref, record = checked_post_wait(target, command, evidence)
        if record["exit"] == 0:
            return final_readback(True), 0
        return {"status": "WAVE23_PREVIOUS_FORMAL_FAILURE_PRESERVED", "post_wait": wait_ref}, record["exit"]
    if ordinal == 2:
        _, previous = checked_post_wait(old, command, evidence)
        need(previous["exit"] != 0, "WAVE23_FORMAL_SUCCESS_CANNOT_BE_REDISPATCHED")
    else:
        need(not (HERE / "post-002").exists(), "WAVE23_FORMAL_RETRY_WITHOUT_INITIAL_ATTEMPT")
    target.mkdir()
    A, save = (engine()[key] for key in ("A", "save"))
    intent = save(target / "POST_INTENT.json", dict(scope=SCOPE, role=POST_ROLE, at=A.now(), argv=command,
                  binding=evidence[0], review=evidence[1], native_readback=evidence[3]["native_readback"]))
    stdout, stderr = target / "post.stdout", target / "post.stderr"
    with stdout.open("xb") as out, stderr.open("xb") as err, subprocess.Popen(
        command, cwd=native.staged_source.ROOT, stdout=out, stderr=err, start_new_session=True,
    ) as child:
        launch = None
        try:
            identity = A.process_identity(child.pid)
            need(identity is not None, "WAVE23_ACTUAL_FORMAL_CHILD_IDENTITY_MISSING")
            launch = save(target / "POST_LAUNCH.json", dict(source="ACTUAL_CHILD_LAUNCH", scope=SCOPE,
                          role=POST_ROLE, at=A.now(), argv=command, pid=child.pid, dispatcher_pid=os.getpid(),
                          identity=list(identity), intent=intent))
        finally:
            code = child.wait()
            save(target / "POST_WAIT.json", dict(source="ACTUAL_PARENT_WAIT", scope=SCOPE, role=POST_ROLE,
                 pid=child.pid, exit=code, at=A.now(), launch=launch, intent=intent,
                 stdout=pin(stdout), stderr=pin(stderr)))
    if code:
        return {"status": "WAVE23_ACTUAL_FORMAL_POST_FAILED_PRESERVED", "post_wait": pin(target / "POST_WAIT.json")}, code
    return final_readback(True), 0


def main(argv):
    need(sys.flags.optimize == 0 and argv[:1] == [NATIVE_OWNER], "WAVE23_EXPLICIT_ONLY_ATTEMPT_001_REQUIRED")
    action = argv[1:]
    if action == ["gate"]:
        return {"status": "WAVE23_NATIVE_CUSTODY_READY_FOR_PRIVATE_REVIEW", "scope": SCOPE,
                "native": native_custody(), "formal_write": False}, 0
    if action == ["review-once"]:
        return {"post_argv": review_once(), "formal_write": False}, 0
    if action == ["review"] or (len(action) == 5 and action[:2] == ["interrupt", "real"]):
        context = engine()
        sys.addaudithook(context["audit"])
        return context["main"](action), 0
    if action == ["final-readback"]:
        return final_readback(), 0
    if len(action) == 3 and action[0] in {"post-once", "post-resume"}:
        return start_post(1 if action[0] == "post-once" else 2, action[1:])
    if len(action) == 3 and action[0] == "post":
        native.coordinator(OWNER)
        proof = checked_review()
        command = post_command(*proof[:2])
        need(action[1:] == command[-2:], "WAVE23_EXACT_REVIEW_BINDING_DIGEST_PAIR_REQUIRED")
        require_actual_post(command, proof)
        context = engine()
        if FORMAL.is_file():
            ref, _, _, _ = ledger_readback(proof, context)
            return {"receipt": ref, "added": [], "repeat_added": 0, "read_back_three_books": True}, 0
        return context["post"](*action[1:]), 0
    raise ValueError("WAVE23_ADOPTION_ACTION_UNKNOWN")


if __name__ == "__main__":
    try:
        result, code = main(sys.argv[1:])
        print(json.dumps(result, ensure_ascii=False))
        raise SystemExit(code)
    except (AssertionError, KeyError, OSError, RuntimeError, ValueError, TypeError, subprocess.SubprocessError) as error:
        print(json.dumps({"status": "WAVE23_ADOPTION_PENDING_OR_REFUSED", "scope": SCOPE, "reason": str(error)},
                         ensure_ascii=False), file=sys.stderr)
        raise SystemExit(75)

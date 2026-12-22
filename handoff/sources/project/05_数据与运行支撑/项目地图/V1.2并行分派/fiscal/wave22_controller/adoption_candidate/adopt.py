"""Review and adopt the exact successful Wave22 pair through the accepted three-book journal."""

from functools import cache
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import subprocess
import sys
from types import ModuleType

from custody import (AFTER, BEFORE, CONTROLLER, FISCAL, HERE, NATIVE, PERIOD_KEYS, PREVIOUS,
                     SAMPLES, SCOPE, Scope, exact, need, native_chain, pin, read, zero)


DRIVER = Path(__file__).resolve()
WAVE21 = FISCAL / "wave21/controller_candidate"
PRIOR_ADOPTION = WAVE21 / "wave21_adopt.py"
PRIOR_ADOPTION_SHA = "dcce0e35621cfd9815ba653435f47529c40fc2b92056a30a2fbbf16f0a8c9e3d"
WAVE21_NATIVE = WAVE21 / "production_candidate_resume_002/VERIFICATION.json"
REVIEW_PASS = "PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE22_EVIDENCE"
FORMAL_PASS = "PASS_FISCAL_201910_201911_OFFICIAL"
ATTEMPTS = {"attempt-001": (1, "run.py"), "attempt-002": (2, "retry.py")}


def load(name, path, *, checked_sha=None):
    if checked_sha:
        need(pin(path)["sha256"] == checked_sha, "ACCEPTED_FISCAL_ENGINE_DRIFT")
    sys.path.insert(0, str(path.parent))
    try:
        spec = spec_from_file_location(name, path)
        module = module_from_spec(spec)
        sys.modules[name] = module
        spec.loader.exec_module(module)
        return module
    finally:
        sys.path.remove(str(path.parent))


@cache
def accepted_engine():
    return load("_wave22_accepted_wave21_adoption", PRIOR_ADOPTION, checked_sha=PRIOR_ADOPTION_SHA)


def rebound_source(source):
    start, end = source.index("HOME = Path(__file__)"), source.index("def require(")
    source = source[:start] + '''
HOME, PROD, w = settings
prior = previous_adoption().prior
A, T, L = w.A, prior.T, prior.L
CTL, JOURNAL = prior.CONTROL, prior.JOURNAL
TASK, PERIODS = w.SCOPE, tuple(w.PERIODS)
BASELINE, EXPECTED, KEYS, SAMPLES = BEFORE, AFTER, PERIOD_KEYS, FROZEN_SAMPLES
OWNER = w.ISSUER
LAUNCH, WAIT = w.BOARD / "LAUNCH.json", w.BOARD / "WAIT.json"
RELEASE = w.BOARD / "SAME_INODE_RELEASE.json"
STAGE_SHA = w.A.read(LAUNCH)["staged"]["sha256"]
ORDER_SHA = w.A.read(LAUNCH)["order"]["sha256"]
PROOF, ADMISSION = PROD / "VERIFICATION.json", w.RUN / "admission.json"
TERMINAL = HOME / "NATIVE_TERMINAL_READBACK.json"
BINDING = HOME / "ADOPTION_BINDING.json"
REVIEW = HOME / "INDEPENDENT_REVIEW.json"
RESULT = HOME / "RESULT.json"
FIXTURE = HOME / "fixtures"
PRIOR = previous_adoption().PRIOR | {PREVIOUS: PRIOR_ADOPTION.parent / "FORMAL_ACCEPTANCE.json"}
ROUTE = "ISOLATED_NATIVE_COMPUTE_AND_INDEPENDENT_CHECK_201910_201911"


''' + source[end:]
    edits = (
        ('stage["predecessors"]["previous_fiscal_formal"]', 'stage["baseline"]["prior_formal_receipt"]'),
        ('"cross_terminal": stage["predecessors"]["cross_result"],\n'
         '               "cross_release": stage["predecessors"]["cross_exclusive_release"],\n'
         '               "joint_daily_monthly_release": stage["predecessors"]["pair"]["pair_exclusive_release"],\n'
         '               "joint_daily_monthly_formal": stage["predecessors"]["pair_formal"],',
         '"wave32_final": stage["predecessors"]["wave32_final"],\n'
         '               "wave32_formal": stage["predecessors"]["wave32_formal"],\n'
         '               "wave32_plan": gate["wave32"]["wave32_formal_plan"],\n'
         '               "wave32_formal_parent": gate["wave32"]["wave32_formal_wait"],\n'
         '               "wave32_parent": stage["predecessors"]["wave32_parent_wait"],\n'
         '               "wave32_exclusive_release": stage["predecessors"]["wave32_same_inode_release"],\n'
         '               "native_final_readback": gate["native_readback"],'),
        ('return previous_adoption().adapter_for(pin(PREVIOUS.parent.parent / "production_candidate/VERIFICATION.json"))',
         'return previous_adoption().adapter_for(pin(WAVE21_NATIVE))'),
        ('event["added_keys"] == 778_086', 'event["added_keys"] == 778_248'),
        ('str(Path(__file__)), "interrupt", role', 'str(Path(__file__)), PROD.name, "interrupt", role'),
        ('"post", binding["sha256"], preview["sha256"]', 'PROD.name, "post", binding["sha256"], preview["sha256"]'),
    )
    for old, new in edits:
        need(source.count(old) == 1, "ACCEPTED_TEMPLATE_CONTEXT_DRIFT:" + old)
        source = source.replace(old, new)
    return (source.replace("201908_201909", "201910_201911")
            .replace("WAVE21", "WAVE22").replace("WAVE22_NATIVE", "WAVE21_NATIVE")
            .replace("FISCAL_116_MONTH_BASELINE_MOVED", "FISCAL_118_MONTH_BASELINE_MOVED")
            .replace("private_116_month", "private_118_month"))


def engine(scope, gate, *, inspect=False):
    older = accepted_engine()
    n = load("_wave22_native_adoption_controller", NATIVE / "controller.py")
    attempt, filename = ATTEMPTS[scope.attempt.name]
    entry = ModuleType("_wave22_native_actual_attempt")
    sys.modules[entry.__name__] = entry
    n.phase_runtime(vars(entry), NATIVE / filename, attempt)
    need(entry.HOME == scope.attempt and entry.BOARD == scope.board and entry.RUN == scope.run
         and entry.ISSUER == CONTROLLER and entry.SCOPE == SCOPE, "WRONG_ORIGINAL_WAVE22_RUNTIME")
    # In the accepted adoption template w.previous only names the prior fiscal scope.
    entry.previous = older.w
    context = dict(__file__=str(DRIVER), __name__="_wave22_adoption_engine",
                   settings=(HERE, scope.attempt, entry), previous_adoption=accepted_engine,
                   PRIOR_ADOPTION=PRIOR_ADOPTION, WAVE21_NATIVE=WAVE21_NATIVE, PREVIOUS=PREVIOUS,
                   BEFORE=BEFORE, AFTER=AFTER, PERIOD_KEYS=PERIOD_KEYS, FROZEN_SAMPLES=SAMPLES, gate=gate)
    exec(compile(rebound_source(older.source), str(DRIVER), "exec"), context)
    original_input = context["input_evidence"]
    original_review = context["review"]
    original_terminal = context["terminal"]

    @cache
    def input_evidence():
        stage, admission, launch, compute, refs = original_input()
        custody, _, _ = n.ready()
        need(custody == stage["predecessors"], "WAVE22_FROZEN_READINESS_OR_ACTUAL_PREDECESSORS_DRIFT")
        return stage, admission, launch, compute, refs | {
            "custody_driver": pin(HERE / "custody.py"),
            "accepted_wave21_adoption_driver": pin(PRIOR_ADOPTION),
        }

    @cache
    def terminal():
        current = original_terminal()
        native_final = exact(scope.board / "NATIVE_TERMINAL_READBACK.json", gate["native_readback"])
        need(native_final == {key: value for key, value in current.items()
                              if key not in {"publication_baseline", "original_launch"}},
             "ORIGINAL_WAVE22_FINAL_READBACK_REPLAY_DRIFT")
        return current

    def review():
        terminal()
        state = context["read_baseline"](context["load_context"]()["base"])
        plan = exact(Path(gate["wave32"]["wave32_formal_plan"]["path"]), gate["wave32"]["wave32_formal_plan"])
        formal = exact(scope.formal, gate["wave32"]["wave32_formal"])
        journal = context["L"]
        prior_books = plan["books"]
        n.exact_appends(prior_books[journal.EVENTS], state["raw"][journal.EVENTS], formal)
        need(journal.sha(state["raw"][journal.INDEX]) == prior_books[journal.INDEX]["sha256"],
             "WAVE32_FORMAL_APPEND_MOVED_FISCAL118_INDEX")
        frozen = context["FIXTURE"] / "admission-baseline/control"
        if not frozen.exists():
            context["copy_to"](frozen.parent, state["raw"])
        need(context["raw_book"](frozen) == state["raw"], "PRIVATE_ADMISSION_BASELINE_MISMATCH")
        return original_review()

    context.update(input_evidence=input_evidence, terminal=terminal, review=review)
    if inspect:
        sys.addaudithook(context["audit"])
    return context


def reviewed(scope, python):
    paths = [HERE / name for name in (
        "INDEPENDENT_REVIEW.json", "ADOPTION_BINDING.json", "NATIVE_TERMINAL_READBACK.json")]
    marker, wait_path = HERE / "REVIEW_INVOCATION.json", HERE / "REVIEW_PROCESS_WAIT.json"
    if marker.is_file():
        wait = exact(wait_path, pin(wait_path))
        need(wait["source"] == "ACTUAL_PARENT_WAIT" and zero(wait["native_exit"])
             and wait["invocation"] == pin(marker) and wait["stdout"] == pin(HERE / "review.stdout")
             and wait["stderr"] == pin(HERE / "review.stderr"), "ACTUAL_PRIVATE_REVIEW_PROCESS_EXIT_REQUIRED")
    review_ref, binding_ref, terminal_ref = map(pin, paths)
    review, binding, terminal = map(exact, paths, (review_ref, binding_ref, terminal_ref))
    need(review["status"] == REVIEW_PASS and review["scope"] == binding["task_id"] == terminal["scope"] == SCOPE
         and review["binding"] == binding_ref and review["driver"] == pin(DRIVER)
         and review["original_terminals"] == binding["terminal"] == terminal_ref
         and binding["verification"] == terminal["production_verification"]
         and binding["verification"]["path"] == str(scope.attempt / "VERIFICATION.json")
         and binding["scope"] == list(PERIOD_KEYS) and binding["frozen_keys"] == sum(PERIOD_KEYS.values())
         and zero(terminal["parent_exit_code"]) and terminal["fixed_samples"] == SAMPLES
         and zero(review["official_added"]), "EXACT_PRIVATE_WAVE22_REVIEW_REQUIRED")
    return [str(python), "-B", str(DRIVER), scope.attempt.name, "post", binding_ref["sha256"], review_ref["sha256"]]


@cache
def review_runner():
    origin = load("_wave22_review_once", WAVE21 / "follow_adoption.py",
                  checked_sha="4af118492f9a4948268b12f3bcc74ddf7790ef1aea99f66d75c2fa1ce2a6e05b")
    return origin


def review_once(scope, python):
    """Run review once with actual wait, then derive the post command from sealed files."""
    origin = review_runner()
    # Use the existing watcher; bind the explicit native owner both in the invocation and actual command.
    home = HERE
    fn = origin.review_once
    source = Path(origin.__file__).read_text()
    start, end = source.index("def review_once("), source.index("def verified_native_release(")
    snippet = source[start:end]
    before = 'str(entry), "review"'
    need(snippet.count(before) == 1 and fn.__defaults__ == (600,), "ACCEPTED_REVIEW_ONCE_COMMAND_DRIFT")
    snippet = snippet.replace(before, 'str(entry), attempt, "review"')
    context = fn.__globals__ | {"attempt": scope.attempt.name,
                                "recorded_post": lambda home, entry, python: reviewed(scope, python)}
    exec(compile(snippet, str(origin.__file__), "exec"), context)
    return context["review_once"](home, DRIVER, python)


def already_formal(proof, scope, context):
    path = HERE / "FORMAL_ACCEPTANCE.json"
    receipt = exact(path, pin(path))
    ctl, journal = context["CTL"], context["L"]
    index_path = ctl / journal.INDEX
    need(receipt["status"] == FORMAL_PASS and receipt["scope"] == receipt["task"] == SCOPE
         and [receipt["official_months"], receipt["official_keys"]] == list(AFTER)
         and receipt["keys_this_pair"] == sum(PERIOD_KEYS.values()) and receipt["samples_this_pair"] == SAMPLES
         and receipt["original_journal_review"] == pin(HERE / "INDEPENDENT_REVIEW.json")
         and receipt["actual_native_terminal"] == pin(HERE / "NATIVE_TERMINAL_READBACK.json")
         and receipt["added"] == [SCOPE] and zero(receipt["repeat_added"])
         and receipt["formal_index"] == pin(index_path),
         "EXISTING_FORMAL_FISCAL120_RECEIPT_DRIFT")
    need(read(HERE / "NATIVE_TERMINAL_READBACK.json")["production_verification"] == proof["verification"]
         and proof["verification"]["path"] == str(scope.attempt / "VERIFICATION.json"),
         "EXISTING_FORMAL_RECEIPT_WRONG_NATIVE_OWNER")
    base = context["load_context"]()["base"]
    adapter, record, _ = context["real_candidate"](base)
    active = context["JOURNAL"] / "active.json"
    need(not active.exists(), "OPEN_FORMAL_JOURNAL_PRESERVE")
    state = adapter.read_ledger(context["T"], ctl, base)
    need(context["prior"].shared.totals(state) == AFTER
         and state["index"]["pairs"].get(SCOPE) == record
         and all(state["official"].get(period) == keys for period, keys in PERIOD_KEYS.items()),
         "EXISTING_FISCAL120_THREE_BOOKS_DRIFT")
    event, = (entry for line in state["raw"][journal.EVENTS].splitlines()
              if (entry := json.loads(line)).get("task_id") == SCOPE and entry.get("event") == journal.EVENT)
    need((event["added_keys"], event["accepted_keys"], event["prespecified_numeric_cases"])
         == (sum(PERIOD_KEYS.values()), AFTER[1], SAMPLES)
         and state["raw"] == context["raw_book"](ctl) and not active.exists(),
         "EXISTING_FISCAL120_EVENT_OR_SNAPSHOT_DRIFT")
    return {"receipt": pin(path), "added": [], "repeat_added": 0,
            "read_back_three_books": True, "official_months": AFTER[0], "official_keys": AFTER[1]}


def main(argv):
    need(__debug__ and len(argv) >= 2 and argv[0] in ATTEMPTS, "EXPLICIT_WAVE22_ATTEMPT_AND_ACTION_REQUIRED")
    owner, action, *arguments = argv
    need((action, len(arguments)) in {("gate", 0), ("review", 0), ("review-once", 0), ("post", 2), ("interrupt", 4)},
         "USAGE_ATTEMPT_GATE_REVIEW_REVIEW-ONCE_POST_BINDING_SHA_REVIEW_SHA")
    if action == "post":
        need(os.environ.get("CODEX_THREAD_ID") == CONTROLLER, "MAIN_CONTROLLER_CHAT_ONLY")
    scope = Scope(NATIVE / owner)
    gate = native_chain(scope)
    if action == "gate":
        return {"status": "WAVE22_ORIGINAL_CUSTODY_READY_FOR_PRIVATE_REVIEW", "scope": SCOPE,
                "attempt": owner, "gate": gate, "formal_write": False}
    context = engine(scope, gate, inspect=action != "post")
    if action == "review-once":
        return {"post_argv": review_once(scope, context["A"].PYTHON)}
    if action == "post":
        expected = reviewed(scope, context["A"].PYTHON)
        need(arguments == expected[-2:], "EXACT_REVIEW_AND_BINDING_DIGEST_REQUIRED")
        if (HERE / "FORMAL_ACCEPTANCE.json").is_file():
            context["terminal"]()
            return already_formal(gate, scope, context)
    return context["main"]([action, *arguments])


if __name__ == "__main__":
    try:
        print(json.dumps(main(sys.argv[1:]), ensure_ascii=False))
    except (AssertionError, KeyError, OSError, RuntimeError, TypeError, ValueError, subprocess.SubprocessError) as error:
        print(json.dumps({"status": "PENDING_OR_REFUSED", "scope": SCOPE, "reason": str(error)}, ensure_ascii=False),
              file=sys.stderr, flush=True)
        raise SystemExit(75)

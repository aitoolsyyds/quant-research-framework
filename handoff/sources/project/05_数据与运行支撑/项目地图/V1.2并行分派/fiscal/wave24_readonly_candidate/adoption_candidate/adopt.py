"""Wave24-specific adoption through the accepted original three-book transaction."""
import ast
from functools import cache
from hashlib import sha256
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
BEFORE, AFTER = (122, 46961532), (124, 47742696)
PREVIOUS = native.frozen.P.SCOPE
OWNER = "REF_REDACTED"
W22 = native.frozen.P.OLD
W22_DIR = W22 / "adoption_candidate"
W22_CODE = W22_DIR / "adopt.py"
W22_HASH = "6942c901fadbfc0dd2544e94b69c200ba1d1da24d81a60d57a9634494cc17931"
W22_CUSTODY_HASH = "0f7dde8d1d0555123e7bcc333176307be5d3affc3e867377a5c2e50628f611e0"
W23 = native.frozen.W23
W23_DIR = W23 / "adoption_candidate"
W23_CODE = W23_DIR / "adopt.py"
W23_HASH = "84174d748ef804e4ba57ffca0e939ebab0ce233940a427a25ae3c28235e48110"
MANAGED_HASH = "7a36c97e36bff9d74838fea3397d3cdd7dca879bce47a5a303fcc537af1138d3"
W23_FORMAL = W23_DIR / "FORMAL_ACCEPTANCE.json"
W23_FINAL = W23_DIR / "FINAL_READBACK.json"
NATIVE_OWNER = native.HOME.name
RESULT_NAME = "PASS_FISCAL_202002_202003_OFFICIAL"
REVIEW_NAME = "PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE24_EVIDENCE"
POST_ROLE = "FORMAL_FISCAL_POST"
FINAL = HERE / "FINAL_READBACK.json"
FORMAL = HERE / "FORMAL_ACCEPTANCE.json"
BINDING = HERE / "ADOPTION_BINDING.json"
REVIEW = HERE / "INDEPENDENT_REVIEW.json"
TERMINAL = HERE / "NATIVE_TERMINAL_READBACK.json"
LOCK = native.staged_source.LOCK
need, read, pin, exact = (native.need, native.staged_source.read, native.staged_source.pin,
                          native.staged_source.exact)
REUSE = ("source_engine", "native_custody", "engine", "post_command", "checked_review", "review_once",
         "checked_post_wait", "require_actual_post", "ledger_readback", "final_readback", "start_post", "main")

raw = W23_CODE.read_bytes()
need(sha256(raw).hexdigest() == W23_HASH, "WAVE23_ACCEPTED_ADOPTION_DRIVER_DRIFT")
source = raw.decode().replace("WAVE23_", "WAVE24_").replace("wave23_scope", "wave24_scope")
source = source.replace("WAVE24_FISCAL122_READBACK", "WAVE24_FISCAL124_READBACK").replace("FISCAL122", "FISCAL124")
for before, after in (
    ('raw_prefix = native.readiness.PIN', 'raw_prefix = native.PIN'),
    ('native.staged_source.OWNER_ID', 'native.frozen.TASK_ID'),
    ('OLD_FORMAL=W22_DIR /', 'OLD_FORMAL=W23_DIR /'),
    ('if k != "Wave22"', 'if k != "Wave23"'),
    ('stage["predecessors"]["Wave22"]["formal"] == pin(W22_DIR / "FORMAL_ACCEPTANCE.json")',
     'stage["predecessors"]["Wave23"]["formal"] == pin(W23_FORMAL)'),
    ('{"accepted_wave22_adoption_driver": pin(W22_CODE)}',
     '{"accepted_wave23_adoption_driver": pin(W23_CODE)}'),
):
    need(source.count(before) == 1, "WAVE24_APPROVED_ADOPTION_REBIND_POINT_DRIFT:" + before)
    source = source.replace(before, after)
tree = ast.parse(source)
functions = {node.name: node for node in tree.body if isinstance(node, ast.FunctionDef)}
exec(compile(ast.Module(body=[functions[name] for name in REUSE], type_ignores=[]), str(W23_CODE), "exec"))


def loaded(path, module_name, digest):
    need(pin(path)["sha256"] == digest, "WAVE24_ACCEPTED_WAVE23_SOURCE_DRIFT")
    spec = importlib.util.spec_from_file_location(module_name, path)
    value = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = value
    spec.loader.exec_module(value)
    return value


@cache
def prior_driver():
    sys.path.insert(0, str(W23))
    try:
        older_native = loaded(W23 / "managed.py", "_wave24_prior_managed", native.BORROW_SHA)
        root_module = sys.modules["managed"]
        sys.modules["managed"] = older_native
        try:
            return loaded(W23_CODE, "_wave24_prior_adoption", W23_HASH)
        finally:
            sys.modules["managed"] = root_module
    finally:
        sys.path.remove(str(W23))


@cache
def previous_engine():
    old = prior_driver()
    receipt = exact(W23_FINAL, pin(W23_FINAL))
    formal = exact(W23_FORMAL, receipt["formal_receipt"])
    checked = old.checked_review()
    proof = checked[3]
    board = Path(receipt["post_wait"]["path"]).parent
    need(board.parent == W23_DIR and board.name in ("post-001", "post-002"), "WAVE24_WRONG_WAVE23_FORMAL_OWNER")
    wait_ref, wait = old.checked_post_wait(board, old.post_command(*checked[:2]), checked)
    need(receipt["status"] == "WAVE23_FISCAL122_READBACK" and receipt["scope"] == PREVIOUS
         and formal["status"] == "PASS_FISCAL_201912_202001_OFFICIAL"
         and (formal["official_months"], formal["official_keys"]) == BEFORE
         and formal["added"] == [PREVIOUS] and formal["repeat_added"] == 0
         and receipt["native_wait"] == proof["wait"] and receipt["native_readback"] == proof["native_readback"]
         and receipt["same_inode_release"] == proof["release"] and receipt["post_wait"] == wait_ref
         and native.readiness.zero(wait["exit"]), "WAVE24_ACTUAL_WAVE23_FORMAL122_PREDECESSOR_DRIFT")
    return old.engine(), proof


def adapted_source(origin):
    source = prior_driver().adapted_source(origin)
    source = source.replace("201912_202001", "202002_202003").replace("WAVE23", "WAVE24")
    source = source.replace("FISCAL_120_MONTH_BASELINE_MOVED", "FISCAL_122_MONTH_BASELINE_MOVED")
    replacements = (
        ('"prior_release": stage["predecessors"]["Wave22"]["native"]["release"],',
         '"prior_release": stage["predecessors"]["Wave23"]["release"],'),
        ('"cross15_parent_wait": stage["predecessors"]["Cross15"]["wait"],\n'
         '               "cross15_exclusive_release": stage["predecessors"]["Cross15"]["release"],\n'
         '               "technical_parent_wait": stage["predecessors"]["technical"]["proof"]["wait"],\n'
         '               "technical_supplement": stage["predecessors"]["technical"]["supplement"],\n'
         '               "technical_exclusive_release": stage["predecessors"]["technical"]["release"],\n'
         '               "wave22_final": stage["predecessors"]["Wave22"]["final"],',
         '"cross16_parent_wait": stage["predecessors"]["Cross16"]["wait"],\n'
         '               "cross16_exclusive_release": stage["predecessors"]["Cross16"]["release"],\n'
         '               "wave23_formal_parent": stage["predecessors"]["Wave23"]["formal_wait"],\n'
         '               "wave23_final": stage["predecessors"]["Wave23"]["final"],'),
    )
    for old, new in replacements:
        need(source.count(old) == 1, "WAVE23_ACCEPTED_LEDGER_TEMPLATE_BINDING_DRIFT:" + old)
        source = source.replace(old, new)
    return source


if __name__ == "__main__":
    try:
        result, code = main(sys.argv[1:])
        print(json.dumps(result, ensure_ascii=False))
        raise SystemExit(code)
    except (AssertionError, KeyError, OSError, RuntimeError, ValueError, TypeError, subprocess.SubprocessError) as error:
        print(json.dumps({"status": "WAVE24_ADOPTION_PENDING_OR_REFUSED", "scope": SCOPE, "reason": str(error)},
                         ensure_ascii=False), file=sys.stderr)
        raise SystemExit(75)

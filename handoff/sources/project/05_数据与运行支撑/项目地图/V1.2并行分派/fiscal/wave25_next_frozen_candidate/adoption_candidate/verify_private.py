"""Run the original private fiscal kill-and-recover tests against today’s actual 124-month books."""
import ast
from copy import deepcopy
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory

import adopt

HERE, ENTRY = adopt.HERE, Path(__file__).resolve()
ORIGINAL = adopt.native.F.W24.with_name("wave23_candidate") / "adoption_candidate/verify_private.py"
SHA = "758c4a32bd7cd7ef7cd0f9bd1b44e9a67480f33ccae629820904ac5e17e7d2e0"
adopt.need(adopt.pin(ORIGINAL)["sha256"] == SHA, "ORIGINAL_PRIVATE_TRANSACTION_RUNNER_CHANGED")
source = ORIGINAL.read_text().replace("wave23-private-", "wave25-private-").replace("WAVE23_PRIVATE", "WAVE25_PRIVATE")
source = source.replace("PRIVATE_FISCAL120_BASELINE_DRIFT", "PRIVATE_FISCAL124_BASELINE_DRIFT")
source = source.replace("native.staged_source.OWNER_ID", "native.frozen.TASK_ID")
tree = ast.parse(source)
functions = {node.name: node for node in tree.body if isinstance(node, ast.FunctionDef)}
reused = ["guard", "fixture_record", "commit", "crash", "tests"]
exec(compile(ast.Module(body=[functions[name] for name in reused], type_ignores=[]), str(ORIGINAL), "exec"))


def ledger_context():
    context, _ = adopt.previous_engine()
    return context, context["load_context"]()["base"]


def run():
    context, base = ledger_context()
    origin = adopt.source_engine()
    source = adopt.adapted_source(origin)
    compile(source, str(adopt.DRIVER), "exec")
    live, _ = adopt.native.live_preflight()
    control = adopt.native.F.CONTROL
    actual = context["T"].N["read_ledger"](control, base)
    exact = context["book_hashes"](actual["raw"])
    adopt.need(context["prior"].shared.totals(actual) == adopt.BEFORE
               and exact == {key: val["sha256"] for key, val in live["formal_books"].items()},
               "PRESERVE_CURRENT_124_BASE_AND_REAL_WAVE24_EVENTS")
    old_gate = adopt.native_custody
    try:
        # This fixture instantiates the frozen transaction engine without claiming a Wave25 terminal.
        adopt.native_custody = lambda: {"stage": {"sha256": "PRIVATE"}, "order": {"sha256": "PRIVATE"}}
        candidate = adopt.engine()
        current = {"baseline": {"fiscal_index": live["formal_books"][context["L"].INDEX]},
                   "shared_lock": live["shared_inode_observation"]["same_inode"]}
        prior_actual = live["wave24_actual"]
        prior_refs = {"prior_formal": prior_actual["formal"],
                      "prior_terminal": adopt.read(adopt.W24_FORMAL)["actual_native_terminal"],
                      "prior_release": prior_actual["same_inode_release"]}
        candidate["input_evidence"] = lambda: (current, None, None, None, prior_refs)
        proof = candidate["prior_readback"](actual)
        adopt.need(proof["formal_receipt"] == prior_actual["formal"], "LIVE_WAVE24_PRIOR_BINDING_REQUIRED")
    finally:
        adopt.native_custody = old_gate
        adopt.engine.cache_clear()
    with TemporaryDirectory(prefix="wave25-private-", dir=HERE) as folder:
        path = Path(folder).resolve()
        guard(path)
        replay = tests(path, context, base, actual["raw"])
    final = context["T"].N["read_ledger"](control, base)
    adopt.need(context["book_hashes"](final["raw"]) == exact, "SHARED_BOOKS_MOVED_DURING_TEST_RETRY")
    return {"status": "PASS_WAVE25_ORIGINAL_PRIVATE_THREE_BOOK_RECOVERY", "scope": adopt.SCOPE,
            "actual_initial_124_baseline": live["formal_books"], "input_months": adopt.PERIOD_KEYS,
            "target_private_totals": list(adopt.AFTER), "expected_prespecified_cases": adopt.SAMPLES,
            "actual_Wave24_original_terminal": live["wave24_actual"]["native"],
            "tests": replay, "private_counts_are_not_native_evidence": True,
            "new_engine_original_prior_wave24_readback": proof["formal_receipt"],
            "shared_books_unchanged": True, "production_lock_opened": False, "formal_write": False}


if __name__ == "__main__":
    if sys.argv[1:2] == ["crash"]:
        crash(Path(sys.argv[2]), sys.argv[3])
    else:
        print(json.dumps(run(), ensure_ascii=False, indent=2))

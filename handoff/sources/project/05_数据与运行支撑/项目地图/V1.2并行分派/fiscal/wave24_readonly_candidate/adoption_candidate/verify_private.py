"""Wave24 private recovery against the original journal and a labelled 122-month seed."""
import ast
from copy import deepcopy
from hashlib import sha256
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import FunctionType

import adopt

HERE = adopt.HERE
ENTRY = Path(__file__).resolve()
OLD = adopt.W23_DIR / "verify_private.py"
SHA = "758c4a32bd7cd7ef7cd0f9bd1b44e9a67480f33ccae629820904ac5e17e7d2e0"
raw = OLD.read_bytes()
adopt.need(sha256(raw).hexdigest() == SHA, "ACCEPTED_WAVE23_PRIVATE_RECOVERY_RUNNER_DRIFT")
source = raw.decode().replace("wave23-private-", "wave24-private-").replace("WAVE23_PRIVATE", "WAVE24_PRIVATE")
source = source.replace("PRIVATE_FISCAL120_BASELINE_DRIFT", "PRIVATE_FISCAL122_BASELINE_DRIFT")
source = source.replace("native.staged_source.OWNER_ID", "native.frozen.TASK_ID")
tree = ast.parse(source)
functions = {node.name: node for node in tree.body if isinstance(node, ast.FunctionDef)}
reused = ("guard", "fixture_record", "commit", "crash", "tests")
exec(compile(ast.Module(body=[functions[name] for name in reused], type_ignores=[]), str(OLD), "exec"))


def ledger_context():
    old = adopt.prior_driver()
    accepted, _ = old.previous_engine()
    return accepted, accepted["load_context"]()["base"]


def released120(context, base):
    old = adopt.prior_driver()
    accepted = old.read(old.W22_DIR / "FORMAL_ACCEPTANCE.json")
    review = old.exact(old.W22_DIR / "INDEPENDENT_REVIEW.json", accepted["original_journal_review"])
    first = review["private_trials"][0]
    wait = old.exact(Path(first["private_child_wait"]["path"]), first["private_child_wait"])
    before = Path(first["private_child_wait"]["path"]).parent / "control"
    raw = context["T"].N["read_ledger"](before, base)["raw"]
    adopt.need(wait["returncode"] == -signal.SIGKILL and first["totals"] == [120, 46181664]
               and context["book_hashes"](raw) == first["after_sha256"], "PRIVATE_ORIGINAL_120_SNAPSHOT_DRIFT")
    return raw, first["private_child_wait"]


def seed122(folder, context, base, raw):
    old = adopt.prior_driver()
    T, L = context["T"], context["L"]
    ctl, journal = folder / "control", folder / "journal"
    ctl.mkdir(parents=True)
    for name, data in raw.items():
        L.durable(ctl / name, data)
    frozen = T.N["read_ledger"](ctl, base)
    record = {"task_id": old.SCOPE, "identity": base["nodes"][old.SCOPE]["identity"],
              "months": {p: {"keys": k, "commits": list(range(64)), "prespecified_numeric_cases": 2916}
                         for p, k in old.PERIOD_KEYS.items()},
              "structure_keys": sum(old.PERIOD_KEYS.values()), "prespecified_numeric_cases": old.SAMPLES,
              "sqlite_result_identity": None, "result_origin": "PRIVATE_122_BASELINE_SEED_ONLY", "effects": False}
    original = FunctionType(L.commit.__code__, L.commit.__globals__ | {"changes": T.v1.changes})
    with L.writer(journal):
        added = original(ctl, journal, frozen, [record], before_replace=lambda _: None)
    observed = T.N["read_ledger"](ctl, base)
    adopt.need(added == [old.SCOPE] and context["prior"].shared.totals(observed) == adopt.BEFORE
               and observed["index"]["pairs"][old.SCOPE] == record and not (journal / "active.json").exists(),
               "PRIVATE_122_ORIGINAL_LEDGER_SEED_FAILED")
    return observed["raw"]


def run():
    with TemporaryDirectory(dir=HERE, prefix="wave24-private-") as tmp:
        path = Path(tmp).resolve()
        guard(path)
        accepted, base = ledger_context()
        original = adopt.adapted_source(adopt.source_engine())
        compile(original, str(adopt.DRIVER), "exec")
        raw, real_old = released120(accepted, base)
        seeded = seed122(path / "seed", accepted, base, raw)
        trials = tests(path, accepted, base, seeded)
    return dict(status="PASS_WAVE24_PRIVATE_THREE_BOOK_RECOVERY",
                actual_historical_120_origin=real_old, private_122_seed=True,
                private_seed_distinguished_from_formal_fiscal122=True,
                periods=adopt.PERIOD_KEYS, expected_totals=list(adopt.AFTER), recovery=trials,
                production_lock_opened=False, formal_write=False)


if __name__ == "__main__":
    if sys.argv[1:2] == ["crash"]:
        crash(Path(sys.argv[2]), sys.argv[3])
    else:
        print(json.dumps(run(), ensure_ascii=False, indent=2))

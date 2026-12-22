"""Exercise crash recovery of the proposed fiscal transaction on copied real baseline books."""
import ast
from copy import deepcopy
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parent))
import adopt


HERE, ENTRY = adopt.HERE, Path(__file__).resolve()
HARNESS = HERE.parents[1] / "wave23_candidate/adoption_candidate/verify_private.py"
HARNESS_SHA = "758c4a32bd7cd7ef7cd0f9bd1b44e9a67480f33ccae629820904ac5e17e7d2e0"
adopt.need(adopt.pin(HARNESS)["sha256"] == HARNESS_SHA, "ORIGINAL_PRIVATE_TRANSACTION_HARNESS_CHANGED")
source = (HARNESS.read_text().replace("wave23-private-", "wave29-private-").replace("WAVE23_PRIVATE", "WAVE29_PRIVATE")
          .replace("PRIVATE_WAVE23", "PRIVATE_WAVE29").replace("PRIVATE_FISCAL120_BASELINE_DRIFT", "PRIVATE_FISCAL132_BASELINE_DRIFT")
          .replace("native.staged_source.OWNER_ID", "native.frozen.TASK_ID"))
names = {"guard", "fixture_record", "commit", "crash", "tests"}
nodes = [node for node in ast.parse(source).body if isinstance(node, ast.FunctionDef) and node.name in names]
adopt.need({node.name for node in nodes} == names, "ORIGINAL_PRIVATE_HARNESS_FUNCTIONS_CHANGED")
exec(compile(ast.Module(body=nodes, type_ignores=[]), str(HARNESS), "exec"))


def ledger_context():
    engine, _ = adopt.older.previous_engine()
    return engine, engine["load_context"]()["base"]


def refuses(call, expected):
    try:
        call()
    except (ValueError, AssertionError) as issue:
        adopt.need(expected in str(issue), "PRIVATE_EXPECTED_REASON_NOT_OBSERVED:" + str(issue))
    else:
        raise ValueError("PRIVATE_INVALID_CASE_ACCEPTED:" + expected)
    return expected


def try_commit_layout(folder):
    frozen = adopt.exact(adopt.managed.PIN, adopt.pin(adopt.managed.PIN))
    owner = folder / "private-output"
    stage = {"calendar": {month: {"keys_by_bucket": data["keys_by_bucket"], "decision_at": data["modeled_cutoff"]}
                          for month, data in frozen["per_month"].items()}}
    proof = {"commit_pins": {}}
    for month, data in stage["calendar"].items():
        proof["commit_pins"][month] = []
        for bucket in range(64):
            file = owner / f"period={month}/bucket={bucket:02}/commit.json"
            file.parent.mkdir(parents=True)
            file.write_text(json.dumps({"origin": "REAL", "status": "COLUMNAR_BUCKET_ROUNDTRIP_VERIFIED",
                "period": month, "bucket": bucket, "keys": data["keys_by_bucket"][f"{bucket:02}"],
                "decision_at": data["decision_at"]}))
            proof["commit_pins"][month].append(adopt.pin(file))
    adopt.verify_commit_layout(stage, proof, owner)
    first = adopt.managed.PERIODS[0]
    wrong = deepcopy(proof)
    wrong["commit_pins"][first][:2] = reversed(wrong["commit_pins"][first][:2])
    wrong_bucket = refuses(lambda: adopt.verify_commit_layout(stage, wrong, owner), "CROSS_BUCKET_OR_OLD_COMMIT_REFERENCE")
    previous = adopt.read(adopt.older.managed.W27.HOME / "VERIFICATION.json")
    wrong["commit_pins"][first][0] = previous["commit_pins"]["202008"][0]
    old = refuses(lambda: adopt.verify_commit_layout(stage, wrong, owner), "CROSS_BUCKET_OR_OLD_COMMIT_REFERENCE")
    path = Path(proof["commit_pins"][first][0]["path"])
    body = adopt.read(path)
    path.write_text(json.dumps(body | {"keys": body["keys"] + 162}))
    proof["commit_pins"][first][0] = adopt.pin(path)
    wrong_keys = refuses(lambda: adopt.verify_commit_layout(stage, proof, owner), "BUCKET_COMMIT_CONTENT_DRIFT")
    return {"private_commit_count": 128, "wrong_bucket": wrong_bucket, "old_actual_wave27_commit": old, "wrong_keys": wrong_keys}


def private_seed(engine, base, directory, source):
    """Use the already accepted transaction to model just the missing Wave28 in the copy."""
    L, T = engine["L"], engine["T"]
    control, journal = directory / "control", directory / "journal"
    control.mkdir(parents=True)
    for name, body in source["raw"].items():
        L.durable(control / name, body)
    prior = adopt.older
    task = prior.SCOPE
    identity = base["nodes"][task]["identity"]
    adopt.need(identity == prior.managed.OWNER and task not in source["index"]["pairs"],
               "PRIVATE_PREDECESSOR_SEED_NEEDS_ORIGINAL_WAVE28_PENDING_ID")
    fixture = {"task_id": task, "identity": identity,
               "months": {p: {"keys": k, "commits": list(range(64)), "prespecified_numeric_cases": 2916}
                          for p, k in prior.PERIOD_KEYS.items()},
               "structure_keys": sum(prior.PERIOD_KEYS.values()), "prespecified_numeric_cases": prior.SAMPLES,
               "sqlite_result_identity": None, "result_origin": "PRIVATE_PREDECESSOR_SEED_ONLY", "effects": False}
    from types import FunctionType

    def permit_only_private(ctl, state, records):
        adopt.need(ctl == control and records == [fixture] and engine["prior"].shared.totals(state) == prior.BEFORE,
                   "PRIVATE_PREDECESSOR_SCOPE_DRIFT")
        return T.v1.changes(ctl, deepcopy(state), records)

    update = FunctionType(L.commit.__code__, L.commit.__globals__ | {"changes": permit_only_private})
    first = T.N["read_ledger"](control, base)
    with L.writer(journal):
        added = update(control, journal, first, [fixture], before_replace=lambda _: None)
    seeded = T.N["read_ledger"](control, base)
    adopt.need(added == [task] and engine["prior"].shared.totals(seeded) == adopt.BEFORE,
               "PRIVATE_SEED_MUST_REACH_EXACT_132_WITHOUT_FORMAL_WRITE")
    return seeded["raw"]


def run():
    engine, base = ledger_context()
    adapted = adopt.adapted_source(adopt.source_engine())
    compile(adapted, str(adopt.DRIVER), "exec")
    fields = adopt.base_native_custody.__code__.co_consts
    adopt.need("wave29_scope" in fields and "wave28_scope" not in fields, "WRONG_NATIVE_TERMINAL_WIRE_FIELD")
    control = engine["CTL"]
    ledger = engine["T"].N["read_ledger"](control, base)
    source = engine["book_hashes"](ledger["raw"])
    observed = engine["prior"].shared.totals(ledger)
    adopt.need(observed in (adopt.older.BEFORE, adopt.BEFORE) and adopt.SCOPE not in ledger["index"]["pairs"],
               "PRIVATE_COPY_REQUIRES_CURRENT_130_OR_COMPLETED_132_ONLY")
    with TemporaryDirectory(dir=HERE, prefix="wave29-private-") as folder:
        private = Path(folder).resolve()
        guard(private)
        layout = try_commit_layout(private)
        if observed == adopt.BEFORE:
            adopt.previous_engine()
            raw, seeded = ledger["raw"], False
        else:
            raw, seeded = private_seed(engine, base, private / "wave28_private_predecessor", ledger), True
        journal = tests(private, engine, base, raw)
    current = engine["T"].N["read_ledger"](control, base)
    adopt.need(engine["book_hashes"](current["raw"]) == source, "ORIGINAL_BOOKS_CHANGED_DURING_PRIVATE_REVIEW")
    return {"status": "PASS_WAVE29_PRIVATE_THREE_BOOK_RECOVERY", "scope": adopt.SCOPE,
            "actual_read_only_source": list(observed), "synthetic_wave28_seed_in_private_copy": seeded,
            "private_start": list(adopt.BEFORE), "private_after": list(adopt.AFTER),
            "new_keys": sum(adopt.PERIOD_KEYS.values()), "fixed_samples": adopt.SAMPLES, "original_book_hashes": source,
            "scope_tests": layout, "journal_recovery": journal, "production_lock_opened": False, "formal_written": False}


if __name__ == "__main__":
    if sys.argv[1:2] == ["crash"]:
        crash(Path(sys.argv[2]), sys.argv[3])
    else:
        print(json.dumps(run(), ensure_ascii=False, indent=2))

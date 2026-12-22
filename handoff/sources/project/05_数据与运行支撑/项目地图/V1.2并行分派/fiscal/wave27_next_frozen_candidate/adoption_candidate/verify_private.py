"""Rehearse the original Wave27 transaction on private copies of the genuine 128-month books."""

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
PIN = "758c4a32bd7cd7ef7cd0f9bd1b44e9a67480f33ccae629820904ac5e17e7d2e0"
adopt.need(adopt.pin(HARNESS)["sha256"] == PIN, "ORIGINAL_PRIVATE_TRANSACTION_HARNESS_CHANGED")
source = (HARNESS.read_text().replace("wave23-private-", "wave27-private-").replace("WAVE23_PRIVATE", "WAVE27_PRIVATE")
          .replace("PRIVATE_WAVE23", "PRIVATE_WAVE27").replace("PRIVATE_FISCAL120_BASELINE_DRIFT", "PRIVATE_FISCAL128_BASELINE_DRIFT")
          .replace("native.staged_source.OWNER_ID", "native.frozen.TASK_ID"))
required_names = {"guard", "fixture_record", "commit", "crash", "tests"}
nodes = [node for node in ast.parse(source).body if isinstance(node, ast.FunctionDef) and node.name in required_names]
adopt.need({node.name for node in nodes} == required_names, "ORIGINAL_PRIVATE_HARNESS_FUNCTIONS_CHANGED")
exec(compile(ast.Module(body=nodes, type_ignores=[]), str(HARNESS), "exec"))


def ledger_context():
    engine, _ = adopt.previous_engine()
    base = engine["load_context"]()["base"]
    return engine, base


def refuses(operation, reason):
    try:
        operation()
    except (ValueError, AssertionError) as issue:
        adopt.need(reason in str(issue), "PRIVATE_EXPECTED_REFUSAL_NOT_OBSERVED:" + str(issue))
    else:
        raise ValueError("PRIVATE_INVALID_CASE_ACCEPTED:" + reason)
    return reason


def scope_cases(folder):
    candidate = adopt.managed
    frozen = adopt.exact(candidate.PIN, adopt.pin(candidate.PIN))
    owner = folder / "private-output"
    stage = {"calendar": {period: {key: row[key] for key in ("keys_by_bucket", "decision_at")}
                          for period, row in frozen["per_month"].items()}}
    proof = {"commit_pins": {}}
    for period, month in stage["calendar"].items():
        proof["commit_pins"][period] = []
        for bucket in range(64):
            path = owner / f"period={period}/bucket={bucket:02}/commit.json"
            path.parent.mkdir(parents=True)
            path.write_text(json.dumps({"origin": "REAL", "status": "COLUMNAR_BUCKET_ROUNDTRIP_VERIFIED", "period": period,
                "bucket": bucket, "keys": month["keys_by_bucket"][f"{bucket:02}"], "decision_at": month["decision_at"]}))
            proof["commit_pins"][period].append(adopt.pin(path))
    adopt.verify_commit_layout(stage, proof, owner)
    first = "202008"
    wrong = deepcopy(proof)
    wrong["commit_pins"][first][:2] = reversed(wrong["commit_pins"][first][:2])
    swapped = refuses(lambda: adopt.verify_commit_layout(stage, wrong, owner), "WAVE27_CROSS_BUCKET_OR_OLD_COMMIT_REFERENCE")
    previous_proof = adopt.read(adopt.managed.W26.HOME / "VERIFICATION.json")
    wrong = deepcopy(proof)
    wrong["commit_pins"][first][0] = previous_proof["commit_pins"]["202006"][0]
    old = refuses(lambda: adopt.verify_commit_layout(stage, wrong, owner), "WAVE27_CROSS_BUCKET_OR_OLD_COMMIT_REFERENCE")
    path = Path(proof["commit_pins"][first][0]["path"])
    body = adopt.read(path)
    path.write_text(json.dumps(body | {"keys": body["keys"] + 162}))
    proof["commit_pins"][first][0] = adopt.pin(path)
    keys = refuses(lambda: adopt.verify_commit_layout(stage, proof, owner), "WAVE27_BUCKET_COMMIT_CONTENT_DRIFT")
    return {"private_commit_count": 128, "swapped_bucket": swapped, "actual_wave26_commit": old, "repinned_wrong_key_count": keys}


def predecessor_cases():
    release = adopt.checked_sources()
    preview = adopt.exact(adopt.MANAGED / "ACTUAL_PREVIEW.json", release["files"]["ACTUAL_PREVIEW.json"])
    trail = preview["predecessors"]
    fixture = {"predecessors": trail, "shared_lock": trail["same_inode"], "implementation": adopt.pin(adopt.managed.CODE),
               "baseline": {"official_months": 128, "official_keys": 49_305_672, "prior_formal_receipt": trail["fiscal128"]["official"]}}
    adopt.verify_staged_predecessors(fixture)
    wrong = deepcopy(fixture)
    wrong["predecessors"]["tech265"]["release_wait"] = trail["cross26"]["same_inode_release"]
    wrong_lease = refuses(lambda: adopt.verify_staged_predecessors(wrong), "WAVE27_EXACT_STAGED_FISCAL128_DAILY_CROSS_TECH_CHAIN_REQUIRED")
    wrong = deepcopy(fixture)
    wrong["baseline"]["official_months"] = 126
    wrong_baseline = refuses(lambda: adopt.verify_staged_predecessors(wrong), "WAVE27_EXACT_STAGED_FISCAL128_DAILY_CROSS_TECH_CHAIN_REQUIRED")
    return {"real_predecessor_preview": release["files"]["ACTUAL_PREVIEW.json"], "different_release": wrong_lease,
            "older_baseline": wrong_baseline, "new_actual_native_parent_gate_still_required": True}


def run():
    engine, base = ledger_context()
    compile(adopt.adapted_source(adopt.source_engine()), str(adopt.DRIVER), "exec")
    ctrl = engine["CTL"]
    ledger = engine["T"].N["read_ledger"](ctrl, base)
    initial = engine["book_hashes"](ledger["raw"])
    adopt.need(engine["prior"].shared.totals(ledger) == adopt.BEFORE, "REAL_WAVE26_128_BASELINE_REQUIRED")
    adopt.need(adopt.SCOPE not in ledger["index"]["pairs"], "PRIVATE_FIXTURE_MUST_START_BEFORE_WAVE27")
    with TemporaryDirectory(dir=HERE, prefix="wave27-private-") as folder:
        private = Path(folder).resolve()
        guard(private)
        layout = scope_cases(private)
        predecessors = predecessor_cases()
        journal = tests(private, engine, base, ledger["raw"])
    final = engine["T"].N["read_ledger"](ctrl, base)
    adopt.need(engine["book_hashes"](final["raw"]) == initial, "ORIGINAL_BOOKS_CHANGED_DURING_PRIVATE_REVIEW")
    return {"status": "PASS_WAVE27_PRIVATE_THREE_BOOK_RECOVERY", "scope": adopt.SCOPE,
            "genuine_baseline": list(adopt.BEFORE), "private_after": list(adopt.AFTER),
            "new_keys": sum(adopt.PERIOD_KEYS.values()), "fixed_samples": adopt.SAMPLES,
            "scope_tests": layout, "predecessor_tests": predecessors, "journal_recovery": journal,
            "original_books_unchanged": True, "production_lock_opened": False, "formal_written": False}


if __name__ == "__main__":
    if sys.argv[1:2] == ["crash"]:
        crash(Path(sys.argv[2]), sys.argv[3])
    else:
        print(json.dumps(run(), ensure_ascii=False, indent=2))

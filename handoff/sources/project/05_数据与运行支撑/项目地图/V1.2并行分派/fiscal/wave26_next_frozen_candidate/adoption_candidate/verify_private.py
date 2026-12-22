"""Verify the original journal against copied books and private exact-scope fixtures."""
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
ORIGINAL = adopt.native.F.older.W24.with_name("wave23_candidate") / "adoption_candidate/verify_private.py"
SHA = "758c4a32bd7cd7ef7cd0f9bd1b44e9a67480f33ccae629820904ac5e17e7d2e0"
adopt.need(adopt.pin(ORIGINAL)["sha256"] == SHA, "ORIGINAL_PRIVATE_TRANSACTION_HARNESS_CHANGED")
src = (ORIGINAL.read_text().replace("wave23-private-", "wave26-private-")
       .replace("WAVE23_PRIVATE", "WAVE26_PRIVATE").replace("PRIVATE_WAVE23", "PRIVATE_WAVE26")
       .replace("PRIVATE_FISCAL120_BASELINE_DRIFT", "PRIVATE_FISCAL126_BASELINE_DRIFT")
       .replace("native.staged_source.OWNER_ID", "native.frozen.TASK_ID"))
tree = ast.parse(src)
names = ("guard", "fixture_record", "commit", "crash", "tests")
reused = [node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name in names]
adopt.need(len(reused) == len(names), "PINNED_HARNESS_REQUIRED_FUNCTIONS_CHANGED")
exec(compile(ast.Module(body=reused, type_ignores=[]), str(ORIGINAL), "exec"))


def ledger_context():
    adopt.source_engine()
    with adopt.original_custody_import():
        context, _ = adopt.older.previous_engine()
    return context, context["load_context"]()["base"]


def assert_reject(action, reason):
    try:
        action()
    except (ValueError, AssertionError) as exc:
        assert reason in str(exc), str(exc)
    else:
        raise AssertionError("unapproved fixture accepted: " + reason)


def prepare_scope(frozen, fixture):
    source = frozen["per_month"]
    calendar = {month: {key: row[key] for key in ("keys_by_bucket", "decision_at")} for month, row in source.items()}
    stage = {"calendar": calendar}
    root = fixture / "private-output"
    pins = {}
    for month, row in calendar.items():
        pins[month] = []
        for bucket in range(64):
            folder = root / f"period={month}" / f"bucket={bucket:02}"
            folder.mkdir(parents=True)
            path = folder / "commit.json"
            body = {"origin": "REAL", "status": "COLUMNAR_BUCKET_ROUNDTRIP_VERIFIED", "period": month,
                    "bucket": bucket, "keys": row["keys_by_bucket"][f"{bucket:02}"], "decision_at": row["decision_at"]}
            path.write_text(json.dumps(body))
            pins[month].append(adopt.pin(path))
    proof = {"commit_pins": pins}
    adopt.verify_commit_layout(stage, proof, root)
    wrong = deepcopy(proof)
    june = "202006"
    wrong["commit_pins"][june][:2] = reversed(wrong["commit_pins"][june][:2])
    assert_reject(lambda: adopt.verify_commit_layout(stage, wrong, root), "WAVE26_CROSS_BUCKET_OR_OLD_COMMIT_REFERENCE")
    wrong = deepcopy(proof)
    old = adopt.native.F.older.W24 / "attempt-001/VERIFICATION.json"
    old_proof = adopt.exact(old, adopt.pin(old))
    wrong["commit_pins"][june][0] = old_proof["commit_pins"]["202002"][0]
    assert_reject(lambda: adopt.verify_commit_layout(stage, wrong, root), "WAVE26_CROSS_BUCKET_OR_OLD_COMMIT_REFERENCE")
    path = Path(pins[june][0]["path"])
    body = adopt.read(path)
    path.write_text(json.dumps(body | {"keys": body["keys"] + 162}))
    pins[june][0] = adopt.pin(path)
    assert_reject(lambda: adopt.verify_commit_layout(stage, proof, root), "WAVE26_BUCKET_COMMIT_CONTENT_DRIFT")
    return {"private_commit_pins": 128, "cross_bucket_reference_refused": True,
            "actual_older_wave_commit_refused": True, "repinned_wrong_key_count_refused": True}


def simulate_input(folder, ctx, base, actual):
    L, T, P = ctx["L"], ctx["T"], adopt.native.custody
    read_ledger = T.N["read_ledger"]
    ctl = folder / "private-baseline"
    ctl.mkdir()
    totals = ctx["prior"].shared.totals(actual)
    raw = actual["raw"]
    assert totals in (adopt.older.BEFORE, adopt.BEFORE)
    if totals == adopt.older.BEFORE:
        # Deliberately mark this Wave25 record private. It only creates the 126-month test baseline.
        prior = adopt.older
        row = {"task_id": prior.SCOPE, "identity": base["nodes"][prior.SCOPE]["identity"],
               "months": {p: {"keys": keys, "commits": list(range(64)), "prespecified_numeric_cases": 2916}
                          for p, keys in prior.PERIOD_KEYS.items()},
               "structure_keys": sum(prior.PERIOD_KEYS.values()), "prespecified_numeric_cases": prior.SAMPLES,
               "sqlite_result_identity": None, "result_origin": "PRIVATE_PRIOR_FIXTURE_ONLY", "effects": False}
        appended, raw = T.v1.changes(ctl, deepcopy(actual), [row])
        assert appended == [prior.SCOPE]
    progress = json.loads(raw[L.PROGRESS])
    price = progress[P.PRICE_AXIS]
    price_real_totals = (len(price["accepted_buckets"]), price["accepted_keys"])
    assert price_real_totals in ((55, 243960), (64, 277130))
    if price_real_totals == (55, 243960):
        price.update(accepted_buckets=list(range(64)), accepted_keys=277130, accepted_natives=2590,
                     independent_numeric_cases=price["independent_numeric_cases"]+319,
                     independent_nonfinite_cases=price["independent_nonfinite_cases"]+301)
        raw = raw | {L.PROGRESS: L.wire(progress)}
    for key, data in raw.items():
        L.durable(ctl / key, data)
    copied = read_ledger(ctl, base)
    assert ctx["prior"].shared.totals(copied) == adopt.BEFORE
    private_price = json.loads(copied["raw"][L.PROGRESS])[P.PRICE_AXIS]
    assert (len(private_price["accepted_buckets"]), private_price["accepted_keys"],
            private_price["accepted_natives"], private_price["independent_numeric_cases"] +
            private_price["independent_nonfinite_cases"]) == (64, 277130, 2590, 5180)
    return copied["raw"], totals, price_real_totals


def run():
    context, base = ledger_context()
    origin = adopt.source_engine()
    compile(adopt.adapted_source(origin), str(adopt.DRIVER), "exec")
    ctl, L = adopt.native.F.CONTROL, context["L"]
    actual = context["T"].N["read_ledger"](ctl, base)
    initial = context["book_hashes"](actual["raw"])
    frozen = adopt.exact(adopt.native.PIN, adopt.pin(adopt.native.PIN))
    try:
        readiness = adopt.native_custody()
    except ValueError as exc:
        readiness = str(exc)
    with TemporaryDirectory(dir=HERE, prefix="wave26-private-") as tmp:
        folder = Path(tmp).resolve()
        guard(folder)
        layout = prepare_scope(frozen, folder)
        raw, real_fiscal, real_price = simulate_input(folder, context, base, actual)
        recovery = tests(folder, context, base, raw)
    unchanged = context["T"].N["read_ledger"](ctl, base)
    adopt.need(context["book_hashes"](unchanged["raw"]) == initial, "SHARED_BOOKS_MOVED_RETRY_READONLY_TEST")
    return {"status": "PASS_WAVE26_ORIGINAL_PRIVATE_THREE_BOOK_RECOVERY",
        "scope": adopt.SCOPE, "actual_native_gate": readiness, "actual_readonly_fiscal_before_fixture": list(real_fiscal),
        "actual_readonly_price77_before_fixture": list(real_price), "private_fiscal_start": list(adopt.BEFORE),
        "private_price77_start": [64, 277130, 2590, 5180], "private_fiscal_after": list(adopt.AFTER),
        "fixed_samples": adopt.SAMPLES, "layout_tests": layout, "journal_recovery": recovery,
        "shared_books_unchanged": True, "private_counts_and_commit_refs_are_not_production_evidence": True,
        "production_lock_opened": False, "formal_written": False}


if __name__ == "__main__":
    if sys.argv[1:2] == ["crash"]:
        crash(Path(sys.argv[2]), sys.argv[3])
    else:
        print(json.dumps(run(), ensure_ascii=False, indent=2))

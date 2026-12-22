"""Run the accepted fiscal transaction and real crash/restart on private three-book copies."""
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
source = (HARNESS.read_text().replace("wave23-private-", "wave30-private-").replace("WAVE23_PRIVATE", "WAVE30_PRIVATE")
          .replace("PRIVATE_WAVE23", "PRIVATE_WAVE30").replace("PRIVATE_FISCAL120_BASELINE_DRIFT", "PRIVATE_FISCAL134_BASELINE_DRIFT")
          .replace("native.staged_source.OWNER_ID", "native.frozen.TASK_ID"))
names = {"guard", "fixture_record", "commit", "crash", "tests"}
nodes = [node for node in ast.parse(source).body if isinstance(node, ast.FunctionDef) and node.name in names]
adopt.need({node.name for node in nodes} == names, "ORIGINAL_PRIVATE_HARNESS_FUNCTIONS_CHANGED")
exec(compile(ast.Module(body=nodes, type_ignores=[]), str(HARNESS), "exec"))


def source_fence():
    members = {Path(row["path"]).resolve() for row in adopt.managed.donor.source_contract()["A_metadata"]["frozen_members"]}
    adopt.need(len(members) == 709, "WAVE30_PRIVATE_FROZEN_ALLOWLIST_SIZE")
    def audit(event, args):
        if event.startswith("socket."):
            raise PermissionError("WAVE30_PRIVATE_NO_NETWORK")
        if event == "open" and not isinstance(args[0], int):
            path = Path(os.fsdecode(args[0])).resolve()
            adopt.need(path not in members and path != adopt.LOCK
                       and "dependency_windows" not in path.name and "/raw/" not in str(path)
                       and not (path.suffix.lower() in {".parquet", ".npz", ".npy"} and "/run-001/output/" not in str(path)),
                       "WAVE30_PRIVATE_MARKET_OR_PREPARED_BODY_FORBIDDEN:" + str(path))
    sys.addaudithook(audit)


def ledger_context():
    engine, _ = adopt.previous_engine()
    return engine, engine["load_context"]()["base"]


def refuses(call, expected):
    try:
        call()
    except (ValueError, AssertionError) as issue:
        adopt.need(expected in str(issue), "PRIVATE_EXPECTED_REASON_NOT_OBSERVED:" + str(issue))
    else:
        raise ValueError("PRIVATE_INVALID_CASE_ACCEPTED:" + expected)
    return expected


def test_binding(folder, engine, base, raw, stage):
    adopt.verify_staged_predecessors(stage)
    wrong = deepcopy(stage)
    wrong["scope"] = adopt.PREVIOUS
    wrong_scope = refuses(lambda: adopt.verify_staged_predecessors(wrong), "EXACT_ACTUAL_134_CROSS048_DAY04_MONTH43_CHAIN_REQUIRED")
    wrong = deepcopy(stage)
    wrong["baseline"]["official_months"], wrong["baseline"]["official_keys"] = adopt.AFTER
    wrong_baseline = refuses(lambda: adopt.verify_staged_predecessors(wrong), "EXACT_STAGE_BOOKS_SCOPE_OR_PREDECESSORS_DRIFT")
    wrong = deepcopy(stage)
    wrong["predecessors"]["cross048"]["terminal"] = adopt.pin(adopt.W29_FINAL)
    wrong_prev = refuses(lambda: adopt.verify_staged_predecessors(wrong), "EXACT_ACTUAL_134_CROSS048_DAY04_MONTH43_CHAIN_REQUIRED")
    L, T = engine["L"], engine["T"]
    normal = folder/"normal"
    ctl, journal = normal/"control", normal/"journal"
    ctl.mkdir(parents=True)
    for name, body in raw.items():
        L.durable(ctl/name, body)
    start = T.N["read_ledger"](ctl, base)
    fixture = fixture_record(base)
    future_counter = deepcopy(start)
    future_counter["official"] |= {key: value for key, value in adopt.PERIOD_KEYS.items()}
    transaction = commit(normal, engine, fixture)
    with L.writer(journal):
        early = refuses(lambda: transaction(ctl, journal, future_counter, [fixture], before_replace=lambda _: None),
                        "PRIVATE_FISCAL134_BASELINE_DRIFT")
        wrong_record = fixture | {"task_id": adopt.PREVIOUS}
        wrong_writer = refuses(lambda: transaction(ctl, journal, start, [wrong_record], before_replace=lambda _: None),
                               "PRIVATE_EXACT_FIXTURE_ONLY")
        adopt.need(engine["raw_book"](ctl) == raw and not (journal/"active.json").exists(),
                   "PRIVATE_REFUSAL_CHANGED_BOOKS")
        written = transaction(ctl, journal, start, [fixture], before_replace=lambda _: None)
        after = T.N["read_ledger"](ctl, base)
        repeat = transaction(ctl, journal, after, [fixture], before_replace=lambda _: None)
        adopt.need(written == [adopt.SCOPE] and repeat == [] and engine["raw_book"](ctl) == after["raw"]
                   and engine["prior"].shared.totals(after) == adopt.AFTER, "PRIVATE_ORIGINAL_NORMAL_AND_REPLAY_REQUIRED")
    return {"wrong_stage_scope": wrong_scope, "wrong_stage_count": wrong_baseline, "wrong_current_cross_pin": wrong_prev,
            "early_fiscal_total": early, "wrong_writer_scope": wrong_writer, "normal_added": written,
            "normal_after": list(adopt.AFTER), "normal_repeat_added": len(repeat)}


def try_commit_layout(folder, stage):
    owner = folder/"private-output"
    proof = {"commit_pins": {}}
    for month, data in stage["calendar"].items():
        proof["commit_pins"][month] = []
        for bucket in range(64):
            path = owner/f"period={month}/bucket={bucket:02}/commit.json"
            path.parent.mkdir(parents=True)
            path.write_text(json.dumps({"origin": "REAL", "status": "COLUMNAR_BUCKET_ROUNDTRIP_VERIFIED",
                "period": month, "bucket": bucket, "keys": data["keys_by_bucket"][f"{bucket:02}"],
                "decision_at": data["decision_at"]}))
            proof["commit_pins"][month].append(adopt.pin(path))
    adopt.verify_commit_layout(stage, proof, owner)
    first = adopt.managed.PERIODS[0]
    wrong = deepcopy(proof)
    wrong["commit_pins"][first][:2] = reversed(wrong["commit_pins"][first][:2])
    bad_bucket = refuses(lambda: adopt.verify_commit_layout(stage, wrong, owner), "CROSS_BUCKET_OR_OLD_COMMIT_REFERENCE")
    previous = adopt.read(adopt.older.managed.HOME/"VERIFICATION.json")
    wrong["commit_pins"][first][0] = previous["commit_pins"]["202101"][0]
    old_reference = refuses(lambda: adopt.verify_commit_layout(stage, wrong, owner), "CROSS_BUCKET_OR_OLD_COMMIT_REFERENCE")
    return {"private_commit_count": 128, "swapped_bucket_refused": bad_bucket, "genuine_old_wave29_commit_refused": old_reference}


def run():
    release = adopt.checked_sources()
    stage = adopt.exact(adopt.managed.STAGING, adopt.pin(adopt.managed.STAGING))
    adopt.verify_staged_predecessors(stage)
    with TemporaryDirectory(dir=HERE, prefix="wave30-private-") as folder:
        private = Path(folder).resolve()
        guard(private)
        engine, base = ledger_context()
        adapted = adopt.adapted_source(adopt.source_engine())
        compile(adapted, str(adopt.DRIVER), "exec")
        labels = adopt.base_native_custody.__code__.co_consts
        adopt.need("wave30_scope" in labels and "wave29_scope" not in labels, "WRONG_NATIVE_TERMINAL_WIRE_FIELD")
        control = engine["CTL"]
        ledger = engine["T"].N["read_ledger"](control, base)
        expected = adopt.managed.bound(stage["predecessors"]["day04_month43_formal"])["formal_books"]
        adopt.need(engine["prior"].shared.totals(ledger) == adopt.BEFORE and adopt.SCOPE not in ledger["index"]["pairs"]
                   and all(adopt.pin(control/key) == expected[key] for key in expected),
                   "PRIVATE_COPY_REQUIRES_REAL_DAY04_MONTH43_AND_FISCAL134")
        base_hashes = engine["book_hashes"](ledger["raw"])
        checks = test_binding(private, engine, base, ledger["raw"], stage)
        layout = try_commit_layout(private, stage)
        journal = tests(private, engine, base, ledger["raw"])
        adopt.need(engine["book_hashes"](engine["raw_book"](control)) == base_hashes,
                   "ORIGINAL_BOOKS_CHANGED_DURING_PRIVATE_REVIEW")
    return {"status": "PASS_WAVE30_PRIVATE_THREE_BOOK_RECOVERY", "scope": adopt.SCOPE,
            "source_original_134": list(adopt.BEFORE), "private_after": list(adopt.AFTER),
            "new_keys": sum(adopt.PERIOD_KEYS.values()), "fixed_samples": adopt.SAMPLES,
            "original_stage_read_only": adopt.pin(adopt.managed.STAGING), "original_stage_predecessors": stage["predecessors"],
            "managed_preview": release["files"]["ACTUAL_FINAL_PREVIEW.json"],
            "original_books_before_and_after": base_hashes, "scope_tests": checks, "layout_test": layout,
            "journal_recovery": journal, "production_lock_opened": False, "formal_written": False}


if __name__ == "__main__":
    source_fence()
    if sys.argv[1:2] == ["crash"]:
        crash(Path(sys.argv[2]), sys.argv[3])
    else:
        print(json.dumps(run(), ensure_ascii=False, indent=2))

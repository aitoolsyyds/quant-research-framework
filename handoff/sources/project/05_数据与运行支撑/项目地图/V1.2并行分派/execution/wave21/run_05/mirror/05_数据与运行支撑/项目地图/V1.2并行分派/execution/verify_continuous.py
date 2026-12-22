"""Run the public CLI in separate processes and verify a four-period paper ledger."""
import argparse
from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path
import shlex
import sqlite3
import subprocess
import sys

from continuous_paper import P1_MANIFEST, PROJECT, hash_body
from for_04 import reconcile

HERE = Path(__file__).resolve().parent
MAP = HERE.parents[1]
ENGINE = HERE / "continuous_paper.py"
MARKET = HERE / "market_fixture.json"
MARKET_SHA = "45d66f15bc6457165b1fbcbb94afe7df9297c3d94be2cdc5af8e86cda0a6463f"
P1_RUN = MAP / "V1.2_P2固定样例联验/local_01_02_03_receipt.json"
P1_VERIFY = MAP / "V1.2_P1共用测试包_1.0.0/verify.py"
ACCOUNT = "SIM-ACCOUNT"


def write(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")


class Verification:
    def __init__(self, root):
        self.root = root
        self.db = root / "ledger.sqlite3"
        self.commands = []
        self.checks = []

    def eq(self, name, actual, expected):
        if actual != expected:
            raise AssertionError(f"{name}: {actual!r} != {expected!r}")
        self.checks.append(name)

    def receipt(self, name, args, process, code=0, reason=None):
        self.commands.append({
            "name": name, "command": shlex.join(map(str, args)), "exit_code": process.returncode,
            **({"stderr": process.stderr.strip()} if process.stderr.strip() else {}),
        })
        self.eq(name + "_exit", process.returncode, code)
        if reason:
            self.eq(name + "_reason", reason in process.stderr, True)
        return json.loads(process.stdout) if code == 0 else None

    def run(self, name, args, code=0, reason=None):
        process = subprocess.run(args, cwd=PROJECT, capture_output=True, text=True, timeout=30)
        return self.receipt(name, args, process, code, reason)

    def cli(self, *args, db=None):
        return [sys.executable, "-B", str(ENGINE), "--db", str(db or self.db), *map(str, args)]

    def submit(self, name, path, context, db=None, code=0, reason=None, checksum=MARKET_SHA):
        args = self.cli("submit", "--target", path, "--market", MARKET, "--market-sha256", checksum,
                        "--context", context, db=db)
        return self.run(name, args, code, reason)

    def advance_args(self, target, event, kind, at, slice_number=None, db=None):
        args = self.cli("advance", "--target-id", target, "--event-id", event, "--kind", kind, "--at", at, db=db)
        if slice_number is not None:
            args += ["--slice", str(slice_number)]
        return args

    def advance(self, target, event, kind, at, slice_number=None, db=None, code=0, reason=None):
        return self.run(event, self.advance_args(target, event, kind, at, slice_number, db), code, reason)

    def lookup(self, target):
        return self.run("lookup", self.cli("lookup", "--target-id", target))

    def target(self, name, first, previous, q, decision, open_at, fee, floor=None):
        body = {**first["target"], "position_id": previous["ledger_id"], "target_quantity": q,
                "decision_at": decision, "earliest_execution_at": open_at,
                "expires_at": open_at[:10] + "T20:00:00Z", "fee_cap": fee, "batch_id": "03-FIXTURE-" + name,
                "market_fixture_sha256": MARKET_SHA, "market_context_id": name}
        # Subsequent target bodies exercise the 02 shape with explicit fixture-only lineage.
        body["card_id"] = "03-FIXTURE-" + name
        if floor is not None:
            body["sell_price_floor"] = floor
        path = self.root / f"{name}_target.json"
        target_id = hash_body(body)
        write(path, {"status": "TARGET", "target_id": target_id, "target": body})
        return path, target_id

    def verify(self):
        self.eq("market_manifest", sha256(MARKET.read_bytes()).hexdigest(), MARKET_SHA)
        verify_p1 = self.run("P1_fixed_contract", [sys.executable, "-B", str(P1_VERIFY)])
        self.eq("P1_manifest", verify_p1["manifest_sha256"], P1_MANIFEST)
        write(self.root / "p1_contract_receipt.json", verify_p1)
        p1 = json.loads(P1_RUN.read_bytes())
        first = p1["target"]
        path1, id1 = self.root / "day1_target.json", first["target_id"]
        write(path1, first)
        at1 = "2026-12-08T14:30:00Z"
        self.submit("reject_wrong_market_hash", path1, "day1", code=2, reason="MARKET_FIXTURE_HASH_MISMATCH",
                    checksum="0" * 64)
        bad = deepcopy(first)
        bad["target"]["target_quantity"] = "9.000000"
        write(self.root / "bad_target.json", bad)
        self.submit("reject_changed_target", self.root / "bad_target.json", "day1", code=2,
                    reason="TARGET_CONTENT_MISMATCH")
        state = self.submit("day1_submit_real_P1_target", path1, "day1")
        self.eq("cash_held_at_submit", (state["reserved_cash"], state["available_cash"], state["mark_price"]),
                ("106.00", "894.00", None))
        self.advance(id1, "day1-early", "claim", "2026-12-08T14:29:59Z",
                     code=2, reason="EXECUTION_EVENT_BEFORE_OPEN")
        self.advance(id1, "day1-claim", "claim", at1)
        self.advance(id1, "day1-match-1", "match", at1, 1)
        pending = self.advance(id1, "day1-response-unknown", "unknown", "2026-12-08T14:30:05Z")
        self.eq("reopen_unknown", self.lookup(id1), pending)
        self.eq("unknown_keeps_remaining_occupancy",
                (pending["status"], pending["reserved_quantity"], pending["reserved_cash"]),
                ("QUERY_ORIGINAL", "8.000000", "84.50"))
        path2_pending, _ = self.target("day2", first, pending, "1.000000",
                                       "2026-12-08T21:00:00Z", "2026-12-09T14:30:00Z", "1.00", "10.50")
        self.submit("new_intent_blocked_while_unknown", path2_pending, "day2", code=2,
                    reason="ACCOUNT_HAS_UNRESOLVED_ORDER")

        # Exit with an open transaction after the real advance function has inserted a fill and its ledger.
        script = """
import os, sqlite3, sys
sys.path.insert(0, sys.argv.pop(1))
from continuous_paper import advance
db = sqlite3.connect(sys.argv[1])
db.row_factory = sqlite3.Row
db.execute("PRAGMA foreign_keys=ON")
db.execute("BEGIN IMMEDIATE")
advance(db, sys.argv[2], "day1-crash-write", "match", "2026-12-08T14:30:10Z", 2)
os._exit(91)
"""
        self.run("crash_before_SQLite_commit",
                 [sys.executable, "-B", "-c", script, str(HERE), str(self.db), id1], code=91)
        self.eq("rollback_after_process_exit", self.lookup(id1), pending)
        self.advance(id1, "day1-match-2", "match", "2026-12-08T14:30:10Z", 2)
        confirmed_fill = self.lookup(id1)
        self.eq("late_receipt_preserves_original_fill_and_occupancy",
                (confirmed_fill["status"], confirmed_fill["quantity"], confirmed_fill["cash"],
                 confirmed_fill["reserved_cash"]), ("QUERY_ORIGINAL", "4.000000", "959.00", "63.00"))
        self.eq("lost_receipt_same_event_only_once",
                self.advance(id1, "day1-match-2", "match", "2026-12-08T14:30:10Z", 2), confirmed_fill)
        self.eq("duplicate_fill_via_new_event_only_once",
                self.advance(id1, "day1-alias", "match", "2026-12-08T14:30:12Z", 2), confirmed_fill)
        self.advance(id1, "day1-alias", "cancel", "2026-12-08T14:30:12Z", code=2,
                     reason="EVENT_CONTENT_CONFLICT")
        day1 = self.advance(id1, "day1-cancel", "cancel", "2026-12-08T14:31:00Z")
        for key in ("cash", "quantity", "fees", "status", "reserved_cash", "reserved_quantity"):
            self.eq("P1_actual_" + key, day1[key], p1["ledgers"]["partial"][key])
        self.submit("reject_stale_old_position", path2_pending, "day2", code=2, reason="STALE_POSITION_SNAPSHOT")

        at2 = "2026-12-09T14:30:00Z"
        path2, id2 = self.target("day2", first, day1, "1.000000",
                                 "2026-12-08T21:00:00Z", at2, "1.00", "10.50")
        sell = self.submit("day2_sells_against_day1_actual", path2, "day2")
        self.eq("sell_has_share_and_fee_hold",
                [sell[key] for key in ("side", "order_quantity", "reserved_sell_quantity", "available_quantity",
                                      "reserved_cash", "available_cash")],
                ["SELL", "3.000000", "3.000000", "1.000000", "1.00", "958.00"])
        self.advance(id2, "day2-claim", "claim", at2)
        duplicate_args = self.advance_args(id2, "day2-match-1", "match", at2, 1)
        concurrent = [subprocess.Popen(duplicate_args, cwd=PROJECT, stdout=subprocess.PIPE,
                                       stderr=subprocess.PIPE, text=True) for _ in range(2)]
        receipts = []
        for index, process in enumerate(concurrent):
            stdout, stderr = process.communicate(timeout=30)
            result = subprocess.CompletedProcess(duplicate_args, process.returncode, stdout, stderr)
            receipts.append(self.receipt(f"day2_concurrent_{index + 1}", duplicate_args, result))
        self.eq("concurrent_identical_fill_receipts", receipts[0], receipts[1])
        self.eq("sell_occupancy_decreases_by_filled_shares",
                (receipts[0]["quantity"], receipts[0]["reserved_sell_quantity"], receipts[0]["available_quantity"],
                 receipts[0]["reserved_cash"]), ("3.000000", "2.000000", "1.000000", "0.50"))
        self.advance(id2, "day2-match-2", "match", at2, 2)
        day2 = self.advance(id2, "day2-cancel", "cancel", "2026-12-09T14:31:00Z")
        self.eq("sell_cancel_releases_shares_without_changing_cash",
                (day2["available_quantity"], day2["cash"], day2["reserved_cash"]), ("2.000000", "980.00", "0.00"))

        at3 = "2026-12-10T14:30:00Z"
        path3, id3 = self.target("day3", first, day2, "5.000000",
                                 "2026-12-09T21:00:00Z", at3, "0.75")
        buy = self.submit("day3_adds_to_old_holding", path3, "day3")
        self.eq("day3_delta_and_cash_hold", (buy["order_quantity"], buy["reserved_cash"]), ("3.000000", "32.25"))
        self.advance(id3, "day3-claim", "claim", at3)
        day3 = self.advance(id3, "day3-match-1", "match", at3, 1)
        at4 = "2026-12-11T14:30:00Z"
        path4, id4 = self.target("day4", first, day3, "0.000000",
                                 "2026-12-10T21:00:00Z", at4, "1.25", "11.00")
        self.submit("day4_order_against_actual_holding", path4, "day4")
        self.advance(id4, "day4-claim", "claim", at4)
        day4 = self.advance(id4, "day4-match-1", "match", at4, 1)
        expect = [
            ["959.00", "4.000000", "1.00", "999.00", "40.00", "0.00"],
            ["980.00", "2.000000", "1.00", "1002.00", "20.00", "2.00"],
            ["952.25", "5.000000", "0.75", "997.25", "47.00", "0.00"],
            ["1011.00", "0.000000", "1.25", "1011.00", "0.00", "13.00"],
        ]
        fields = ("cash", "quantity", "fees", "net_asset_value", "position_cost_gross", "realized_pnl_gross")
        for index, (period, correct) in enumerate(zip((day1, day2, day3, day4), expect), 1):
            self.eq(f"day{index}_hand_calculated", [period[key] for key in fields], correct)
        self.eq("duplicate_first_target_after_all_periods", self.submit("repeat_day1", path1, "day1"), day1)
        self.eq("duplicate_last_target", self.submit("repeat_day4", path4, "day4"), day4)
        self.submit("conflicting_existing_context", path1, "day1-gap", code=2, reason="REPLAY_CONTEXT_CONFLICT")

        history_args = self.cli("history", "--account", ACCOUNT)
        book = self.run("export_03_sqlite_book", history_args)
        self.eq("four_confirmed_periods", book["periods"], [day1, day2, day3, day4])
        audit = reconcile(book)
        self.eq("independent_integer_cents_reconciliation", (audit["status"], audit["unique_fills"]), ("MATCH", 6))
        match = next(i for i, event in enumerate(book["events"]) if event["fill"])
        for issue, expected in (
            ("missing", {"match_has_fill", "cash_cents", "quantity"}),
            ("duplicate", {"duplicate_fill"}), ("currency", {"fill_currency"}),
        ):
            corrupted = deepcopy(book)
            if issue == "missing":
                corrupted["events"][match]["fill"] = None
            elif issue == "duplicate":
                corrupted["events"][match + 2]["fill"]["fill_id"] = corrupted["events"][match]["fill"]["fill_id"]
            else:
                corrupted["events"][match]["fill"]["currency"] = "AUD"
            differences = reconcile(corrupted)["differences"]
            self.eq("reconcile_detects_" + issue, expected <= {item["field"] for item in differences}, True)
            write(self.root / f"reconcile_{issue}.json", differences)

        write(self.root / "ledger_series.json", book)
        write(self.root / "reconciliation.json", audit)
        export = [sys.executable, "-B", str(HERE / "for_04.py"), "export", "--ledger",
                  str(self.root / "ledger_series.json")]
        normalized = self.run("normalize_for_04", export)
        write(self.root / "ledger_for_04.json", normalized)

        script = """
import json, sys
from performance import build_report, document
from ledger_inputs import normalize_continuous
ledger, source = (json.load(open(path)) for path in sys.argv[1:])
assert document(source)[1] == ledger["source_ledger_sha256"]
received = normalize_continuous(source)
assert all(received[name] == value for name, value in ledger.items())
print(json.dumps(build_report(received)))
"""
        # Run the sibling consumer as a reader. Its source stays under its owner's directory.
        script = "import sys; sys.path.insert(0, sys.argv.pop(1))\n" + script
        report = self.run("04_actual_consumer", [sys.executable, "-B", "-c", script, str(HERE.parent / "portal"),
                          str(self.root / "ledger_for_04.json"), str(self.root / "ledger_series.json")])
        self.eq("04_NAV_return_cost_and_drawdown",
                [report[key] for key in ("opening_nav", "closing_nav", "net_return_pct", "fees", "max_drawdown_pct")],
                ["1000.00", "1011.00", "1.10000000", "4.00", "-0.47405190"])
        write(self.root / "report_04.json", report)

        self.verify_refusals(path1, id1, at1, first, day3, at4)
        with sqlite3.connect(self.db.as_uri() + "?mode=ro", uri=True) as db:
            self.eq("sqlite_integrity", db.execute("PRAGMA integrity_check").fetchall(), [("ok",)])
            self.eq("sqlite_foreign_key_check", db.execute("PRAGMA foreign_key_check").fetchall(), [])
            self.eq("sqlite_row_counts", db.execute(
                "SELECT COUNT(*),COUNT(fill_id) FROM execution_event").fetchone(), (17, 6))

    def verify_refusals(self, path, target, opened, first, day3, at4):
        for name, status in (("day1-gap", "PRICE_OUT_OF_BOUNDS"), ("day1-risk", "RISK_RECHECK_REJECT")):
            db = self.root / (name + ".sqlite3")
            self.submit(name + "_submit", path, name, db)
            rejected = self.advance(target, name + "-claim", "claim", opened, db=db)
            self.eq(name + "_does_not_fill", (rejected["status"], rejected["cash"], rejected["reserved_cash"]),
                    (status, "1000.00", "0.00"))
        db = self.root / "withdrawal.sqlite3"
        self.submit("withdrawal_submit", path, "day1", db)
        withdrawn = self.advance(target, "withdraw-before-open", "withdraw", "2026-12-08T14:29:00Z", db=db)
        self.eq("withdrawal_releases_occupancy", (withdrawn["status"], withdrawn["reserved_cash"]),
                ("WITHDRAWN_BEFORE_SEND", "0.00"))
        self.advance(target, "withdrawn-no-claim", "claim", opened, db=db, code=2, reason="INTENT_TERMINAL")
        halt = self.root / "halt.sqlite3"
        with sqlite3.connect(self.db.as_uri() + "?mode=ro", uri=True) as original, sqlite3.connect(halt) as copy:
            original.backup(copy)
            # Isolate the already completed day-four continuation to test the alternative market outcome.
            copy.execute("DELETE FROM execution_event WHERE seq > ?", (day3["event_upper_seq"],))
            copy.execute("DELETE FROM execution_intent WHERE opening_at=?", (at4,))
        path4, id4 = self.target("day4-halted", first, day3, "0.000000",
                                 "2026-12-10T21:00:00Z", at4, "1.25", "11.00")
        self.submit("halted_submit", path4, "day4-halted", halt)
        halted = self.advance(id4, "day4-halted-claim", "claim", at4, db=halt)
        self.eq("halt_keeps_existing_holding_and_has_no_open_mark",
                (halted["status"], halted["quantity"], halted["cash"], halted["mark_price"]),
                ("MARKET_HALTED", "5.000000", "952.25", None))
        self.advance(id4, "day4-halted-no-fill", "match", at4, 1, halt, code=2, reason="INTENT_TERMINAL")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    root = args.out.resolve()
    if not root.is_relative_to(HERE) or root == HERE:
        parser.error("--out must be a new subdirectory of the isolated execution directory")
    root.mkdir()
    verifier = Verification(root)
    try:
        verifier.verify()
    finally:
        write(root / "verification.json", {"checks_passed": verifier.checks, "commands": verifier.commands})
    print(json.dumps({"checks": len(verifier.checks), "commands": len(verifier.commands), "status": "PASS"}))


if __name__ == "__main__":
    main()

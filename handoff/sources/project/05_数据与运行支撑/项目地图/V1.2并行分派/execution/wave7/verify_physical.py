"""Run each public request in a new process and independently audit the final ledger."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path
import shlex
import sqlite3
import subprocess
import sys

from physical_expiry import CONTRARY, EXERCISE, HERE, HISTORICAL, PINS, PROJECT

EXPIRY = "2023-09-15"
READY = "2023-09-15T20:16:00Z"
FUNDED = "2023-09-18T13:31:00Z"
DELIVERS = "2023-09-19T13:31:00Z"
ENGINE = HERE / "physical_expiry.py"


def write(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")


class Replay:
    def __init__(self, output):
        self.output = output
        self.db = output / "physical_options.sqlite3"
        self.commands, self.checks = [], []

    def eq(self, name, actual, expected):
        if actual != expected:
            raise AssertionError(f"{name}: {actual!r} != {expected!r}")
        self.checks.append(name)

    def process(self, args):
        return subprocess.run(args, cwd=PROJECT, capture_output=True, text=True, timeout=25)

    def receipt(self, name, args, process, code=0, reason=None):
        self.commands.append({"name": name, "command": shlex.join(args), "exit_code": process.returncode,
                              "expected_exit_code": code, "stderr": process.stderr.strip()})
        self.eq(name + "_exit", process.returncode, code)
        result = json.loads(process.stdout) if process.stdout else None
        if reason:
            self.eq(name + "_reason", result.get("reason"), reason)
        if result is not None:
            write(self.output / (name + ".json"), result)
        return result

    def args(self, case, action, extra=()):
        return [sys.executable, "-B", str(ENGINE), "--db", str(self.db), case, action, *extra]

    def run(self, name, args, code=0, reason=None):
        return self.receipt(name, args, self.process(args), code, reason)

    def request(self, name, case, kind, at, event_id=None, **extra):
        body = {"event_id": event_id or name, "kind": kind, "at": at, **extra}
        path = self.output / (name + "_input.json")
        write(path, body)
        return self.args(case, "advance", ("--event", str(path))), path

    def step(self, name, case, kind, at, code=0, reason=None, **extra):
        args, _ = self.request(name, case, kind, at, **extra)
        return self.run(name, args, code, reason)

    def read(self, name, case):
        return self.run(name, self.args(case, "history"))

    def historical(self):
        event = self.run("historical_initialize", self.args(HISTORICAL, "init"))["event"]
        case_ref = event["case_ref"]
        risk = self.step("historical_opening_risk", HISTORICAL, "risk_check", READY)["event"]["risk"]
        self.eq("strike_cash_requirement_and_cash_gap_and_reference_only_intrinsic",
                (risk["hypothetical_exercise_cash_cents"], risk["simulated_cash_shortfall_cents"],
                 risk["reference_only_intrinsic_cents"]), (4400000, 3464700, 33700))
        self.step("block_mark_to_intrinsic_cash", HISTORICAL, "post_intrinsic_cash", READY, 2,
                  "PHYSICAL_SETTLEMENT_CANNOT_POST_INTRINSIC_CASH")
        self.step("block_cash_settlement", HISTORICAL, "cash_delivery", DELIVERS, 2,
                  "PHYSICAL_SETTLEMENT_CANNOT_POST_INTRINSIC_CASH")
        self.step("block_assignment_for_long", HISTORICAL, "assignment_confirmed", READY, 2,
                  "LONG_CALL_CANNOT_ACCEPT_SHORT_ASSIGNMENT")
        for kind, fake in (("exercise_confirmed", "FIX-EXERCISE-01"), ("do_not_exercise", "FIX-CONTRARY-01"),
                           ("funding_confirmed", "FIX-FUND-01"), ("deliver_shares", "FIX-DELIVERY-01")):
            self.step("historical_block_" + kind, HISTORICAL, kind, DELIVERS, 2, "ACCOUNT_PRIMARY_EVIDENCE_MISSING",
                      proof_id=fake)
        self.step("wrong_query_case_reference", HISTORICAL, "delivery_inquiry", DELIVERS, 2,
                  "QUERY_ORIGINAL_CASE_MISMATCH", case_ref="wrong")
        query = self.step("historical_inquiry_after_t2", HISTORICAL, "delivery_inquiry", DELIVERS, case_ref=case_ref)
        repeated = self.step("historical_inquiry_exact_repeat", HISTORICAL, "delivery_inquiry", DELIVERS,
                             event_id="historical_inquiry_after_t2", case_ref=case_ref)
        self.eq("historical_exact_replay", ("REPLAYED", query["event"]), (repeated["status"], repeated["event"]))
        self.step("historical_key_conflict", HISTORICAL, "risk_check", DELIVERS, 2, "EVENT_KEY_PAYLOAD_CONFLICT",
                  event_id="historical_inquiry_after_t2")
        current = self.read("historical_reopened", HISTORICAL)
        latest = current["latest"]
        self.eq("historical_exactly_three_events", [e["kind"] for e in current["events"]],
                ["bind_expiry", "risk_check", "delivery_inquiry"])
        self.eq("historical_no_implicit_close_or_cash", [latest["state"][field] for field in
                ("cash_cents", "shares", "settlement_receivable_cents", "unresolved_contracts", "nav_cents")],
                [935300, 0, 0, 1, None])
        self.eq("historical_native_proofs_still_missing",
                all(value is None for value in current["config"]["account_native_evidence"].values()), True)
        return current

    def exercise(self):
        self.run("exercise_initialize", self.args(EXERCISE, "init"))
        self.step("reject_historical_clock_before_ack", EXERCISE, "exercise_confirmed", "2023-09-15T20:15:59Z",
                  2, "EVIDENCE_NOT_YET_AVAILABLE", proof_id="FIX-EXERCISE-01")
        self.step("reject_counterfeit_outcome", EXERCISE, "exercise_confirmed", READY, 2,
                  "FIXTURE_PRIMARY_EVIDENCE_MISMATCH", proof_id="unverified")
        self.step("reject_cross_case_instruction", EXERCISE, "do_not_exercise", READY, 2,
                  "FIXTURE_PRIMARY_EVIDENCE_MISMATCH", proof_id="FIX-CONTRARY-01")
        confirmed = self.step("fixture_exercise_ack", EXERCISE, "exercise_confirmed", READY,
                              proof_id="FIX-EXERCISE-01")["event"]
        self.eq("exercise_ack_no_funding_no_delivery",
                (confirmed["state"]["status"], confirmed["state"]["reserved_cash_cents"], confirmed["state"]["shares"]),
                ("EXERCISE_CONFIRMED_AWAITING_FUNDING", 0, 0))
        self.step("deny_delivery_without_funding", EXERCISE, "deliver_shares", DELIVERS, 2,
                  "UNCONFIRMED_EXERCISE_OR_FUNDING", proof_id="FIX-DELIVERY-01")
        funded = self.step("fixture_funding_credit", EXERCISE, "funding_confirmed", FUNDED,
                           proof_id="FIX-FUND-01")["event"]
        self.eq("funding_establishes_one_cash_hold", (funded["state"]["cash_cents"], funded["state"]["reserved_cash_cents"]),
                (4435300, 4400000))
        self.step("no_next_day_t1_for_2023", EXERCISE, "deliver_shares", FUNDED, 2,
                  "EVIDENCE_NOT_YET_AVAILABLE", proof_id="FIX-DELIVERY-01")
        args, event_path = self.request("fixture_delivery", EXERCISE, "deliver_shares", DELIVERS,
                                        proof_id="FIX-DELIVERY-01")
        crash_code = """import json, os, sys
from pathlib import Path
sys.path.insert(0, sys.argv.pop(1))
from physical_expiry import advance, connect
db = connect(Path(sys.argv[1]), False)
db.execute("BEGIN IMMEDIATE")
advance(db, "synthetic-exercise", json.loads(Path(sys.argv[2]).read_bytes()))
os._exit(91)
"""
        self.run("exercise_crash_before_commit", [sys.executable, "-B", "-c", crash_code,
                                                   str(HERE), str(self.db), str(event_path)], 91)
        self.eq("crash_after_insert_restored_funding_and_reserve", self.read("exercise_reopened_after_crash",
                                                                          EXERCISE)["latest"], funded)
        with ThreadPoolExecutor(max_workers=2) as group:
            tasks = [group.submit(self.process, args) for _ in range(2)]
            answered = [self.receipt(name, args, task.result()) for name, task in
                        zip(("concurrent_delivery_a", "concurrent_delivery_b"), tasks)]
        self.eq("concurrent_delivery_once", sorted(result["status"] for result in answered), ["INSERTED", "REPLAYED"])
        self.eq("both_processes_get_same_delivery_event", answered[0]["event"], answered[1]["event"])
        delivered = answered[0]["event"]
        self.eq("DVP_debit_and_share_posting_at_once", [delivered["detail"][key] for key in ("cash_delta_cents", "share_delta")],
                [-4400000, 100])
        recovered = self.step("fixture_delivery_original_request_replay", EXERCISE, "deliver_shares", DELIVERS,
                              event_id="fixture_delivery", proof_id="FIX-DELIVERY-01")
        self.eq("delivery_restart_readback_same", ("REPLAYED", delivered), (recovered["status"], recovered["event"]))
        alias = self.step("fixture_delivery_new_request_id", EXERCISE, "deliver_shares", "2023-09-19T13:31:01Z",
                          proof_id="FIX-DELIVERY-01")
        self.eq("clearing_reference_canonical_across_request_ids", ("REPLAYED", delivered), (alias["status"], alias["event"]))
        self.step("delivery_alias_conflict", EXERCISE, "risk_check", "2023-09-19T13:31:01Z", 2,
                  "EVENT_KEY_PAYLOAD_CONFLICT", event_id="fixture_delivery_new_request_id")
        self.step("funding_replay_new_request_id", EXERCISE, "funding_confirmed", "2023-09-19T13:31:02Z",
                  proof_id="FIX-FUND-01")
        final = self.read("synthetic_exercise_reopened", EXERCISE)
        self.eq("four_events_and_one_payable_settled",
                [row["kind"] for row in final["events"]],
                ["bind_expiry", "exercise_confirmed", "funding_confirmed", "deliver_shares"])
        self.eq("synthetic_cash_share_and_zero_receivable", [final["latest"]["state"][field] for field in
                ("cash_cents", "shares", "reserved_cash_cents", "settlement_receivable_cents", "unresolved_contracts", "nav_cents")],
                [35300, 100, 0, 0, 0, None])
        return final

    def contrary(self):
        self.run("contrary_initialize", self.args(CONTRARY, "init"))
        outcome = self.step("fixture_contrary_confirmed", CONTRARY, "do_not_exercise", READY,
                            proof_id="FIX-CONTRARY-01")["event"]
        self.eq("contrary_expiry_preserves_cash_no_shares",
                [outcome["state"][field] for field in ("status", "cash_cents", "shares", "settlement_receivable_cents")],
                ["SYNTHETIC_NOT_EXERCISED", 935300, 0, 0])
        self.step("contrary_followup_delivery_rejected", CONTRARY, "deliver_shares", DELIVERS, 2,
                  "CASE_ALREADY_TERMINAL", proof_id="FIX-DELIVERY-01")
        replay = self.step("fixture_contrary_retry", CONTRARY, "do_not_exercise", READY,
                           proof_id="FIX-CONTRARY-01")
        self.eq("contrary_receipt_replay_same", replay["event"], outcome)
        final = self.read("synthetic_contrary_reopened", CONTRARY)
        self.eq("contrary_two_events", len(final["events"]), 2)
        return final

    def verify(self):
        cases = [self.historical(), self.exercise(), self.contrary()]
        with closing(sqlite3.connect(self.db.as_uri() + "?mode=ro", uri=True)) as db:
            self.eq("sqlite_integrity", db.execute("PRAGMA integrity_check").fetchall(), [("ok",)])
            self.eq("sqlite_foreign_keys", db.execute("PRAGMA foreign_key_check").fetchall(), [])
            self.eq("sqlite_event_counts", db.execute(
                "SELECT case_id,COUNT(*) FROM physical_events GROUP BY case_id ORDER BY case_id").fetchall(),
                [(HISTORICAL, 3), (CONTRARY, 2), (EXERCISE, 4)])
        for path, expected in PINS.items():
            self.eq("immutable_source:" + path.name, sha256(path.read_bytes()).hexdigest(), expected)
        write(self.output / "final_states.json", {case["config"]["case"]: case["latest"] for case in cases})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    output = parser.parse_args().output.resolve()
    assert output != HERE and output.is_relative_to(HERE)
    output.mkdir()
    run = Replay(output)
    try:
        run.verify()
    finally:
        write(output / "verification.json", {"checks": run.checks, "commands": run.commands})
    print(json.dumps({"status": "PASS", "checks": len(run.checks), "commands": len(run.commands)}))


if __name__ == "__main__":
    main()

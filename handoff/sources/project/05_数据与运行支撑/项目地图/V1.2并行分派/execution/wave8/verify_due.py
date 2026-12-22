"""Exercise the public single-run CLI and interrupt a staged SQLite transaction."""
import argparse
from collections import Counter
from contextlib import closing
from decimal import Decimal
from fractions import Fraction
from hashlib import sha256
import json
from pathlib import Path
import select
import shlex
import signal
import sqlite3
import subprocess
import sys

from run_due import HERE, PORTAL

SCRIPT = HERE / "run_due.py"
GAP = HERE / "withheld_close_input.json"
FULL = HERE / "bound_close_input.json"
LATE_CUTOFF = "2021-07-10T02:00:00Z"


def read(path):
    return json.loads(path.read_bytes())


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def put(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")


class Check:
    def __init__(self, directory):
        self.root = directory
        self.db = directory / "run_due.sqlite3"
        self.commands = []
        self.checks = []

    def expect(self, name, actual, expected):
        if actual != expected:
            raise AssertionError(f"{name}: {actual!r} != {expected!r}")
        self.checks.append(name)

    def args(self, cutoff=None, bundle=None, db=None, wrong_sha=None):
        args = [sys.executable, "-B", str(SCRIPT), "run-due", "--db", str(db or self.db)]
        if cutoff:
            args += ["--market-cutoff", cutoff]
        if bundle:
            args += ["--bundle", str(bundle), "--bundle-sha256", wrong_sha or digest(bundle)]
        return args

    def run(self, name, args, expected_code=0, error=None):
        child = subprocess.run(args, capture_output=True, text=True, timeout=25)
        self.commands.append({"name": name, "command": shlex.join(args), "exit_code": child.returncode, "stderr": child.stderr})
        self.expect(name + "_exit", child.returncode, expected_code)
        if error:
            self.expect(name + "_error", error in child.stderr, True)
        payload = json.loads(child.stdout) if child.stdout else None
        if payload is not None:
            put(self.root / (name + ".json"), payload)
        return payload

    def reopen(self, name):
        return self.run(name, [sys.executable, "-B", str(SCRIPT), "read", "--db", str(self.db)])

    def kill_staged(self):
        code = """import json, sys
from pathlib import Path
sys.path.insert(0,sys.argv.pop(1))
from run_due import run_due
checkpoints = []
def before_commit(item):
    checkpoints.append([item["week"],item["strategy"]])
    if len(checkpoints) == 2:
        print(json.dumps({"staged": checkpoints[-1], "already_committed": checkpoints[0]}), flush=True)
        sys.stdin.read()
run_due(Path(sys.argv[1]),sys.argv[2],Path(sys.argv[3]),sys.argv[4],before_commit=before_commit)
"""
        args = [sys.executable, "-B", "-c", code, str(HERE), str(self.db), LATE_CUTOFF, str(GAP), digest(GAP)]
        with subprocess.Popen(args, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as child:
            try:
                ready, _, _ = select.select([child.stdout], [], [], 20)
                if not ready:
                    raise AssertionError("child did not reach second precommit checkpoint")
                line = child.stdout.readline()
                if not line:
                    raise AssertionError(child.stderr.read())
                staged = json.loads(line)
                child.kill()
                _, stderr = child.communicate(timeout=10)
            finally:
                if child.poll() is None:
                    child.kill()
            self.expect("actual_SIGKILL_exit", child.returncode, -signal.SIGKILL)
            self.commands.append({"name": "kill_after_second_checkpoint_insert_before_commit",
                                  "command": shlex.join(args), "exit_code": child.returncode, "stderr": stderr,
                                  "pid": child.pid, **staged})
        put(self.root / "kill_receipt.json", staged)
        return staged

    def verify(self):
        none = self.root / "holiday_no_db.sqlite3"
        holiday = self.run("holiday_no_due_run", self.args("2021-05-31T23:00:00Z", db=none))
        self.expect("no_jobs_before_first_session_close", (holiday["outcomes"], none.exists()), ([], False))
        deadline_db = self.root / "deadline_check.sqlite3"
        at_due = self.run("at_exact_time_of_first_quote_deadline", self.args("2021-06-01T20:15:00Z", db=deadline_db))
        self.expect("missing_quotes_become_late_at_exact_deadline", at_due["new_local_pending"], 3)
        self.run("wrong_source_hash", self.args(LATE_CUTOFF, FULL, wrong_sha="0" * 64), 1, "QUOTE_INPUT_HASH_MISMATCH")
        self.expect("wrong_hash_left_no_checkpoint_database", self.db.exists(), False)
        initial = self.run("before_receipt_deadline", self.args("2021-06-01T20:14:59Z"))
        self.expect("first_three_checkpoint_only", (len(initial["outcomes"]), initial["new_local_pending"]), (3, 0))
        wait = self.reopen("initial_reopened")
        self.expect("waiting_not_late_before_deadline",
                    [(row["week"], row["sessions"][0]["status"]) for row in wait["checkpoints"]],
                    [("2021-05-31", "awaiting_receipt")] * 3)
        crash = self.kill_staged()
        reopened = self.reopen("after_sigkill")
        state = {(row["week"], row["strategy"]): row for row in reopened["checkpoints"]}
        first = tuple(crash["already_committed"])
        second = tuple(crash["staged"])
        self.expect("first_transaction_persists_staged_second_rolls_back_after_process_exit",
                    (reopened["observations"], state[first]["weekly"]["status"], state[second]["weekly"]["status"],
                     len(reopened["pending"])), (4, "ready", "pending_close", 5))

        resumed = self.run("resume_with_missing_true_quotes", self.args(LATE_CUTOFF, GAP))
        self.expect("remaining_eight_checkpoints_recovered_and_local_queued_once",
                    (Counter(row["checkpoint"] for row in resumed["outcomes"]), resumed["new_local_pending"]),
                    (Counter({"checkpointed":8,"already_checkpointed":1}), 43))
        partial = self.reopen("gap_reopened")
        ordinary = [row for row in partial["checkpoints"] if row["week"] == "2021-06-07"]
        self.expect("weekly_unavailable_until_each_required_daily_valuation_ready", [
            (row["weekly"]["status"], row["weekly"]["missing_sessions"], row["weekly"].get("net_return_pct"))
            for row in ordinary], [("receipt_delayed", ["2021-06-08", "2021-06-09"], None)] * 3)
        self.expect("directly_missing_licensed_quotes_have_exact_keys", all(row["sessions"][1]["missing_quote_keys"]
                                                                           for row in ordinary), True)
        self.expect("pending_after_gap", (len(partial["pending"]), partial["delivered"]), (48, 0))
        late = self.run("actual_quote_late_backfill", self.args(LATE_CUTOFF, FULL))
        self.expect("late_quotes_only_advance_three_affected_checkpoints",
                    (Counter(row["checkpoint"] for row in late["outcomes"]), late["new_local_pending"]),
                    (Counter({"checkpointed":3,"already_checkpointed":6}), 9))
        final = self.reopen("finished_reopened")
        self.expect("ordinary_and_two_holiday_weeks_include_all_scoped_sessions",
                    [sum(len(item["sessions"]) for item in final["checkpoints"] if item["week"] == key)
                     for key in ("2021-05-31", "2021-06-07", "2021-07-05")], [12, 15, 12])
        self.expect("all_nine_weekly_ready_and_no_external_deliveries",
                    (len(final["checkpoints"]), {row["weekly"]["status"] for row in final["checkpoints"]},
                     len(final["pending"]), final["delivered"]), (9, {"ready"}, 57, 0))
        self.expect("only_local_channel_queued", {row["configured_channel"] for row in final["pending"]},
                    {"portal_local_inbox"})
        self.expect("unique_event_ids", len({row["event_id"] for row in final["pending"]}), 57)
        frozen = digest(self.db)
        replay = self.run("repeat_full_input_no_new_checkpoint", self.args(LATE_CUTOFF, FULL))
        self.expect("same_inputs_and_due_cutoff_replay_no_writes",
                    (Counter(row["checkpoint"] for row in replay["outcomes"]), replay["new_local_pending"], digest(self.db)),
                    (Counter({"already_checkpointed":9}), 0, frozen))
        now = self.run("default_wall_clock_is_one_pass", self.args(bundle=FULL))
        self.expect("default_wall_clock_no_new_changes",
                    (now["market_cutoff_utc"], now["as_of_utc"], now["new_local_pending"], digest(self.db)),
                    (now["as_of_utc"], now["as_of_utc"], 0, frozen))
        repackaged = self.run("new_quote_package_time_with_identical_close_data",
                             self.args(bundle=HERE / "cli_close_recheck.json"))
        self.expect("new_package_time_alone_no_duplicate_checkpoint",
                    (Counter(row["checkpoint"] for row in repackaged["outcomes"]),
                     repackaged["new_local_pending"], digest(self.db)),
                    (Counter({"already_checkpointed":9}), 0, frozen))
        old = self.run("older_market_cutoff_no_regression", self.args("2021-06-04T20:20:00Z", FULL))
        self.expect("older_cutoff_reuses_checkpoint_and_no_writes", ({row["checkpoint"] for row in old["outcomes"]},
                    digest(self.db)), ({"stale_market_cutoff"}, frozen))
        regression = self.run("missing_input_after_full_does_not_erase_ready", self.args(LATE_CUTOFF, GAP))
        self.expect("invalid_retry_keeps_prior_ready_results", (Counter(row["checkpoint"] for row in regression["outcomes"]),
                    {row["weekly"] for row in regression["outcomes"]}, digest(self.db)),
                    (Counter({"already_checkpointed":6,"blocked_checkpoint_regression":3}), {"ready"}, frozen))
        self.independent(final)
        with closing(sqlite3.connect(self.db.as_uri() + "?mode=ro", uri=True)) as conn:
            self.expect("sqlite_integrity_and_no_delivery_rows",
                        (conn.execute("PRAGMA integrity_check").fetchall(),
                         conn.execute("SELECT COUNT(*) FROM inbox").fetchone()), ([("ok",)], (0,)))

    def independent(self, final):
        expected = {}
        for key in ("2021-05-31", "2021-07-05"):
            for strat in ("mom12m", "assetgrowth", "combined"):
                filename = PORTAL / f"wave4/moderator_recheck/{key}_{strat}.json"
                expected[key, strat] = read(filename)["weekly"]
        snapshots = {(row["week"], row["strategy"]): row for row in final["checkpoints"]}
        for pair, record in expected.items():
            report = snapshots[pair]["weekly"]
            self.expect("prior_wave4_" + "_".join(pair),
                        tuple(report[key] for key in ("opening_nav", "closing_nav", "fees", "net_return_pct")),
                        tuple(record[key] for key in ("opening_nav", "closing_nav", "fees", "net_return_pct")))
        ordinary = [snapshots["2021-06-07", key] for key in ("mom12m", "assetgrowth", "combined")]
        for a, b, total in zip(*(state["sessions"] for state in ordinary), strict=True):
            self.expect("ordinary_real_two_sleeves_close_and_fees:" + total["date"],
                        (Fraction(total["nav_exact"]), Fraction(total["fees_in_session"])),
                        (Fraction(a["nav_exact"]) + Fraction(b["nav_exact"]),
                         Fraction(a["fees_in_session"]) + Fraction(b["fees_in_session"])))
        for state in snapshots.values():
            a = state["weekly"]
            dollars = Fraction(state["sessions"][-1]["nav_exact"])
            starting = Fraction(read(FULL)["weeks"][state["week"]][state["strategy"]]["opening_snapshot"]["nav_exact"])
            percentage = (dollars / starting - 1) * 100
            expected_pct = f"{Decimal(percentage.numerator) / Decimal(percentage.denominator):.8f}"
            self.expect("net_week_return_from_unrounded_closes:" + state["week"] + ":" + state["strategy"],
                        a["net_return_pct"], expected_pct)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    output = parser.parse_args().out.resolve()
    assert output != HERE and output.is_relative_to(HERE)
    output.mkdir()
    check = Check(output)
    try:
        check.verify()
    finally:
        put(output / "verification.json", {"commands": check.commands, "checks": check.checks})
    print(json.dumps({"status":"PASS","checks":len(check.checks),"commands":len(check.commands)}))


if __name__ == "__main__":
    main()

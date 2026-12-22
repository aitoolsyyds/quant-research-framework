"""Replay netting against the accepted day-three account prefix via separate CLI processes."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path
import shlex
import sqlite3
import subprocess
import sys

from netting import POLICY, engine

HERE = Path(__file__).resolve().parent
SOURCE = HERE.parent / "acceptance_02/ledger.sqlite3"
SOURCE_SHA = "00fa1bb088abd1f4683b66b380670f95bbb9ffa739cd09ffb7376d25f5dafe1e"
MARKET = HERE / "market.json"
MARKET_SHA = "3f223dc12c1cafb45afb13cc62f4dd027ad1eb4d4e73aff808ac8a740f56ffd7"
OPEN = "2026-12-11T14:30:00Z"
DECISION = "2026-12-10T21:00:00Z"
AFTER = "2026-12-11T14:31:00Z"


def write(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")


def connect(path, mode):
    db = sqlite3.connect(path.as_uri() + "?mode=" + mode, uri=True)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA foreign_keys=ON")
    return db


def branch(path):
    """Import only the accepted immutable prefix into a new fixture database."""
    assert sha256(SOURCE.read_bytes()).hexdigest() == SOURCE_SHA
    with closing(connect(SOURCE, "ro")) as src, closing(connect(path, "rwc")) as dst:
        src.execute("BEGIN")
        book = engine.history(src, "SIM-ACCOUNT")
        start = book["periods"][2]
        assert start["ledger_id"] == "4f12db89f056c69ad0699b82b03cf63562fc6cf879ea7e1b4f047ace5bbe2349"
        upto = start["event_upper_seq"]
        dst.executescript(engine.SCHEMA)
        with dst:
            dst.executemany("INSERT INTO execution_intent VALUES (?,?,?,?,?,?)", src.execute(
                "SELECT * FROM execution_intent WHERE id IN (SELECT target_id FROM execution_event WHERE seq <= ?)",
                (upto,)))
            dst.executemany("""INSERT INTO execution_event
                            (seq,target_id,event_id,kind,request,fill_id,fill,ledger_id,ledger)
                            VALUES (?,?,?,?,?,?,?,?,?)""",
                            src.execute("SELECT * FROM execution_event WHERE seq <= ? ORDER BY seq", (upto,)))
            dst.executemany("INSERT INTO replay_event VALUES (?,?,?)", src.execute(
                "SELECT * FROM replay_event WHERE fill_id IN (SELECT fill_id FROM execution_event WHERE seq <= ?)",
                (upto,)))
        assert engine.history(dst, "SIM-ACCOUNT")["latest"] == start
        return start


class Replay:
    def __init__(self, root):
        self.root = root
        self.commands = []
        self.checks = []
        self.cases = {}

    def eq(self, label, got, expected):
        if got != expected:
            raise AssertionError(f"{label}: {got!r} != {expected!r}")
        self.checks.append(label)

    def command(self, db, *args):
        return [sys.executable, "-B", str(HERE / "netting.py"), "--db", str(db), *map(str, args)]

    def run(self, label, args, code=0, reason=None):
        proc = subprocess.run(args, cwd=engine.PROJECT, capture_output=True, text=True, timeout=25)
        return self.receive(label, args, proc, code, reason)

    def receive(self, label, args, proc, code=0, reason=None):
        self.commands.append({
            "name": label, "command": shlex.join(args), "exit_code": proc.returncode, "stderr": proc.stderr.strip(),
        })
        self.eq(label + "_exit", proc.returncode, code)
        if reason:
            self.eq(label + "_reason", reason in proc.stderr, True)
        return json.loads(proc.stdout) if not code else None

    def make_batch(self, key, start, short, value, *, open_at=OPEN, decision=DECISION,
                   context="net-open", cross="disabled", seeded=True, fee="1.27"):
        requested = {"SHORT": short, "VALUE": value}
        batch = {
            "batch_id": key, "scope": "synthetic_only", "policy": POLICY, "cross_mode": cross,
            "account_id": start["account_id"], "instrument_id": start["instrument_id"], "currency": "USD",
            "config_id": start["config_id"], "config_sha256": start["config_sha256"], "opening_ledger_id": start["ledger_id"],
            "market_sha256": MARKET_SHA, "market_context_id": context, "decision_at": decision,
            "earliest_execution_at": open_at, "expires_at": open_at[:10] + "T20:00:00Z",
            "buy_price_cap": "12.50", "sell_price_floor": "11.00", "fee_cap": fee,
            "targets": {owner: {"quantity": engine.qty(count), "reason": "synthetic fixture scenario " + key,
                                "signal_available_at": decision} for owner, count in requested.items()},
        }
        if seeded:
            batch["opening_allocations"] = {
                "SHORT": {"cash": "552.25", "quantity": "3.000000", "cumulative_fees": "1.75"},
                "VALUE": {"cash": "400.00", "quantity": "2.000000", "cumulative_fees": "1.00"},
            }
        return batch

    def submit(self, db, batch, code=0, reason=None, label=None):
        path = self.root / ((label or batch["batch_id"]) + "_batch.json")
        write(path, batch)
        return self.run(label or batch["batch_id"] + "_submit",
                        self.command(db, "submit", "--batch", path, "--market", MARKET), code, reason)

    def args(self, db, batch, action, extra=()):
        return self.command(db, action, "--batch-id", batch["batch_id"], *extra)

    def advance_args(self, db, batch, kind, at, suffix, slice_no):
        extra = ["--event-id", batch["batch_id"] + ":" + suffix, "--kind", kind, "--at", at]
        if slice_no:
            extra += ["--slice", str(slice_no)]
        return self.args(db, batch, "advance", extra)

    def advance(self, db, batch, kind, at=OPEN, suffix=None, slice_no=None, code=0, reason=None):
        suffix = suffix or kind
        return self.run(batch["batch_id"] + "_" + suffix, self.advance_args(db, batch, kind, at, suffix, slice_no),
                        code, reason)

    def finish(self, db, batch, at=AFTER, code=0, reason=None, label=None):
        result = self.run(label or batch["batch_id"] + "_settle", self.args(db, batch, "settle", ("--at", at)),
                          code, reason)
        if not code:
            self.cases[batch["batch_id"]] = result
            write(self.root / (batch["batch_id"] + "_receipt.json"), result)
            self.eq(batch["batch_id"] + "_reopen_lookup", self.run(batch["batch_id"] + "_lookup",
                                                                   self.args(db, batch, "lookup")), result)
        return result

    def states(self, key, result, short, value, account):
        self.eq(key + "_short_cash_quantity_fees", [result["strategies"]["SHORT"][field]
                for field in ("cash", "quantity", "external_fees")], short)
        self.eq(key + "_value_cash_quantity_fees", [result["strategies"]["VALUE"][field]
                for field in ("cash", "quantity", "external_fees")], value)
        self.eq(key + "_account_cash_quantity_fees_nav", [result["account"][field] for field in ("cash", "quantity", "fees")]
                + [result["account_nav"]], account)

    def same_direction(self):
        db = self.root / "same.sqlite3"
        batch = self.make_batch("same", branch(db), 6, 6)
        draft = self.submit(db, batch)
        self.eq("same_holds_cash_once_and_fees_once", (draft["external_order"]["signed_quantity"],
                draft["account"]["reserved_cash"], draft["external_order"]["fee_cash_hold"]), (7, "88.77", "1.27"))
        self.advance(db, batch, "claim")
        args = self.advance_args(db, batch, "match", OPEN, "match-1", 1)
        with ThreadPoolExecutor(max_workers=2) as executor:
            futures = [executor.submit(subprocess.run, args, cwd=engine.PROJECT, capture_output=True,
                                       text=True, timeout=25) for _ in range(2)]
            first, duplicate = [self.receive(f"same_match_concurrent_{index}", args, future.result())
                                for index, future in enumerate(futures)]
        self.eq("same_concurrent_fill_readback", first, duplicate)
        self.eq("same_first_partial_holds", first["account"]["reserved_cash"], "63.26")
        self.eq("same_first_fee_odd_cent", [(item["strategy_id"], item["shares"], item["fee"])
                for item in first["external_fill_allocations"][0]["strategies"]], [("SHORT", 1, "0.26"), ("VALUE", 1, "0.25")])
        self.advance(db, batch, "match", suffix="match-2", slice_no=2)
        self.advance(db, batch, "cancel", AFTER)
        done = self.finish(db, batch)
        self.states("same_partial", done, ["527.74", "5.000000", "0.51"], ["363.24", "5.000000", "0.76"],
                    ["890.98", "10.000000", "1.27", "1010.98"])
        self.eq("same_unmet_targets_remain_visible", [item["unrealized_target_shares"] for item in done["strategies"].values()],
                [1, 1])
        self.eq("same_partial_cancel_releases", done["account"]["reserved_cash"], "0.00")
        self.eq("same_resubmit_after_close", self.submit(db, batch, label="same_submit_replay"), done)
        tampered = deepcopy(batch)
        tampered["targets"]["SHORT"]["reason"] = "different request with the same key"
        self.submit(db, tampered, 2, "STRATEGY_BATCH_CONTENT_CONFLICT", "same_conflicting_replay")
        self.eq("same_distinct_event_replays_fill", self.advance(db, batch, "match", suffix="fill-alias",
                                                                 slice_no=2), done)
        with closing(connect(db, "ro")) as conn:
            self.eq("authoritative_same_fill_count", conn.execute(
                "SELECT COUNT(*) FROM execution_event WHERE target_id=? AND fill_id IS NOT NULL",
                (done["account"]["target_id"],)).fetchone()[0], 2)
            self.eq("same_integrity", conn.execute("PRAGMA integrity_check").fetchone()[0], "ok")
            self.eq("same_foreign_keys", conn.execute("PRAGMA foreign_key_check").fetchall(), [])
            account = engine.history(conn, "SIM-ACCOUNT")
        write(self.root / "same_authoritative_account.json", account)
        portal = HERE.parents[1] / "portal"
        script = """import json,sys
sys.path.insert(0,sys.argv[1])
from ledger_inputs import normalize_continuous
from performance import build_report
with open(sys.argv[2]) as handle:
    print(json.dumps(build_report(normalize_continuous(json.load(handle)))))
"""
        report = self.run("04_existing_account_consumer", [sys.executable, "-B", "-c", script, str(portal),
                                                          str(self.root / "same_authoritative_account.json")])
        self.eq("04_consumes_same_account_not_strategy_target",
                [report[key] for key in ("closing_nav", "fees")], ["1010.98", "4.02"])
        write(self.root / "same_04_report.json", report)

    def opposite(self):
        db = self.root / "opposite.sqlite3"
        batch = self.make_batch("opposite", branch(db), 0, 3, context="thin-open", fee="0.51")
        draft = self.submit(db, batch)
        self.eq("opposite_efforts_net_to_sell_two", (draft["external_order"]["signed_quantity"], draft["share_offsets"]),
                (-2, [{"buyer": "VALUE", "seller": "SHORT", "shares": 1}]))
        self.advance(db, batch, "claim")
        self.advance(db, batch, "unknown", "2026-12-11T14:30:02Z")
        known = self.advance(db, batch, "match", "2026-12-11T14:30:03Z", slice_no=1)
        self.eq("unknown_partial_remains_encumbered", (known["account"]["status"],
                known["strategies"]["SHORT"]["external_reserved_sell_shares"]), ("QUERY_ORIGINAL", 1))
        self.finish(db, batch, code=2, reason="ACCOUNT_EXECUTION_UNRESOLVED", label="unknown_cannot_settle")
        self.advance(db, batch, "cancel", AFTER)
        done = self.finish(db, batch)
        self.states("opposite_partial", done, ["563.74", "2.000000", "0.51"], ["400.00", "2.000000", "0.00"],
                    ["963.74", "4.000000", "0.51", "1011.74"])
        self.eq("opposite_default_does_not_cross", done["internal_transfers"], [])
        next_at = "2026-12-14T14:30:00Z"
        future = self.make_batch("next", done["account"], 1, 2, open_at=next_at, decision="2026-12-11T21:00:00Z",
                                 context="next-open", seeded=False, fee="0.25")
        future_error = deepcopy(future)
        future_error["decision_at"] = "2026-12-11T14:30:59Z"
        for row in future_error["targets"].values():
            row["signal_available_at"] = future_error["decision_at"]
        self.submit(db, future_error, 2, "STRATEGY_OPENING_NOT_YET_AVAILABLE", "future_opening")
        carried = self.submit(db, future)
        self.eq("next_carries_strategy_actual_opening", carried["opening"], done["closing"])
        self.advance(db, future, "claim", next_at)
        self.advance(db, future, "match", next_at, slice_no=1)
        next_close = self.finish(db, future, next_at)
        self.states("next", next_close, ["574.49", "1.000000", "0.25"], ["400.00", "2.000000", "0.00"],
                    ["974.49", "3.000000", "0.25", "1007.49"])
        self.eq("prior_batch_immutable_after_next", self.run("prior_lookup", self.args(db, batch, "lookup")), done)

    def cancel_and_cross(self):
        db = self.root / "cancel.sqlite3"
        start = branch(db)
        batch = self.make_batch("cancel", start, 0, 4, context="thin-open", fee="0.51")
        bad = deepcopy(batch)
        bad["opening_allocations"]["SHORT"]["cash"] = "553.25"
        self.submit(db, bad, 2, "OPENING_ALLOCATION_MISMATCH:cash", "cancel_bad_seed")
        bad = deepcopy(batch)
        bad["targets"]["SHORT"]["signal_available_at"] = OPEN
        self.submit(db, bad, 2, "STRATEGY_SIGNAL_IN_FUTURE", "cancel_future_signal")
        self.submit(db, batch)
        self.advance(db, batch, "claim")
        self.advance(db, batch, "cancel", AFTER)
        done = self.finish(db, batch)
        self.states("cancel_no_movement", done, ["552.25", "3.000000", "0.00"], ["400.00", "2.000000", "0.00"],
                    ["952.25", "5.000000", "0.00", "1012.25"])
        self.eq("whole_order_cancel_zero_fill_and_transfer", (done["external_fill_allocations"], done["internal_transfers"]),
                ([], []))
        self.eq("whole_order_cancel_releases_sell_reserve", done["account"]["reserved_sell_quantity"], "0.000000")

        db = self.root / "cross.sqlite3"
        cross = self.make_batch("cross", branch(db), 0, 4, context="thin-open", cross="cash_balanced_open", fee="0.51")
        self.submit(db, cross)
        self.advance(db, cross, "claim")
        self.advance(db, cross, "match", slice_no=1)
        done = self.finish(db, cross)
        self.states("explicit_cross", done, ["587.74", "0.000000", "0.51"], ["376.00", "4.000000", "0.00"],
                    ["963.74", "4.000000", "0.51", "1011.74"])
        self.eq("cross_uses_double_entry_and_distinct_id",
                [(t["buyer_cash_delta"], t["seller_cash_delta"], t["fee"],
                  t["transfer_id"] != done["external_fill_allocations"][0]["fill"]["fill_id"])
                 for t in done["internal_transfers"]], [("-24.00", "24.00", "0.00", True)])

    def zero(self):
        for label, cross, expected, allocations in (
            ("zero-default", "disabled", 0, (["552.25", "3.000000", "0.00"], ["400.00", "2.000000", "0.00"])),
            ("zero-explicit", "cash_balanced_open", 1, (["576.25", "1.000000", "0.00"], ["376.00", "4.000000", "0.00"])),
        ):
            db = self.root / (label + ".sqlite3")
            batch = self.make_batch(label, branch(db), 1, 4, cross=cross)
            draft = self.submit(db, batch)
            self.eq(label + "_no_external_order", (draft["external_order"]["exists"], draft["account"]["status"]),
                    (False, "NO_CHANGE"))
            if cross != "disabled":
                self.finish(db, batch, DECISION, 2, "INTERNAL_TRANSFER_BEFORE_OPEN", label + "_early")
            done = self.finish(db, batch)
            self.states(label, done, *allocations, ["952.25", "5.000000", "0.00", "1012.25"])
            self.eq(label + "_transfer_count_and_no_fill", (len(done["internal_transfers"]),
                                                            done["external_fill_allocations"]), (expected, []))
            self.eq(label + "_settlement_replay", self.finish(db, batch, label=label + "_replay"), done)
            self.finish(db, batch, "2026-12-11T14:31:01Z", 2, "SETTLEMENT_CONTENT_CONFLICT", label + "_conflict")
            self.eq(label + "_resubmit", self.submit(db, batch, label=label + "_resubmit"), done)
            with closing(connect(db, "ro")) as conn:
                self.eq(label + "_one_durable_settlement", conn.execute("SELECT COUNT(*) FROM strategy_settlement").fetchone()[0], 1)

    def verify(self):
        self.eq("frozen_market_hash", sha256(MARKET.read_bytes()).hexdigest(), MARKET_SHA)
        self.same_direction()
        self.opposite()
        self.cancel_and_cross()
        self.zero()
        self.eq("original_account_database_unchanged", sha256(SOURCE.read_bytes()).hexdigest(), SOURCE_SHA)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    root = parser.parse_args().out.resolve()
    if not root.is_relative_to(HERE) or root == HERE:
        parser.error("output must be a new subdirectory of wave2")
    root.mkdir()
    replay = Replay(root)
    try:
        replay.verify()
    finally:
        write(root / "verification.json", {"commands": replay.commands, "checks": replay.checks,
                                           "settled_batches": list(replay.cases)})
    print(json.dumps({"status": "PASS", "checks": len(replay.checks), "commands": len(replay.commands),
                      "settled_batches": len(replay.cases)}))


if __name__ == "__main__":
    main()

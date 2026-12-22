"""Run the research books in new processes and reconcile cash with exact arithmetic."""
import argparse
from contextlib import closing
from fractions import Fraction
from hashlib import sha256
import json
from pathlib import Path
import re
import shlex
import sqlite3
from subprocess import PIPE, Popen
import sys

from build_inputs import EXPIRY, HERE, PROJECT, QUOTE_AT, require

ENTRY = QUOTE_AT[:10]
VALUE_DAY = "2023-09-18"
STARTING_CASH = 1_000_000


def run(folder):
    folder.mkdir()
    db = folder / "option_research.sqlite3"
    commands = []
    checks = {}

    def check(name, condition):
        require(condition, name)
        checks[name] = "PASS"

    def start(file, *args):
        paths = [file, *args]
        argv = [str(Path(sys.executable).relative_to(PROJECT)), "-B"]
        argv += [str(p.relative_to(PROJECT)) if isinstance(p, Path) else str(p) for p in paths]
        return argv, Popen(argv, cwd=PROJECT, stdout=PIPE, stderr=PIPE, text=True)

    def receive(name, execution, code=0, reason=None):
        argv, child = execution
        stdout, stderr = child.communicate(timeout=20)
        dst = folder / f"{name}.json"
        dst.write_text(stdout)
        commands.append({"command": shlex.join(argv), "exit_code": child.returncode,
                         "expected_exit_code": code, "stdout": dst.name})
        if child.returncode != code:
            raise RuntimeError(f"{name}: {stdout}\n{stderr}")
        value = json.loads(stdout)
        if reason:
            check(name, value == {"status": "REJECTED", "reason": reason})
        return value

    def ledger(*args):
        return start(HERE / "option_replay.py", db, *args)

    def call(name, *args):
        return receive(name, ledger(*args))

    def reject(name, *args, reason):
        return receive(name, ledger(*args), code=2, reason=reason)

    evidence = receive("evidence", start(HERE / "build_inputs.py"))
    path = folder / "evidence.json"
    frozen_sha = sha256(path.read_bytes()).hexdigest()
    for case in ("spx", "spy"):
        cfg = ("init", "--evidence", path, "--evidence-sha256", frozen_sha,
               "--cash-cents", STARTING_CASH, "--contracts", 1)
        if case == "spx":
            wrong = (*cfg[:4], "0" * 64, *cfg[5:])
            reject("wrong_input_hash", case, *wrong, reason="EVIDENCE_PACKET_SHA_MISMATCH")
        call(f"{case}_init", case, *cfg)
        reject(f"{case}_cannot_expire_before_open", case, "append", "expiry", EXPIRY,
               reason="LIFECYCLE_ORDER_INVALID")
        opened = call(f"{case}_open", case, "append", "open", ENTRY)["event"]
        check(f"{case}_entry_request_idempotent",
              call(f"{case}_retry_open", case, "append", "open", ENTRY) ==
              {"status": "REPLAYED", "event": opened})
        reject(f"{case}_missing_quote_refuses_revaluation", case, "append", "mark", "2023-09-01",
               reason="HISTORICAL_QUOTE_DATE_MISMATCH")
        call(f"{case}_mark", case, "append", "mark", ENTRY)
        reject(f"{case}_wrong_expiry_date", case, "append", "expiry", "2023-09-14",
               reason="EXPIRY_DATE_MISMATCH")
        call(f"{case}_expiry", case, "append", "expiry", EXPIRY)
    before = call("spx_before_value_date", "spx", "snapshot")
    reject("spx_early_cash_delivery_rejected", "spx", "append", "cash_delivery", EXPIRY,
           reason="WRONG_CASH_VALUE_DATE")
    reject("spy_no_cash_settlement", "spy", "append", "cash_delivery", VALUE_DAY,
           reason="PHYSICAL_SETTLEMENT_CANNOT_POST_CASH")
    async_a = ledger("spx", "append", "cash_delivery", VALUE_DAY)
    async_b = ledger("spx", "append", "cash_delivery", VALUE_DAY)
    first = receive("cash_delivery_a", async_a)
    second = receive("cash_delivery_b", async_b)
    check("concurrent_payment_once",
          {first["status"], second["status"]} == {"INSERTED", "REPLAYED"} and first["event"] == second["event"])
    spx = call("spx_after_value_date", "spx", "snapshot")
    spy = call("spy_pending_after_reopen", "spy", "snapshot")
    check("cash_delivery_replay_after_reopen",
          call("cash_delivery_retry", "spx", "append", "cash_delivery", VALUE_DAY) ==
          {"status": "REPLAYED", "event": spx["events"][-1]})
    reject("cash_delivery_date_cannot_be_changed", "spx", "append", "cash_delivery", "2023-09-19",
           reason="EVENT_KEY_PAYLOAD_CONFLICT")
    check("no_effect_from_rejected_or_replayed_events",
          call("spx_post_retry_readback", "spx", "snapshot") == spx)

    lines = (HERE / "sources/SET_History.csv").read_text().splitlines()
    target_values = [line.split(",")[1] for line in lines if line.startswith("09/15/2023,")]
    check("primary_set_row_and_product_match",
          len(target_values) == 1 and Fraction(target_values[0]) == Fraction("4491.72")
          and evidence["cases"]["spx"]["root"] == "SPX"
          and evidence["cases"]["spx"]["cash_settlement_reference"]["symbol"] == "SET"
          and evidence["cases"]["spx"]["strike"] == "4490.00")
    hand = {}
    for case, book in (("spx", spx), ("spy", spy)):
        terms = evidence["cases"][case]
        quote = terms["quote"]
        ask, bid = Fraction(quote["ask"]), Fraction(quote["bid"])
        expected_premium = 100 * ask
        expected_mark = 100 * (bid + ask) / 2
        entry, mark = book["events"][1:3]
        check(f"{case}_one_contract_100_multiplier_and_exact_premium",
              entry["contracts_open"] == 1 and -entry["cash_delta_cents"] == expected_premium * 100)
        check(f"{case}_mark_uses_nbbo_mid_and_no_double_spread_cost",
              mark["option_mark_cents"] == expected_mark * 100 and mark["cash_delta_cents"] == 0
              and entry["detail"]["spread_reduction_booked_as_fee_cents"] == 0)
        check(f"{case}_all_native_evidence_fields_null",
              all(value is None for obj in book["events"] for value in obj["native_evidence"].values()))
        hand[case] = {"contracts": 1, "premium_multiplier": 100, "quoted_ask": str(ask),
                      "quoted_bid": str(bid), "entry_debit_usd": str(expected_premium),
                      "same_quote_mid_mark_usd": str(expected_mark)}
    payoff = 100 * (Fraction(target_values[0]) - 4490)
    expected_final_cash = Fraction(STARTING_CASH, 100) - Fraction(hand["spx"]["entry_debit_usd"]) + payoff
    hand["spx"].update(official_set=target_values[0], strike="4490.00", modeled_cash_usd=str(payoff),
                       final_cash_usd=str(expected_final_cash), mark_day_basis="same quote, no later option marks")
    check("expiry_receivable_is_172_without_adding_spendable_cash",
          payoff == 172 and Fraction(before["settlement_receivable_usd"]) == payoff
          and before["events"][-1]["cash_delta_cents"] == 0 and before["contracts_open"] == 0)
    check("delivery_moves_receivable_to_cash_with_unchanged_nav",
          Fraction(spx["cash_usd"]) == expected_final_cash and spx["settlement_receivable_usd"] == "0.00"
          and before["nav_usd"] == spx["nav_usd"] and spx["unresolved_expiries"] == 0)
    check("physical_itm_reference_leaves_unresolved_position_and_no_posting",
          spy["events"][-1]["detail"]["underlier_raw_close_reference"] == "443.37"
          and spy["contracts_open"] == 0 and spy["unresolved_expiries"] == 1
          and spy["events"][-1]["cash_delta_cents"] == 0 and spy["nav_usd"] is None)
    with closing(sqlite3.connect(db.resolve().as_uri() + "?mode=ro", uri=True)) as native:
        due = native.execute("SELECT account,COUNT(*) FROM research_event GROUP BY account ORDER BY account")
        check("native_sqlite_integrity_and_exact_business_row_counts",
              native.execute("PRAGMA integrity_check").fetchone() == ("ok",)
              and list(due) == [("spx", 5), ("spy", 4)])
    (folder / "manual_reconciliation.json").write_text(json.dumps(hand, indent=2) + "\n")
    report = {"status": "PASS_BOUNDED_OPTION_REPLAY", "checks": checks, "checks_passed": len(checks),
              "commands": commands, "cli_invocations": len(commands), "input_packet_sha256": frozen_sha,
              "cash": {"spx_receivable_before_delivery_usd": before["settlement_receivable_usd"],
                       "spx_final_cash_usd": spx["cash_usd"], "spy_cash_usd": spy["cash_usd"]},
              "scope": "modeled open, same-quote valuation, SPX cash lifecycle, unresolved SPY physical expiry"}
    (folder / "verification.json").write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n")
    print(f"{len(checks)} checks passed, {len(commands)} CLI invocations; {folder.name}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-name", default="run")
    args = parser.parse_args()
    require(re.fullmatch(r"[a-zA-Z0-9_-]+", args.run_name), "INVALID_RUN_DIRECTORY")
    run(HERE / args.run_name)

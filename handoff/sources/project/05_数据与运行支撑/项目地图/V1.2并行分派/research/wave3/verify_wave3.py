"""Reconcile a 234-share replay through fresh processes and SQLite readback."""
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

from etf_ledger import ETF_PATH, HERE, PROJECT, WAVE2

LEDGER = HERE / "etf_ledger.py"
OPTION = HERE / "option_intake.py"
EX = "2021-06-18"
PAY = "2021-07-30"
PRE = "2021-06-17"
BUY_SHARES = "234"
CASH_CENTS = "10000000"


def run(out):
    out.mkdir()
    db = out / "research_spy.sqlite3"
    zero_db = out / "ex_date_buyer.sqlite3"
    commands = []
    checks = {}
    invocation = [str(Path(sys.executable).relative_to(PROJECT)), "-B"]

    def check(name, condition):
        if not condition:
            raise AssertionError(name)
        checks[name] = "PASS"

    def start(script, parts):
        argv = invocation + [str(script.relative_to(PROJECT))]
        argv += [str(x.relative_to(PROJECT)) if isinstance(x, Path) else x for x in parts]
        return argv, Popen(argv, cwd=PROJECT, stdout=PIPE, stderr=PIPE, text=True)

    def read(name, handle, code=0, reason=None):
        argv, child = handle
        stdout, stderr = child.communicate(timeout=20)
        commands.append({"command": shlex.join(argv), "exit_code": child.returncode,
                         "expected_exit_code": code, "stdout_artifact": f"{name}.json"})
        (out / f"{name}.json").write_text(stdout)
        if child.returncode != code:
            raise RuntimeError(f"{name} exited {child.returncode}: {stdout}\n{stderr}")
        verdict = json.loads(stdout)
        if reason:
            check(name, verdict == {"state": "REJECTED", "reason": reason})
        return verdict

    def record(name, *pieces, script=LEDGER, code=0, reason=None):
        return read(name, start(script, pieces), code, reason)

    def reject(name, *pieces, reason, script=LEDGER):
        return record(name, *pieces, script=script, code=2, reason=reason)

    record("initialize", db, "initialize", "--cash-cents", CASH_CENTS)
    rejected_before_buy = reject("payment_without_entitlement", db, "append", "pay", PAY,
                                 reason="PAYMENT_REQUIRES_ACCRUAL")
    check("early_pay_rejection_has_no_mutable_state", rejected_before_buy["state"] == "REJECTED")
    buy_args = (db, "append", "buy", PRE, "--shares", BUY_SHARES, "--trade-id", "buy234")
    buy = record("buy_234", *buy_args)["event"]
    again = record("duplicate_buy", *buy_args)
    check("trade_fingerprint_idempotent", again == {"state": "REPLAYED", "event": buy})
    reject("changed_trade_id_rejected", db, "append", "buy", PRE, "--shares", "233",
           "--trade-id", "buy234", reason="EVENT_KEY_PAYLOAD_CONFLICT")
    reject("ex_date_sale_requires_accrual", db, "append", "sell", EX, "--shares",
           BUY_SHARES, "--trade-id", "saleTooEarly", reason="EX_DATE_ACCRUAL_REQUIRED_BEFORE_TRADE")
    accrued = record("accrue", db, "append", "accrue", EX)["event"]
    reject("wrong_pay_date", db, "append", "pay", "2021-07-29", reason="DISTRIBUTION_WRONG_US_PAY_DATE")
    sale = record("sell_ex_date", db, "append", "sell", EX, "--shares",
                  BUY_SHARES, "--trade-id", "sell234")["event"]
    reject("oversell_rolls_back", db, "append", "sell", EX, "--shares", "1",
           "--trade-id", "rejectedSell", reason="NONNEGATIVE_BALANCE_REQUIRED")
    prior = record("reopen_before_pay", db, "snapshot")
    check("reopen_restores_entitlement_after_sale",
          prior["position_shares"] == 0 and prior["receivable_usd"] == "321.954750"
          and len(prior["events"]) == 4 and prior["ledger_id"] == sale["ledger_id"])
    check("accrual_cannot_be_spent",
          accrued["available_cash_cents"] == buy["available_cash_cents"]
          and accrued["cash_delta_cents"] == 0 and accrued["detail"]["entitlement_shares"] == 234)
    check("same_day_sale_ordered_after_entitlement",
          accrued["business_date"] == sale["business_date"] == EX
          and accrued["event_seq"] + 1 == sale["event_seq"]
          and sale["detail"]["native_market_fill_id"] is None)
    pay_args = (db, "append", "pay", PAY)
    # Start both native writers before waiting on either writer.
    attempt_a = start(LEDGER, pay_args)
    attempt_b = start(LEDGER, pay_args)
    first = read("concurrent_pay_a", attempt_a)
    second = read("concurrent_pay_b", attempt_b)
    check("concurrent_duplicate_payment_posts_once",
          {first["state"], second["state"]} == {"INSERTED", "REPLAYED"}
          and first["event"] == second["event"])
    final = record("reopen_after_pay", db, "snapshot")
    replay = record("pay_retry_after_reopen", *pay_args)
    check("old_pay_key_after_reopen_is_replay",
          replay == {"state": "REPLAYED", "event": final["events"][-1]})
    reject("modified_pay_date_after_reopen", db, "append", "pay", "2021-08-02",
           reason="EVENT_KEY_PAYLOAD_CONFLICT")
    check("post_pay_reopen_still_byte_identical",
          record("reopen_after_all_retries", db, "snapshot") == final)

    source = json.loads(ETF_PATH.read_text())
    marks = {row["session_date"]: Fraction(row["observed_open_price"])
             for row in source["opening_references"]}
    expected_before_pay_cents = int(CASH_CENTS) + int(234 * (marks[EX] - marks[PRE]) * 100)
    rate = Fraction("1.375875")
    exact = 234 * rate
    expected_cash_cents = int(exact * 100 + Fraction("0.5"))
    check("independent_trade_cash_and_fills",
          buy["cash_delta_cents"] == -234 * marks[PRE] * 100
          and sale["cash_delta_cents"] == 234 * marks[EX] * 100
          and sale["available_cash_cents"] == expected_before_pay_cents)
    check("independent_pay_formula_and_rounding",
          accrued["receivable_delta_micros"] == exact * 1_000_000
          and replay["event"]["cash_delta_cents"] == expected_cash_cents == 32195
          and replay["event"]["detail"]["rounding_delta_micros"] == -4750)
    check("terminal_cash_reconciles_independently",
          final["receivable_usd"] == "0.000000"
          and Fraction(final["available_cash_usd"]) * 100 ==
          expected_before_pay_cents + expected_cash_cents)
    check("wave2_cash_projection_aligns",
          Fraction(json.loads((WAVE2 / "run/etf_cash_projection_for_03.json").read_text())
                   ["ex_date_sale_retains_pre_ex_entitlement"][1]["cash_delta_usd"])
          * 100 == expected_cash_cents)
    check("immutable_ledger_has_only_five_business_events",
          len(final["events"]) == 5 and [event["kind"] for event in final["events"]] ==
          ["initial_cash", "buy", "accrue", "sell", "pay"])
    with closing(sqlite3.connect(db.resolve().as_uri() + "?mode=ro", uri=True)) as sql:
        check("native_sqlite_integrity_and_payment_key",
              sql.execute("PRAGMA integrity_check").fetchone() == ("ok",)
              and sql.execute("SELECT COUNT(*) FROM ledger_event WHERE event_key LIKE '%:pay'").fetchone() == (1,))

    record("initialize_zero", zero_db, "initialize", "--cash-cents", CASH_CENTS)
    record("zero_accrue", zero_db, "append", "accrue", EX)
    record("buy_on_ex_date", zero_db, "append", "buy", EX, "--shares", "1", "--trade-id", "buyOnExDate")
    zero_pay = record("zero_pay", zero_db, "append", "pay", PAY)["event"]
    check("buy_on_ex_date_does_not_acquire_cash_entitlement",
          zero_pay["position_shares"] == 1 and zero_pay["cash_delta_cents"] == 0
          and zero_pay["detail"]["entitlement_shares"] == 0)

    option = record("option_quote_intake", script=OPTION)
    check("option_sample_accepted_for_read_only",
          option["state"] == "HISTORICAL_QUOTE_ACCEPTED"
          and option["historical_quote"]["quoted_at"] == "2023-08-25T19:45:00Z"
          and option["historical_quote"]["source_first_available_at"] is None
          and not option["execution_eligible"])
    expiry = option["expiry_underlying_reference"]
    check("expiry_underlier_close_public_corroboration",
          expiry["date"] == "2023-09-15" and expiry["raw_underlying_close_usd"] == "443.37"
          and expiry["occ_designated_expiration_exercise_price"] is None)
    missing_result_fields = ("expiry_option_quote", "actual_option_orders", "actual_option_fills",
                             "option_position_at_expiry", "exercise_or_contrary_instruction",
                             "actual_exercise_or_assignment", "actual_clearance_and_settlement")
    check("option_business_results_preserved_as_unknown",
          all(option[key] is None for key in missing_result_fields)
          and option["expiry_settlement_established"] is False)
    changed = out / "tampered_option_input.json"
    changed.write_text('{"version":"untrusted"}\n')
    reject("changed_option_packet_rejected", "--input", changed, script=OPTION,
           reason="OPTION_PACKET_SHA_MISMATCH")
    evidence = {
        "status": "PASS_ETF_REPLAY_AND_OPTION_MARKET_INTAKE",
        "checks": checks, "checks_passed": len(checks),
        "cli_invocations": len(commands), "commands": commands,
        "pay_day_expected_cash_usd": f"{expected_cash_cents / 100:.2f}",
        "cash_before_pay_usd": prior["available_cash_usd"],
        "closing_cash_usd": final["available_cash_usd"],
        "closing_receivable_usd": final["receivable_usd"],
        "closing_position": final["position_shares"],
        "closing_ledger_id": final["ledger_id"],
        "input_bindings": {str(path.relative_to(PROJECT)): sha256(path.read_bytes()).hexdigest()
                           for path in (ETF_PATH, WAVE2 / "run/etf_cash_projection_for_03.json",
                                        WAVE2 / "run/option_market_sample.json")},
    }
    (out / "verification.json").write_text(json.dumps(evidence, indent=2, ensure_ascii=False) + "\n")
    print(f"{len(checks)} checks passed, {len(commands)} CLI invocations; output in {out.name}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-name", default="run")
    args = parser.parse_args()
    if not re.fullmatch(r"[a-zA-Z0-9_-]+", args.run_name):
        parser.error("Choose a new directory name below this wave")
    run(HERE / args.run_name)


if __name__ == "__main__":
    main()

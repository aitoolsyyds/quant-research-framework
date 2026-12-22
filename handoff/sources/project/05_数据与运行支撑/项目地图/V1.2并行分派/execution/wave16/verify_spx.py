"""Independent arithmetic, user-facing native 03 commands, cash retry and stock control."""
from contextlib import closing
from copy import deepcopy
from fractions import Fraction
from hashlib import sha256
import json
from pathlib import Path
import shlex
import shutil
import sqlite3
import subprocess
import sys

from spx_native import ACCEPTED, HERE, INSTRUMENT, LANES, POLICY, PROJECT, accepted_terms, encoded, hash_body

ENGINE = HERE / "spx_native.py"
STOCK = HERE.parent / "wave11/moderator_recheck/input"
CONTROL = STOCK / "03_packet.json"
SPY = ACCEPTED / "spy_pending_after_reopen.json"
MOD = LANES.parent / "V1.2中控联调"


def write(path, value):
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False) + "\n")


def read(path):
    return json.loads(path.read_text())


def seal(path):
    return sha256(path.read_bytes()).hexdigest()


def stock(db, wrong=False):
    sys.path.insert(0, str(MOD))
    from historical_03_to_04 import report_inputs
    from historical_portfolio import load_book, persist
    from performance import build_report

    packet = read(CONTROL)
    if wrong:
        envelope = packet["periods"][0]["target"]
        envelope["target"]["positions"][0]["security_id"] = INSTRUMENT
        envelope["target_id"] = hash_body(envelope["target"])
        persist(db, packet)
        raise RuntimeError("original stock entry should reject OSI")
    expected = read(STOCK / "04_report.json")
    original = load_book(STOCK / "03.sqlite3", hash_body(packet))
    book = persist(db, packet)
    assert original == book
    report = build_report(report_inputs(book, expected["first_input_complete_at"]))
    assert report == expected
    print(json.dumps({"book": book, "report": report}, ensure_ascii=False))


def main(name):
    out = (HERE / name).resolve()
    assert out.parent == HERE
    out.mkdir()
    fixture = out / "fixtures"
    db = out / "03_native.sqlite3"
    checks, commands = [], []
    accepted_sources = [ACCEPTED / file for file in ("evidence.json", "verification.json", "spy_pending_after_reopen.json",
                                                     "option_research.sqlite3")]
    accepted_sources += [CONTROL, STOCK / "03.sqlite3", STOCK / "04_report.json",
                         PROJECT / "03_风控与交易执行/V1.2自有模拟/historical_portfolio.py",
                         PROJECT / "03_风控与交易执行/V1.2自有模拟/paper_ledger.py",
                         LANES / "portal/performance.py", LANES / "research/wave4/option_replay.py"]
    pins = {str(p): seal(p) for p in accepted_sources}

    def check(name, condition):
        assert condition, name
        checks.append(name)

    def command(label, args, status=0, reason=None, parse=True):
        argv = [sys.executable, "-B", *map(str, args)]
        result = subprocess.run(argv, cwd=PROJECT, text=True, capture_output=True, timeout=20)
        (out / (label + ".log")).write_text(result.stdout + result.stderr)
        commands.append({"label": label, "command": shlex.join(argv), "exit": result.returncode, "cwd": str(PROJECT)})
        check(label + " native exit", result.returncode == status)
        if reason:
            check(label + " correct rejection reason", reason in result.stderr)
        return json.loads(result.stdout) if status == 0 and parse else None

    def cli(label, *args, data=db, **options):
        return command(label, [ENGINE, "--db", data, *args], **options)

    def input_with(base, label, update, *, rehash=False):
        value = deepcopy(read(fixture / (base + ".json")))
        if base == "target":
            value["target"].update(update)
            if rehash:
                value["target_id"] = hash_body(value["target"])
        else:
            value.update(update)
        path = out / (label + ".json")
        write(path, value)
        return path

    def bad_target(label, update, reason, *, rehash=True):
        changed = input_with("target", label, update, rehash=rehash)
        cli(label, "admit", "--target", changed, status=1, reason=reason)

    def bad_event(name, label, update, reason):
        changed = input_with(name, label, update)
        old = seal(db)
        cli(label, "append", "--request", changed, status=1, reason=reason)
        check(label + " leaves persisted DB hashes unchanged", seal(db) == old)

    runner = Path(__file__).resolve()
    command("prepare_explicit_scenario", [HERE / "prepare_fixture.py", fixture], parse=False)
    target = fixture / "target.json"
    before_stock = command("original_real_stock_before_option", [runner, "--stock", db])
    original_stock_book = before_stock["book"]
    check("the original 03 stock control and 04 are actually exercised", original_stock_book["source"] ==
          "03_historical_portfolio_sqlite" and
          [event["kind"] for event in original_stock_book["events"]] == ["initial_cash", "rebalance", "settle", "liquidate"])
    before_stock_bytes = seal(db)
    bad_target("target_hash_mismatch", {"quote_sha256": "0" * 64}, "HISTORICAL_TARGET_HASH_MISMATCH", rehash=False)
    bad_target("new_hash_wrong_quote", {"quote_sha256": "0" * 64}, "OPTION_TARGET_OR_QUOTE_BINDING_INVALID")
    bad_target("physical_spy_rejected", {"instrument_id": "OSI:SPY   230915C00440000"}, "OPTION_INSTRUMENT_NOT_ELIGIBLE")
    bad_target("numeric_stock_id_rejected", {"instrument_id": "SHARADAR:199233"}, "OPTION_INSTRUMENT_NOT_ELIGIBLE")
    bad_target("fractional_contract_rejected", {"quantity": 0.5}, "OPTION_QUANTITY_OR_SIDE_NOT_ELIGIBLE")
    bad_target("extra_contract_rejected", {"quantity": 2}, "OPTION_QUANTITY_OR_SIDE_NOT_ELIGIBLE")
    bad_target("short_not_admitted", {"side": "sell_to_open"}, "OPTION_QUANTITY_OR_SIDE_NOT_ELIGIBLE")
    bad_target("formal_live_request_rejected", {"mode": "broker_live"}, "RESEARCH_PERMISSION_REQUIRED")
    bad_target("same_tick_decision_rejected", {"decision_at": "2023-08-25T19:45:00Z"}, "OPTION_TARGET_CLOCK_MISMATCH")
    permission = out / "policy_unauthorized.json"
    write(permission, {**read(POLICY), "allow_broker_or_exchange_order": True})
    cli("wrong_policy_permission", "admit", "--target", target, "--policy", permission, status=1,
        reason="RESEARCH_PERMISSION_REQUIRED")
    check("rejected 02-shaped requests do not change original stock SQLite", seal(db) == before_stock_bytes)
    command("original_stock_rejects_osi", [runner, "--stock-reject", db], status=1,
            reason="HISTORICAL_TARGET_WEIGHT_INVALID")
    check("stock OSI negative left the control unchanged", seal(db) == before_stock_bytes)
    initial = cli("admit_restricted_historical_spx", "admit", "--target", target)
    first_seed = seal(db)
    replay_initial = cli("repeat_admit_same_target", "admit", "--target", target)
    check("book one local seed post and stable admission retry", initial["status"] == "INSERTED"
          and replay_initial["status"] == "REPLAYED" and replay_initial["event"] == initial["event"]
          and initial["event"]["available_cash_cents"] == 1000000 and seal(db) == first_seed)
    bad_event("open", "wrong_open_points", {"option_points": "22.4100"}, "OPTION_QUOTE_PRICE_CHANGED")
    bad_event("open", "open_before_quote", {"modeled_at_utc": "2023-08-25T19:44:59Z"}, "OPTION_EVENT_CLOCK_MISMATCH")
    bad_event("expiry", "expiry_prior_to_position", {}, "OPTION_LIFECYCLE_OUT_OF_ORDER")
    opened = cli("open_one_option_at_verified_snapshot", "append", "--request", fixture / "open.json")["event"]
    check("true offset-bearing sample time retained; contract units and premium checked",
          opened["as_of"] == "2023-08-25T19:45:00Z" and opened["contracts_open"] == 1
          and opened["available_cash_cents"] == 776000 and opened["option_mark_cents"] == 224000)
    bad_event("open", "replace_opening_payload_after_receipt", {"option_points": "22.4100"},
              "OPTION_DUPLICATE_EVENT_PAYLOAD_CHANGED")
    bad_event("mark", "not_the_archived_mid", {"option_points": "22.4000"}, "OPTION_QUOTE_PRICE_CHANGED")
    mark = cli("mark_same_historical_sample", "append", "--request", fixture / "mark.json")["event"]
    bad_event("expiry", "replaced_set", {"set_value": "4491.730000"}, "OPTION_SET_VALUE_CHANGED")
    expiry = cli("expiry_adds_cash_receivable", "append", "--request", fixture / "expiry.json")["event"]
    internal = accepted_terms()
    quote, settlement = (internal[key] for key in ("quote", "cash_settlement_reference"))
    strike, multiplier = Fraction(internal["strike"]), internal["premium_multiplier_usd"]
    independent_payoff = max(Fraction(settlement["value"]) - strike, 0) * multiplier
    independent_premium = Fraction(quote["ask"]) * multiplier
    independent_mark = (Fraction(quote["bid"]) + Fraction(quote["ask"])) * multiplier / 2
    check("independent exact payout, spread valuation, and unpaid cash conservation",
          opened["available_cash_delta_cents"] == -100 * independent_premium and
          mark["option_mark_cents"] == 100 * independent_mark and expiry["contracts_open"] == 0
          and expiry["option_mark_cents"] == 0 and expiry["available_cash_cents"] == 776000
          and expiry["settlement_receivable_cents"] == 100 * independent_payoff == 17200
          and expiry["nav_cents"] == 793200)
    read_pending = cli("reopen_before_cash_value_date", "read")
    check("actual reopened SQLite still holds unpaid receivable and no actual delivery",
          read_pending["events"][-1] == expiry and
          all(value is None for value in expiry["native_evidence"].values()))
    cli("terminal_04_unavailable_before_value_date", "report", status=1, reason="OPTION_REPORT_AWAITS_VALUE_DATE_CASH_POSTING")
    payment = fixture / "cash_delivery.json"
    payment_value = read(payment)
    payment_value["reference_sha256"] = expiry["ledger_id"]
    write(payment, payment_value)
    bad_event("cash_delivery", "cash_posting_early", {"modeled_at_utc": "2023-09-15T20:00:00Z"},
              "OPTION_VALUE_DATE_OR_REPLAY_CUT_MISMATCH")
    bad_event("cash_delivery", "cash_posting_wrong_reference", {"reference_sha256": "0" * 64},
              "OPTION_EVENT_REFERENCE_OR_FIELDS_INVALID")

    args = [sys.executable, "-B", str(ENGINE), "--db", str(db), "append", "--request", str(payment)]
    runners = [subprocess.Popen(args, cwd=PROJECT, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE) for _ in range(2)]
    answers = []
    try:
        for number, process in enumerate(runners, 1):
            stdout, stderr = process.communicate(timeout=10)
            label = f"native_concurrent_value_date_posting_{number}"
            (out / (label + ".log")).write_text(stdout + stderr)
            commands.append({"label": label, "command": shlex.join(args), "exit": process.returncode, "pid": process.pid,
                             "cwd": str(PROJECT)})
            check(label + " native exit", process.returncode == 0)
            answers.append(json.loads(stdout))
    finally:
        for process in runners:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)
    check("two actual concurrent submissions post cash only once and each returns same receipt",
          sorted(x["status"] for x in answers) == ["INSERTED", "REPLAYED"] and answers[0]["event"] == answers[1]["event"])
    paid = answers[0]["event"]
    check("cash value date reclassifies 172 USD, preserves NAV and does not invent broker posting",
          paid["as_of"] == "2023-09-18T20:00:00Z" and paid["available_cash_cents"] == 793200
          and paid["settlement_receivable_cents"] == 0 and paid["available_cash_delta_cents"] == 17200
          and paid["nav_cents"] == expiry["nav_cents"] and paid["native_evidence"]["actual_cash_posting_at_utc"] is None)
    final_sha = seal(db)
    reread = cli("reopen_five_03_events", "read")
    paid_retry = cli("duplicate_payment_after_reopen", "append", "--request", payment)
    check("03 resume leaves five hashed entries and the SQLite seal unchanged",
          reread["events"][-1] == paid == paid_retry["event"] and paid_retry["status"] == "REPLAYED"
          and len(reread["events"]) == 5 and seal(db) == final_sha)
    bundle = cli("actual_original_04_calculator", "report")
    result = bundle["report"]
    write(out / "04_input.json", bundle["input"])
    write(out / "04_report.json", result)
    write(out / "03_book.json", reread)
    check("04 rerun after reopen is exact and valuation keeps payable out of available cash",
          cli("repeat_actual_04_after_reopen", "report") == bundle and
          [row["nav"] for row in result["valuations"]] == ["10000.00", "9975.00", "7932.00", "7932.00"]
          and bundle["input"]["valuations"][2]["cash"] == "7760.00"
          and bundle["input"]["valuations"][2]["cash_receivable"] == "172.00"
          and bundle["input"]["valuations"][3]["cash"] == "7932.00"
          and bundle["input"]["valuations"][3]["cash_receivable"] == "0.00"
          and result["fees"] == "0.00" and result["net_return_pct"] == "-20.68000000"
          and result["source_ledger_id"] == paid["ledger_id"])
    check("04 receives actual local availability and preserves explicit unknown historical feed/SET clocks",
          all(row["available_at"] > row["as_of"] for row in bundle["input"]["valuations"])
          and bundle["input"]["execution_assumptions"]["actual_feed_arrival_at_utc"] is None
          and bundle["input"]["execution_assumptions"]["actual_set_publication_at_utc"] is None
          and {row["status"] for row in result["benchmarks"].values()} == {"missing"})
    corrupt = out / "changed_option_tail.sqlite3"
    shutil.copyfile(db, corrupt)
    with closing(sqlite3.connect(corrupt)) as c, c:
        forged = {**paid, "available_cash_cents": 793201, "nav_cents": 793201}
        forged.pop("ledger_id")
        forged["ledger_id"] = hash_body(forged)
        c.execute("UPDATE option_events SET body=?, ledger_id=? WHERE kind='cash_delivery'",
                  (encoded(forged), forged["ledger_id"]))
    cli("rehashed_false_cash_event_refused", "report", data=corrupt, status=1, reason="OPTION_BOOK_EVENT_BINDING_CHANGED")
    after_stock = command("original_real_stock_after_option", [runner, "--stock", db])
    check("unchanged original stock packet can reopen and reprocess alongside option tables",
          after_stock == before_stock and seal(db) == final_sha)
    spy = read(SPY)
    last = spy["events"][-1]
    check("independent SPY sample remains one physical expiry unresolved, with no cash receipt",
          last["contracts_expired_outcome_unresolved"] == 1 and last["settlement_receivable_cents"] == 0
          and last["nav_cents"] is None and last["detail"]["lifecycle_status"] == "PHYSICAL_EXPIRY_UNRESOLVED")
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as sql:
        check("stock and option share only isolated storage and preserve complete separate event streams",
              sql.execute("PRAGMA quick_check").fetchone() == ("ok",)
              and sql.execute("SELECT COUNT(*) FROM option_events").fetchone()[0] == 5
              and sql.execute("SELECT COUNT(*) FROM portfolio_events").fetchone()[0] == len(original_stock_book["events"]))
    check("actual accepted option, stock, SPY, and shared code inputs unchanged",
          all(seal(Path(p)) == value for p, value in pins.items()))
    write(out / "verification.json", {"status": "PASS", "checks": checks, "commands": commands,
                                        "source_seals": pins, "sqlite_sha256": final_sha,
                                        "option": {"premium_usd": str(independent_premium),
                                                   "receivable_usd": str(independent_payoff), "report": result},
                                        "stock": {"report_id": after_stock["report"]["report_id"],
                                                  "closing_nav": after_stock["report"]["closing_nav"]},
                                        "spy_physical": last["detail"]["lifecycle_status"]})
    print(f"PASS {len(checks)} checks, {len(commands)} subprocesses, {result['closing_nav']} USD after cash value date")


if __name__ == "__main__":
    if sys.argv[1] in {"--stock", "--stock-reject"}:
        stock(Path(sys.argv[2]), wrong=sys.argv[1] == "--stock-reject")
    else:
        main(sys.argv[1])

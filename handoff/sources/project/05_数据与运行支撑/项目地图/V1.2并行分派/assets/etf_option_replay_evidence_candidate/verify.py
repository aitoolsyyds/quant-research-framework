"""Compare exact Cboe AM and PM records through the original private SPX 03/04 workflows."""
import csv
from datetime import datetime, timezone
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory

HERE = Path(__file__).resolve().parent
ASSETS = HERE.parent
LANES = ASSETS.parent
PROJECT = LANES.parents[2]
PORTAL = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
sys.path[:0] = [str(ASSETS / "wave8"), str(PORTAL)]
import verify_series as original
from domains.user_config.store import SimulationPolicies

NATIVE = PROJECT / original.ENTRY
SOURCE04 = LANES / "portal/performance.py"
PUBLIC = ASSETS / "wave_spx_actual_set_receipt/PUBLIC_STANDARD_2023_READBACK.json"
RAW = LANES / "research/wave4/sources/SET_History.csv"
PREVIOUS = ASSETS / "wave_spx_actual_set_receipt/RESULT.json"
TRUST = PORTAL / "domains/user_config/option_research_packets.json"
SCOPE = ("spx-20230915-call", "spx-20231020-put")
CASES = {
    SCOPE[0]: ("2023-09-15", "spx", Decimal("172"), Decimal(0), "7932.00"),
    SCOPE[1]: ("2023-10-20", "spx_oct_put", Decimal("21430"), Decimal("26584"), "30040.00"),
}
EXPECTED_GAPS = {
    "quote_source_first_available_at", "quote_historical_project_received_at",
    "official_set_first_published_at", "official_set_historical_project_received_at",
    "cash_posting_checkpoint_with_receipt",
}

# Apply alternate market evidence via the same original 03 advance method.
PROBE = """
from pathlib import Path
import json,sys
sys.path.insert(0, str(Path(sys.argv[1]).parent))
from historical_spx_research import advance, SERIES
try:
    print(json.dumps(advance(Path(sys.argv[2]), json.loads(Path(sys.argv[3]).read_bytes()), SERIES[sys.argv[4]])))
except (ValueError, KeyError, ArithmeticError) as exc:
    print(json.dumps({"error": str(exc)}))
    sys.exit(1)
"""


def body(path):
    return json.loads(path.read_bytes())


def pin(path):
    raw = path.read_bytes()
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def write(path, payload):
    with path.open("x") as stream:
        json.dump(payload, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
    return pin(path)


def assert_exact(ok, why):
    if not ok:
        raise ValueError(why)


def run(args, cwd, want):
    argv = [sys.executable, "-B", *map(str, args)]
    proc = subprocess.run(argv, cwd=cwd, text=True, capture_output=True, timeout=35)
    assert_exact(proc.returncode == want, (argv, proc.returncode, proc.stdout, proc.stderr))
    return {"argv": argv, "exit": proc.returncode, "result": json.loads(proc.stdout or proc.stderr)}


def exact_settlements():
    public = body(PUBLIC)
    standard = public["sources"]["standard_2023"]
    assert_exact(standard["status"] == 200 and standard["row_count"] == 264, "ALREADY_ARCHIVED_CBOE_TABLE_CHANGED")
    with RAW.open(newline="") as stream:
        archive = {r["DATE"]: Decimal(r["SET"]) for r in csv.DictReader(stream)}
    sets = {}
    for iso, *_ in CASES.values():
        rows = [r for r in standard["exact_date_matches"] if r["expiration_date"] == iso]
        am, = [r for r in rows if (r["trading_symbol"], r["settlement_symbol"]) == ("SPX", "SET")]
        pm, = [r for r in rows if (r["trading_symbol"], r["settlement_symbol"]) == ("SPXW", "SPX")]
        daily = archive[datetime.fromisoformat(iso).strftime("%m/%d/%Y")]
        assert_exact(daily == Decimal(str(am["settlement_value"]))
                     and daily != Decimal(str(pm["settlement_value"])), "DOUBLE_SOURCE_SET_DISAGREEMENT")
        sets[iso] = {"standard_AM": am, "weekly_PM": pm, "standard_daily_control": str(daily)}
    return {"public_readback_at": public["observed_at_utc"], "dates": sets,
            "historical_first_publication_at": None, "historical_project_receipt_at": None}


def error_of(receipt):
    fields = receipt["result"]
    return fields.get("reason", fields.get("error"))


def proof_session(out):
    captured = exact_settlements()
    protected = [NATIVE, SOURCE04, PUBLIC, RAW, PREVIOUS, TRUST,
                 PORTAL / "domains/user_config/replay.py", PORTAL / "domains/historical_performance/admitted.py"]
    initial = [pin(path) for path in protected]
    assert_exact(body(TRUST)["packets"] == {}, "REAL_OPTION_APPROVAL_REGISTRY_CHANGED")
    proofs = {}
    with TemporaryDirectory(prefix="isolated_originals_", dir=out) as temp:
        temp = Path(temp)
        mirror = temp / "mirror"
        mirror_pins = original.mirror(mirror, patch=False)
        policy = temp / "policies.sqlite3"
        SimulationPolicies(policy).initialize()
        private_policy_before = pin(policy)
        for name, (expiry, evidence_key, want_am, want_pm, expected_nav) in CASES.items():
            market = captured["dates"][expiry]
            epath = (original.ORIGINAL_EVIDENCE if evidence_key == "spx" else original.SECOND / "fixture") / "evidence.json"
            evidence = body(PROJECT / epath)["cases"][evidence_key]
            assert_exact(evidence["cash_settlement_reference"]["historical_publication_at_utc"] is None,
                         "NEW_ACTUAL_HISTORICAL_PUBLICATION_WITNESS_REVIEW_REQUIRED")
            value_am = Decimal(str(market["standard_AM"]["settlement_value"]))
            value_pm = Decimal(str(market["weekly_PM"]["settlement_value"]))
            k = Decimal(evidence["strike"])
            mult = Decimal(evidence["premium_multiplier_usd"])
            sign = 1 if evidence["right"] == "call" else -1
            exact_am, exact_pm = (max(sign*(value-k), 0)*mult for value in (value_am, value_pm))
            assert_exact((exact_am, exact_pm) == (want_am, want_pm), "INDEPENDENT_PAYOFF_CHECK")
            first = evidence_key == "spx"
            storage = mirror / (original.FIRST if first else original.SECOND)
            fixture = mirror / (original.FIXTURE / "moderator_recheck/fixtures" if first else original.SECOND / "fixture")
            db = storage / "new_independent_replay.sqlite3"
            entry = mirror / original.ENTRY
            prefix = [entry, "--db", db, "--series", name]
            start = run([*prefix, "run", "--through", "mark"], mirror, 0)
            book = start["result"]["book"]
            assert_exact(len(book["events"]) == 3 and book["formal_admission"] is False, "NATIVE_MARK_BOUNDARY")
            db_before = pin(db)
            request = body(fixture / "expiry.json")
            wrong_reference = sha256(json.dumps(market["weekly_PM"], sort_keys=True, separators=(",", ":")).encode()).hexdigest()
            wrong_identity = request["instrument_id"].replace("SPX   ", "SPXW  ", 1)
            assert_exact(wrong_identity != request["instrument_id"], "WRONG_SERIES_PROBE_FAILED")
            negatives = {}
            for tag, overrides, reason in (
                ("actual_pm_quote_same_day", {"set_value": str(value_pm)}, "OPTION_SET_VALUE_CHANGED"),
                ("actual_pm_reference_same_am_price", {"reference_sha256": wrong_reference}, "OPTION_EVENT_REFERENCE_OR_FIELDS_INVALID"),
                ("actual_weekly_series_identity", {"instrument_id": wrong_identity}, "OPTION_EVENT_IDENTITY_MISMATCH"),
            ):
                altered = out / f"{name}_{tag}.json"
                before = write(altered, request | overrides)
                reply = run(["-c", PROBE, entry, db, altered, name], mirror, 1)
                assert_exact(error_of(reply) == reason and pin(db) == db_before, "REJECTED_ORIGINAL_03_MUTATED_THE_BOOK")
                negatives[tag] = {"request": before, "exit": reply["exit"], "error": reason, "same_sqlite_sha": True}
            marked = run([*prefix, "read"], mirror, 0)["result"]
            assert_exact(marked == book, "REJECTED_REQUESTS_CHANGED_MARK_STATE")
            exercise = run([*prefix, "run", "--through", "expiry"], mirror, 0)["result"]["book"]
            last = exercise["events"][-1]
            assert_exact(last["settlement_receivable_cents"] == int(want_am*100)
                         and last["native_evidence"]["actual_cash_posting_at_utc"] is None
                         and last["available_cash_cents"] == marked["events"][-1]["available_cash_cents"],
                         "CORRECT_EXPIRY_DID_NOT_PRESERVE_ACCOUNT_PROVENANCE")
            full_call = run([*prefix, "run", "--through", "cash_delivery"], mirror, 0)
            full = full_call["result"]["book"]
            reopened = run([*prefix, "read"], mirror, 0)["result"]
            final = full["events"][-1]
            assert_exact(full == reopened and final["previous_ledger_id"] == last["ledger_id"]
                         and final["nav_cents"] == last["nav_cents"] and final["settlement_receivable_cents"] == 0
                         and final["native_evidence"]["actual_cash_posting_at_utc"] is None,
                         "MODEL_CASH_NOT_THE_SAME_NATIVE_LEDGER")
            original_book = write(out / f"{name}_original_03_book.json", full)
            report = original.report04(out, name, full, evidence)
            report_ref = pin(out / f"{name}_04_report.json")
            get04 = body(out / f"{name}_04_report.json")
            assert_exact(report["closing_nav"] == expected_nav and get04["source_ledger_id"] == final["ledger_id"],
                         "ORIGINAL_04_FINAL_LEDGER_MISMATCH")
            raw_path = PROJECT / epath
            reject03 = run(["-m", "domains.user_config.replay", "--policy-db", policy, "start",
                            "--policy-scope", "cash_option", "--packet", raw_path,
                            "--packet-sha256", pin(raw_path)["sha256"], "--capital", "10000"], PORTAL, 2)
            assert_exact(error_of(reject03) == "OPTION_HISTORICAL_PACKET_NOT_APPROVED",
                         "REAL_RESEARCH_ACCEPTED_AS_APPROVED")
            missing = reject03["result"]["evidence"]["archived_source_gaps"][evidence["instrument_id"]]
            assert_exact(set(missing) == EXPECTED_GAPS, "REPORTED_REAL_SOURCE_GAPS_CHANGED")
            reject04 = run(["-m", "domains.historical_performance.admitted", "--state-dir", temp, "publish",
                            "--source-run-id", full["run_id"], "--event-upper-seq", "4",
                            "--experiment-id", full["config"]["policy"]["strategy_id"],
                            "--policy-scope", "cash_option"], PORTAL, 2)
            assert_exact(error_of(reject04) == "ADMITTED_RUN_UNKNOWN", "UNAPPROVED_04_PROMOTION")
            proofs[name] = {"instrument_id": evidence["instrument_id"], "source": pin(raw_path),
                "official_same_day_different_series": market,
                "standard_AM_payoff_USD": str(want_am), "misjoined_PM_counterfactual_payoff_USD": str(want_pm),
                "three_original_03_refusals": negatives, "mark_reopen_same": True,
                "original_03_model": {"argv": full_call["argv"], "book": original_book, "run_id": full["run_id"],
                    "expiry_event": last["ledger_id"], "terminal_event": final["ledger_id"],
                    "event_upper_seq": final["event_upper_seq"], "actual_cash_posting_at": None, "reopen_same": True},
                "original_04_model": {"report": report_ref, "closing_nav_USD": report["closing_nav"],
                    "source_ledger_id": get04["source_ledger_id"]},
                "original_formal_03": reject03, "original_formal_04": reject04}
        with sqlite3.connect(f"file:{policy}?mode=ro", uri=True) as connection:
            present = {row[0] for row in connection.execute("select name from sqlite_schema where type='table'")}
            formally_created = {name: connection.execute(f"select count(*) from {name}").fetchone()[0]
                                if name in present else 0 for name in ("portfolio_runs", "portfolio_events")}
        assert_exact(pin(policy) == private_policy_before, "REJECTED_FORMAL_CLI_CHANGED_PRIVATE_POLICY_DB")
        assert_exact(formally_created == {"portfolio_runs": 0, "portfolio_events": 0}, "FORMAL_DATABASE_WROTE_ROWS")
        assert_exact(all(original.sha(PROJECT / name) == original.sha(mirror / name) == signature
                         for name, signature in mirror_pins.items()), "MIRRORED_NATIVE_SOURCE_DRIFT")
    assert_exact([pin(path) for path in protected] == initial, "ORIGINAL_SHARED_FILE_DRIFT")
    return {"status": "ORIGINAL_OPTION_CROSS_SERIES_REFUSAL_AND_SAME_BOOK_RESEARCH_PASS",
            "observed_at_utc": datetime.now(timezone.utc).isoformat(), "actual_source": captured,
            "pinned_originals": initial, "verification_code": pin(Path(__file__)), "cases": proofs,
            "formal_approval_entries": 0, "formal_rows": formally_created,
            "formal_asset_run_tables_present": sorted(set(formally_created) & present),
            "private_policy_bytes_same_after_refusals": True,
            "actual_account_receipt": None, "account_contacted": False, "network_calls": 0}


if __name__ == "__main__":
    name, = sys.argv[1:]
    assert_exact(re.fullmatch(r"[A-Za-z0-9_-]+", name) is not None, "SINGLE_PRIVATE_OUTPUT_FOLDER_REQUIRED")
    out = HERE / name
    out.mkdir()
    print(json.dumps(write(out / "RESULT.json", proof_session(out)), ensure_ascii=False))

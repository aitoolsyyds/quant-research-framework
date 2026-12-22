"""Run the two SPX research profiles through mirrored native 03 and the original 04 report engine."""
from argparse import ArgumentParser
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from hashlib import file_digest
import json
from pathlib import Path
import re

from jsonschema import Draft202012Validator
import shutil
import sqlite3
import subprocess
import sys

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
MAP = Path("05_数据与运行支撑/项目地图")
LANES = MAP / "V1.2并行分派"
NATIVE = Path("03_风控与交易执行/V1.2自有模拟")
ENTRY = NATIVE / "historical_spx_research.py"
KERNEL = LANES / "research/wave4/option_replay.py"
PORTAL = Path("05_数据与运行支撑/Investment_OS_2.0")
SECOND = LANES / "assets/wave8"
FIRST = LANES / "execution/wave17"
FIXTURE = FIRST.parent / "wave16"
ORIGINAL_EVIDENCE = LANES / "research/wave4/moderator_recheck"
sys.path[:0] = [str(PROJECT / PORTAL), str(PROJECT / LANES / "portal")]

from domains.user_config.store import SimulationPolicies
from performance import SCHEMA, BASIS, build_report, document


def require(ok, reason):
    if not ok:
        raise AssertionError(reason)


def read(path):
    return json.loads(path.read_bytes())


def write(path, data):
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n")


def sha(path):
    with path.open("rb") as raw:
        return file_digest(raw, "sha256").hexdigest()


def mirror(root, patch):
    root.mkdir()
    sources = [
        ENTRY, KERNEL, NATIVE / "historical_portfolio.py", NATIVE / "paper_ledger.py",
        KERNEL.with_name("build_inputs.py"), LANES / "portal/performance.py",
        ORIGINAL_EVIDENCE / "evidence.json", ORIGINAL_EVIDENCE / "verification.json",
        FIXTURE / "policy.json",
        *(FIXTURE / "moderator_recheck/fixtures" / name for name in
          ("target.json", "open.json", "mark.json", "expiry.json", "cash_delivery.json")),
        *(p.relative_to(PROJECT) for p in (HERE / "fixture").glob("*.json")),
    ]
    signatures = {}
    for path in sources:
        destination = root / path
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(PROJECT / path, destination)
        signatures[str(path)] = sha(destination)
        require(sha(PROJECT / path) == signatures[str(path)], "SOURCE_MOVED_WHILE_MIRRORING")
    (root / FIRST).mkdir(exist_ok=True)
    if patch:
        applied = subprocess.run(["git", "apply", str(HERE / "two-spx-series.patch")], cwd=root,
                                 capture_output=True, text=True, timeout=20)
        require(applied.returncode == 0, applied.stderr)
        for item in (ENTRY, KERNEL):
            require(sha(root / item) == sha(HERE / "candidate" / item.name), "MIRROR_PATCH_READBACK_DIFFERS")
    return signatures


def cash(cents):
    return str(Decimal(cents).scaleb(-2))


def assert_cash_flow(book, terms, policy):
    start, opened, mark, expiry, posted = book["events"]
    ask, bid = (Decimal(terms["quote"][side]) for side in ("ask", "bid"))
    multiplier = Decimal(terms["premium_multiplier_usd"])
    initial = Decimal(policy["starting_cash_cents"]) / 100
    direct_effect = Decimal(terms["cash_settlement_reference"]["value"]) - Decimal(terms["strike"])
    due = max(direct_effect if terms["right"] == "call" else -direct_effect, Decimal(0)) * multiplier
    debit = ask * multiplier
    marked = (ask + bid) / 2 * multiplier
    require(Decimal(cash(opened["available_cash_cents"])) == initial - debit
            and Decimal(cash(mark["option_mark_cents"])) == marked
            and Decimal(cash(expiry["settlement_receivable_cents"])) == due
            and expiry["available_cash_cents"] == opened["available_cash_cents"]
            and Decimal(cash(posted["available_cash_cents"])) == initial - debit + due
            and posted["receivable_delta_cents"] == -expiry["settlement_receivable_cents"]
            and posted["settlement_receivable_cents"] == 0 and posted["nav_cents"] == expiry["nav_cents"],
            "INDEPENDENT_CONTRACT_CASH_RECONCILIATION_FAILED")
    require(all(value is None for event in book["events"] for value in event["native_evidence"].values())
            and book["formal_admission"] is False and posted["contracts_open"] == 0, "NATIVE_ATTESTATION_INVENTED")
    return {"right": terms["right"], "premium_usd": str(debit), "mid_mark_usd": str(marked),
            "settlement_receivable_usd": str(due), "final_cash_usd": cash(posted["available_cash_cents"]),
            "option_multiplier": int(multiplier), "value_date": posted["business_date"]}


def report04(out, key, book, terms):
    valuations = []
    # Buy at ask and mark at midpoint share one quote timestamp. Use the latest valuation at that timestamp.
    for index in (0, 2, 3, 4):
        event = book["events"][index]
        positions = []
        values = (("one_option_contract", terms["instrument_id"], event["option_mark_cents"]),
                  ("cash_settlement_receivable", "receivable:" + terms["instrument_id"],
                   event["settlement_receivable_cents"]))
        for kind, instrument, value in values:
            if value:
                positions.append({"instrument_id": instrument, "quantity": "1", "kind": kind,
                    "mark": {"ref": event["ledger_id"], "as_of": event["as_of"], "available_at": event["recorded_at_utc"],
                             "price": cash(value)}})
        valuations.append({"as_of": event["as_of"], "available_at": event["recorded_at_utc"],
                           "event_upper_seq": event["event_upper_seq"], "cash": cash(event["available_cash_cents"]),
                           "positions": positions, "fees_to_date": cash(event["fees_to_date_cents"])})
    last = book["events"][-1]
    ledger = {"schema": SCHEMA, "publisher": "03", "scope": "isolated_option_historical_research",
              "account_id": book["config"]["account_id"], "currency": "USD", "return_basis": BASIS,
              "valuation_basis": "observed_quote_and_model_settlement_checkpoints",
              "cash_flow_policy": "no_external_cash_flows", "cost_policy": "zero_assumed_commission",
              "execution_assumptions": {"formal_admission": False, "actual_fills": False,
                  "entry": "modeled_ask_at_archived_nbbo", "mark": "same_quote_midpoint",
                  "historical_quote_availability_at": terms["quote"]["source_first_available_at"],
                  "historical_set_publication_at": terms["cash_settlement_reference"]["historical_publication_at_utc"]},
              "source_ledger_id": last["ledger_id"], "source_ledger_sha256": document(book)[1],
              "valuations": valuations}
    report = build_report(ledger)
    require([Decimal(point["nav"]) for point in report["valuations"]]
            == [Decimal(cash(book["events"][i]["nav_cents"])) for i in (0, 2, 3, 4)]
            and report["closing_nav"] == cash(last["nav_cents"]) and report["fees"] == "0.00",
            "NATIVE_04_ARITHMETIC_CHANGED")
    write(out / f"{key}_04_input.json", ledger)
    write(out / f"{key}_04_report.json", report)
    require(build_report(read(out / f"{key}_04_input.json")) == report, "REPORT_READBACK_CHANGED")
    return {key: report[key] for key in ("report_id", "closing_nav", "fees", "net_return_pct", "max_drawdown_pct")}


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("run_name")
    args = parser.parse_args()
    require(re.fullmatch(r"[A-Za-z0-9_-]+", args.run_name), "INVALID_RUN_NAME")
    out = HERE / args.run_name
    out.mkdir()
    root = out / "mirror"
    base = out / "unmodified_control"
    originals = mirror(root, True)
    mirror(base, False)
    commands = {}

    def call(label, tail, *, cwd=PROJECT, code=0, error=None, source=None):
        argv = [sys.executable, "-B", *(str(item) for item in tail)]
        result = subprocess.run(argv, cwd=cwd, capture_output=True, text=True, timeout=25)
        require(result.returncode == code, (label, result.stdout, result.stderr))
        block = result.stderr if source == "stderr" else result.stdout
        value = json.loads(block)
        if error:
            require((value.get("error") or value.get("reason")) == error, (label, value))
        commands[label] = {"argv": argv, "exit_code": result.returncode, "reply": value}
        return value

    legacy_db = root / FIRST / "sept.sqlite3"
    control_db = base / FIRST / "september_control.sqlite3"
    oct_db = root / SECOND / "oct.sqlite3"
    old = call("old_original_native_cli", [base / ENTRY, "--db", control_db, "run"])["book"]
    sept = call("default_legacy_series", [root / ENTRY, "--db", legacy_db, "run"])["book"]
    require(old["config"] == sept["config"], "LEGACY_CONFIGURATION_CHANGED")
    def economics(book):
        return [{key: value for key, value in event.items() if
                 key not in {"recorded_at_utc", "previous_ledger_id", "ledger_id", "request_sha256"}}
                for event in book["events"]]
    require(economics(old) == economics(sept), "LEGACY_EVENT_SEMANTICS_CHANGED")
    require(call("legacy_reopened", [root / ENTRY, "--db", legacy_db, "read"]) == sept, "LEGACY_REOPEN_DIFFERS")

    select = ["--db", oct_db, "--series", "spx-20231020-put"]
    until_mark = call("oct_to_mark", [root / ENTRY, *select, "run", "--through", "mark"])["book"]
    require(len(until_mark["events"]) == 3, "MARK_STAGE_NOT_PERSISTED")
    require(call("oct_mark_reopened", [root / ENTRY, *select, "read"]) == until_mark, "MARK_REOPEN_DIFFERS")

    # The original CLI uses sealed fixture requests. Probe the same 03 advance API for altered inputs.
    runner = """
from pathlib import Path
import json,sys
sys.path.insert(0,str(Path(sys.argv[1]).parent))
from historical_spx_research import advance, SECOND
try:
 print(json.dumps(advance(Path(sys.argv[2]),json.loads(Path(sys.argv[3]).read_bytes()),SECOND)))
except (ValueError,KeyError,ArithmeticError) as exc:
 print(json.dumps({"error":str(exc)}))
 raise SystemExit(1)
"""
    oct_fixtures = root / SECOND / "fixture"
    expiry_event = read(oct_fixtures / "expiry.json")
    baseline_db = sha(oct_db)
    for label, change, error in (
        ("tampered_set_value", {"set_value": "4275.71"}, "OPTION_SET_VALUE_CHANGED"),
        ("tampered_set_reference", {"reference_sha256": "1" * 64}, "OPTION_EVENT_REFERENCE_OR_FIELDS_INVALID"),
        ("late_expiry_checkpoint", {"modeled_at_utc": "2023-10-20T20:00:01Z"}, "OPTION_EVENT_CLOCK_MISMATCH"),
        ("other_option_identity", {"instrument_id": sept["events"][0]["instrument_id"]}, "OPTION_EVENT_IDENTITY_MISMATCH"),
    ):
        request = out / (label + ".json")
        write(request, {**expiry_event, **change})
        call(label, ["-c", runner, root / ENTRY, oct_db, request], code=1, error=error)
    require(sha(oct_db) == baseline_db, "INVALID_SETTLEMENT_WROTE_THE_BOOK")
    expiry = call("oct_expiry", [root / ENTRY, *select, "run", "--through", "expiry"])["book"]
    require(len(expiry["events"]) == 4 and expiry["events"][-1]["settlement_receivable_cents"] == 2143000,
            "OCT_PUT_RECEIVABLE_MISMATCH")
    require(call("oct_expiry_reopened", [root / ENTRY, *select, "read"]) == expiry, "EXPIRY_REOPEN_DIFFERS")
    recorded = read(oct_fixtures / "cash_delivery.json")
    recorded["reference_sha256"] = expiry["events"][-1]["ledger_id"]
    for label, time_value in (("early_payment", "2023-10-20T20:00:00Z"),
                               ("late_payment", "2023-10-24T20:00:00Z")):
        request = out / (label + ".json")
        write(request, {**recorded, "modeled_at_utc": time_value})
        call(label, ["-c", runner, root / ENTRY, oct_db, request], code=1, error="OPTION_VALUE_DATE_OR_REPLAY_CUT_MISMATCH")
    write(out / "approved_model_payment_request.json", recorded)
    with ThreadPoolExecutor(max_workers=2) as pool:
        a = pool.submit(call, "oct_concurrent_delivery_a", [root / ENTRY, *select, "run"])
        b = pool.submit(call, "oct_concurrent_delivery_b", [root / ENTRY, *select, "run"])
        answers = (a.result(), b.result())
    final = answers[0]["book"]
    require(answers[1]["book"] == final and {r["actions"][-1]["status"] for r in answers} == {"INSERTED", "REPLAYED"},
            "DUPLICATE_CASH_POSTING")
    after = sha(oct_db)
    require(call("oct_reopened", [root / ENTRY, *select, "read"]) == final
            and call("oct_repeat_complete", [root / ENTRY, *select, "run"])["book"] == final
            and sha(oct_db) == after, "OCT_BOOK_CHANGED_AFTER_REOPEN")
    for db_path in (legacy_db, oct_db):
        with closing(sqlite3.connect(db_path.as_uri() + "?mode=ro", uri=True)) as db:
            require(db.execute("PRAGMA integrity_check").fetchone() == ("ok",) and
                    db.execute("SELECT COUNT(*) FROM option_events WHERE kind='cash_delivery'").fetchone() == (1,),
                    "OPTION_CASH_POSTING_DUPLICATE_OR_CORRUPT")

    report = {}
    oct_terms = read(oct_fixtures / "evidence.json")["cases"]["spx_oct_put"]
    for label, book, terms in (("sept", sept, read(root / ORIGINAL_EVIDENCE / "evidence.json")["cases"]["spx"]),
                                ("oct", final, oct_terms)):
        write(out / f"{label}_03_book.json", book)
        report[label] = {"independent_cash_flow": assert_cash_flow(book, terms, book["config"]["policy"]),
                         "04": report04(out, label, book, terms)}
    require(sept["run_id"] != final["run_id"], "CONTRACTS_SHARE_RUN_ID")
    regulation = out / "formal_state"
    regulation.mkdir()
    policy_db = regulation / "policies.sqlite3"
    SimulationPolicies(policy_db).initialize()
    pin = sha(policy_db)
    old_quote_target = root / FIXTURE / "moderator_recheck/fixtures/target.json"
    for label, target_path in (("prior_call_formal_denial", old_quote_target),
                               ("new_put_formal_denial", oct_fixtures / "target.json")):
        call(label, ["-m", "domains.user_config.replay", "--policy-db", policy_db, "start", "--policy-scope",
                    "value", "--packet", target_path, "--packet-sha256", sha(target_path)],
             cwd=PROJECT / PORTAL, code=2, error="HISTORICAL_PACKET_NOT_APPROVED")
    require(sha(policy_db) == pin, "FORMAL_REPLAY_POLICY_CHANGED")
    evidence = oct_fixtures / "evidence.json"
    mutated = read(evidence)
    mutated["cases"]["spx_oct_put"]["cash_settlement_reference"]["value"] = "4275.71"
    write(evidence, mutated)
    call("catalog_evidence_tamper_denied", [root / ENTRY, *select, "read"],
         code=1, source="stderr", error="ACCEPTED_RESEARCH_SOURCE_CHANGED")
    require(sha(oct_db) == after, "RESEARCH_EVIDENCE_TAMPER_CHANGED_BOOK")
    shutil.copyfile(HERE / "fixture/evidence.json", evidence)

    historical_schema = PROJECT / LANES / "selection/target.schema.json"
    official_validator = Draft202012Validator(read(historical_schema))
    rejections_02 = {}
    for label, path in (("sept", old_quote_target), ("oct", oct_fixtures / "target.json")):
        errors = list(official_validator.iter_errors(read(path)))
        reasons = sorted({(error.validator, "/".join(map(str, error.absolute_path))) for error in errors})
        require(("const", "target/schema_version") in reasons and ("const", "target/publisher") in reasons,
                "OPTION_FIXTURE_APPEARS_FORMALLY_VALID_IN_STOCK_02")
        rejections_02[label] = reasons

    for path, digest in originals.items():
        require(sha(PROJECT / path) == digest, "FORMAL_SOURCE_CHANGED_DURING_ISOLATED_CHECK")
    write(out / "verification.json", {"status": "PASS_TWO_RESEARCH_PROFILES_FORMAL_ADMISSION_HELD",
                "commands": commands, "cash_and_04": report, "source_hashes": originals,
                "single_cash_posting_per_contract": True, "formal_admissions_created": 0,
                "formal_02_stock_target_schema_rejections": rejections_02,
                "scope": "exchange demonstration evidence and isolated retrospective model",
                "checked_at_utc": datetime.now(timezone.utc).isoformat()})
    print(f"Verified two contracts, {len(commands)} CLI/API subprocesses and two native 04 reports.")


if __name__ == "__main__":
    main()

"""Verify a real SPY option quote and the original bounded research paths offline."""
from argparse import ArgumentParser
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import csv
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from hashlib import file_digest, sha256
from io import TextIOWrapper
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
from zipfile import ZipFile

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
LANES = HERE.parent.parent.relative_to(PROJECT)
R2 = LANES / "research/wave2"
R4 = LANES / "research/wave4"
ACCEPTED = R4 / "moderator_recheck"
PHYS = LANES / "execution/wave7"
PORTAL = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
NATIVE = Path("03_风控与交易执行/V1.2自有模拟")
CONTROL = LANES.parent / "V1.2中控联调"
POLICY = CONTROL / "portal_canonical_acceptance/admitted_history_readback_v2/state/policies.sqlite3"
POSITION = "OSI:SPY   230915C00440000"
EXPIRY = "2023-09-15"
QUOTE_DATE = "2023-08-25"
QUOTE_AT = QUOTE_DATE + "T19:45:00Z"
PINS = {
    R2 / "RESULT.json": "7d44f0b06d1a1ac643769cea460b533f2a661e8471f0596b755a469ce839778d",
    R2 / "run/option_market_sample.json": "d75b332d5dce802427850a9a3f32e4bbc4367bff42aaefa32f4c27987f91b5bc",
    ACCEPTED / "evidence.json": "02b869d13dbcdfdbd40f4c4d82db22aa3d3407c53e8ab85c9d32f9a3096f7e3f",
    ACCEPTED / "spy_pending_after_reopen.json": "2c6c6b6874ebed282825f7d17a1b7aa0b0e7cfd9ca4f96404f8cb679e376598f",
    PHYS / "public_terms.json": "cdd8f1a4cfa44b6edf03b446de52655394500e1c60fa5e8d66f127a1ee9064cb",
}


def require(ok, code):
    if not ok:
        raise ValueError(code)


def sha(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def checked(path, expected=None):
    target = PROJECT / path
    require(sha(target) == (expected or PINS[path]), f"SOURCE_HASH_MISMATCH:{path}")
    return target


def read(path):
    return json.loads(path.read_bytes())


def write(path, data):
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2, allow_nan=False) + "\n")


def extract():
    import pyarrow.parquet as pq

    market = read(checked(R2 / "run/option_market_sample.json"))
    terms = read(checked(ACCEPTED / "evidence.json"))["cases"]["spy"]
    public = read(checked(PHYS / "public_terms.json"))
    reviewed = read(checked(R2 / "RESULT.json"))
    product = read(checked(ACCEPTED / "evidence.json"))["source_bindings"]["Cboe2023_product_comparison.pdf"]
    official = checked(Path(product["path"]), product["sha256"])
    layout = market["input_bindings"]["source_layout"]
    fields_doc = checked(Path(layout["path"]), layout["sha256"])
    def pdf_text(path):
        result = subprocess.run(["pdftotext", "-layout", str(path), "-"],
                                capture_output=True, text=True, check=True, timeout=20)
        return " ".join(result.stdout.lower().split())

    doc = pdf_text(official)
    definitions = pdf_text(fields_doc)
    require(all(text in doc for text in ("spdr® etf (spy)", "contract multiplier", "$100",
                "delivery of underlying shares", "american style")), "OFFICIAL_SPY_PRODUCT_TERMS_MISMATCH")
    require(all(text in definitions for text in ("the trade price of the first trade", "the total option contracts traded",
                "this field is deprecated, it will be empty", "snapshots of options price reporting authority")),
            "OFFICIAL_SOURCE_FIELDS_CHANGED")
    dataset = market["input_bindings"]
    source = dataset["public_option_download"]
    archive_path = checked(Path(source["path"]), source["sha256"])
    witnesses = []
    with ZipFile(archive_path) as archive:
        note = archive.read("OptionEOD_Sample_ReadMe.txt")
        require(sha256(note).hexdigest() == dataset["readme_sha256"]
                and b"demonstration purposes only" in note, "CBOE_DEMONSTRATION_SCOPE_CHANGED")
        for name, digest in sorted(dataset["member_sha256"].items()):
            with archive.open(name) as stream:
                require(file_digest(stream, "sha256").hexdigest() == digest, "CBOE_MEMBER_SHA_MISMATCH")
            with archive.open(name) as stream:
                rows = csv.DictReader(TextIOWrapper(stream, encoding="utf-8-sig", newline=""))
                matches = [row for row in rows if (row["underlying_symbol"], row["root"], row["quote_date"],
                           row["expiration"], row["strike"], row["option_type"])
                           == ("SPY", "SPY", QUOTE_DATE, EXPIRY, "440.000", "C")]
            require(len(matches) == 1, "CBOE_OPTION_SERIES_NOT_UNIQUE")
            row, = matches
            witnesses.append({"member": name, "sha256": digest, "row": row})
    a, b = (item["row"] for item in witnesses)
    bound_fields = ("open", "high", "low", "close", "trade_volume", "vwap", "open_interest",
                    "bid_1545", "ask_1545", "bid_size_1545", "ask_size_1545", "delivery_code")
    require(all(a[key] == b[key] for key in bound_fields), "CBOE_OPTION_VARIANTS_DIFFER")
    osi = f"{a['root']:<6}{a['expiration'][2:].replace('-', '')}{a['option_type']}{int(Decimal(a['strike']) * 1000):08}"
    require("OSI:" + osi == terms["instrument_id"] == public["series"] == POSITION
            and terms["root"] == a["root"] and terms["style"] == public["style"] == "American"
            and terms["settlement_type"] == public["settlement_type"] == "physical_etf_shares"
            and terms["premium_multiplier_usd"] == terms["deliverable_shares_per_contract"] == 100
            and terms["deliverable_shares_per_contract"] == public["standard_shares_per_contract"]
            and a["delivery_code"] == "" and market["can_create_execution_target"] is False
            and public["series_specific_clearing_notice"] is None, "MARKET_AND_STANDARD_CLASS_BINDING_FAILED")
    quote = terms["quote"]
    require((a["bid_1545"], a["ask_1545"], int(a["bid_size_1545"]), int(a["ask_size_1545"]))
            == (quote["bid"], quote["ask"], quote["bid_size_contracts"], quote["ask_size_contracts"])
            == ("6.4500", "6.4700", 87, 168)
            and quote["observed_at_utc"] == QUOTE_AT and quote["source_first_available_at"] is None,
            "CBOE_1545_QUOTE_CHANGED")
    require(0 < Decimal(a["low"]) <= Decimal(a["open"]) <= Decimal(a["high"])
            and Decimal(a["low"]) <= Decimal(a["close"]) <= Decimal(a["high"]) and int(a["trade_volume"]) > 0,
            "CBOE_DAILY_TRADE_SUMMARY_INVALID")
    expiry = terms["expiry_underlier_reference"]
    funds = checked(Path(expiry["source"]["path"]), expiry["source"]["sha256"])
    observed_close, = pq.read_table(funds, filters=[("ticker", "=", "SPY"), ("date", "=", EXPIRY)],
                                    columns=["ticker", "date", "closeunadj", "closeadj", "lastupdated"]).to_pylist()
    require(observed_close["closeunadj"] == expiry["raw_underlying_close_usd"] == "443.37"
            and expiry["occ_designated_expiration_exercise_price"] is None, "SPY_EXPIRY_REFERENCE_DIFFERS")
    return {
        "schema": "v12-bounded-physical-option-evidence/1", "scope": "local_demonstration_quote_and_research_only",
        "instrument": {"osi": osi, "input_contract": POSITION, "root": terms["root"], "right": terms["right"],
                       "underlying": terms["underlying_id"], "strike": terms["strike"], "expiry": EXPIRY,
                       "exercise_style": terms["style"], "settlement_type": terms["settlement_type"],
                       "premium_usd_per_quoted_point": 100, "standard_shares_per_contract": 100,
                       "individual_occ_deliverable_or_exception_record": None},
        "option_observation": {"quote": quote, "source": source, "same_archive_not_independent_feeds": True,
                               "two_exact_rows": witnesses,
                               "daily_trade_aggregate": {key: a[key] for key in
                                                          ("open", "high", "low", "close", "trade_volume", "vwap")},
                               "first_or_last_trade_time": None, "historical_project_receipt": None,
                               "sample_present_by_prior_local_verification": reviewed["verified_at"]},
        "official_rules_archive": {"product_pdf": product, "source_layout": layout,
                                   "reviewed_occ_sec_rule_references": public["sources"],
                                   "frozen_project_rule_extraction_sha256": PINS[PHYS / "public_terms.json"],
                                   "conditional_t2_research_date": public["simulated_value_date_if_expiry_exercise"]},
        "expiry_observations": {"vendor_close": observed_close, "source": expiry["source"],
                                "option_nbbo_at_expiry": None, "occ_expiration_exercise_price": None,
                                "historical_expiry_price_received_at": None},
        "actual_account_evidence": {key: None for key in ("position", "order", "fill", "exercise", "contrary_instruction",
                                                           "short_assignment", "funding", "share_credit",
                                                           "strike_cash_debit", "cleared_value_date")},
        "formal_admission": False, "broker_order_authority": False,
    }


def mirror(out):
    root = out / "mirror"
    sources = [R4 / "option_replay.py", R4 / "build_inputs.py", NATIVE / "paper_ledger.py",
               PHYS / "physical_expiry.py", PHYS / "public_terms.json",
               *(ACCEPTED / name for name in ("option_research.sqlite3", "evidence.json",
                                              "verification.json", "spy_expiry.json"))]
    rule = read(checked(PHYS / "public_terms.json"))["business_day_source"]
    sources.append(Path(rule["path"]))
    hashes = {}
    for rel in sources:
        src, dst = PROJECT / rel, root / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        hashes[str(rel)] = sha(src)
        shutil.copyfile(src, dst)
        require(sha(dst) == hashes[str(rel)], "ORIGINAL_MIRROR_COPY_DIFFERS")
    return root, hashes


def preexpiry_projection(book, available_at):
    sys.path.insert(0, str(PROJECT / LANES / "portal"))
    from performance import BASIS, SCHEMA, build_report, document, money

    require(book["unresolved_expiries"] == 0 and book["contracts_open"] == 1
            and [row["kind"] for row in book["events"]] == ["initial_cash", "open", "mark"],
            "ONLY_QUOTED_PREEXPIRY_MODEL_PREFIX_SUPPORTED")
    initial, trade, mark = book["events"]
    quote = book["terms"]["quote"]
    at = quote["observed_at_utc"]
    # Funding precedes the modeled quote only to provide the opening NAV reference.
    baseline = (datetime.fromisoformat(at) - timedelta(seconds=1)).isoformat().replace("+00:00", "Z")
    require(trade["detail"]["modeled_entry_at_utc"] == mark["detail"]["marked_from_quote_at_utc"] == at,
            "MODEL_SOURCE_QUOTE_CLOCK_MISMATCH")
    as_money = lambda cents: money(Decimal(cents).scaleb(-2))
    projection = {
        "schema": SCHEMA, "publisher": "03", "scope": "isolated_spy_option_single_quote_preexpiry_model",
        "account_id": "wave13-physical-research-control", "currency": "USD", "return_basis": BASIS,
        "valuation_basis": "assumed_funding_then_one_observed_option_quote_midpoint",
        "cash_flow_policy": "no_external_cash_flows", "cost_policy": "zero_assumed_commission",
        "execution_assumptions": {"assumed_entry": "buy_ask_within_same_quote_model", "actual_fills": False,
                                  "option_still_open_at_mark": True, "settlement_reached": False,
                                  "historical_quote_receipt": None,
                                  "availability_basis": "actual_local_materialization_of_report_input"},
        "source_ledger_id": mark["ledger_id"], "source_ledger_sha256": document(book)[1],
        "valuations": [
            {"as_of": baseline, "available_at": available_at, "event_upper_seq": initial["event_seq"],
             "cash": as_money(initial["available_cash_cents"]), "positions": [], "fees_to_date": "0.00"},
            {"as_of": at, "available_at": available_at, "event_upper_seq": mark["event_seq"],
             "cash": as_money(mark["available_cash_cents"]), "fees_to_date": "0.00",
             "positions": [{"instrument_id": book["terms"]["instrument_id"], "quantity": "1",
                            "mark": {"ref": mark["ledger_id"], "as_of": at, "available_at": available_at,
                                     "price": as_money(mark["option_mark_cents"])}}]},
        ],
    }
    report = build_report(projection)
    require(report["closing_nav"] == as_money(mark["nav_cents"]) == "9999.00"
            and report["fees"] == "0.00" and report["event_upper_seq"] == 2, "04_RESEARCH_MARK_DIFFERS")
    return projection, report


def verify(out):
    out.mkdir()
    evidence = extract()
    write(out / "contract_and_source.json", evidence)
    root, hashes = mirror(out)
    calls = []

    def invoke(name, *args, cwd=PROJECT, expected=0, reason=None):
        cmd = [sys.executable, "-B", *map(str, args)]
        proc = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True, timeout=50)
        require(proc.returncode == expected, (name, proc.stdout, proc.stderr, proc.returncode))
        out_json = json.loads(proc.stdout)
        if reason is not None:
            require(out_json["reason"] == reason, (name, out_json))
        calls.append({"name": name, "cmd": cmd, "cwd": str(cwd), "exit": proc.returncode,
                      "result": out_json.get("reason", out_json.get("status", "READ_OK"))})
        return out_json

    quote_db = root / R4 / "bounded_spy.sqlite3"
    replay = (root / R4 / "option_replay.py", quote_db, "spy")
    ref = checked(ACCEPTED / "evidence.json")
    init = ("init", "--evidence", ref, "--evidence-sha256", PINS[ACCEPTED / "evidence.json"],
            "--cash-cents", "1000000", "--contracts", "1")
    assert invoke("03_init", *replay, *init)["status"] == "INSERTED"
    assert invoke("03_init_retry", *replay, *init)["status"] == "REPLAYED"
    open_event = invoke("03_quote_open", *replay, "append", "open", QUOTE_DATE)["event"]
    assert open_event["available_cash_cents"] == 935300 and open_event["detail"]["premium_cents"] == 64700
    invoke("03_unknown_next_quote", *replay, "append", "mark", "2023-08-28",
           expected=2, reason="HISTORICAL_QUOTE_DATE_MISMATCH")
    mark = invoke("03_mark", *replay, "append", "mark", QUOTE_DATE)["event"]
    prefix = invoke("03_prefix_reopened", *replay, "snapshot")
    assert mark["option_mark_cents"] == 64600 and prefix["nav_usd"] == "9999.00"
    local_check_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    projection, report = preexpiry_projection(prefix, local_check_at)
    write(out / "03_preexpiry_book.json", prefix)
    write(out / "04_preexpiry_projection.json", projection)
    write(out / "04_preexpiry_model_report.json", report)
    invoke("03_wrong_expiry", *replay, "append", "expiry", "2023-09-14", expected=2, reason="EXPIRY_DATE_MISMATCH")
    with ThreadPoolExecutor(2) as pool:
        futures = [pool.submit(invoke, f"03_expiry_attempt_{index}", *replay, "append", "expiry", EXPIRY)
                   for index in (1, 2)]
        concurrent = [job.result() for job in futures]
    assert sorted(row["status"] for row in concurrent) == ["INSERTED", "REPLAYED"]
    assert concurrent[0]["event"] == concurrent[1]["event"]
    expiry = invoke("03_expiry_reopened", *replay, "snapshot")
    require(expiry == read(checked(ACCEPTED / "spy_pending_after_reopen.json")), "ORIGINAL_EXPIRY_READBACK_CHANGED")
    assert expiry["cash_usd"] == "9353.00" and expiry["unresolved_expiries"] == 1 and expiry["nav_usd"] is None
    try:
        preexpiry_projection(expiry, local_check_at)
    except ValueError as error:
        assert str(error) == "ONLY_QUOTED_PREEXPIRY_MODEL_PREFIX_SUPPORTED"
    else:
        raise AssertionError("Expiry must not be materialized as a terminal valuation")
    invoke("03_cash_delivery_refusal", *replay, "append", "cash_delivery", "2023-09-19",
           expected=2, reason="PHYSICAL_SETTLEMENT_CANNOT_POST_CASH")
    assert invoke("03_state_after_cash_refusal", *replay, "snapshot") == expiry
    write(out / "03_expiry_book.json", expiry)

    phy_db = root / PHYS / "terminal_inquiry.sqlite3"
    phy = (root / PHYS / "physical_expiry.py", "--db", phy_db, "historical-reference")
    bound = invoke("physical_bind_historical_expiry", *phy, "init")
    case = bound["event"]["case_ref"]
    physical_cases = (
        ("risk_check", {}, None),
        ("delivery_inquiry", {"case_ref": case}, None),
        ("exercise_confirmed", {"proof_id": "negative-input-without-actual-proof"}, "ACCOUNT_PRIMARY_EVIDENCE_MISSING"),
        ("do_not_exercise", {"proof_id": "negative-input-without-actual-proof"}, "ACCOUNT_PRIMARY_EVIDENCE_MISSING"),
        ("deliver_shares", {"proof_id": "negative-input-without-actual-proof"}, "ACCOUNT_PRIMARY_EVIDENCE_MISSING"),
        ("assignment_confirmed", {}, "LONG_CALL_CANNOT_ACCEPT_SHORT_ASSIGNMENT"),
        ("cash_delivery", {}, "PHYSICAL_SETTLEMENT_CANNOT_POST_INTRINSIC_CASH"),
    )
    for kind, extra, reason in physical_cases:
        request = out / (kind + "_request.json")
        write(request, {"event_id": "wave13-" + kind, "kind": kind, "at": "2023-09-19T13:31:00Z", **extra})
        before_db = sha(phy_db)
        invoke("physical_" + kind, *phy, "advance", "--event", request, expected=2 if reason else 0, reason=reason)
        if reason:
            assert sha(phy_db) == before_db
    inquiry = invoke("physical_reopened_after_expected_T2", *phy, "history")
    final = inquiry["latest"]
    assert len(inquiry["events"]) == 3 and final["state"] == bound["event"]["state"]
    assert final["state"]["status"] == "PHYSICAL_EXPIRY_UNRESOLVED" and final["state"]["shares"] == 0
    assert final["risk"]["simulated_cash_shortfall_cents"] == 3464700 and final["detail"]["broker_lookup_observed"] is False
    write(out / "physical_reopened.json", inquiry)

    state = out / "formal_probe_state"
    state.mkdir()
    policy_hash = sha(PROJECT / POLICY)
    shutil.copyfile(PROJECT / POLICY, state / "policies.sqlite3")
    before = sha(state / "policies.sqlite3")
    portal_module = "-m", "domains.historical_performance.asset_research"
    invoke("04_portal_physical_preview", *portal_module, "--state-dir", state, "publish-preview", "--case", "spy-physical",
           cwd=PORTAL, expected=2, reason="PHYSICAL_EXPIRY_UNRESOLVED")
    packet = out / "contract_and_source.json"
    invoke("03_formal_research_approve", "-m", "domains.user_config.replay", "--policy-db", state / "policies.sqlite3",
           "start", "--policy-scope", "value", "--packet", packet, "--packet-sha256", sha(packet),
           cwd=PORTAL, expected=2, reason="HISTORICAL_PACKET_NOT_APPROVED")
    invoke("04_formal_publish", "-m", "domains.historical_performance.admitted", "--state-dir", state, "publish",
           "--source-run-id", expiry["events"][-1]["ledger_id"], "--event-upper-seq", "3",
           "--experiment-id", "spy-physical", "--policy-scope", "value",
           cwd=PORTAL, expected=2, reason="ADMITTED_RUN_UNKNOWN")
    assert list(state.glob("*.sqlite3")) == [state / "policies.sqlite3"] and sha(state / "policies.sqlite3") == before
    assert sha(PROJECT / POLICY) == policy_hash
    assert all(sha(PROJECT / rel) == expected for rel, expected in hashes.items())
    with closing(sqlite3.connect(quote_db.as_uri() + "?mode=ro", uri=True)) as db:
        assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)
        assert db.execute("SELECT kind FROM research_event ORDER BY seq").fetchall() == [
            ("initial_cash",), ("open",), ("mark",), ("expiry",)]
    write(out / "verification.json", {
        "status": "PASS_PREEXPIRY_MODEL_SPY_PHYSICAL_OUTCOME_UNRESOLVED",
        "contract_and_source_sha256": sha(packet), "commands": sorted(calls, key=lambda item: item["name"]),
        "03_source_mark_ledger_id": mark["ledger_id"], "04_model_report_id": report["report_id"],
        "04_materialized_at": local_check_at, "04_mark_nav_usd": report["closing_nav"],
        "03_expiry_ledger_id": expiry["events"][-1]["ledger_id"],
        "04_terminal_nav_usd": None, "physical_state_after_conditional_t2": final["state"],
        "concurrent_expiry_results": ["INSERTED", "REPLAYED"], "original_source_sha256_before_after": hashes,
        "formal_admissions_added": 0, "formal_reports_added": 0, "actual_account_exercise_or_assignment": None,
    })
    print(f"PASS {len(calls)} original subprocesses, bounded 04 mark, and unresolved original physical inquiry.")


if __name__ == "__main__":
    cli = ArgumentParser(description=__doc__)
    cli.add_argument("--out", type=Path, required=True)
    args = cli.parse_args()
    dest = args.out.resolve()
    require(dest.parent == HERE, "OUTPUT_MUST_BE_DIRECT_CHILD_OF_WAVE13")
    verify(dest)

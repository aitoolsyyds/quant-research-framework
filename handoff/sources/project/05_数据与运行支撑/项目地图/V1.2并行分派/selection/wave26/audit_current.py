"""Probe licensed EOD and native 01/02 support for a current US-stock decision."""
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import csv
import json
from pathlib import Path
import shutil
import subprocess
import sys

import pandas as pd
import pyarrow.parquet as pq


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[4]
SEL = HERE.parent
PARALLEL = SEL.parent
PORTAL = ROOT / "05_数据与运行支撑/Investment_OS_2.0"
RESEARCH = PARALLEL / "research"
HANDOFF = RESEARCH / "real_handoff.py"
PRICE = PORTAL / "domains/data_support/close_batches.py"
BATCH_PROOF = RESEARCH / "wave29/moderator_canonical_intake/CANONICAL_05_PERSISTED.json"
PRICING = PARALLEL / "portal/moderator_live_source_20261208"
OWNER = ROOT / "因子研究与量化选股/研究数据/Sharadar全历史_2026-12-01"
MASTER = ROOT / "因子研究与量化选股/研究数据/Sharadar研究适用性审查_2026-12-01/derived/security_master_native.csv"
PERIOD = "202611"
SYMBOLS = ("MSFT", "WMT")
FACTORS = ("Mom12m", "AssetGrowth")
BATCH = "sharadar-20261208-052350-original"


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def load(path):
    return json.loads(path.read_text(encoding="utf-8"))


def write(path, payload):
    path.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def stamp(value):
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def instant(value):
    return datetime.fromisoformat(value)


def module(name, path):
    spec = spec_from_file_location(name, path)
    loaded = module_from_spec(spec)
    spec.loader.exec_module(loaded)
    return loaded


def cli(commands, args, cwd, expected, label, reason=None):
    argv = [sys.executable, "-B", *map(str, args)]
    proc = subprocess.run(argv, cwd=cwd, text=True, capture_output=True, timeout=40)
    body = json.loads(proc.stdout) if proc.stdout.strip() else None
    commands.append({"label": label, "argv": argv, "cwd": str(cwd), "exit_code": proc.returncode,
                     "result": body, "stderr": proc.stderr})
    require(proc.returncode == expected and (reason is None or body and body.get("reason") == reason),
            f"UNEXPECTED_NATIVE_RESULT:{label}:{proc.returncode}:{proc.stdout}:{proc.stderr}")
    return body


def source_receipt_check(commands):
    source = load(BATCH_PROOF)
    original = Path(source["sqlite"])
    require(digest(original) == source["sqlite_sha256"], "LIVE_LICENSED_REGISTRY_CHANGED")
    state = HERE / "isolated_quote_state"
    state.mkdir(exist_ok=True, mode=0o700)
    copied = state / original.name
    shutil.copyfile(original, copied)
    copied.chmod(0o600)
    base = ["-m", "domains.data_support.close_batches"]
    received = source["session_proofs"]["2026-12-07"]["source_received_at"]
    registered = source["durable_registered_at"]
    earlier = stamp(instant(received) - timedelta(microseconds=1))
    cli(commands, [*base, "inspect", "--as-of", earlier, "--batch-id", BATCH], PORTAL, 2,
        "EOD source before actual provider-response receipt", "CLOSE_BATCH_SOURCE_NOT_YET_RECEIVED")
    proof = cli(commands, [*base, "inspect", "--as-of", received, "--batch-id", BATCH], PORTAL, 0,
                "EOD source first actual receipt")
    cli(commands, [*base, "read-session", "--state", state, "--as-of", stamp(instant(registered)
        - timedelta(microseconds=1)), "--session", "2026-12-07"], PORTAL, 2,
        "EOD snapshot just before durable 05 registration", "CLOSE_BATCH_NOT_VISIBLE")
    durable = cli(commands, [*base, "read-session", "--state", state, "--as-of", registered,
                             "--session", "2026-12-07"], PORTAL, 0, "EOD native durable first read")
    cli(commands, [*base, "read-session", "--state", state, "--as-of", registered,
                   "--session", "2026-11-30"], PORTAL, 2, "No registered 2026-11 monthly endpoint", "CLOSE_BATCH_NOT_VISIBLE")
    cli(commands, [*base, "read-session", "--state", state, "--as-of", registered,
                   "--session", "2026-12-08"], PORTAL, 2, "No registered Dec 8 NY session", "CLOSE_BATCH_NOT_VISIBLE")
    response = load(PRICING / "RECEIPT.json")
    raw = PRICING / "licensed_prices_private.csv"
    with raw.open(encoding="utf-8", newline="") as fh:
        data = csv.DictReader(fh)
        fields = data.fieldnames
        covered = {(r["ticker"], r["date"]) for r in data}
    identity = {r["security_id"] for r in durable["revisions"]}
    required = ["firm_unadjusted_ask", "ask_size_shares", "venue_and_session", "quote_event_utc",
                "quote_available_utc", "actual_quote_project_received_utc", "validity_or_cancel_ref", "quote_entitlement"]
    require(digest(raw) == response["response_sha256"] and covered == {
        (s, d) for s in SYMBOLS for d in ("2026-12-04", "2026-12-07")}
        and proof["valuation_basis"] == "split_normalized_daily_close"
        and identity == {"SHARADAR:198508", "SHARADAR:199233"}
        and durable["marks_only"] is True and digest(original) == digest(copied),
        "MARKS_AND_PROVIDER_SCOPE_DIFFERS")
    return {
        "metadata_first_received_at": received, "binding_first_registered_at": registered,
        "licensed_fields": fields, "covered_ticker_dates": sorted(covered), "real_offer_missing_fields": required,
        "provider_first_published_at": response["provider_first_published_at"],
        "native_basis": proof["valuation_basis"], "source_price_sha256": response["response_sha256"],
        "source_official_calendar_basis": load(PRICE.with_name("close_batch_authority.json"))["market_calendar"],
        "new_provider_queries": 0, "stored_raw_prices_in_output": False,
    }, (original, BATCH_PROOF, PRICE, PRICE.with_name("close_batch_authority.json"), raw, PRICING / "RECEIPT.json")


def score_check(commands):
    src = SEL / "selection.py"
    native = module("wave26_original_selection", src)
    contract, refs, sessions, all_batches, schedule = native.load_source()
    periods = sorted({period for _, period in all_batches})
    require(periods[0] == "201001" and periods[-1] == "202512" and
            all((f, t) not in all_batches and (f, t) not in schedule
                for f in FACTORS for t in ("202610", "202611", "202612")), "FROZEN_SCORE_COVERAGE_CHANGED")
    prod = load(native.POLICY)
    probe = HERE / "research_only_202611_policy_probe.json"
    write(probe, {**prod, "periods": [PERIOD]})
    cli(commands, [HERE / "audit_current.py", "_selection_probe"], ROOT, 2,
        "Original 02 with detached 2026-11 period request", "OUTSIDE_BOUND_VALIDATION_WINDOW")

    eligibility_ref = Path(contract["inputs"]["eligibility"]["path"])
    elig = pq.read_table(eligibility_ref, columns=["security_id"], filters=[
        ("score_month", "==", 202512), ("eligible", "==", True)]).to_pylist()
    ids = {r["security_id"] for r in elig}
    comparison = {}
    score_inputs = {src, native.POLICY, native.CONTRACT, native.EXPORT / "manifest.json",
                    native.EXPORT / "input_bindings.json", Path(refs["calendar"]["path"]), eligibility_ref,
                    Path(contract["inputs"]["scores"]["path"])}
    for factor in FACTORS:
        row = all_batches[factor, "202512"]
        meta = json.loads(native.checked_bytes(row["metadata"]))
        scores = native.receive_scores(row, meta, native.checked_bytes(meta["files"]["scores.csv"]), ids,
                                       native.instant(meta["signal_available_at"]))
        old_rank = {k: i for i, k in enumerate(native.ranked(scores, len(scores)), 1)}
        comparison[factor] = {"signal_available_at": meta["signal_available_at"],
                              "last_bound_batch_size": len(scores),
                              "last_bound_case_ranks": {k: old_rank.get(k) for k in ("SHARADAR:198508", "SHARADAR:199233")}}
        score_inputs.update((Path(row["metadata"]["path"]), Path(meta["files"]["scores.csv"]["path"])))

    stock_audit = OWNER / "clean/stocks.audit.json"
    stock = OWNER / "clean/stocks.parquet"
    meta = pq.ParquetFile(stock).metadata
    max_label = max(meta.row_group(i).column(1).statistics.max for i in range(meta.num_row_groups))
    require(max_label == load(stock_audit)["date_ranges"]["date"][1] == "2026-11-27",
            "HISTORICAL_STOCK_SNAPSHOT_METADATA_DIFFERS")
    require(stock.stat().st_size == load(stock_audit)["parquet_bytes"], "HISTORICAL_SNAPSHOT_SIZE_DIFFERS")
    # Footer-only: no bulk rescan, recomputation or claim that actual distribution was timely.
    months = [r for r in sessions if r[0].startswith("2026-11")]
    require(months[-1][0] == "2026-11-30", "XNAS_MONTH_END_DATE_MISMATCH")
    return {
        "frozen_score_scope": [periods[0], periods[-1]], "manifest_batches": len(all_batches),
        "native_history_policy_months": prod["periods"], "native_admitted_2026_score_counts": 0,
        "last_bound_reference_only": comparison,
        "nov_month_end_session_date": months[-1][0],
        "nov_schedule_analogy_score_cutoff_at": stamp(months[-1][2] + timedelta(seconds=1)),
        "existing_bulk_snapshot_max_trade_date": max_label,
        "snapshot_parquet_footer_rows": meta.num_rows,
        "current_decision_score": None, "current_02_root_target": None,
        "cutoff_note": "The last session clock is a rule reference only. No 2026 signal or licensed as-of monthly pool was produced.",
    }, score_inputs | {stock_audit}, sessions


def selection_probe():
    native = module("wave26_separate_period_check", SEL / "selection.py")
    native.POLICY = HERE / "research_only_202611_policy_probe.json"
    try:
        native.build_candidates()
    except native.Rejected as exc:
        print(json.dumps({"status": "REJECTED", "reason": str(exc)}))
        raise SystemExit(2) from exc
    raise RuntimeError("Original selected a 2026 period unexpectedly")


def run_01(public, capture, sessions, commands):
    publisher = module("wave26_original_01", HANDOFF)
    cutoff = public["recorded_at"]
    require(instant(cutoff) < datetime.now(timezone.utc), "RECORDED_PUBLIC_SOURCE_READBACK_IN_FUTURE")
    dates = [{"date": day, "open_at": stamp(start), "close_at": stamp(end)}
             for day, start, end in sessions if "2026-12-04" <= day <= "2026-12-10"]
    actual_text = {}
    source_refs = set()
    for name in ("wmt_listing", "wmt_results"):
        meta = capture[name]
        path = HERE / "public" / f"{name}.html"
        require(meta["status"] == 200 and digest(path) == meta["response_sha256"]
                and instant(meta["received_at"]) < instant(cutoff), "ACTUAL_PUBLIC_DOCUMENT_BINDING_CHANGED")
        actual_text[name] = path.read_text(encoding="utf-8")
        source_refs.add(path)
    require("931142103" in actual_text["wmt_listing"] and "2025" in actual_text["wmt_listing"]
            and "0.65" in actual_text["wmt_results"] and "0.62" in actual_text["wmt_results"],
            "WMT_OFFICIAL_SOURCE_BODY_DISAGREES")
    captured = {"MSFT": cutoff, "WMT": stamp(instant(capture["wmt_results"]["received_at"]))}
    decisions = {}
    for symbol in SYMBOLS:
        observed = public[symbol]
        instrument = f"SEC-CIK:{observed['issuer_cik']}:COMMON"
        listing_time = stamp(instant(capture["wmt_listing"]["received_at"])) if symbol == "WMT" else cutoff
        listing_url = observed["nasdaq_listing"] if symbol == "WMT" else observed["earnings_edgar"]
        # A public verification receipt proves local observation only at this call.
        def evidence(family, available, url, payload):
            return {"id": f"{symbol}-{family}-OBSERVED", "data": {
                "document_id": family, "revision": 1, "instrument_id": instrument,
                "published_at": None, "available_at": available, "ingested_at": available, "effective_at": available,
                "source": {"url": url, "clock_basis": "current_verified_local_read"}, "payload": payload,
            }}

        listing = evidence("LISTING", listing_time, listing_url, {
            "symbol": symbol, "issuer_cik": observed["issuer_cik"], "exchange_mic": "XNAS", "asset_class": "common_stock",
            "eligibility_case_from": dates[0]["date"], "eligibility_case_through": dates[-1]["date"],
        })
        notice = evidence("RECENT_OFFICIAL_ISSUER_EVENT", captured[symbol], observed["announcement"],
                          {k: observed[k] for k in observed if k in ("recent_event", "issuer_date", "dividend_usd",
                                                                  "GAAP_EPS_USD", "adjusted_EPS_USD")})
        packet = {"schema": "v12-research-evidence-input/1", "purpose": publisher.SCOPE,
                  "instrument_id": instrument, "sessions": dates, "versions": [listing, notice], "captured_at": cutoff}
        packet["input_sha256"] = publisher.digest(packet)
        input_file = HERE / f"{symbol}_evidence_probe.json"
        write(input_file, packet)
        before = stamp(instant(cutoff) - timedelta(microseconds=1))
        if symbol == "MSFT":
            hidden = cli(commands, [HANDOFF, "publish", input_file, "--expected-sha256", packet["input_sha256"],
                                   "--as-of", before, "--usage", "replay"], ROOT, 0, "MSFT before recorded observation")
            require(hidden["evidence"] == {}, "PUBLIC_OBSERVATION_BACKDATED")
        snapshot = cli(commands, [HANDOFF, "publish", input_file, "--expected-sha256", packet["input_sha256"],
                                  "--as-of", cutoff, "--usage", "replay"], ROOT, 0, f"{symbol} native 05 public evidence read")
        require(set(snapshot["evidence"]) == {"LISTING", "RECENT_OFFICIAL_ISSUER_EVENT"}, "CURRENT_PUBLIC_EVIDENCE_NOT_VISIBLE")
        snapshot_file = HERE / f"{symbol}_native_05_snapshot.json"
        write(snapshot_file, snapshot)
        native_cards = []
        for mode in ("value", "short_term"):
            judged = cli(commands, [HANDOFF, "judge", snapshot_file, "--expected-sha256", snapshot["snapshot_sha256"],
                                    "--path", mode], ROOT, 0, f"{symbol} original 01 {mode} policy")
            raw = judged["card"]
            require(raw["decision"] == "insufficient_evidence"
                    and raw["reason_codes"] == ["HISTORICAL_LISTING_NOT_ESTABLISHED"]
                    and raw["exchange_mic"] == "XNAS" and not raw["execution_eligible"] and raw["buy_price_cap"] is None,
                    "ORIGINAL_01_FIXED_POLICY_CHANGED")
            path = HERE / f"{symbol}_{mode}_native_01_card.json"
            write(path, judged)
            cli(commands, [SEL / "selection.py", "--judgment-card", path,
                           "--admission-id", "wave26-current-readonly-undeclared"], ROOT, 2,
                f"{symbol} original 02 {mode} intake", "ANNOTATION_OR_UNQUALIFIED_CARD")
            native_cards.append({"path": mode, "card_id": raw["card_id"], "native_01_reasons": raw["reason_codes"],
                                 "native_02_admission": "ANNOTATION_OR_UNQUALIFIED_CARD"})
        decisions[symbol] = {"recorded_public_observation_at": captured[symbol], "probe_computed_at": cutoff,
                             "initial_project_historical_dispatch_or_receipt": None,
                             "observed_native_01_fixed_scope": "Macy's XNYS real-evidence policy",
                             "native_cards": native_cards, "eligible_firm_quote": None, "native_current_score": None}
    return decisions, source_refs


def main():
    public_path, capture_path = HERE / "public_readback.json", HERE / "public_capture.json"
    public, capture = load(public_path), load(capture_path)
    commands = []
    quote, quote_refs = source_receipt_check(commands)
    scores, score_refs, sessions = score_check(commands)
    with MASTER.open(encoding="utf-8", newline="") as file:
        security_master = {r["security_id"]: r for r in csv.DictReader(file) if r["ticker"] in SYMBOLS}
    require(len(security_master) == 2, "PERMANENT_ID_COUNT_CHANGED")
    for symbol in SYMBOLS:
        item = public[symbol]
        actual = security_master[item["security_id"]]
        require(actual["ticker"] == symbol and actual["current_company_cik_candidate"] == item["issuer_cik"]
                and item["cusip"] in actual["cusips"].split(), "PUBLIC_AND_LICENSED_SECURITY_IDENTITY_MISMATCH")
    decisions, public_refs = run_01(public, capture, sessions, commands)
    gate = module("wave26_original_02_judgment", SEL / "judgment_target.py")
    require(not gate.HISTORICAL_ADMISSIONS, "ADMISSION_REGISTRY_CHANGED_REQUIRES_CONTROLLER_READBACK")
    references = set(quote_refs) | score_refs | public_refs | {
        public_path, capture_path, MASTER, HANDOFF, SEL / "judgment_target.py", OWNER / "DATA_HANDOFF.md",
    }
    write(HERE / "verification.json", {
        "status": "NO_COMPLETE_CURRENT_01_TO_02_CHAIN",
        "public_notice_metadata": public, "same_security_probes": decisions, "actual_05_local_licensed_quotes": quote,
        "native_02_score_proof": scores, "runs": commands,
        "quote_gate_scope": "executable_offer / unadjusted_per_share / existing_local_historical_analysis",
        "new_quote_service_requests": 0, "real_qualified_cards": 0, "new_02_analysis_targets": 0, "orders": 0,
        "minimum_dependencies": [
            "Approved 05 actual US-stock quote source giving a firm unadjusted offer, price, offer size, venue/session, event, availability and actual project receipt, and validity or cancellation.",
            "An approved current XNAS 01 policy and versioned receipt for the same security/account, effective analysis permission, limit, eligibility, funds and positions.",
            "A newly approved prospective 02 schedule and score input binding on the original rules. Full aligned monthly cohort, price/fundamental vintage, point-in-time eligibility, factor clock and byte-bound output. Do not reopen the frozen 2010–2025 contract or assign today's receipt to 2021 or 2026-11-30.",
        ],
        "source_pins": [{"path": str(p), "sha256": digest(p)} for p in sorted(references)],
    })
    print(f"PASS: {len(commands)} actual native invocations; two recent official notices; four licensed EOD rows.")
    print("PASS: four current 01 policy refusals, four 02 candidate refusals and OUTSIDE_BOUND_VALIDATION_WINDOW.")
    print("Qualified current chain, new targets and orders: 0.")


if __name__ == "__main__":
    if sys.argv[1:] == ["_selection_probe"]:
        selection_probe()
    else:
        require(not sys.argv[1:], "UNSUPPORTED_ARGUMENT")
        main()

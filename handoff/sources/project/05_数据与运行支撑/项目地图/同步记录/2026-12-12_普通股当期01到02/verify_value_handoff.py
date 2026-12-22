"""Check two real current equity research cards and score intake without making a 03 target."""

import csv
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from hashlib import sha256
from importlib import util
from io import StringIO
import json
from pathlib import Path
import sys

import pandas as pd


HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[3]
PORTAL = (PROJECT / "Investment_OS_2.0").resolve()
MAP = HERE.parents[1]
AREA = PROJECT / "因子研究与量化选股"
TRIAL = MAP / "V1.2并行分派"
CHECKED = TRIAL / "portal/next_close_licensed_intake_candidate/2026-12-12_当期01估值/RESULT.json"
AUTHORITY_STATE = HERE / "05_isolated_state"
WMT_IEX = HERE.parent / "2026-12-10_V1.2_首轮普通股模拟预检/alpaca_iex_live_wmt.json"
UNIVERSE = {"MSFT": "SHARADAR:198508", "WMT": "SHARADAR:199233"}
FACTOR_MONTH = "202612"
FACTOR_VERSION = "Mom12m-Sharadar-native-kernel-bounded-review-v1"
SCOPE = "ordinary_stock_current_research_review_only"


sys.path[:0] = [str(PORTAL), str(AREA / "研究框架"), str(TRIAL / "selection")]
from domains.data_support import close_batches
from domains.opportunities import managed_open_evidence
from domains.user_config import managed_open_sources
from performance import document, instant, require
from sharadar_adapter import mom12m
import judgment_target
import selection


def now():
    return datetime.now(timezone.utc).isoformat()


def ref(path):
    raw = path.read_bytes()
    return {"path": str(path.relative_to(PROJECT)), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def read(path):
    return json.loads(path.read_bytes())


def output(path, value):
    raw = json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False) + "\n"
    path.write_text(raw, encoding="utf-8")
    path.chmod(0o600)


def archived_file(reference):
    path = Path(reference["path"]).resolve()
    require(path.is_relative_to(PROJECT) and ref(path)["sha256"] == reference["sha256"], "SOURCE_HASH_MISMATCH")
    return path


def verified_close():
    checked = read(CHECKED)
    require(checked["status"] == "PRIVATE_NATIVE_05_INSPECT_PASSED" and not checked["authority_published"],
            "05_PRIVATE_SOURCE_NOT_INSPECTED")
    module = archived_file(checked["module_proposal"])
    archived_file(checked["authority_proposal"])
    spec = util.spec_from_file_location("domains.data_support._private_current_value", module)
    close = util.module_from_spec(spec)
    spec.loader.exec_module(close)
    batch_id = checked["batch_id"]
    proof = close.source_payload(batch_id, now())
    require(proof == checked["native_original_proof"], "05_PRIVATE_PROOF_CHANGED")
    AUTHORITY_STATE.mkdir(mode=0o700, exist_ok=True)
    saved = close.register(AUTHORITY_STATE, proof, False)
    early = (instant(saved["registered_at"]) - timedelta(microseconds=1)).isoformat()
    try:
        close.read(AUTHORITY_STATE, early, False, batch=batch_id)
    except ValueError as error:
        require(str(error) == "CLOSE_BATCH_NOT_VISIBLE", "05_EARLY_READ_WRONG_RESULT")
    else:
        raise ValueError("05_MARK_VISIBLE_BEFORE_REGISTRATION")
    marks = close.valuation_marks(AUTHORITY_STATE, day=checked["session"], as_of=saved["registered_at"])
    require(set(marks["marks"]) == set(UNIVERSE.values()), "05_SMALL_POOL_COVERAGE_INVALID")
    return saved, marks


def sec_facts(symbol):
    folder = HERE / f"sec_{symbol}"
    report = read(folder / "RECEIPT.json")
    require(report["symbol"] == symbol and report["scope"] == "research_only" and not report["received_after_cutoff"],
            "01_SEC_SCOPE_OR_TIMING_INVALID")
    for name, source in report["sources"].items():
        artifact = ref(folder / f"{name}.json")
        require(artifact["sha256"] == source["sha256"] and artifact["bytes"] == source["bytes"],
                "01_SEC_SOURCE_HASH_MISMATCH")
    cash = report["annual_cash_flow"]
    latest = report["statements"][0]
    require(cash["status"] == "complete" and cash["known_at_cutoff"], "01_ANNUAL_CASH_FLOW_INCOMPLETE")
    facts = read(folder / "companyfacts.json")["facts"]
    shares = facts["dei"]["EntityCommonStockSharesOutstanding"]["units"]["shares"]
    same_filing = [item for item in shares if item["accn"] == latest["accession"] and item["val"] > 0]
    require(len(same_filing) == 1 and instant(latest["sec_accepted_at"]) <= instant(report["local_received_at"]),
            "01_COMMON_SHARES_NOT_BOUND_TO_CURRENT_FILING")
    return report, cash, latest, same_filing[0]


def observed_wmt_quote():
    if not WMT_IEX.is_file():
        return {"status": "IEX_WMT_OBSERVATION_PENDING"}
    receipt = read(WMT_IEX)
    if receipt.get("status") != "verified_fresh_iex_quote":
        return {"status": "IEX_WMT_OBSERVATION_FAILED", "source_status": receipt.get("status"), "ref": ref(WMT_IEX)}
    quote = receipt["quote"]
    require(receipt["feed"] == "iex" and receipt["symbol"] == quote["symbol"] == "WMT"
            and receipt["connected"] is receipt["authenticated"] is receipt["subscribed"] is True
            and quote["exchange"] == "V" and 0 < quote["bid_price"] <= quote["ask_price"]
            and quote["ask_size_round_lots"] > 0 and quote["bid_size_round_lots"] > 0
            and instant(receipt["started_at_utc"]) <= instant(quote["market_time"]) <= instant(quote["received_at_utc"])
            <= instant(receipt["finished_at_utc"]) <= instant(now()), "01_IEX_WMT_OBSERVATION_BINDING_INVALID")
    return {"status": "IEX_WMT_OBSERVATION_RECORDED", "quote": quote, "ref": ref(WMT_IEX),
            "listing_mic": "XNAS", "quotation_venue": "IEX", "allowed_for_formal_native_opening": False}


def review_card(symbol, marks, decision, quote_observation):
    security = UNIVERSE[symbol]
    sec, cash, filing, shares = sec_facts(symbol)
    mark = marks["provenance"][security]
    require(max(instant(sec["local_received_at"]), instant(mark["registered_at"])) <= instant(decision),
            "01_SOURCE_RECEIVED_AFTER_DECISION")
    fcf = Decimal(cash["operating_cash_less_ppe_usd"])
    close = Decimal(marks["marks"][security])
    market_cap = close * Decimal(shares["val"])
    yield_pct = (100 * fcf / market_cap).quantize(Decimal("0.01"))
    quote_gap = ("IEX_OBSERVATION_NOT_BOUND_TO_FORMAL_CURRENT_DECISION"
                 if quote_observation.get("status") == "IEX_WMT_OBSERVATION_RECORDED"
                 else "CURRENT_EXECUTABLE_SAME_SECURITY_QUOTE_NOT_RECEIVED")
    data = {"publisher": "01", "purpose": SCOPE, "security_id": security, "symbol": symbol,
            "path": "value", "decision": "insufficient_evidence", "decision_at": decision,
            "analysis_eligible": False, "execution_eligible": False, "order_authorization": False,
            "supporting_evidence": {"annual_sec_filing": cash["filing"], "latest_sec_filing": filing,
                                    "annual_operating_cash_less_ppe_usd": str(fcf),
                                    "shares_in_latest_filing": shares["val"], "shares_measured_on": shares["end"],
                                    "prior_close_usd": str(close), "prior_close": mark,
                                    "fcf_yield_pct_observation": str(yield_pct),
                                    "sec_verified_receipt": ref(HERE / f"sec_{symbol}" / "RECEIPT.json")},
            "counter_evidence": ["annual cash flow and common shares come from different reporting dates",
                                 "the observed cash-flow yield is not a forward valuation or a price limit"],
            "buy_price_cap": None, "valid_until": None,
            "iex_research_observation": quote_observation,
            "reason_codes": [quote_gap,
                             "NATIVE_CURRENT_RESEARCH_POLICY_AND_PRICE_CAP_NOT_APPROVED"]}
    return {"card_id": document(data)[1], **data}


def scoped_scores(decision):
    folder = HERE / "licensed_mom12m"
    src = read(folder / "RECEIPT.json")
    authorized = folder / "private_input.csv"
    require(src["status"] == "RECEIVED_SCOPED_PRICES" and ref(authorized)["sha256"] == src["response_sha256"]
            and instant(src["response_received_at"]) <= instant(decision), "02_PRICE_RECEIPT_LATE_OR_CHANGED")
    calendar_path = AREA / "研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz"
    calendar = pd.read_csv(calendar_path, dtype=str).rename(columns={"close": "close_at"})
    prices = pd.read_csv(authorized, dtype=str)
    require(set(prices.ticker) == set(UNIVERSE) and len(prices) == src["rows"]
            and all(prices.date <= prices.lastupdated)
            and all(prices.lastupdated <= instant(src["response_received_at"]).date().isoformat()),
            "02_PRICE_RANGE_OR_REVISION_INVALID")
    results = {}
    for symbol, security in UNIVERSE.items():
        series = prices.loc[prices.ticker.eq(symbol)]
        result = mom12m(series, decision, FACTOR_MONTH, calendar)
        require(result["status"] == "computed_engineering" and len(result["input_dates"]) == 12,
                f"02_MOM12M_ENDPOINTS_MISSING_{symbol}")
        start, end = result["input_dates"][0], result["input_dates"][-1]
        closes = series.set_index("date").closeadj
        comparison = Decimal(closes[end]) / Decimal(closes[start]) - 1
        require(abs(Decimal(str(result["raw_value"])) - comparison) <= Decimal("0.000000000001"),
                "02_MOM12M_INDEPENDENT_RATIO_MISMATCH")
        results[security] = {"symbol": symbol, "calculated_score_raw": str(comparison), **result}
    ready = now()
    metadata = {"period_id": FACTOR_MONTH, "factor_id": "Mom12m", "definition_version": FACTOR_VERSION,
                "signal_available_at": ready, "batch_status": "COMPLETE_NONEMPTY", "complete_batch": True,
                "eligible_denominator": len(UNIVERSE), "eligible_without_valid_score": 0, "rows": len(results),
                "scope": SCOPE, "raw_capture_sha256": src["response_sha256"], "calendar_sha256": ref(calendar_path)["sha256"]}
    metadata["batch_id"] = document(metadata)[1]
    entry = {**{k: metadata[k] for k in ("batch_id", "rows", "period_id", "factor_id", "definition_version")},
             "status": metadata["batch_status"]}
    csv_out = StringIO()
    writer = csv.DictWriter(csv_out, fieldnames=selection.SCORE_COLUMNS)
    writer.writeheader()
    for security, value in results.items():
        writer.writerow({**{k: metadata[k] for k in ("period_id", "factor_id", "definition_version", "signal_available_at")},
                         "security_id": security, "score": value["calculated_score_raw"]})
    raw = csv_out.getvalue().encode()
    checked = selection.receive_scores(entry, metadata, raw, set(UNIVERSE.values()), selection.instant(now()),
                                       historical_percentile=False)
    try:
        selection.receive_scores(entry, metadata, raw, set(UNIVERSE.values()),
                                 selection.instant(ready) - timedelta(microseconds=1), historical_percentile=False)
    except selection.Rejected as error:
        require(str(error) == "FUTURE_SCORE", "02_SCORE_EARLY_RECEIPT_WRONG_RESULT")
    else:
        raise ValueError("02_ACCEPTED_SCORE_BEFORE_AVAILABLE")
    return {"status": "NATIVE_02_SCORE_RECEIVER_ACCEPTED", "metadata": metadata, "ranked": selection.ranked(checked, len(checked)),
            "scores": results, "raw_score_receipt_sha256": sha256(raw).hexdigest(), "earlier_gate": "FUTURE_SCORE"}


def main():
    registered, marks = verified_close()
    quote_observation = observed_wmt_quote()
    decision = now()
    cards = {symbol: review_card(symbol, marks, decision, quote_observation if symbol == "WMT" else {})
             for symbol in UNIVERSE}
    scores = scoped_scores(decision)
    rejections = {}
    for symbol, card in cards.items():
        try:
            judgment_target.verify_card(card)
        except ValueError as error:
            require(str(error) == "ANNOTATION_OR_UNQUALIFIED_CARD", "02_CARD_REJECTION_WRONG_RESULT")
            rejections[symbol] = str(error)
        else:
            raise ValueError("02_ACCEPTED_UNAPPROVED_RESEARCH_CARD")
    try:
        managed_open_sources.run_approval(managed_open_sources.managed_opening.LOCAL_STATE,
                                          scores["metadata"]["batch_id"])
    except ValueError as error:
        require(str(error) == "OPEN_INPUT_NO_APPROVED_CURRENT_RUN", "02_NATIVE_OPEN_GATE_WRONG_RESULT")
        publication = str(error)
    else:
        raise ValueError("02_SCOPE_ESCALATED_TO_APPROVED_MANAGED_RUN")
    display = managed_open_evidence.audit_current()
    result = {"scope": SCOPE, "status": "REAL_DATA_AND_BOUND_SCORE_ACCEPTED_FORMAL_CARDS_PENDING", "as_of": now(),
              "05": {"registration_scope": "isolated_local_research_copy", "batch_id": registered["proof"]["batch_id"],
                     "registered_at": registered["registered_at"], "revisions": registered["revisions"],
                     "read_before_registration": "CLOSE_BATCH_NOT_VISIBLE"},
              "01": cards, "02": {**scores, "formal_cards": rejections, "native_target_publication": publication},
              "production_cards_eligible": display["execution_eligible_display_rows"], "targets_for_03": 0,
              "incremental_cost_usd": 0, "actual_orders": 0}
    output(HERE / "VALUE_HANDOFF_RESULT.json", result)
    require(read(HERE / "VALUE_HANDOFF_RESULT.json") == result, "VALUE_HANDOFF_READBACK_FAILED")
    print(result["status"], scores["ranked"], rejections, publication)


if __name__ == "__main__":
    main()

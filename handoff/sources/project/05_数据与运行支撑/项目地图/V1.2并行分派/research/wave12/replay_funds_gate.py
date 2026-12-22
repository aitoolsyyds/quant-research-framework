"""Show when research/public sample data may be used, keeping 01 production constraints unfilled."""
from datetime import datetime, timedelta
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
import sys
from zipfile import ZipFile

from inspect_opening import NSEC, stamp


HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from real_handoff import SEC, p1


def read(name):
    return json.loads((HERE / name).read_text())


def second_boundary(value):
    when = datetime.fromisoformat(value)
    p1.require(not when.microsecond, "FULL_SECOND_REQUIRED")
    return int(when.timestamp()) * NSEC


def under_gate(name, source, cutoff, ingest, usage):
    row = {"id": name, "data": {
        "document_id": name, "revision": 1, "published_at": source.get("published_at", source["first_historical_read_at"]),
        "available_at": source["first_historical_read_at"], "effective_at": source["first_historical_read_at"],
        "ingested_at": ingest,
    }}
    try:
        return p1.evidence_at([row], cutoff, usage)
    except p1.Rejection as error:
        if str(error) == "EVIDENCE_UNAVAILABLE":
            return None
        raise


def run():
    src = read("research_evidence.json")
    opening = read("opening_capture.json")
    ingest = src["recorded_locally_at"]
    security, preview, release = (src[k] for k in ("security", "preview", "release"))
    with ZipFile(SEC / "submissions.zip") as archive:
        local = archive.read("CIK0001585521.json")
    local_record = json.loads(local)
    filings = local_record["filings"]["recent"]
    index = filings["accessionNumber"].index("0001585521-23-000191")

    checks = []

    def check(ok, message):
        p1.require(ok, message)
        checks.append(message)

    check(opening["status"] == "PASS_NATIVE_OPENING_CAPTURE_RESEARCH_ONLY"
          and opening["integrity"] == read("pcap_capture.json")["sha256"]
          and opening["mold_gaps"] == 0, "open capture is derived from the bound public sample")
    check(sha256(local).hexdigest() == security["sec_submission_member_sha256"]
          and (local_record["cik"], filings["form"][index], filings["primaryDocument"][index]) ==
          ("0001585521", "8-K", "zm-20230821.htm")
          and datetime.fromisoformat(filings["acceptanceDateTime"][index]) ==
          datetime.fromisoformat(security["sec_accepted_at"]), "SEC archive independently confirms the 8-K clock")
    market = src["market"]
    match = opening["zm_opening_cross"]
    check((match["symbol"], match["venue_mic"]) == (security["symbol"], security["listing_mic"])
          and match["cross_type"] == "O" and match["message_type"] == "Q",
          "native opening event matches the contemporaneous listed share class")
    check(match["price_usd"] == "67.1800" and match["matched_shares"] == 133936
          and match["match_number"] == 267689, "native opening price, shares and match number")
    check(second_boundary(preview["first_historical_read_at"]) < second_boundary(release["published_at"])
          < second_boundary(security["first_historical_read_at"])
          < second_boundary(market["market_on_open_submit_cutoff"]), "published research was available before opening order cutoff")
    cutoff = market["market_on_open_submit_cutoff"]
    check([under_gate(name, data, cutoff, ingest, "historical_research")
           for name, data in (("preview", preview), ("release", release), ("listing", security))]
          == ["preview", "release", "listing"], "all research sources pass the 05→01 public history gate")
    check(under_gate("release", release, "2023-08-21T20:05:59.999999Z", ingest, "historical_research") is None
          and under_gate("release", release, "2023-08-21T20:06:00Z", ingest, "historical_research") == "release",
          "the issuer payload is visible only at the end of the displayed minute")
    prior = (datetime.fromisoformat(ingest) - timedelta(microseconds=1)).isoformat().replace("+00:00", "Z")
    check(under_gate("release", release, cutoff, ingest, "replay") is None
          and under_gate("release", release, prior, ingest, "replay") is None
          and under_gate("release", release, ingest, ingest, "replay") == "release",
          "strict project read remains absent until the actual local source freeze")

    receipt = match["vendor_receive_unix_ns"]

    def received_reference(at_ns):
        if at_ns < receipt:
            return None
        return match["price_usd"]

    cutoffs = {
        "moo_cutoff": second_boundary(cutoff),
        "loo_cutoff": second_boundary(market["limit_on_open_submit_cutoff"]),
        "scheduled_open": second_boundary(market["regular_open_at"]),
        "exchange_event": match["exchange_event_unix_ns"],
        "vendor_receive_before_1ns": receipt - 1,
        "vendor_receive": receipt,
    }
    observations = {key: dict(at=stamp(at), opening_reference_usd=received_reference(at))
                    for key, at in cutoffs.items()}
    check([row["opening_reference_usd"] for row in observations.values()] == [None]*5 + ["67.1800"],
          "exact integer nanoseconds prevent leakage through the vendor receive boundary")
    check(receipt-match["exchange_event_unix_ns"] == match["event_to_vendor_ns"] == 206002,
          "PCAP receive time is 206002 ns after the exchange event")
    check(opening["historical_project_receive_at"] is None and market["production_license_evidence"] is None
          and opening["full_day_bust_status"] is None, "unknown receipt, license and full-day corrections stay unknown")

    eps = Decimal(release["quarterly_diluted_non_gaap_eps_usd"])
    expectation = Decimal(preview["expected_adjusted_eps_usd"])
    check(eps-expectation == Decimal("0.29"), "non-GAAP diluted EPS and source-specific preview differ by 0.29")
    return {
        "status": "PASS_RESEARCH_REPLAY_PRODUCTION_NOT_ADMITTED",
        "case": src["case"], "recorded_locally_at": ingest, "research_monitoring_ends_at": src["research_monitoring_ends_at"],
        "decision": "historical_research_only", "security": security,
        "eps_usd": {"preview": str(expectation), "actual": str(eps), "difference": str(eps-expectation)},
        "counter_evidence": {
            "online_revenue_yoy_pct": release["online_revenue_yoy_pct"],
            "gaap_operating_margin_pct": release["gaap_operating_margin_pct"],
            "adjusted_operating_margin_pct": release["adjusted_operating_margin_pct"],
        },
        "observations": observations, "native_event": match,
        "isolated_funds_context": {
            "price_found_at": match["vendor_receive_utc"],
            "gross_usd_for_one_share_reference": str(Decimal(match["price_usd"]).quantize(Decimal(".01"))),
            "same_cross_pretrade_price_known": False,
            "owner_budget_policy_version": None, "available_cash_at_decision": None,
            "costs": None, "trade_eligibility": None, "production_executable_price": None,
            "execution_target": None, "order_or_fill": None,
        },
        "checks": checks, "checks_passed": len(checks),
    }


if __name__ == "__main__":
    print(json.dumps(run(), indent=2, ensure_ascii=False))

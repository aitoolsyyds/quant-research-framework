"""Isolated 02 prospective intake. Production authority has no approved entries."""
from argparse import ArgumentParser
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path
from types import MappingProxyType

import pandas as pd

from coverage import HERE, native_module, require


SCHEMA = "V1.2.02.prospective_stock_pair_intake.v1"
RESEARCH = "isolated_prospective_stock_research_only"
CONTROL = "isolated_synthetic_control_only"
# Controller-owned trust boundary. No CLI-provided path or digest may add an entry.
PROSPECTIVE_AUTHORIZATIONS = MappingProxyType({})
VERSIONS = {
    "Mom12m": "Sharadar_Mom12m_closeadj_complete11_v1",
    "AssetGrowth": "Sharadar_AssetGrowth_ARY_consecutiveFY_scoped_v1",
}
ROLES = {"eligibility", "quotes", "annual_assets", "producer_receipt"}
PRICE_STATES = {"OBSERVED", "VERIFIED_NO_OBSERVATION"}


def clock(value):
    require(isinstance(value, str) and "T" in value, "UTC_CLOCK_REQUIRED")
    parsed = datetime.fromisoformat(value)
    require(parsed.utcoffset() == timedelta(0), "UTC_CLOCK_REQUIRED")
    return parsed


def opened(root, binding):
    path = (root / binding["path"]).resolve()
    require(path.is_relative_to(root.resolve()), "SOURCE_OUTSIDE_WAVE")
    raw = path.read_bytes()
    require(sha256(raw).hexdigest() == binding["sha256"], "SOURCE_SHA_MISMATCH")
    return raw


def shape_month(sessions, period):
    months = {pd.Period(day, freq="M"): (day, close) for day, _, close in sessions}
    month = pd.Period(period, freq="M")
    require(str(month.strftime("%Y%m")) == period, "INVALID_SCORE_MONTH")
    day, close = months[month]
    dates = [months[m][0] for m in pd.period_range(month - 12, month - 1, freq="M")]
    return day, close, dates


def bound_ids(population, month, end, cutoff, native):
    require(population["period"] == month and population["session_date"] == end
            and clock(population["eligibility_as_of"]) == cutoff and population["batch_complete"] is True,
            "MISSING_OR_WRONG_ELIGIBILITY_SNAPSHOT")
    securities = population["securities"]
    ids = {r["security_id"] for r in securities}
    require(bool(ids) and len(ids) == len(securities) and all(native.SECURITY_ID.fullmatch(i) for i in ids),
            "ELIGIBILITY_IDS_DUPLICATE_OR_INVALID")
    require(all(r["eligible"] is True and r["listing_mic"] == "XNAS" and r["identity_class"] == "common_stock"
                and r["eligibility_trace"] for r in securities), "STOCK_COHORT_CONTAINS_UNQUALIFIED_MEMBER")
    return ids


def indexed_quotes(quote_index, ids, end, factor_dates):
    dates = {*factor_dates, end}
    require(set(quote_index["covered_session_dates"]) == dates
            and len(quote_index["covered_session_dates"]) == len(dates), "MISSING_REQUIRED_PRICE_SESSION")
    rows = {}
    for row in quote_index["rows"]:
        key = row["trade_date"], row["security_id"]
        require(key not in rows and key[0] in dates and key[1] in ids, "BAD_OR_DUPLICATE_PRICE_KEY")
        require(row["state"] in PRICE_STATES and bool(row["evidence_ref"]), "PRICE_STATE_OR_PROOF_MISSING")
        rows[key] = row["state"]
    require(rows.keys() == {(d, s) for d in dates for s in ids}, "PRICE_COVERAGE_MISSING_MEMBER_DATE")
    # The current observation date is inventoried, but participates in neither
    # 12-1 raw return nor eligibility selection by quote presence.
    return {s for s in ids if all(rows[d, s] == "OBSERVED" for d in factor_dates)}


def indexed_annual(annual, ids, cohort_clock):
    require(annual["dimension"] == "ARY" and clock(annual["point_in_time_coverage_through"]) == cohort_clock,
            "MISSING_ARY_VINTAGE_COVERAGE")
    records, qualified = set(), set()
    for row in annual["rows"]:
        key = row["security_id"]
        require(key in ids and key not in records and bool(row["evidence_ref"]), "BAD_ARY_COVERAGE_KEY")
        records.add(key)
        if row["state"] == "VERIFIED_EXCLUDED":
            require(bool(row["reason"]), "ARY_EXCLUSION_REASON_MISSING")
            continue
        require(row["state"] == "VERIFIED_PAIR" and row["same_native_class"] is True and row["currency"],
                "INVALID_ARY_PAIR_DISPOSITION")
        prior, current = row["fiscal_years"]
        before, after = map(date.fromisoformat, row["report_end_dates"])
        require(current == prior + 1 and 350 <= (after - before).days <= 380
                and len(row["filing_available_at"]) == 2
                and all(clock(t) <= cohort_clock for t in row["filing_available_at"]), "ARY_YEAR_OR_PIT_MISMATCH")
        qualified.add(key)
    require(records == ids, "ARY_COVERAGE_MISSING_MEMBER")
    return qualified


def attach_sources(root, packet, requested, old_clock):
    sources = packet["sources"]
    require(sources.keys() == ROLES, "REQUIRED_SOURCE_RECEIPT_MISSING")
    origin, checked = {}, {}
    for role in sources:
        source = sources[role]
        checked[role] = json.loads(opened(root, source["receipt_ref"]))
        receipt = checked[role]
        require(receipt["source_role"] == role and receipt["period"] == packet["period"]
                and receipt["scope"] == packet["scope"] and receipt["receipt_id"],
                "SOURCE_RECEIPT_SCOPE_MISMATCH")
        actual = clock(receipt["received_at"])
        require(clock(receipt["published_at"]) <= actual, "SOURCE_RECEIPT_CLOCK_ORDER_INVALID")
        # A caller's declared clock is checked against the independently pinned
        # receipt. Receipt timestamps are never taken from the result CSV.
        require(actual == clock(source["claimed_project_received_at"]), "CLAIMED_RECEIPT_CLOCK_DIFFERS")
        require(actual <= requested, "SOURCE_RECEIVED_AFTER_REQUESTED_DECISION")
        if role != "producer_receipt":
            origin[role] = json.loads(opened(root, source["data_ref"]))
            require(receipt["bound_artifact_sha256"] == source["data_ref"]["sha256"], "SOURCE_RECEIPT_HASH_MISMATCH")
            require(clock(receipt["covered_through"]) == old_clock, "SOURCE_COVERED_THROUGH_WRONG_CUTOFF")
            require(old_clock <= clock(receipt["published_at"]), "SOURCE_ATTESTED_COMPLETE_BEFORE_MONTH_END")
        else:
            require(receipt["batch_refs"] == packet["factors"], "PRODUCER_RECEIPT_BATCH_HASH_DIFFERS")
    return origin, checked


def acceptance(root, binding, requested_cutoff, *, control=False):
    """Validate an independently trusted package. Direct test-only injection has no CLI entry."""
    packet = json.loads(opened(root, binding))
    requested = clock(requested_cutoff)
    require(requested <= datetime.now(timezone.utc), "PROSPECTIVE_READTIME_IN_FUTURE")
    native = native_module()
    _, _, sessions, historical, _ = native.load_source()
    period = packet["period"]
    require(packet["schema"] == SCHEMA and packet["scope"] == (CONTROL if control else RESEARCH)
            and packet["order_authorization"] is False, "PROSPECTIVE_SCOPE_MISMATCH")
    require(period > max(m for _, m in historical), "PROSPECTIVE_CANNOT_REPLACE_FROZEN_PERIOD")
    require(set(packet["factors"]) == VERSIONS.keys(), "REQUIRED_FACTOR_BATCH_MISSING")
    end, cohort_clock, dates = shape_month(sessions, period)
    require(clock(packet["membership_cutoff_at"]) == cohort_clock, "WRONG_MONTH_END_COHORT_CUTOFF")
    require(clock(packet["decision_at"]) == requested and requested > cohort_clock, "PROSPECTIVE_DECISION_CLOCK_MISMATCH")
    source, verified = attach_sources(root, packet, requested, cohort_clock)
    ids = bound_ids(source["eligibility"], period, end, cohort_clock, native)
    expected_score_keys = {
        "Mom12m": indexed_quotes(source["quotes"], ids, end, dates),
        "AssetGrowth": indexed_annual(source["annual_assets"], ids, cohort_clock),
    }
    producer = verified["producer_receipt"]
    prior_received = max(clock(verified[k]["received_at"]) for k in ROLES - {"producer_receipt"})
    generated = clock(producer["published_at"])
    accepted_clock = clock(producer["received_at"])
    require(cohort_clock <= prior_received <= generated <= accepted_clock <= requested, "SCORE_BATCH_LATE_OR_BACKDATED")
    result = {}
    for factor, version in VERSIONS.items():
        pair = packet["factors"][factor]
        metadata = json.loads(opened(root, pair["metadata_ref"]))
        values = opened(root, pair["scores_ref"])
        require(metadata["factor_id"] == factor and metadata["period_id"] == period
                and metadata["definition_version"] == version and metadata["batch_id"].startswith("prospective:"),
                "FACTOR_ID_VERSION_OR_SCOPE_MISMATCH")
        require(clock(metadata["signal_available_at"]) == accepted_clock, "SCORE_SIGNAL_BACKDATED_OR_FALSE_CLOCK")
        data = native.receive_scores(pair["entry"], metadata, values, ids, requested)
        require(data.keys() == expected_score_keys[factor], "SCORE_KEYS_DIFFER_FROM_FULL_COHORT_DISPOSITIONS")
        result[factor] = {"batch_id": metadata["batch_id"], "eligible_denominator": len(ids),
                          "valid_score_count": len(data), "scores_sha256": pair["scores_ref"]["sha256"]}
    return {"status": "CONTROL_SCORE_PAIR_READBACK" if control else "PROSPECTIVE_RESEARCH_SCORE_PAIR_RECEIVED",
            "period": period, "decision_at": requested_cutoff, "membership_cutoff_at": packet["membership_cutoff_at"],
            "factors": result, "analysis_target": None, "order_authorization": False}


def main():
    cli = ArgumentParser(description=__doc__)
    cli.add_argument("--admission-id", required=True)
    cli.add_argument("--as-of", required=True)
    parsed = cli.parse_args()
    try:
        binding = PROSPECTIVE_AUTHORIZATIONS.get(parsed.admission_id)
        require(binding is not None, "PROSPECTIVE_ADMISSION_NOT_REGISTERED")
        result = acceptance(HERE, binding, parsed.as_of)
    except (ValueError, KeyError, OSError, TypeError) as exc:
        print(json.dumps({"status": "REJECTED", "reason": str(exc)}))
        raise SystemExit(2) from exc
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()

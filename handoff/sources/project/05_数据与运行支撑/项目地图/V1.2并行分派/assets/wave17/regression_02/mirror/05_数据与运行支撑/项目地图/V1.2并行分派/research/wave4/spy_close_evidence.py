"""Fixed provenance for the independently bound SPY two-snapshot sample."""
from datetime import datetime, timedelta
from decimal import Decimal
from hashlib import sha256
import json
from zipfile import ZipFile
from zoneinfo import ZoneInfo

from build_inputs import HERE, MEMBERS, PROJECT, ZIP, require

REVIEW = PROJECT / "05_数据与运行支撑/项目地图/V1.2并行分派/assets/wave14/CBOE_SPY_TWO_SNAPSHOT_INPUT.json"
REVIEW_SHA = "ff48dffe915f6816bb3c1af385a5887e95a08b4441c0b5bde8d9679a74dc0baa"
BASE = HERE / "moderator_recheck/evidence.json"
BASE_SHA = "02b869d13dbcdfdbd40f4c4d82db22aa3d3407c53e8ab85c9d32f9a3096f7e3f"
LAYOUT = ZIP.with_name("cboe_eod_layout.pdf")
CONTRACT = "OSI:SPY   230915C00440000"
MODEL = "isolated_spy_same_day_two_snapshot"


def sealed(path, expected):
    raw = path.read_bytes()
    require(sha256(raw).hexdigest() == expected, "SPY_CLOSE_SOURCE_SHA_MISMATCH:" + path.name)
    return raw


def reviewed_pair(terms, *, check_archive=False):
    approved = json.loads(sealed(BASE, BASE_SHA))["cases"]["spy"]
    require(terms.get("instrument_id") == CONTRACT and terms == approved, "SPY_CLOSE_CONTRACT_NOT_APPROVED")
    source = json.loads(sealed(REVIEW, REVIEW_SHA))
    instrument = source["instrument"]
    require(source["schema"] == "v12-spy-option-two-snapshot-research-input/1"
            and source["scope"] == "historical_option_research_simulation"
            and source["formal_admission"] is source["broker_order_authority"] is False
            and instrument["input_contract"] == CONTRACT and instrument["settlement_type"] == terms["settlement_type"]
            and source["quote_date"] < instrument["expiry"] == terms["expiration"]
            and instrument["premium_usd_per_quoted_point"] == terms["premium_multiplier_usd"] == 100
            and source["actual_quote_at_eod"] is source["actual_order"] is source["cleared_cash_delivery_at"] is None,
            "SPY_CLOSE_SOURCE_CONTRACT_OR_SCOPE_MISMATCH")
    views = source["same_archive_two_csv_views"]
    require(tuple(view["member"] for view in views) == MEMBERS
            and views[0]["selected_fields"] == views[1]["selected_fields"], "SPY_CLOSE_ARCHIVE_VIEWS_DISAGREE")
    initial, final = source["quote_sequence"]
    fields = views[0]["selected_fields"]
    for seq, (row, suffix) in enumerate(((initial, "1545"), (final, "eod")), 1):
        require(row["order"] == seq and row["original_column_suffix"] == suffix
                and row["bid_usd_per_point"] == fields["bid_" + suffix]
                and row["ask_usd_per_point"] == fields["ask_" + suffix]
                and row["bid_size_contracts"] == int(fields["bid_size_" + suffix])
                and row["ask_size_contracts"] == int(fields["ask_size_" + suffix])
                and 0 < Decimal(row["bid_usd_per_point"]) <= Decimal(row["ask_usd_per_point"])
                and row["historical_project_received_at_utc"] is None, "SPY_CLOSE_NBBO_BINDING_MISMATCH")
    quote = terms["quote"]
    opened = datetime.fromisoformat(initial["market_observation_utc"])
    cutoff = datetime.fromisoformat(source["model_valuation_cutoff_utc"])
    local = cutoff.astimezone(ZoneInfo("America/New_York"))
    require(initial["market_observation_utc"] == quote["observed_at_utc"]
            and initial["bid_usd_per_point"] == quote["bid"] and initial["ask_usd_per_point"] == quote["ask"]
            and initial["bid_size_contracts"] == quote["bid_size_contracts"] and initial["ask_size_contracts"] == quote["ask_size_contracts"]
            and quote["source_first_available_at"] is final["market_observation_utc"] is None
            and str(local.date()) == source["quote_date"] and (local.hour, local.minute) == (16, 15)
            and cutoff - opened == timedelta(minutes=30), "SPY_CLOSE_CLOCK_BASIS_MISMATCH")
    if check_archive:
        require(len(sealed(ZIP, source["archive"]["sha256"])) == source["archive"]["bytes"]
                and len(sealed(LAYOUT, source["layout"]["sha256"])) == source["layout"]["bytes"],
                "SPY_CLOSE_SOURCE_LENGTH_MISMATCH")
        with ZipFile(ZIP) as archive:
            for view in views:
                require(sha256(archive.read(view["member"])).hexdigest() == view["member_sha256"],
                        "SPY_CLOSE_ARCHIVE_MEMBER_MISMATCH")
    return {"model": MODEL, "evidence_sha256": REVIEW_SHA, "archive_sha256": source["archive"]["sha256"],
            "quote_date": source["quote_date"], "eod_quote": final,
            "model_valuation_cutoff_utc": cutoff.isoformat().replace("+00:00", "Z"),
            "model_valuation_cutoff_basis": source["model_valuation_cutoff_basis"],
            "local_input_materialized_at_utc": source["local_materialized_at_utc"],
            "formal_admission": False, "actual_fills": False, "actual_cash_settled_at_utc": None}

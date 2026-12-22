"""Read the actual Cboe demo SPY underlying fields without adapting them to orders."""
import argparse
import csv
from datetime import datetime, time, timezone
from decimal import Decimal
from hashlib import file_digest, sha256
from io import TextIOWrapper
import json
from pathlib import Path
from zoneinfo import ZoneInfo
from zipfile import ZipFile

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
LANES = HERE.parent.parent.relative_to(PROJECT)
FROZEN = LANES / "research/wave2/run/option_market_sample.json"
FROZEN_SHA = "d75b332d5dce802427850a9a3f32e4bbc4367bff42aaefa32f4c27987f91b5bc"
OBSERVED_DAY = "2023-08-25"
OBSERVED_TIME = datetime.combine(
    datetime.fromisoformat(OBSERVED_DAY).date(), time(15, 45), ZoneInfo("America/New_York")
).astimezone(timezone.utc).isoformat()
UNDERLYING_FIELDS = ("underlying_bid_1545", "underlying_ask_1545",
                     "underlying_bid_eod", "underlying_ask_eod")


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def sha(path):
    with path.open("rb") as data:
        return file_digest(data, "sha256").hexdigest()


def checked(ref):
    path = PROJECT / ref["path"]
    require(sha(path) == ref["sha256"], f"SOURCE_SHA256_MISMATCH:{ref['path']}")
    return path


def inspect_member(archive, member, digest):
    with archive.open(member) as stream:
        require(file_digest(stream, "sha256").hexdigest() == digest, "CBOE_MEMBER_HASH_MISMATCH")
    snapshots = set()
    contracts = set()
    with archive.open(member) as stream:
        rows = csv.DictReader(TextIOWrapper(stream, encoding="utf-8-sig", newline=""))
        fields = rows.fieldnames
        require(set(UNDERLYING_FIELDS).issubset(fields), "CBOE_UNDERLYING_FIELDS_MISSING")
        for row in rows:
            if row["underlying_symbol"] != "SPY":
                continue
            require(row["quote_date"] == OBSERVED_DAY, "CBOE_SAMPLE_DATE_CHANGED")
            key = tuple(row[field] for field in ("root", "expiration", "strike", "option_type"))
            require(key not in contracts, "CBOE_DUPLICATE_OPTION_SERIES")
            contracts.add(key)
            snapshots.add(tuple(row[field] for field in UNDERLYING_FIELDS))
    require(len(snapshots) == 1 and len(contracts) == 7630, "CBOE_SPY_SAMPLE_ROWS_CHANGED")
    bid, ask, closing_bid, closing_ask = snapshots.pop()
    require(0 < Decimal(bid) <= Decimal(ask), "CBOE_UNDERLYING_PRICE_INVALID")
    return {"member": member, "sha256": digest, "distinct_option_rows_for_same_spy_snapshot": len(contracts),
            "bid_1545": bid, "ask_1545": ask, "bid_eod": closing_bid, "ask_eod": closing_ask,
            "underlying_size_columns": [field for field in fields if "underlying" in field and "size" in field],
            "other_1545_size_columns": [field for field in fields if "size" in field and field.endswith("1545")]}


def extract(as_of):
    source = datetime.fromisoformat(as_of)
    require(source.utcoffset() is not None, "OBSERVATION_AS_OF_REQUIRES_TIMEZONE")
    frozen = json.loads(checked({"path": str(FROZEN), "sha256": FROZEN_SHA}).read_bytes())
    require(frozen["scope"] == "local_cboe_demonstration_sample" and frozen["can_create_execution_target"] is False
            and frozen["quote"]["source_first_available_at"] is None, "CBOE_DEMO_SCOPE_CHANGED")
    bindings = frozen["input_bindings"]
    checked(bindings["source_layout"])
    with ZipFile(checked(bindings["public_option_download"])) as archive:
        readme = archive.read("OptionEOD_Sample_ReadMe.txt")
        require(sha256(readme).hexdigest() == bindings["readme_sha256"], "CBOE_SAMPLE_README_CHANGED")
        require(b"demonstration purposes only" in readme, "CBOE_DEMO_PERMISSION_CHANGED")
        members = [inspect_member(archive, member, digest)
                   for member, digest in sorted(bindings["member_sha256"].items())]
    bids = {(row["bid_1545"], row["ask_1545"]) for row in members}
    eod_quotes = {(row["bid_eod"], row["ask_eod"]) for row in members}
    require(len(bids) == 1 and len(eod_quotes) == 2 and not any(row["underlying_size_columns"] for row in members),
            "CBOE_DEMO_UNDERLYING_LAYOUT_OR_AGREEMENT_CHANGED")
    bid, ask = bids.pop()
    require((bid, ask) == (frozen["quote"]["underlying_bid_usd"], frozen["quote"]["underlying_ask_usd"]),
            "CBOE_REVIEWED_UNDERLYING_PRICE_CHANGED")
    require(datetime.fromisoformat(OBSERVED_TIME) == datetime.fromisoformat(frozen["quote"]["quoted_at"]),
            "CBOE_ARCHIVED_QUOTE_CLOCK_CHANGED")
    stale = datetime.fromisoformat(OBSERVED_TIME) < source
    return {
        "schema": "v12-spy-underlying-quote-observation/1", "scope": "local_demo_reference_only",
        "security": {"symbol": "SPY", "type": "ETF_UNDERLYING", "currency": "USD"},
        "source": bindings["public_option_download"], "layout": bindings["source_layout"],
        "archives_are_versions_of_one_sample": True, "members": members,
        "observation": {"observed_at": OBSERVED_TIME, "bid_usd_per_share": bid, "ask_usd_per_share": ask,
                        "spread_usd_per_share": str(Decimal(ask) - Decimal(bid)),
                        "venue_or_quote_origin": None, "bid_size_shares": None, "ask_size_shares": None,
                        "source_first_available_at": None, "historical_project_received_at": None,
                        "quote_sequence": None, "quote_valid_until": None,
                        "eod_reference": None, "eod_status": "CBOE_DEMO_VERSIONS_DISAGREE"},
        "decision_context_available_at": source.astimezone(timezone.utc).isoformat(),
        "historically_delivered_by_decision_context": None,
        "observation_precedes_decision_context": stale,
        "missing_execution_evidence": (["QUOTE_PRECEDES_SCORE_CONTEXT"] if stale else []) + [
            "DEMONSTRATION_USE_ONLY", "MISSING_UNDERLYING_BID_AND_ASK_SHARE_SIZE",
            "MISSING_CONTEMPORANEOUS_QUOTE_RECEIPT", "MISSING_UNDERLYING_QUOTE_ORIGIN_AND_VALIDITY"],
        "target_id": None, "execution_eligible": False, "order_authorization": False,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--score-context-available-at", required=True)
    args = parser.parse_args()
    print(json.dumps(extract(args.score_context_available_at), ensure_ascii=False, indent=2))

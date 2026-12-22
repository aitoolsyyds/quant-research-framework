"""Read an authorized local closing-price batch without registering a 03 or 04 run."""
import argparse
import csv
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
from hashlib import sha256
from io import StringIO
import json
from pathlib import Path
import sys


HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
LANES = HERE.parents[1]
PORTAL = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
SOURCE = LANES / "portal/moderator_live_source_20261208"
PROVIDER = PROJECT / "因子研究与量化选股/研究数据/Sharadar全历史_2026-12-01"
RECEIPT = SOURCE / "RECEIPT.json"
CSV = SOURCE / "licensed_prices_private.csv"
LICENSE = PROVIDER / "DATA_HANDOFF.md"
IDENTITY = PROVIDER / "clean/tickers.parquet"
RECEIPT_SHA = "e16bf3d07f9491b1eb68d15beb124ad7ae6a17f28bc47db2cb01d8146e866f81"
LICENSE_SHA = "201f8f2d66ed27136c36164956d77f1eeb6a61750f63a34a5e984d982a180d89"
IDENTITY_SHA = "8c8d546b8f727d494645dc7694028a1c3144dc7f049f9505ca380427b3e1e9b4"
DAYS = ("2026-12-04", "2026-12-07")
TICKERS = {"MSFT":"SHARADAR:198508", "WMT":"SHARADAR:199233"}
FIELDS = ["ticker","date","close","closeunadj","volume","lastupdated"]
KIND = "05_research_close_source_binding"
OWNER = "isolated_close_source_verification"

sys.path.insert(0,str(PORTAL))
from domains.historical_performance import managed_close
from domains.user_config import managed_close as native_close
from performance import document, instant, require, timestamp


def checked_bytes(file, expected, error):
    body = file.read_bytes()
    require(sha256(body).hexdigest()==expected,error)
    return body


def licensed_metadata():
    received = json.loads(checked_bytes(RECEIPT,RECEIPT_SHA,"CLOSE_05_RECEIPT_SHA_MISMATCH"))
    require(received["status"]=="RECEIVED_FULL_PROBE" and received["provider"]=="Sharadar"
            and received["http_status"]==200 and received["rows_received"]==received["expected_rows"]==4
            and received["close_observation_basis"]=="provider_daily_EOD_stock_SPLIT_adjusted_close"
            and received["provider_first_published_at"] is None
            and received["entitlement_reference"]==str(LICENSE)
            and received["authorized_current_portfolio_run_registered"] is False
            and received["operational_close_report_registered"] is False,"CLOSE_05_SOURCE_SCOPE_MISMATCH")
    checked_bytes(LICENSE,LICENSE_SHA,"CLOSE_05_LICENSE_SHA_MISMATCH")
    require(instant(received["request_started_at"])<=instant(received["response_received_at"]),"CLOSE_05_RECEIPT_CLOCK_INVALID")
    return received


def verified_identity():
    # This read is required only when explicitly assembling the local data binding.
    import pyarrow.parquet as pq

    checked_bytes(IDENTITY,IDENTITY_SHA,"CLOSE_05_IDENTITY_SOURCE_SHA_MISMATCH")
    table = pq.read_table(IDENTITY,columns=["ticker","permaticker","category"],
                          filters=[("table","=","stocks"),("ticker","in",list(TICKERS))]).to_pylist()
    actual = {row["ticker"]:"SHARADAR:"+row["permaticker"] for row in table
              if row["category"]=="Domestic Common Stock"}
    require(len(table)==len(TICKERS) and actual==TICKERS,"CLOSE_05_PERMANENT_SECURITY_MISMATCH")
    return actual


def calendar_for_batch():
    registry = managed_close.catalog()
    closes = managed_close.verified_calendar(registry)
    review = managed_close.sealed(registry["calendar_review"])
    authority = managed_close.sealed(registry["calendar_authority"])
    prior = review["boundary_anchors"][DAYS[0]]
    require(authority["previous_session"]==prior["date"]==DAYS[0] and prior["close_type"]=="regular"
            and min(closes)==DAYS[1],"CLOSE_05_PREVIOUS_SESSION_AUTHORITY_MISMATCH")
    closes = {DAYS[0]:timestamp(prior["close_at"]),**closes}
    return closes, registry["calendar_review"]["sha256"], registry["calendar_authority"]["sha256"]


def parse(raw, metadata, security_ids):
    require(len(raw)==metadata["response_byte_count"],"CLOSE_05_RESPONSE_LENGTH_MISMATCH")
    rows = csv.DictReader(StringIO(raw.decode(),newline=""))
    require(rows.fieldnames==FIELDS,"CLOSE_05_RESPONSE_SCHEMA_MISMATCH")
    expected = {(ticker,day) for ticker in security_ids for day in DAYS}
    seen, revisions = set(), {}
    marks = {day:{} for day in DAYS}
    for row in rows:
        key = row["ticker"],row["date"]
        require(None not in row and all(value is not None for value in row.values())
                and key in expected and key not in seen,"CLOSE_05_SECURITY_OR_DATE_COVERAGE_MISMATCH")
        seen.add(key)
        day = row["date"]
        updated = date.fromisoformat(row["lastupdated"])
        require(date.fromisoformat(day)<=updated<=instant(metadata["response_received_at"]).date(),
                "CLOSE_05_VENDOR_REVISION_DATE_INVALID")
        try:
            split, raw_price, volume = (Decimal(row[field]) for field in ("close","closeunadj","volume"))
        except InvalidOperation:
            raise ValueError("CLOSE_05_PRICE_OR_VOLUME_INVALID") from None
        require(all(item.is_finite() for item in (split,raw_price,volume))
                and split>0 and raw_price>0 and volume>=0,"CLOSE_05_PRICE_OR_VOLUME_INVALID")
        permanent = security_ids[row["ticker"]]
        marks[day][permanent] = row["close"]
        revisions[f"{permanent}/{day}"] = updated.isoformat()
    require(seen==expected and sorted(set(revisions.values()))==metadata["last_updated_values"],
            "CLOSE_05_SECURITY_OR_DATE_COVERAGE_MISMATCH")
    return marks,revisions


def source_points(known_as_of):
    """Return the native point contract in memory. The CLI emits only its digest and provenance."""
    metadata = licensed_metadata()
    require(instant(known_as_of)<=datetime.now(timezone.utc),"CLOSE_05_QUERY_FUTURE")
    received = timestamp(metadata["response_received_at"])
    require(instant(known_as_of)>=instant(received),"CLOSE_05_BATCH_NOT_YET_RECEIVED")
    values = checked_bytes(CSV,metadata["response_sha256"],"CLOSE_05_RESPONSE_SHA_MISMATCH")
    marks,revisions = parse(values,metadata,verified_identity())
    calendar, calendar_sha, authority_sha = calendar_for_batch()
    points = [{"session_date":day,"observed_at":calendar[day],"marks":marks[day]} for day in DAYS]
    contract = {"points":points,"session_date":DAYS[-1],"observed_at":points[-1]["observed_at"],"received_at":received}
    managed_close.validate_quote_clocks(contract,calendar)
    point_refs = [{**{k:v for k,v in row.items() if k!="marks"},
                   "mark_binding_sha256":document(row["marks"])[1],"row_count":len(row["marks"])} for row in points]
    body = {
        "schema":"V1.2.05.sharadar_close_source_binding.v1","provider":"Sharadar","scope":"licensed_local_valuation_input_only",
        "receipt_clock":"original_provider_first_local_receipt_utc","received_at":received,
        "observed_at":contract["observed_at"],"valuation_basis":"split_normalized_daily_close","currency":"USD",
        "market_calendar":"XNYS_core","instrument_ids":TICKERS,"points":point_refs,"row_count":len(revisions),
        "vendor_lastupdated_dates_by_key":revisions,"vendor_first_published_at":None,
        "response_sha256":metadata["response_sha256"],"original_05_receipt_sha256":RECEIPT_SHA,
        "license_sha256":LICENSE_SHA,"identity_sha256":IDENTITY_SHA,"calendar_sha256":calendar_sha,
        "calendar_authority_sha256":authority_sha,"authorized_03_run_id":None,"operational_04_publication":None,
    }
    return contract,{"binding_id":document(body)[1],**body}


def state_store(path):
    directory = path.resolve()
    require(directory.is_dir() and directory!=HERE and directory.is_relative_to(HERE) and not path.is_symlink(),
            "CLOSE_05_ISOLATED_STATE_REQUIRED")
    safe = managed_close.admitted.managed_database(directory,"quote_bindings.sqlite3")
    return managed_close.admitted.PortalHistory(safe)


def use_state(mode, state, as_of):
    _, body = source_points(as_of)
    store = state_store(state)
    key = body["binding_id"]
    if mode=="read" and not store.path.is_file():
        raise ValueError("CLOSE_05_BINDING_NOT_YET_REGISTERED")
    with store.transaction(write=mode=="register") as db:
        prior = store.read_record(db,KIND,key,required=False)
        if prior is not None:
            require({k:v for k,v in prior.items() if k!="binding_registered_at"}==body
                    and instant(body["received_at"])<=instant(prior["binding_registered_at"])<=instant(store.now()),
                    "CLOSE_05_STORED_BINDING_MISMATCH")
            if mode=="read":
                require(instant(as_of)>=instant(prior["binding_registered_at"]),"CLOSE_05_BINDING_NOT_YET_REGISTERED")
            return prior
        require(mode=="register","CLOSE_05_BINDING_NOT_YET_REGISTERED")
        recorded = store.now()
        require(instant(recorded)>=instant(body["received_at"]),"CLOSE_05_REGISTRATION_CLOCK_INVALID")
        return store.put(db,KIND,key,OWNER,{**body,"binding_registered_at":recorded})


if __name__=="__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode",choices=("inspect","register","read"))
    parser.add_argument("--as-of",required=True)
    parser.add_argument("--state",type=Path)
    arg = parser.parse_args()
    if bool(arg.state)!=(arg.mode!="inspect"):
        parser.error("--state is required for isolated register/read only")
    try:
        result = source_points(arg.as_of)[1] if arg.mode=="inspect" else use_state(arg.mode,arg.state,arg.as_of)
    except (ValueError,OSError,KeyError,TypeError) as error:
        print(json.dumps({"status":"rejected","reason":str(error)}))
        raise SystemExit(2) from error
    print(json.dumps(result,ensure_ascii=False,indent=2))

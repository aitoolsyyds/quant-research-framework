"""Seal local 05 close-price batches and read approved revisions as-of a cutoff."""
import argparse
import csv
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
from hashlib import sha256
from io import BytesIO, StringIO
import json
from pathlib import Path
import sqlite3

from domains.control import storage
from domains.data_support import calendar_release
from domains.historical_performance import admitted, managed_close
from performance import document, instant, require, timestamp

HERE = Path(__file__).resolve().parent
PROJECT = admitted.PROJECT
PROVIDER = PROJECT / "因子研究与量化选股/研究数据/Sharadar全历史_2026-12-01"
LICENSE = PROVIDER / "DATA_HANDOFF.md"
LICENSE_SHA = "201f8f2d66ed27136c36164956d77f1eeb6a61750f63a34a5e984d982a180d89"
IDENTITY = PROVIDER / "clean/tickers.parquet"
IDENTITY_SHA = "8c8d546b8f727d494645dc7694028a1c3144dc7f049f9505ca380427b3e1e9b4"
FIELDS = ["ticker", "date", "close", "closeunadj", "volume", "lastupdated"]
AUTHORITY = HERE / "close_batch_authority.57930ad4e86c3870b63b65d9a471228c7f0099d05ba23e6c518a8985a3fd6afa.json"
AUTHORITY_SHA = "57930ad4e86c3870b63b65d9a471228c7f0099d05ba23e6c518a8985a3fd6afa"
KIND = "05_close_batch"
FIRST = {"revision":1,"previous_batch_id":None}
ACTUAL = "licensed_provider_observation"
CONTROL = "isolated_synthetic_test_only"


def checked_bytes(path, expected, error):
    body = path.read_bytes()
    require(sha256(body).hexdigest() == expected, error)
    return body


def verified_identity(instruments):
    import pyarrow.parquet as pq

    identity = checked_ref({"path": IDENTITY, "sha256": IDENTITY_SHA}, "CLOSE_BATCH_IDENTITY_SOURCE_HASH_MISMATCH")
    table = pq.ParquetFile(BytesIO(identity))
    columns = ["table", "ticker", "permaticker", "category"]
    rows = [row for batch in table.iter_batches(columns=columns, batch_size=4096)
            for row in batch.to_pylist() if row["table"] == "stocks" and row["ticker"] in instruments]
    identities = {row["ticker"]: f'SHARADAR:{row["permaticker"]}' for row in rows
                  if row["category"] == "Domestic Common Stock"}
    require(len(rows) == len(instruments) and identities == instruments, "CLOSE_BATCH_SECURITY_AUTHORITY_MISMATCH")


def authority():
    registry = json.loads(checked_bytes(AUTHORITY,AUTHORITY_SHA,"CLOSE_BATCH_AUTHORITY_HASH_MISMATCH"))
    require(registry["schema"]=="V1.2.05.close_batch_authority.v1" and registry["provider"]=="Sharadar"
            and registry["valuation_basis"]=="split_normalized_daily_close" and registry["currency"]=="USD",
            "CLOSE_BATCH_AUTHORITY_SCOPE_MISMATCH")
    versions = registry.get("calendar_versions", {})
    prior = versions.get(calendar_release.BASE_VERSION)
    if prior is not None:
        base = {"schedule": prior["calendar_review"], "authority": prior["calendar_authority"],
                "calendar_rows": "cash_core_sessions"}
        release = calendar_release.active(base)
        if release is not None:
            version = {"calendar_review": release["calendar"]["schedule"],
                       "calendar_authority": release["calendar"]["authority"]}
            require(versions.get(release["version"], version) == version, "CLOSE_BATCH_CALENDAR_VERSION_CONFLICT")
            versions[release["version"]] = version
    return registry


def checked_ref(ref, error):
    body = storage.read_project_file(ref["path"], "CLOSE_BATCH_SOURCE_PATH_OUTSIDE_PROJECT")
    require(sha256(body).hexdigest() == ref["sha256"], error)
    return body


def query_time(value):
    cutoff = instant(value)
    require(cutoff<=datetime.now(timezone.utc),"CLOSE_BATCH_QUERY_FUTURE")
    return cutoff


def _resolve_batch(batch_id, as_of, control):
    registry = authority()
    spec = registry["batches"].get(batch_id)
    require(spec is not None,"CLOSE_BATCH_UNKNOWN")
    require(spec["scope"]==ACTUAL or control and spec["scope"]==CONTROL,"CLOSE_BATCH_SYNTHETIC_NOT_ALLOWED")
    cutoff = query_time(as_of)
    meta = json.loads(checked_ref(spec["receipt"],"CLOSE_BATCH_CAPTURE_RECEIPT_HASH_MISMATCH"))
    if spec["scope"]==ACTUAL:
        require(meta["status"]=="RECEIVED_FULL_PROBE" and meta["http_status"]==200
                and meta["entitlement_reference"]==str(LICENSE)
                and meta["authorized_current_portfolio_run_registered"] is False
                and meta["operational_close_report_registered"] is False,"CLOSE_BATCH_LICENSED_RECEIPT_SCOPE_MISMATCH")
        checked_ref({"path": LICENSE, "sha256": LICENSE_SHA}, "CLOSE_BATCH_LICENSE_SHA_MISMATCH")
    else:
        require(meta["receipt_kind"]==CONTROL,"CLOSE_BATCH_SYNTHETIC_IDENTITY_MISMATCH")
    received = timestamp(meta["response_received_at"])
    require(instant(received)<=cutoff,"CLOSE_BATCH_SOURCE_NOT_YET_RECEIVED")
    require(meta["close_observation_basis"]=="provider_daily_EOD_stock_SPLIT_adjusted_close"
            and meta["provider"]==registry["provider"] and meta["provider_first_published_at"] is None
            and instant(meta["request_started_at"])<=instant(received),"CLOSE_BATCH_CAPTURE_RECEIPT_MISMATCH")
    raw = checked_ref(spec["payload"],"CLOSE_BATCH_RESPONSE_HASH_MISMATCH")
    require(spec["payload"]["sha256"]==meta["response_sha256"] and len(raw)==meta["response_byte_count"],
            "CLOSE_BATCH_RESPONSE_RECEIPT_MISMATCH")
    ids = registry["allowed_instruments"]
    verified_identity(ids)
    calendar_version = spec["calendar_version"]
    cal = registry["calendar_versions"][calendar_version]
    closes = managed_close.verified_calendar(cal,include_previous=True)
    dates = spec["dates"]
    tickers = spec["tickers"]
    require(dates==sorted(set(dates)) and bool(dates) and bool(tickers)
            and len(set(tickers))==len(tickers) and all(t in ids for t in tickers)
            and all(day in closes and instant(closes[day])<=instant(received) for day in dates),
            "CLOSE_BATCH_COVERAGE_OR_CLOCK_MISMATCH")
    for first, second in zip(dates,dates[1:]):
        points = [{"session_date":day,"observed_at":closes[day]} for day in (first,second)]
        managed_close.validate_quote_clocks({"points":points,"session_date":second,"observed_at":closes[second],
                                             "received_at":received},closes)
    expected = {(ticker,day) for ticker in tickers for day in dates}
    data = csv.DictReader(StringIO(raw.decode(),newline=""))
    require(data.fieldnames==FIELDS,"CLOSE_BATCH_RESPONSE_FIELDS_MISMATCH")
    seen, updates, rows, marks = set(), set(), {}, {}
    for item in data:
        require(None not in item and all(v is not None for v in item.values()),"CLOSE_BATCH_RESPONSE_ROW_INVALID")
        ticker, day = item["ticker"],item["date"]
        key = ticker,day
        require(key in expected and key not in seen,"CLOSE_BATCH_RESPONSE_COVERAGE_MISMATCH")
        seen.add(key)
        updated = date.fromisoformat(item["lastupdated"])
        require(date.fromisoformat(day)<=updated<=instant(received).date(),"CLOSE_BATCH_VENDOR_REVISION_DATE_INVALID")
        updates.add(updated.isoformat())
        try:
            close, raw_close, volume = (Decimal(item[k]) for k in ("close","closeunadj","volume"))
        except InvalidOperation:
            raise ValueError("CLOSE_BATCH_PRICE_INVALID") from None
        require(all(n.is_finite() for n in (close,raw_close,volume)) and close>0 and raw_close>0 and volume>=0,
                "CLOSE_BATCH_PRICE_INVALID")
        identity = ids[ticker]
        row_key = f"{identity}/{day}"
        marks[row_key] = item["close"]
        rows[row_key] = {
            "security_id":identity,"symbol":ticker,"session_date":day,"observed_at":closes[day],
            "vendor_lastupdated":updated.isoformat(),
            "mark_sha256":document([identity,day,registry["valuation_basis"],item["close"]])[1],
            **spec["corrections"].get(row_key,FIRST),
        }
    require(seen==expected and len(rows)==meta["rows_received"]==meta["expected_rows"]
            and sorted(updates)==meta["last_updated_values"] and set(spec["corrections"]).issubset(rows),
            "CLOSE_BATCH_SOURCE_COVERAGE_MISMATCH")
    proof = {
        "schema":"V1.2.05.close_batch_proof.v1","batch_id":batch_id,
        "source_id":registry["source_id"],"provider":registry["provider"],"scope":spec["scope"],
        "currency":registry["currency"],"valuation_basis":registry["valuation_basis"],"source_received_at":received,
        "receipt_clock_basis":"synthetic_control_clock" if spec["scope"]==CONTROL else "original_project_receipt_clock",
        "source_receipt_sha256":spec["receipt"]["sha256"],"response_sha256":spec["payload"]["sha256"],
        "identity_sha256":IDENTITY_SHA,"license_sha256":LICENSE_SHA if spec["scope"]==ACTUAL else None,
        "calendar_version":calendar_version,
        "calendar_review_sha256":cal["calendar_review"]["sha256"],
        "calendar_authority_sha256":cal["calendar_authority"]["sha256"],
        "rows":[rows[key] for key in sorted(rows)],
        "calendar_market":registry["market_calendar"],"vendor_first_published_at":None,
    }
    return proof, marks


def source_payload(batch_id, as_of, control=False):
    proof, _ = _resolve_batch(batch_id, as_of, control)
    return proof


def store(path, control):
    folder = path.resolve()
    require(folder.is_dir() and folder != PROJECT and folder.is_relative_to(PROJECT) and not path.is_symlink(),
            "CLOSE_BATCH_PROJECT_STATE_REQUIRED")
    name = "quote_batches_control.sqlite3" if control else "quote_batches.sqlite3"
    db = admitted.managed_database(folder, name)
    return admitted.PortalHistory(db)


def storage_profile(control):
    return "isolated_synthetic_control" if control else "licensed_local_observation"


def derive_revisions(payload, latest):
    result = []
    for row in payload["rows"]:
        key = row["security_id"],row["session_date"]
        prior = latest.get(key)
        if prior is None:
            require(row["revision"]==1 and row["previous_batch_id"] is None,"CLOSE_BATCH_PREDECESSOR_REQUIRED")
            first = payload["source_received_at"]
        else:
            if (row["revision"],row["previous_batch_id"],row["mark_sha256"],row["vendor_lastupdated"]) == (
                1,None,prior["mark_sha256"],prior["vendor_lastupdated"]
            ):
                continue
            require(row["revision"]==prior["revision"]+1 and row["previous_batch_id"]==prior["batch_id"],
                    "CLOSE_BATCH_REVISION_CONFLICT")
            require(instant(payload["source_received_at"])>instant(prior["revision_source_received_at"])
                    and row["vendor_lastupdated"]>=prior["vendor_lastupdated"],
                    "CLOSE_BATCH_REVISION_CLOCK_CONFLICT")
            first = prior["first_source_received_at"]
        result.append({"security_id":key[0],"session_date":key[1],"revision":row["revision"],
                       "batch_id":payload["batch_id"],"scope":payload["scope"],"first_source_received_at":first,
                       "revision_source_received_at":payload["source_received_at"],
                       "vendor_lastupdated":row["vendor_lastupdated"],
                       "mark_sha256":row["mark_sha256"]})
    return result


def ledger(store, db, stream, control):
    now = store.now()
    records = sorted(store.read_owner(db,KIND,stream),key=lambda row:row["append_seq"])
    latest = {}
    previous_clock = None
    for seq, record in enumerate(records,1):
        proof = source_payload(record["proof"]["batch_id"],now,control)
        registered = instant(record["registered_at"])
        require(record["proof"]==proof and record["append_seq"]==seq
                and record["storage_profile"]==storage_profile(control)
                and instant(proof["source_received_at"])<=registered<=instant(now)
                and (previous_clock is None or previous_clock<registered),
                "CLOSE_BATCH_STORED_BINDING_MISMATCH")
        rows = derive_revisions(proof,latest)
        require(rows==record["revisions"],"CLOSE_BATCH_STORED_BINDING_MISMATCH")
        latest.update({(r["security_id"],r["session_date"]):r for r in rows})
        previous_clock = registered
    return records,latest


def register(state, proof, control):
    dbstore = store(state,control)
    stream = authority()["source_id"]
    require(proof["source_id"]==stream,"CLOSE_BATCH_SOURCE_MISMATCH")
    with dbstore.transaction(write=True) as db:
        history,latest = ledger(dbstore,db,stream,control)
        prior = next((row for row in history if row["proof"]["batch_id"]==proof["batch_id"]),None)
        if prior is not None:
            require(prior["proof"]==proof,"CLOSE_BATCH_ID_CONTENT_CONFLICT")
            return prior
        require(proof==source_payload(proof["batch_id"],dbstore.now(),control),"CLOSE_BATCH_PROOF_NOT_AUTHORIZED")
        changes = derive_revisions(proof,latest)
        now = dbstore.now()
        require(instant(proof["source_received_at"])<=instant(now)
                and (not history or instant(history[-1]["registered_at"])<instant(now)),
                "CLOSE_BATCH_REGISTRATION_CLOCK_INVALID")
        packet = {"append_seq":len(history)+1,"registered_at":now,"storage_profile":storage_profile(control),
                  "proof":proof,"revisions":changes}
        return dbstore.put(db,KIND,proof["batch_id"],stream,packet)


def read(state, as_of, control, batch=None, day=None):
    cutoff = query_time(as_of)
    # Only reads may use the registered T7 database. Keep registration on
    # its existing path and never substitute control data for observations.
    registered = control is False and state == storage.STATE / "data_support"
    if registered:
        path = storage.quote_database_for_read(state)
        original = path.stat()
        dbstore = admitted.PortalHistory(path)
    else:
        dbstore = store(state, control)
    require(dbstore.path.is_file(),"CLOSE_BATCH_NOT_VISIBLE")
    stream = authority()["source_id"]
    with dbstore.transaction() as db:
        require(db.execute("SELECT 1 FROM sqlite_schema WHERE name='portal_records' AND type='table'").fetchone(),
                "CLOSE_BATCH_NOT_VISIBLE")
        history,_ = ledger(dbstore,db,stream,control)
    if registered:
        current = storage.quote_database_for_read(state).stat()
        require((original.st_dev, original.st_ino, original.st_mtime_ns, original.st_size)
                == (current.st_dev, current.st_ino, current.st_mtime_ns, current.st_size),
                "CLOSE_BATCH_STORE_CHANGED")
    visible = [r for r in history if instant(r["registered_at"])<=cutoff]
    if batch is not None:
        row = next((r for r in visible if r["proof"]["batch_id"]==batch),None)
        require(row is not None,"CLOSE_BATCH_NOT_VISIBLE")
        return row
    marks = {}
    for record in visible:
        marks.update({r["security_id"]:{**r,"registered_at":record["registered_at"]}
                      for r in record["revisions"] if r["session_date"]==day})
    require(bool(marks),"CLOSE_BATCH_NOT_VISIBLE")
    return {"source_id":stream,"session_date":day,"known_as_of":timestamp(as_of),
            "revisions":[marks[security] for security in sorted(marks)],
            "storage_profile":storage_profile(control),"marks_only":True,
            "authorized_03_run_id":None,"operational_04_publication":None}


def valuation_marks(state, *, day, as_of):
    """Give a local valuation caller the exact marks visible at the requested time."""
    session = read(state, as_of, False, day=day)
    active = session["revisions"]
    batches = {batch: _resolve_batch(batch, as_of, False)
               for batch in {row["batch_id"] for row in active}}
    marks, provenance = {}, {}
    for row in active:
        security = row["security_id"]
        proof, values = batches[row["batch_id"]]
        value = values[f"{security}/{day}"]
        require(document([security, day, proof["valuation_basis"], value])[1] == row["mark_sha256"],
                "CLOSE_BATCH_MARK_BINDING_MISMATCH")
        source = next(item for item in proof["rows"] if item["security_id"] == security and item["session_date"] == day)
        marks[security] = value
        provenance[security] = {**row, "observed_at": source["observed_at"],
                                "source_receipt_sha256": proof["source_receipt_sha256"]}
    return {"session_date":day, "known_as_of":session["known_as_of"],
            "marks":marks, "provenance":provenance}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation",choices=("inspect","register","read-batch","read-session"))
    parser.add_argument("--as-of",required=True)
    parser.add_argument("--batch-id")
    parser.add_argument("--session",type=date.fromisoformat)
    parser.add_argument("--state",type=Path)
    parser.add_argument("--control",action="store_true")
    args = parser.parse_args()
    if bool(args.batch_id)!=(args.operation!="read-session") or bool(args.session)!=(args.operation=="read-session"):
        parser.error("Supply --batch-id or --session matching the operation")
    if bool(args.state)!=(args.operation!="inspect"):
        parser.error("Supply --state for register and read operations only")
    try:
        if args.operation in {"inspect","register"}:
            proof = source_payload(args.batch_id,args.as_of,args.control)
            result = proof if args.operation=="inspect" else register(args.state,proof,args.control)
        else:
            result = read(args.state,args.as_of,args.control,batch=args.batch_id,
                          day=args.session.isoformat() if args.session else None)
    except (ValueError,OSError,KeyError,TypeError,sqlite3.Error) as error:
        print(json.dumps({"status":"rejected","reason":str(error)}))
        raise SystemExit(2) from error
    print(json.dumps(result,ensure_ascii=False,indent=2))


if __name__=="__main__":
    main()

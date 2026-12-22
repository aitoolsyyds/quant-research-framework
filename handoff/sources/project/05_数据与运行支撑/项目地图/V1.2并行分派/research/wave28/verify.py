"""Re-run the actual local source and a separate authorized P1 close fixture."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from hashlib import file_digest
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys

import close_binding as source


HERE, PROJECT, LANES, PORTAL = source.HERE, source.PROJECT, source.LANES, source.PORTAL
BINDER = HERE/"close_binding.py"
P1 = LANES/"execution/wave22/moderator_recheck_1515"
CONTROL = P1/"wave24_control_prices.json"
KEY = source.KIND


def sha(path):
    with path.open("rb") as handle:
        return file_digest(handle,"sha256").hexdigest()


def read(path):
    return json.loads(path.read_bytes())


def z(time):
    return time.isoformat().replace("+00:00","Z")


def verify(output):
    proof, controls = [], []
    fixture = read(CONTROL)
    real = source.licensed_metadata()
    receipt_time = real["response_received_at"]
    receipt_clock = source.instant(receipt_time)
    before = z(receipt_clock-timedelta(microseconds=1))
    today = z(datetime.now(timezone.utc))
    state = output/"isolated_state"
    state.mkdir()
    fixture_db=state/"policies.sqlite3"
    shutil.copyfile(P1/"state/policies.sqlite3",fixture_db)
    protected_paths = [source.RECEIPT,source.CSV,source.IDENTITY,source.LICENSE,CONTROL,P1/"state/policies.sqlite3",
                       source.managed_close.CATALOG,source.native_close.REGISTRY,
                       Path(source.managed_close.__file__),Path(source.native_close.__file__)]
    before_shas = {str(path):sha(path) for path in protected_paths}
    assert before_shas[str(source.CSV)]==real["response_sha256"]
    assert source.native_close.registry()["runs"]=={} and source.managed_close.catalog()["current_sources"]=={}
    original_fixture_sha=sha(fixture_db)

    def cli(label, args, reason=None, cwd=PROJECT):
        argv = [sys.executable,"-B",*map(str,args)]
        proc = subprocess.run(argv,cwd=cwd,text=True,capture_output=True,timeout=35)
        assert proc.returncode==(2 if reason else 0),(label,proc.returncode,proc.stderr)
        result = json.loads(proc.stdout)
        if reason:
            assert result["reason"]==reason,(label,result)
        return {"name":label,"argv":argv,"cwd":str(cwd),"exit_code":proc.returncode,"stdout":result,"stderr":proc.stderr}

    def call(label, *args, **kwargs):
        result = cli(label,args,**kwargs)
        proof.append(result)
        return result["stdout"]

    def args(mode, at):
        options=[BINDER,mode,"--as-of",at]
        return options if mode=="inspect" else [*options,"--state",state]

    for label,at in (("dec04_close_before_received","2026-12-04T21:00:00Z"),
                     ("dec07_close_before_received","2026-12-07T21:00:00Z"),
                     ("before_actual_receipt_one_microsecond",before)):
        call(label,*args("inspect",at),reason="CLOSE_05_BATCH_NOT_YET_RECEIVED")
    call("admission_before_raw_receipt",*args("register",before),reason="CLOSE_05_BATCH_NOT_YET_RECEIVED")
    assert not (state/"quote_bindings.sqlite3").exists()
    time_ready = call("exact_actual_receipt",*args("inspect",receipt_time))
    assert time_ready["row_count"]==4 and time_ready["received_at"]==source.timestamp(receipt_time)
    call("no_durable_binding_before_write",*args("read",today),reason="CLOSE_05_BINDING_NOT_YET_REGISTERED")
    initial = datetime.now(timezone.utc)
    with ThreadPoolExecutor(max_workers=2) as pool:
        runs = list(pool.map(lambda n:cli(f"concurrent_inserts_{n}",args("register",today)),(1,2)))
    proof.extend(runs)
    record = runs[0]["stdout"]
    assert record==runs[1]["stdout"] and {k:v for k,v in record.items() if k!="binding_registered_at"}==time_ready
    added = source.instant(record["binding_registered_at"])
    assert initial<=added<=datetime.now(timezone.utc) and added>receipt_clock
    quote_db = state/"quote_bindings.sqlite3"
    once = sha(quote_db)
    call("known_raw_but_before_durable_registration",*args("read",z(added-timedelta(microseconds=1))),
         reason="CLOSE_05_BINDING_NOT_YET_REGISTERED")
    assert call("durable_first_read",*args("read",z(added)))==record
    assert call("repeat_register_no_change",*args("register",today))==record and sha(quote_db)==once
    call("future_read_rejected",*args("read","2099-01-01T00:00:00Z"),reason="CLOSE_05_QUERY_FUTURE")
    with closing(sqlite3.connect(quote_db.as_uri()+"?mode=ro&immutable=1",uri=True)) as db:
        assert db.execute("PRAGMA quick_check").fetchone()==("ok",)
        assert db.execute("SELECT kind,id FROM portal_records").fetchall()==[(KEY,record["binding_id"])]

    mutated = output/"resealed"; mutated.mkdir()
    shutil.copyfile(quote_db,mutated/"quote_bindings.sqlite3")
    forged = deepcopy(record)
    forged["instrument_ids"]["WMT"]="SHARADAR:000000"
    with closing(sqlite3.connect(mutated/"quote_bindings.sqlite3")) as db, db:
        db.execute("UPDATE portal_records SET body=?,digest=? WHERE kind=?",(*source.document(forged),KEY))
    call("native_store_resealed_cross_security_rejected",BINDER,"read","--as-of",z(added),"--state",mutated,
         reason="CLOSE_05_STORED_BINDING_MISMATCH")

    def rejects(label, operation, reason):
        try:
            operation()
        except ValueError as error:
            assert str(error)==reason,(label,str(error))
            controls.append({"name":label,"status":"REJECTED","reason":str(error)})
        else:
            raise AssertionError(label)

    bad_path = output/"nonprovider_fixture.csv"
    bad_path.write_bytes(b"ticker,date,close,closeunadj,volume,lastupdated\nP1,2026-12-04,1,1,1,2026-12-04\n")
    rejects("bad_original_response_digest_does_not_parse_raw",
            lambda:source.checked_bytes(bad_path,real["response_sha256"],"CLOSE_05_RESPONSE_SHA_MISMATCH"),
            "CLOSE_05_RESPONSE_SHA_MISMATCH")
    malformed = bad_path.read_bytes()
    rejects("cross_ticker_rejected_even_with_matching_test_length",
            lambda:source.parse(malformed,{**real,"response_byte_count":len(malformed)},source.TICKERS),
            "CLOSE_05_SECURITY_OR_DATE_COVERAGE_MISMATCH")

    native_contract, _ = source.source_points(today)
    calendar, _, _ = source.calendar_for_batch()
    standard_calendar = source.managed_close.verified_calendar(source.managed_close.catalog())
    assert source.DAYS[0] not in standard_calendar
    rejects("original_narrow_calendar_needs_verified_dec04_anchor",
            lambda:source.managed_close.validate_quote_clocks(native_contract,standard_calendar),
            "MANAGED_CLOSE_MARK_NOT_AT_OFFICIAL_CLOSE")
    shifted = deepcopy(native_contract)
    shifted["points"][0]["observed_at"]="2026-12-04T21:00:01Z"
    rejects("wrong_observation_second_native",
            lambda:source.managed_close.validate_quote_clocks(shifted,calendar),
            "MANAGED_CLOSE_MARK_NOT_AT_OFFICIAL_CLOSE")
    rejects("backdated_licensed_batch_native",
            lambda:source.managed_close.validate_quote_clocks({**native_contract,"received_at":"2026-12-07T20:59:59Z"},calendar),
            "MANAGED_CLOSE_RECEIPT_BEFORE_QUOTE")

    source.managed_close.validate_quote_clocks(fixture,{"2021-11-24":"2021-11-24T21:00:00Z","2021-11-26":"2021-11-26T18:00:00Z"})
    first = source.managed_close.build_close(fixture,fixture_db,historical=False)
    repeated = source.managed_close.build_close(fixture,fixture_db,historical=False)
    assert first==repeated and first["native_close_receipt"] is not None and first["event_upper_seq"]==5
    assert first["report"]["opening_nav"]=="1000.90" and first["report"]["closing_nav"]=="1005.10"
    _, _, p1_ledger_known, _ = source.managed_close.current_events(fixture_db,fixture["run_id"],fixture)
    early_test = {**fixture,"received_at":fixture["observed_at"]}
    late_test = {**fixture,"received_at":z(source.instant(p1_ledger_known)+timedelta(seconds=1))}
    p1_closes = {"2021-11-24":"2021-11-24T21:00:00Z","2021-11-26":"2021-11-26T18:00:00Z"}
    for test in (early_test,late_test):
        source.managed_close.validate_quote_clocks(test,p1_closes)
    ledger_wins = source.managed_close.build_close(early_test,fixture_db,historical=False)
    data_wins = source.managed_close.build_close(late_test,fixture_db,historical=False)
    assert ledger_wins["report"]["first_input_complete_at"]==p1_ledger_known
    assert data_wins["report"]["first_input_complete_at"]==late_test["received_at"]
    assert ledger_wins["report"]["closing_nav"]==data_wins["report"]["closing_nav"]==first["report"]["closing_nav"]
    wrong = deepcopy(fixture)
    wrong["points"][0]["marks"]={"SHARADAR:198508":"100.80"}
    rejects("p1_native_rejects_cross_asset_mark",
            lambda:source.managed_close.build_close(wrong,fixture_db,historical=False),
            "MANAGED_CLOSE_HELD_MARK_COVERAGE_MISMATCH")
    rejects("real_close_source_cannot_reuse_p1_2021_native_receipts",
            lambda:source.managed_close.current_events(fixture_db,fixture["run_id"],{**fixture,**native_contract}),
            "MANAGED_CLOSE_03_NATIVE_CLOSE_RECEIPT_REQUIRED")

    current = ("--state-dir",state,"--source",record["binding_id"],"--run-id",fixture["run_id"],"--session","2026-12-07")
    call("current04_publish_rejected","-m","domains.historical_performance.managed_close",*current,cwd=PORTAL,
         reason="MANAGED_CLOSE_SOURCE_NOT_REGISTERED")
    call("current04_export_03_rejected","-m","domains.historical_performance.managed_close",*current,"--export-03",cwd=PORTAL,
         reason="MANAGED_CLOSE_SOURCE_NOT_REGISTERED")
    call("current03_close_rejected","-m","domains.user_config.managed_close","--policy-db",fixture_db,"close",
         "--run-id",fixture["run_id"],"--session","2026-12-07","--closed-at","2026-12-07T21:00:00Z",
         "--expected-policy-id",first["policy_id"],"--expected-ledger-id",first["ledger_snapshot_id"],cwd=PORTAL,
         reason="MANAGED_CLOSE_NO_AUTHORIZED_ACTIVE_RUN")
    assert sha(fixture_db)==original_fixture_sha and not (state/"admitted_history.sqlite3").exists()
    assert all(sha(Path(path))==digest for path,digest in before_shas.items())
    (output/"binding_receipt.json").write_text(json.dumps(record,ensure_ascii=False,indent=2)+"\n")
    (output/"verification.json").write_text(json.dumps({
        "commands":proof,"native_checks":controls,"input_sha256":before_shas,"binding":record,
        "native_current_03_approved_runs":0,"native_current_04_sources":0,"operational_close_reports":0,
        "p1_control":{"opening_nav":first["report"]["opening_nav"],"closing_nav":first["report"]["closing_nav"],
                      "ledger_event_upper":first["event_upper_seq"],"fees_to_date":first["fees_to_date"],
                      "isolated_fixture_read_byte_stable":True,
                      "ledger_later_first_input_complete_at":ledger_wins["report"]["first_input_complete_at"],
                      "marks_later_first_input_complete_at":data_wins["report"]["first_input_complete_at"]},
        "real_marks_in_raw_csv_only":True,"quote_binding_count":1,"consulted_vendor":False,
    },ensure_ascii=False,indent=2)+"\n")
    print(f"Verified {len(proof)} commands and {len(controls)} native/binding denials; one local quote binding; no operational reports")


if __name__=="__main__":
    leaf, = sys.argv[1:]
    assert leaf not in {"",".",".."} and Path(leaf).name==leaf
    out = HERE/leaf
    out.mkdir()
    verify(out)

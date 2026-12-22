"""Exercise actual and synthetic close batches in separate isolated namespaces."""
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

import close_batch as service
from domains.user_config import managed_close as ledger_close


HERE, PROJECT = service.HERE, service.PROJECT
ENTRY = HERE/"close_batch.py"
BASE = "sharadar-20261208-052350-original"
SECOND = "p1-synthetic-20261208-052400-correction"
LATEST_DAY = "2026-12-07"
EARLIER_DAY = "2026-12-04"
WMT = "SHARADAR:199233"
ACTUAL_RECEIVED = "2026-12-08T05:23:50.067668Z"


def sha(path):
    with path.open("rb") as handle:
        return file_digest(handle,"sha256").hexdigest()


def z(time):
    return time.isoformat().replace("+00:00","Z")


def verify(output):
    registry = service.authority()
    paths = registry["batches"]
    watched = [service.AUTHORITY,service.LICENSE,ledger_close.REGISTRY,service.managed_close.CATALOG]
    watched += [PROJECT/ref["path"] for batch in paths.values() for ref in (batch["receipt"],batch["payload"])]
    watched += [PROJECT/ref["path"] for release in registry["calendar_versions"].values() for ref in release.values()]
    before = {str(p):sha(p) for p in watched}
    assert not ledger_close.registry()["runs"] and not service.managed_close.catalog()["current_sources"]
    runs, denials = [], []
    licensed = output/"licensed"
    isolated = output/"control"
    licensed.mkdir()
    isolated.mkdir()
    now = z(datetime.now(timezone.utc))

    def cli(label, options, allowed):
        argv = [sys.executable,"-B",str(ENTRY),*map(str,options)]
        proc = subprocess.run(argv,cwd=PROJECT,text=True,capture_output=True,timeout=30)
        value = json.loads(proc.stdout)
        status = "OK" if proc.returncode==0 else value.get("reason")
        assert status in allowed and proc.returncode==(0 if status=="OK" else 2),(label,proc.stderr,status)
        return {"name":label,"argv":argv,"exit_code":proc.returncode,"stdout":value,"stderr":proc.stderr}

    def run(label, options, status="OK"):
        result = cli(label,options,(status,))
        runs.append(result)
        return result["stdout"]

    def batch(mode, name, cutoff=now, *, state=licensed, control=False):
        result = [mode,"--batch-id",name,"--as-of",cutoff]
        if mode!="inspect":
            result.extend(("--state",state))
        if control:
            result.append("--control")
        return result

    def session(day, cutoff, *, state=isolated, control=True):
        return ["read-session","--session",day,"--as-of",cutoff,"--state",state]+(["--control"] if control else [])

    native_early = z(service.instant(ACTUAL_RECEIVED)-timedelta(microseconds=1))
    run("actual_early",batch("inspect",BASE,native_early),"CLOSE_BATCH_SOURCE_NOT_YET_RECEIVED")
    verified = run("actual_at_first_capture",batch("inspect",BASE,ACTUAL_RECEIVED))
    assert verified["source_received_at"]==ACTUAL_RECEIVED and len(verified["rows"])==4
    run("synthetic_disallowed_in_licensed_mode",batch("register",SECOND),"CLOSE_BATCH_SYNTHETIC_NOT_ALLOWED")
    real = run("licensed_first_durable_registration",batch("register",BASE))
    true_at = real["registered_at"]
    true_before = z(service.instant(true_at)-timedelta(microseconds=1))
    assert real["proof"]==verified and service.instant(true_at)>service.instant(ACTUAL_RECEIVED)
    assert real["storage_profile"]=="licensed_local_observation"
    run("licensed_read_before_commit",batch("read-batch",BASE,true_before),"CLOSE_BATCH_NOT_VISIBLE")
    assert run("licensed_read_at_commit",batch("read-batch",BASE,true_at))==real
    real_db = licensed/"quote_batches.sqlite3"
    real_sha = sha(real_db)
    assert run("licensed_retry_keeps_original_first",batch("register",BASE))==real and sha(real_db)==real_sha
    assert not (licensed/"quote_batches_control.sqlite3").exists()

    early2 = "2026-12-08T05:23:59.999999Z"
    run("synthetic_before_its_declared_clock",batch("inspect",SECOND,early2,control=True),"CLOSE_BATCH_SOURCE_NOT_YET_RECEIVED")
    run("correction_requires_v1",batch("register",SECOND,state=isolated,control=True),"CLOSE_BATCH_PREDECESSOR_REQUIRED")
    run("failed_correction_did_not_create_visible_rows",session(LATEST_DAY,now),"CLOSE_BATCH_NOT_VISIBLE")
    in_parallel = [
        ("simultaneous_distinct_first_batch",batch("register",BASE,state=isolated,control=True),("OK",)),
        ("simultaneous_distinct_correction",batch("register",SECOND,state=isolated,control=True),
         ("OK","CLOSE_BATCH_PREDECESSOR_REQUIRED")),
    ]
    with ThreadPoolExecutor(max_workers=2) as pool:
        concurrent = list(pool.map(lambda spec:cli(*spec),in_parallel))
    runs.extend(concurrent)
    original = concurrent[0]["stdout"]
    corrected = concurrent[1]["stdout"] if concurrent[1]["exit_code"]==0 else run(
        "retry_out_of_order_concurrent_correction",batch("register",SECOND,state=isolated,control=True))
    assert original["append_seq"]==1 and corrected["append_seq"]==2
    assert original["storage_profile"]==corrected["storage_profile"]=="isolated_synthetic_control"
    first_at, second_at = (x["registered_at"] for x in (original,corrected))
    just_earlier = z(service.instant(second_at)-timedelta(microseconds=1))
    run("second_batch_not_visible_before_commit",batch("read-batch",SECOND,just_earlier,state=isolated,control=True),
        "CLOSE_BATCH_NOT_VISIBLE")
    assert run("second_batch_visible_at_commit",batch("read-batch",SECOND,second_at,state=isolated,control=True))==corrected
    baseline = run("session_at_v1_first_commit",session(LATEST_DAY,first_at))
    prior_view = run("session_one_microsecond_before_correction",session(LATEST_DAY,just_earlier))
    new_view = run("session_at_correction",session(LATEST_DAY,second_at))
    assert baseline["revisions"]==prior_view["revisions"]
    orig = {row["security_id"]:row for row in prior_view["revisions"]}
    revs = {row["security_id"]:row for row in new_view["revisions"]}
    assert revs["SHARADAR:198508"]==orig["SHARADAR:198508"]
    assert orig[WMT]["revision"]==1 and revs[WMT]["revision"]==2
    assert revs[WMT]["first_source_received_at"]==orig[WMT]["first_source_received_at"]==ACTUAL_RECEIVED
    assert revs[WMT]["revision_source_received_at"]=="2026-12-08T05:24:00Z"
    assert revs[WMT]["scope"]==service.CONTROL and revs[WMT]["mark_sha256"]!=orig[WMT]["mark_sha256"]
    historical = run("older_day_keeps_known_v1",session(EARLIER_DAY,second_at))
    assert len(historical["revisions"])==2 and {r["revision"] for r in historical["revisions"]}=={1}
    assert run("first_batch_still_reopens",batch("read-batch",BASE,second_at,state=isolated,control=True))==original
    run("control_namespace_cannot_be_read_as_licensed",batch("read-batch",SECOND,second_at,state=isolated),
        "CLOSE_BATCH_NOT_VISIBLE")
    run("future_read_rejects",session(LATEST_DAY,"2099-01-01T00:00:00Z"),"CLOSE_BATCH_QUERY_FUTURE")

    control_db = isolated/"quote_batches_control.sqlite3"
    written = sha(control_db)
    duplicate_jobs = [(f"replay_{n}",batch("register",name,state=isolated,control=True),("OK",))
                      for n,name in enumerate((BASE,SECOND,SECOND),1)]
    with ThreadPoolExecutor(max_workers=3) as pool:
        duplicate_runs = list(pool.map(lambda spec:cli(*spec),duplicate_jobs))
    runs.extend(duplicate_runs)
    assert [r["stdout"] for r in duplicate_runs]==[original,corrected,corrected] and sha(control_db)==written
    with closing(sqlite3.connect(control_db.as_uri()+"?mode=ro&immutable=1",uri=True)) as db:
        assert db.execute("PRAGMA quick_check").fetchone()==("ok",)
        assert db.execute("SELECT id FROM portal_records WHERE kind=? ORDER BY id",(service.KIND,)).fetchall()==[(SECOND,),(BASE,)]
    assert not (isolated/"quote_batches.sqlite3").exists()

    def expect(label, action, reason):
        try:
            action()
        except ValueError as error:
            assert str(error)==reason,(label,str(error))
            denials.append({"name":label,"reason":str(error)})
        else:
            raise AssertionError(label)

    alternate = {**original["proof"],"response_sha256":"0"*64}
    expect("same_batch_id_different_content",lambda:service.register(isolated,alternate,True),"CLOSE_BATCH_ID_CONTENT_CONFLICT")
    stale = deepcopy(corrected["proof"])
    current = {(r["security_id"],r["session_date"]):r for r in corrected["revisions"]}
    expect("stale_revision_link",lambda:service.derive_revisions(stale,current),"CLOSE_BATCH_REVISION_CONFLICT")
    rewound = {**corrected["proof"],"source_received_at":ACTUAL_RECEIVED}
    previous = {(r["security_id"],r["session_date"]):r for r in original["revisions"]}
    expect("revision_cannot_reuse_older_receipt_clock",lambda:service.derive_revisions(rewound,previous),
           "CLOSE_BATCH_REVISION_CLOCK_CONFLICT")
    repeated_mark = {**original["proof"],"batch_id":"test-unchanged-overlap",
                     "source_received_at":corrected["proof"]["source_received_at"]}
    assert service.derive_revisions(repeated_mark,previous)==[]
    assert sha(control_db)==written
    corrupt = output/"resealed"
    corrupt.mkdir()
    shutil.copyfile(control_db,corrupt/control_db.name)
    resealed = deepcopy(corrected)
    resealed["proof"]["rows"][0]["mark_sha256"]="0"*64
    with closing(sqlite3.connect(corrupt/control_db.name)) as db,db:
        db.execute("UPDATE portal_records SET body=?,digest=? WHERE kind=? AND id=?",
                   (*service.document(resealed),service.KIND,SECOND))
    run("resealed_mark_fails_against_original",batch("read-batch",SECOND,second_at,state=corrupt,control=True),
        "CLOSE_BATCH_STORED_BINDING_MISMATCH")
    assert all(sha(Path(path))==digest for path,digest in before.items()) and sha(real_db)==real_sha
    (output/"verification.json").write_text(json.dumps({
        "commands":runs,"transaction_denials":denials,"provider_actual_binding":real,
        "control_original":original,"control_correction":corrected,"control_prior_session_view":prior_view,
        "control_corrected_session_view":new_view,"inputs_sha256":before,
        "licensed_batch_count":1,"control_batch_count":2,"licensed_db_sha256":real_sha,"control_db_sha256":written,
        "unchanged_overlap_in_another_batch_creates_no_revision":True,
        "approved_current_03_runs":0,"registered_current_04_sources":0,"native_execution_or_policy_writes":0,
        "vendor_calls":0,
    },ensure_ascii=False,indent=2)+"\n")
    print(f"Verified {len(runs)} CLI commands and {len(denials)} explicit transaction denials")


if __name__=="__main__":
    leaf, = sys.argv[1:]
    assert leaf not in {"",".",".."} and Path(leaf).name==leaf
    out = HERE/leaf
    out.mkdir()
    verify(out)

"""Exercise the original 05 register, private 04 value read and revision timing."""
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from pathlib import Path
from unittest.mock import patch
import json
import sqlite3
import subprocess
import sys

here = Path(__file__).resolve().parent
wave = here.parent
lanes = wave.parents[1]
root = lanes.parents[2]
portal = root / "05_数据与运行支撑/Investment_OS_2.0"
sys.path.insert(0, str(portal))
from domains.data_support import close_batches as c
from domains.user_config import managed_close as ledger
from domains.historical_performance import managed_close as report


def sha(path):
    return sha256(path.read_bytes()).hexdigest()


def time_key(value):
    return (datetime.fromisoformat(value).isoformat(timespec="microseconds")).replace("+00:00","Z")


def earlier(value):
    return time_key((datetime.fromisoformat(value)-timedelta(microseconds=1)).isoformat())


def deny(call, reason):
    try:
        call()
    except ValueError as error:
        assert str(error) == reason,(str(error),reason)
        return reason
    raise AssertionError(reason)


raw_sources={file:sha(file) for file in (c.AUTHORITY, ledger.REGISTRY, report.CATALOG)}
state=here/("state_"+datetime.now(timezone.utc).strftime("%H%M%S%f"))
state.mkdir(mode=0o700)
original,=c.authority()["batches"]
test_authority=wave/"batch_authority.json"
synthetic,=[name for name in json.loads(test_authority.read_text())["batches"] if name!=original]
initial_clock="2026-12-08T05:23:50.067668Z"
d1,d2="2026-12-04","2026-12-07"
calls=[]

def cli(mode,*options, outcome=0):
    command=[sys.executable,"-B","-m","domains.data_support.close_batches",mode,*map(str,options)]
    result=subprocess.run(command,cwd=portal,text=True,capture_output=True,timeout=20)
    assert result.returncode==outcome,(mode,result.stderr,result.stdout[:300])
    calls.append({"mode":mode,"exit":outcome,"stdout_sha256":sha256(result.stdout.encode()).hexdigest()})
    return json.loads(result.stdout)


before=cli("inspect","--batch-id",original,"--as-of",earlier(initial_clock),outcome=2)
assert before["reason"]=="CLOSE_BATCH_SOURCE_NOT_YET_RECEIVED"
proof=cli("inspect","--batch-id",original,"--as-of",initial_clock)
assert len(proof["rows"])==4
assert cli("inspect","--batch-id",synthetic,"--as-of",initial_clock,"--control",outcome=2)["reason"]=="CLOSE_BATCH_UNKNOWN"

record=cli("register","--batch-id",original,"--as-of",initial_clock,"--state",state)
received=time_key(record["registered_at"])
assert cli("read-batch","--batch-id",original,"--as-of",received,"--state",state)==record
real_db=state/"quote_batches.sqlite3"
real_hash=sha(real_db)
assert cli("register","--batch-id",original,"--as-of",initial_clock,"--state",state)==record and sha(real_db)==real_hash
assert cli("read-session","--session",d2,"--as-of",earlier(received),"--state",state,outcome=2)["reason"]=="CLOSE_BATCH_NOT_VISIBLE"
response=cli("read-session","--session",d2,"--as-of",received,"--state",state)
assert len(response["revisions"])==2 and response["authorized_03_run_id"] is None
assert response["operational_04_publication"] is None
assert all("close" not in row and "mark_sha256" in row for row in response["revisions"])

summaries={}
for day in (d1,d2):
    marks=c.valuation_marks(state,day=day,as_of=received)
    assert len(marks["marks"])==2 and set(marks["marks"])==set(marks["provenance"])
    assert all(marks["provenance"][e]["mark_sha256"]==c.document([e,day,proof["valuation_basis"],p])[1]
               for e,p in marks["marks"].items())
    assert all(all(p["revision"]==1 and p["first_source_received_at"]==initial_clock
                   for p in (marks["provenance"][security],)) for security in marks["marks"])
    summaries[day]={"count":len(marks["marks"]), "protected_digest":c.document(marks["marks"])[1],
                    "observed_at":{p["observed_at"] for p in marks["provenance"].values()}.pop()}
rebuilt=[{"session_date":day,"observed_at":summaries[day]["observed_at"]} for day in (d1,d2)]
report.validate_quote_clocks({"points":rebuilt,"session_date":d2,"observed_at":rebuilt[-1]["observed_at"],
                              "received_at":proof["source_received_at"]},
                             report.verified_calendar(report.catalog(),include_previous=True))
assert deny(lambda:c.valuation_marks(state,day=d2,as_of=earlier(received)),
            "CLOSE_BATCH_NOT_VISIBLE")
assert len(ledger.registry()["runs"])==len(report.catalog()["current_sources"])==0
fixture_digest=sha(test_authority)
with patch.object(c,"AUTHORITY",test_authority), patch.object(c,"AUTHORITY_SHA",fixture_digest):
    current=datetime.now(timezone.utc).isoformat()
    old=c.source_payload(original,current,True)
    correction=c.source_payload(synthetic,current,True)
    assert deny(lambda:c.register(state,correction,True),"CLOSE_BATCH_PREDECESSOR_REQUIRED")
    first=c.register(state,old,True)
    second=c.register(state,correction,True)
    old_marks=c.read(state,earlier(second["registered_at"]),True,day=d2)
    new_marks=c.read(state,second["registered_at"],True,day=d2)
    old_revs={r["security_id"]:r["revision"] for r in old_marks["revisions"]}
    new_revs={r["security_id"]:r["revision"] for r in new_marks["revisions"]}
    assert sorted(old_revs.values())==[1,1] and sorted(new_revs.values())==[1,2]
    assert c.read(state,first["registered_at"],True,batch=original)==first
    assert all(r["first_source_received_at"]==initial_clock for r in new_marks["revisions"])
    assert c.register(state,correction,True)==second and sha(real_db)==real_hash
assert sha(real_db)==real_hash
assert all(sha(path)==pin for path,pin in raw_sources.items())
with sqlite3.connect(real_db.as_uri()+"?mode=ro&immutable=1",uri=True) as db:
    assert db.execute("PRAGMA quick_check").fetchone()==("ok",)
    named=db.execute("SELECT id FROM portal_records WHERE kind='05_close_batch'").fetchall()
    assert named==[(original,)]
    persisted=db.execute("SELECT body FROM portal_records WHERE id=?",(original,)).fetchone()[0]
    assert not any(key in persisted for key in ('"close":','"closeunadj":','"volume":'))
result={"status":"PASS","at":datetime.now(timezone.utc).isoformat(),"cli":calls,"covered_sessions":summaries,
        "official_price_source_receipt":proof["source_received_at"],"canonical_05_registered_at":record["registered_at"],
        "control_revisions_before":[1,1],"control_revisions_after":[1,2],"historical_reopen":True,
        "stored_registered_real_batches":1,"approved_current_runs":0,"official_04_sources":0,
        "price_values_written_to_receipt":False,"registered_quote_db":str(real_db)}
(here/"READBACK.json").write_text(json.dumps(result,ensure_ascii=False,indent=2)+"\n")
print("PASS",len(calls),sum(v["count"] for v in summaries.values()),len(new_revs))

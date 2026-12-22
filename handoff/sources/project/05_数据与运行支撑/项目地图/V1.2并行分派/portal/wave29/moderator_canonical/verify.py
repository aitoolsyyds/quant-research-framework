"""Drive the installed 05, 03 and 04 integration through the accepted isolated fixture."""
from hashlib import sha256
from pathlib import Path
import json
import sqlite3
import subprocess
import sys

here = Path(__file__).resolve().parent
wave = here.parent
sys.path.insert(0, str(wave))
import verify_managed_batches as v
v.ENTRY = here / "entry.py"
base = wave / "moderator_canonical_run"
result = v.verify(base)
assert result["status"]=="PASS" and result["production_reports_published"]==0
assert result["independent_arithmetic"]["NAV_arithmetic_matches"]

state = base / "cash_only"
calls = []

def cli(*arguments):
    argv = [sys.executable,"-B",str(v.ENTRY),*map(str,arguments)]
    proc = subprocess.run(argv,cwd=v.PORTAL,capture_output=True,timeout=25,check=True)
    calls.append({"exit":proc.returncode,"stdout_sha256":sha256(proc.stdout).hexdigest()})
    return json.loads(proc.stdout)

fixture=cli("seed-cash",state)
first, last = v.DAYS
registry=("--registry",fixture["registry"])

def close(day, prior):
    args=("--policy-db",state/"policies.sqlite3","close","--run-id",fixture["run"],
          "--session",day,"--closed-at",fixture["closes"][day],"--expected-policy-id",fixture["policy"],
          "--expected-ledger-id",prior)
    return cli(*registry,v.THREE,*args)["receipt"]

left=close(first,fixture["last"])
right=close(last,left["ledger_snapshot_id"])
assert not (state/"data_support/quote_batches.sqlite3").exists()
cutoff=v.now()
args=(v.FOUR,"--state-dir",state,"--source",v.SOURCE,"--run-id",fixture["run"],"--session",last,
      "--batch-as-of",cutoff,"--isolated-batch-control")
published=cli(*registry,*args)
report=published["report"]
assert report["opening_nav"]==report["closing_nav"]=="1000.00" and report["net_return_pct"]=="0.00000000"
assert published["receipt_at"] is None and report["first_input_complete_at"]==right["recorded_at"]
assert cli(*registry,"read-bound",state,fixture["run"],fixture["strategy"],last,published["registered_at"])==published
assert cli(*registry,*args)==published
with sqlite3.connect(state/"admitted_history.sqlite3") as db:
    record,=db.execute("SELECT body FROM portal_records WHERE kind='managed_day_close_source'").fetchone()
    assert json.loads(record)["quote_provenance"]=={}
assert not (state/"data_support/quote_batches.sqlite3").exists()
result["cash_only_control"]={"status":"PASS","native_close_snapshots":2,"quote_store_required":False,
    "opening_and_closing_nav_verified":True,"cash_only_return_zero":True,"reopen_and_retry":True,"commands":calls}
(base/"verification.json").write_text(json.dumps(result,ensure_ascii=False,indent=2)+"\n")
print("PASS",len(result["commands"]),len(result["denials"]),len(result["http"]["responses"]),len(calls))

"""Extract only the 20 approved archive price keys used by the isolated managed close."""
from pathlib import Path
import csv,json,sys,sqlite3
from hashlib import sha256
import pyarrow.parquet as pq

HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[4]
MAP=HERE.parents[2]
LANE=HERE.parents[1]
archive=LANE/"execution/wave8/bound_close_input.json"
authority=HERE.parent/"moderator_live_core_calendar_202612/CANONICAL_CALENDAR_READBACK.json"
authority_source=authority.with_name("XNYS_CORE_AUTHORITY_2026_12.json")
state=MAP/"V1.2中控联调/portal_canonical_acceptance/admitted_history_readback_v2/state"

def ref(path):
 return {"path":str(path.relative_to(ROOT)),"sha256":sha256(path.read_bytes()).hexdigest()}

def canon(value):
 return sha256(json.dumps(value,sort_keys=True,separators=(",",":")).encode()).hexdigest()
bundle=json.loads(archive.read_bytes())
paths=ROOT/"因子研究与量化选股/研究数据"
master=paths/"Sharadar研究适用性审查_2026-12-01/derived/security_master_native.csv"
stock=paths/"Sharadar全历史_2026-12-01/clean/stocks.parquet"
with sqlite3.connect((state/"policies.sqlite3").as_uri()+"?mode=ro",uri=True) as db:
 row=next((r,json.loads(body)) for r,body in db.execute("SELECT run_id,body FROM replay_admissions") if json.loads(body)["strategy"]=="value")
 run,admission=row
 ledger=json.loads(db.execute("SELECT snapshot FROM portfolio_events WHERE run_id=? AND seq=3",(run,)).fetchone()[0])
with master.open(newline="") as records:
 identities={r["ticker"]:r["security_id"] for r in csv.DictReader(records) if r["security_id"] in ledger["positions"]}
assert set(identities.values())==set(ledger["positions"])
dates=["2021-06-10","2021-06-11"]
week=bundle["weeks"]["2021-06-07"]["mom12m"]
table=pq.read_table(stock,columns=["ticker","date","close"],filters=[("ticker","in",sorted(identities)),("date","in",dates)],
                    use_threads=False,pre_buffer=False)
assert len(table)==20
points=[]
for day in dates:
 marks={identities[row["ticker"]]:row["close"] for row in table.to_pylist() if row["date"]==day}
 recorded=next(p for p in week["session_snapshots"] if p["date"]==day)
 assert len(marks)==10 and canon(marks)==recorded["quote_binding_sha256"]
 points.append({"session_date":day,"observed_at":recorded["valuation_as_of"],"marks":marks,
                "archived_mark_sha256":recorded["quote_binding_sha256"]})
value={"calendar_review":ref(authority),"calendar_authority":ref(authority_source),"current_sources":{},
       "historical_controls":{"mom12m-june11": {
           "provider":"Sharadar approved historical local archive","revision":1,"supersedes":None,
           "portal_strategy":"mom12m","scope":"isolated_historical_control","session_date":dates[-1],
           "observed_at":points[-1]["observed_at"],"received_at":bundle["source_ready_at_utc"],
           "receipt_clock":"original_local_archive_ready_utc","receipt_ref":ref(archive),
           "vendor_historical_arrived_at":None,"run_id":run,"policy_scope":admission["strategy"],
           "policy_sha256":admission["policy_sha256"],"positions":ledger["positions"],
           "points":points,"archived_source_04_report_id":bundle["sources"]["mom12m"]["report_id"]}}}
path=Path(sys.argv[1]).resolve()
path.write_text(json.dumps(value,ensure_ascii=False,indent=2)+"\n")
print(ref(path)["sha256"])

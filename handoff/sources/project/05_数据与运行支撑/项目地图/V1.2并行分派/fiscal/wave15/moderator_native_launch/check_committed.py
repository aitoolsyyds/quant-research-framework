"""Independently read already committed fiscal structure, including a live monthly prefix."""
from collections import Counter
from datetime import datetime, timezone
from hashlib import sha256
from pathlib import Path
import json
import sys
import pyarrow.parquet as pq

home=Path(__file__).resolve().parents[1]
run=home/"run-001"
period, name=sys.argv[1:]
assert period in ("201808","201809") and Path(name).name==name and name.endswith(".json")
def read(path):
    return json.loads(path.read_bytes())
def pin(path):
    body=path.read_bytes()
    return {"path":str(path),"bytes":len(body),"sha256":sha256(body).hexdigest()}
def checked(ref):
    p=Path(ref["path"])
    assert pin(p)==ref
    return p

stage=read(home/"STAGING.json")
source=run/"output"/f"period={period}"
commits=sorted(source.glob("bucket=*/commit.json"))
assert 0<len(commits)<=64
clock=stage["calendar"][period]["decision_at"]
keys=set()
states=Counter()
files=[]
refs=[]
key_fields=("security_id","source_id","period_id","component_id","signal_available_at")
for path in commits:
    commit=read(path)
    assert commit["period"]==period and commit["origin"]=="REAL" and commit["decision_at"]==clock
    assert len(commit["files"])==7
    verified={k:checked(ref) for k,ref in commit["files"].items()}
    files.extend(commit["files"].values())
    table=pq.read_table(verified["facts"],columns=[*key_fields,"state","actual_published_at","actual_available_at"])
    assert table.num_rows==commit["keys"]
    bucket=Counter()
    for row in table.to_pylist():
        key=tuple(row[k] for k in key_fields)
        assert key not in keys and row["period_id"]==period and row["signal_available_at"]==clock
        assert row["actual_published_at"] is row["actual_available_at"] is None
        keys.add(key)
        bucket[row["state"]]+=1
    assert dict(bucket)==commit["states"]
    states.update(bucket)
    refs.append(pin(path))
assert len({r["path"] for r in files})==len(files)
if len(commits)==64:
    assert len(keys)==stage["calendar"][period]["keys"]
status="PASSED_COMMITTED_FISCAL_STRUCTURE"
result={"status":status,"at":datetime.now(timezone.utc).isoformat(),"period":period,"observed_buckets":len(commits),
        "distinct_keys":len(keys),"states":dict(states),"hash_checked_parquets":len(files),
        "market_signal_model_cutoff":clock,"actual_vendor_publication_proven":False,
        "fixed_samples_recomputed":0,"production_restarted":False,"all_buckets_at_readback":len(commits)==64,
        "commit_pins":refs,"scope":"Independent structural audit of the exact product files already committed."}
destination=Path(__file__).resolve().parent/name
with destination.open("x",encoding="utf-8") as f:
    f.write(json.dumps(result,ensure_ascii=False,indent=2)+"\n")
assert read(destination)==result
print(status,period,len(commits),len(keys))

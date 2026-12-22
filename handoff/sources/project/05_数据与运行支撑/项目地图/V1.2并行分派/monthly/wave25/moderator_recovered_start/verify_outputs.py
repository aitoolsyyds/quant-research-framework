"""Read both native branches, same-file acquisition, and every committed output key."""
from collections import Counter
from datetime import datetime, timezone
from hashlib import sha256
from pathlib import Path
import gzip
import json
import subprocess
import pyarrow.parquet as pq

out = Path(__file__).resolve().parent
job = out.parent / "controller_runs/mp36_dp56_20261208_recovered_v3"
result = json.loads((job/"RESULT.json").read_text())
wait = json.loads((out/"WAIT.json").read_text())


def pin(path):
    raw = path.read_bytes()
    return {"path":str(path),"sha256":sha256(raw).hexdigest(),"bytes":len(raw)}


def check(ref):
    path = Path(ref["path"])
    assert path.resolve()==path and pin(path)==ref,path
    return path


def read(ref):
    return json.loads(check(ref).read_text())


assert result["status"]=="PASS_PAIR" and result["shared_fd_closed"] and result["production"]
assert result["drain"]["all_other_openers_gone"] and not result["drain"]["other_openers"]
assert not result["formal_write"] and result["problems"]=={}
assert wait["native_exit"]==0 and wait["controller_result"]==pin(job/"RESULT.json")
lock=read(result["acquisition"])
assert lock["inode"]==103179891 and lock["device"]==16777232 and lock["pid"]==wait["pid"]
outer={}
for role in ("daily","month"):
    receipt=result["waits"][role]
    assert receipt["source"]=="OWN_SUBPROCESS_WAIT" and receipt["native_exit"]==0
    assert json.loads((job/(role+".exit.json")).read_text())==receipt
    outer[role]=receipt["pid"]
    assert all(read(ref)["native_exit"]==read(ref)["supervisor_exit"]==0 for ref in result["business"][role]["exits"])
pids={wait["pid"],*outer.values()}
ps=subprocess.run(["/bin/ps","-p",",".join(map(str,pids)),"-o","pid="],capture_output=True,text=True)
assert not ps.stdout.strip()
# A simultaneous run requires start of the second actual child to precede the first actual wait.
def at(value):
    return datetime.fromisoformat(value)
start={role:json.loads((job/(role+".launch.json")).read_text()) for role in outer}
assert start["daily"]["pid"]==outer["daily"] and start["month"]["pid"]==outer["month"]
assert at(start["daily"]["at"])<=at(start["month"]["at"])<at(result["waits"]["daily"]["at"])

day = read(result["business"]["daily"]["result"])
daily_keys=set()
daily_states=Counter()
daily_columns=("source_id","security_id","period_id","variant_key","component_id","signal_available_at")
for ref in day["partitions"]:
    file=check(ref)
    with gzip.open(file,"rt") as lines:
        for text in lines:
            row=json.loads(text)
            key=tuple(row[name] for name in daily_columns)
            assert key not in daily_keys and str(row["period_id"]).startswith("2023")
            assert row["origin"]=="REAL" and not row["effects"]
            daily_keys.add(key)
            daily_states[row["state"]]+=1
assert len(daily_keys)==66036 and day["independent_comparison"]["checked"]==72
assert day["independent_comparison"]["differences"]==0

month = read(result["business"]["month"]["result"])
monthly_keys=set()
monthly_states=Counter()
parquets=0
for part,ref in month["parts"].items():
    commit=read(ref)
    assert commit["part"]==part and commit["complete_wire_match"]
    contents={name:check(ref) for name,ref in commit["files"].items()}
    parquets+=len(contents)
    facts=pq.read_table(contents["facts"],columns=["native","period","source"]).to_pylist()
    dictionary=pq.read_table(contents["dictionaries"],columns=["family","index","bytes"]).to_pylist()
    definitions={row["index"]:json.loads(row["bytes"]) for row in dictionary if row["family"]=="source"}
    assert len(facts)==commit["keys"] and len(definitions)==61
    for row in facts:
        source=definitions[row["source"]]
        key=(row["native"],row["period"],source["source_id"],source["component_id"])
        assert key not in monthly_keys and row["period"]//100==2015
        monthly_keys.add(key)
    monthly_states.update(commit["states"])
assert len(monthly_keys)==23180 and month["B_summary"]["sample_keys"]==1464
assert month["B_summary"]["differences"]=={"sample":0,"structure":0}
body={"status":"PASS","at":datetime.now(timezone.utc).isoformat(),"native_pair":pin(job/"RESULT.json"),
      "native_parent_wait":pin(out/"WAIT.json"),"shared_fd_drained":True,"simultaneous_native_children":True,
      "day":{"checked_keys":len(daily_keys),"hash_checked_shards":len(day["partitions"]),"states":dict(daily_states),"b_samples":72},
      "month":{"checked_keys":len(monthly_keys),"hash_checked_parts":len(month["parts"]),"hash_checked_parquets":parquets,
               "states":dict(monthly_states),"b_samples":1464},
      "formal_steps_done":False,"phase_readback":{role:result["business"][role]["exits"] for role in outer}}
with (out/"OUTPUTS_READBACK.json").open("x") as handle:
    handle.write(json.dumps(body,ensure_ascii=False,indent=2)+"\n")
print("PASS",len(daily_keys),len(monthly_keys),parquets)

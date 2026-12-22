"""Re-decode and validate shared written files without reopening any prepared source."""
from collections import Counter
from datetime import datetime
from hashlib import sha256
import json
import os
from pathlib import Path

import numpy as np
import pyarrow as pa

from reader import Shared, ROOT, ORD, read_owned

HERE=Path(__file__).resolve().parent


def main():
    s=Shared()
    roster=s.roster()
    order=list(roster["date"])
    assert len(set(order))==19 and roster["state"].shape==(19,21052)
    states={int(v):k for k,v in s.nodes["state_codes"].items()}
    for node in [*s.nodes["nodes"].values(),s.nodes["delayed"]]:
        cells=roster["state"][node["matrix_row"]]
        census=Counter(states[int(q)] for q in cells)
        assert census==node["census"] and sum(census.values())==21052
        if "node" in node:
            r=node["node"]
            assert order[node["matrix_row"]]==r["date_key"]
            assert datetime.fromisoformat(r["known_at_model"])<datetime.fromisoformat(r["asof_at"])
            assert r["actual_available_at"] is r["actual_published_at"] is None
    ids={f"SHARADAR:{n}" for n,on in zip(roster["native"],roster["state"][-1],strict=True) if on==1}
    assert ids==set(s.nodes["output_ids"]) and len(ids)==2595
    refs=s.reference_evidence()
    assert not refs["no_certified_absence"]
    seen=set()
    card=Counter()
    by_state=Counter()
    for k, info in s.index.items():
        evidence,arrays=s.part(k)
        axes=[t[ORD].to_pylist() for t in arrays.values()]
        order=axes[0]
        assert all(axis==order for axis in axes)
        assert len(order)==info["number"] and len(order)==len(set(order)) and not seen.intersection(order)
        assert info["per_part_ordinal_sha256"]==sha256(np.array(order,dtype="<i8").tobytes()).hexdigest()
        seen.update(order)
        assert order == [r["ordinal"] for r in evidence["physical_evidence"]]
        assert evidence["actual_published_at"] is evidence["actual_available_at"] is None
        for role,file in info["files"].items():
            assert s.members[f"tapes/{k}/{Path(file['path']).name}"]==file
            if role!="binding":
                assert file["bytes"]==info["source_files"][role]["bytes"] and file["sha256"]==info["source_files"][role]["sha256"]
        fact,quality=(arrays[name] for name in ("facts","quality"))
        for field in ("revenue","revenueusd","rnd"):
            assert fact[field].type==pa.decimal256(76,18)
            assert len(quality[field])==len(quality["domain__"+field])==len(order)
        pos={o:i for i,o in enumerate(order)}
        for r in evidence["candidates"]:
            index=pos[r["ordinal"]]
            if r["binding"]=="BOUND_CANDIDATE_CLOCKED":
                assert r["native"]==r["decoded_native"] and r["model_available_at"] and r["currency"]
            else:
                assert all(state=="HELD_UNKNOWN" for state in r["fields_before_vintage_selection"].values())
            for field,state in r["fields_before_vintage_selection"].items():
                by_state[state]+=1
                if state=="SOURCE_MISSING":
                    assert fact[field][index].as_py() is None and quality[field][index].as_py() in (1,2,3)
                    assert quality["domain__"+field][index].as_py()==0
            card["candidate_entries"]+=1
        for r in evidence["diagnostic_only_or_unscoped"]:
            assert r["ordinal"] in pos and r["usable_value"] is False
            card["diagnostic_only_or_unscoped"]+=1
    assert len(seen)==180986 and len(s.index)==177
    assert s.locate(min(seen))["physical"]["ordinal"]==min(seen)
    assert s.locate(max(seen))["physical"]["ordinal"]==max(seen)
    ledger=read_owned(s.members["source_read_ledger.jsonl"])
    events=[json.loads(l) for l in ledger.splitlines()]
    begins={e["path"]:e["expected_bytes"] for e in events if e["status"]=="READ_STARTED" and e["role"]=="prepared"}
    ends={e["path"]:e["actual_bytes"] for e in events if e["status"]=="READ_RETURNED" and e["path"] in begins}
    assert begins==ends and len(ends)==535 and sum(ends.values())==39140529
    print(json.dumps(dict(status="OWNED_CANDIDATE_TYPED_READBACK_PASS",pid=os.getpid(),typed_ordinals=len(seen),
              lanes=531,parts=177,eligibility_states=19*21052,**card,candidate_fields=by_state,
              source_reopens=0,formula_calls=0,effects=False),ensure_ascii=False))


if __name__=="__main__":
    main()

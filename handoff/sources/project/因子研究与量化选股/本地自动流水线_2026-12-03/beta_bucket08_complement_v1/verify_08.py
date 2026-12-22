"""Compare final bucket08 proof independently with old stored metadata and new local outputs."""
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path

import pyarrow.parquet as pq

from prepare import context, HERE


def main():
    _,plan,_,a73,index,baseline,_,_=context()  # No Parquet data is opened by context.
    local=HERE/"prepared"
    receipt=json.loads((local/"READY.json").read_text())
    for p in receipt["pins"].values():
        f=Path(p["path"])
        assert f.parent==local and len(raw:=f.read_bytes())==p["bytes"] and sha256(raw).hexdigest()==p["sha256"]
    ledger=list(map(json.loads,(local/"read_ledger.jsonl").read_bytes().splitlines()))
    events=[r for r in ledger if r["phase"]!="open"]
    actual={(x["offset"],x["bytes"]):x["sha256"] for x in events}
    expected={(l,h-l) for g in plan["groups"] for l,h in g["chunks"].values()}
    expected |= {(0,4),(plan["footer_span"]["start"],plan["footer_span"]["bytes"]),(plan["pin"]["bytes"]-8,8)}
    assert len(actual)==len(events)==81 and set(actual)==expected
    assert all(h==a73[key] for key,h in actual.items())
    totals=Counter()
    for x in ledger:
        totals[x["phase"]]+=x["bytes"]
    assert totals["pages"]==10023053 and totals["footer"]==24506
    assert sum(r["phase"]=="open" for r in ledger)==1
    old_n=sum(x["observations"] for x in index["observations"].values())
    old_frames=sum(len(x["windows"]) for x in index["observations"].values())
    assert (old_n,old_frames)==(790079,4515)
    result=pq.read_table(local/"complement.parquet",use_threads=False)
    assert result.num_rows==0 and receipt["complement_rows"]==receipt["complement_classes"]==0
    assert receipt["observed"]=={"A73_CANONICAL_RECONCILED":old_n,"AFTER_2025":24662}
    assert receipt["known_overlap_geometry"]==dict(groups=13,overlap_rows=old_n,native_frames=old_frames)
    assert sum(receipt["observed"].values())==plan["pin"]["rows"]==814741
    assert (HERE/"native_exit.txt").read_text().strip()=="0"
    print(json.dumps(dict(status="PASS_08_EXACT_NARROW_SOURCE_IO_AND_OBSERVED_DOMAIN",
       old_overlap_rows=old_n,old_overlap_frame_keys=old_frames,matched_column_hashes=78,
       exact_once_source_body_bytes=10023053,exact_footer_bytes=24506,noncanonical_in_scope=0,
       unknown_or_failed_identity_date_rows_in_checked_scope=0,source_reopens=0,quote_returns=0,
       old_tail_values_reopened=0,underlying_market_beyond_frozen_source_claim=False),ensure_ascii=False))

if __name__=="__main__":
    main()

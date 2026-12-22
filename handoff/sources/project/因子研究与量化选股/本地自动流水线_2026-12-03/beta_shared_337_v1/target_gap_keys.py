"""Record exact target input gaps from new owned target keys, without source quotes."""
import json
from pathlib import Path
import io

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from verify import HERE,owned,month_digest,need
from common import doc,pin,read

def main():
    receipt=doc(pin(HERE/"INPUT_READY.json"))
    audit=doc(pin(HERE/"verification.json"))["month_details"]
    axis=doc(receipt["target_scope"])["axis"]
    with np.load(io.BytesIO(read(axis)),allow_pickle=False) as a:
        row={m:i for i,m in enumerate(a["periods"])}
        ids=a["ids"]
        missing={}
        for m in audit:
            mask=np.unpackbits(a["next_session_eligible"][row[m.replace("-","")]],count=len(ids),bitorder="little")
            missing[m]=set(map(int,ids[mask==1]))
    for ref in receipt["buckets"]:
        b=json.loads(owned(ref))
        m=json.loads(owned(b["parts"]))
        data=pq.read_table(pa.BufferReader(owned(m["input_parts"]["target_observed_months.parquet"])),
                           columns=["native","month"],use_threads=False)
        for native,month in zip(data["native"].to_pylist(),data["month"].to_pylist(),strict=True):
            missing[month].discard(native)
    keys=[]
    for m,n in missing.items():
        detail=audit[m]
        need(len(n)==detail["eligible_without_observed_month_input"] and
             month_digest(n)==detail["eligible_without_observation_key_sha256"],"exact target gap key hash")
        keys.extend(dict(month=m,native=native,reason="NO_OBSERVED_MONTH_INPUT_IN_STAGED_CARRIER",
                    actual_available_at=None,actual_published_at=None,proven_source_null=False) for native in sorted(n))
    p=HERE/"TARGET_INPUT_GAPS.json"
    with p.open("x") as f:
        json.dump(dict(keys=keys,total=len(keys),source_reopens=0,betas_computed=0,effects=False),f,
                  ensure_ascii=False,indent=2);f.write("\n")
    print(json.dumps(dict(total=len(keys),scope="local target key-only readback",source_reopens=0)))
if __name__=="__main__":
    main()

"""Read D115's exact bucket and the exact frozen expectation for the seven reported mismatches."""
from fractions import Fraction
import gzip
from hashlib import sha256
from pathlib import Path
import json
import os
import sys

import pyarrow as pa
import pyarrow.compute as pc

HERE=Path(__file__).resolve().parent
PIPE=HERE.parents[2]
NUM=PIPE.parent/"研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1"
EVIDENCE=PIPE/"adapters/runs/fiscal162.201206.201207"
ORACLE=NUM/"C_财报162逐年独立预期通用适配_v118/runs/year_2012_v1"
READER=NUM/"C_财报列式共享依赖独立读取验收准备_v107/D107_schema_adapter_v1"
SCHEMA=NUM/"D_财报共享依赖列式存储校准_v107/schema.json"
SYMBOL="SHARADAR:199583"
MONTH="201206"
SOURCES={f"OSAP:2026.10:{s}" for s in ("OPLeverage","currat","depr","quick","salecash","saleinv","salerec")}
SCORE="2012-07-02T20:00:01+00:00"
opens=[]


def checked(ref):
    p=Path(ref["path"])
    assert p.resolve()==p and not any("dependency_windows" in s for s in p.parts)
    assert p.stat().st_size==ref["bytes"]<=4<<20 and p not in {x["path"] for x in opens}
    with p.open("rb") as f:
        b=f.read(ref["bytes"]+1)
    assert len(b)==ref["bytes"] and sha256(b).hexdigest()==ref["sha256"]
    opens.append(ref | {"path":p})
    return b


def key(r):
    return tuple(r[k] for k in ("source_id","security_id","period_id","signal_available_at"))


def main():
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    config=json.loads((PIPE/"adapters/production_runtime_v1/queue_adoption_bundle_v2.json").read_bytes())
    ctl=config["adapter_controls"]
    schema=json.loads(checked(ctl["fiscal_codec"]))
    assert ctl["fiscal_codec"]["path"]==str(SCHEMA)
    manifest=json.loads(checked(ctl["fiscal_reader_manifest"]))
    for name,ref in manifest["members"].items():
        if Path(ref["path"]) in (READER/"adapter.py",READER.parent/"reader_core.py"):
            checked(ref)
    sys.path.insert(0,str(READER))
    from adapter import Partition
    sys.path.pop(0)
    ready=json.loads((EVIDENCE/"RESULT_READY.json").read_bytes())
    bucket=int(SYMBOL.split(":")[1])%64
    folder=EVIDENCE/"period=201206"/f"bucket={bucket:02d}"
    ref=ready["commits"][MONTH]["commits"][str(bucket)]
    assert ref["path"]==str(folder/"commit.json")
    commit=json.loads(checked(ref))
    assert len(commit["files"])==7
    buffers={}
    for n,pin in commit["files"].items():
        assert pin["path"]==str(folder/(n+".parquet"))
        buffers[n]=checked(pin)
    part=Partition(schema,buffers)
    actual={}
    for b in part.facts.iter_batches(batch_size=4096,use_threads=False):
        mask=pc.and_(pc.equal(b.column(b.schema.get_field_index("security_id")),SYMBOL),
                     pc.is_in(b.column(b.schema.get_field_index("source_id")),value_set=pa.array(sorted(SOURCES))))
        for p in b.filter(mask).to_pylist():
            row=part.row(p)
            k=key(row)
            assert k not in actual
            actual[k]=row
    assert set(actual)=={(s,SYMBOL,MONTH,SCORE) for s in SOURCES}
    index=json.loads((NUM/"C_财报188月逐年独立预期实际执行_v119/monthly_handoff_index.json").read_bytes())
    expect_ref=index["months"][MONTH]["output"]
    assert expect_ref["path"]==str(ORACLE/"201206.ndjson.gz") and expect_ref["sha256"]=="440d3d48f8cb4f094664e8e087fb85d52d121a629703260c81c01cc85bd18007"
    expected={}
    for row in map(json.loads,gzip.decompress(checked(expect_ref)).splitlines()):
        k=key(row)
        if k in actual:
            assert k not in expected
            expected[k]=row
    assert set(expected)==set(actual)
    rows=[]
    for k,a in sorted(actual.items()):
        e=expected[k]
        assert a["state"]==e["state"]=="FINITE" and (av:=Fraction(a["raw_exact"]))!=(ev:=Fraction(e["raw_exact"]))
        rows.append(dict(key=k,actual_raw_exact=str(av),expected_raw_exact=str(ev),actual=a,expected=e))
    summary=dict(pid=os.getpid(),exact_scope=[SYMBOL,MONTH,SCORE],target_bucket=bucket,keys=7,
                 bounded_reads=[r|{"path":str(r["path"])} for r in opens],prepared_body_reads=0,
                 recomputations=0,effects=False,rows=rows)
    with (HERE/"seven_rows.json").open("x") as f:
        json.dump(summary,f,ensure_ascii=False,indent=2)
        f.write("\n")
    for x in rows:
        a,e=x["actual"],x["expected"]
        print(x["key"][0],x["actual_raw_exact"],x["expected_raw_exact"],
              list(a),list(e),len(a.get("used",[])),len(e.get("used",[])))
    print("PID",summary["pid"],"reads",len(opens),"bytes",sum(x["bytes"] for x in opens))

if __name__=="__main__":
    main()

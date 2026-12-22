"""Load the accepted 192707 runtime inside a read-bounded private experiment."""
from datetime import date
from hashlib import file_digest,sha256
import json
import os
from pathlib import Path
import re
import struct
import sys

HERE=Path(__file__).resolve().parent
TECH=HERE.parent
ROOT=HERE.parents[4]
W11=TECH/"wave11"
V3=TECH/"wave9/std5_full_year_candidate_v3"
OUTPUT=V3/"outputs/native_year"
V3_LOG=V3/"state/attempts/price265_std5_v3_2010_03_192707/compute-001/worker.log"
N=192707
PY=ROOT/".venv-qlib/bin/python"
KINDS=tuple(sorted(("HT","MAMA","STC")))
SOURCES={"HT":"TALIB::HT_DCPHASE","MAMA":"TALIB::MAMA","STC":"TALIB::STC"}
MAX_RSS=1<<30


def need(ok,message):
    if not ok:
        raise ValueError(message)


def wire(data):
    return json.dumps(data,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False).encode()


def digest(data):
    return sha256(wire(data)).hexdigest()


def load(path):
    return json.loads(path.read_bytes())


def pin(path):
    with path.open("rb") as f:
        return dict(path=str(path),bytes=os.fstat(f.fileno()).st_size,sha256=file_digest(f,"sha256").hexdigest())


def check_pin(ref,path=None):
    p=Path(ref["path"])
    need((path is None or path==p) and p.resolve(strict=True)==p and pin(p)==ref,"EXACT_PIN "+str(p))
    return p


def save(path,value):
    with path.open("xb") as file:
        file.write(wire(value)+b"\n")
    return pin(path)


def runtime(*,committed=False):
    sys.path.insert(0,str(W11))
    import run
    sys.path.remove(str(W11))
    ref=load(W11/"MANIFEST.json")
    approved={Path(ref["calendar"]["path"]),OUTPUT/str(N)/"source_frame/window.parquet"}
    if committed:
        # Exact selected compact files to reach block 200 via the existing original shared-asset book.
        for offset in range(248,199,-4):
            for name in ("facts","clock","contract","envelope","evidence_refs","path_refs","shared"):
                approved.add(OUTPUT/str(N)/f"block_{offset:03}"/f"{name}.parquet")
        approved.add(OUTPUT/str(N)/"coordinate_window.parquet")
    def guard(event,args):
        need(event!="fcntl.flock","NO_PRODUCTION_LEASE")
        if event!="open" or not isinstance(args[0],(str,bytes,os.PathLike)):
            return
        path=Path(os.fsdecode(args[0])).resolve()
        if args[2]&(os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC):
            need(path.is_relative_to(HERE),"WRITE_OUTSIDE_WAVE12 "+str(path))
        if path.is_relative_to(ROOT) and path.suffix in {".parquet",".npz",".npy",".gz",".zip",".zst"}:
            need(path in approved or path.is_relative_to(HERE),"NEW_SOURCE_BODY_FORBIDDEN "+str(path))
    sys.addaudithook(guard)
    rt=run.context(run.engine("baseline"))
    return rt


def phase_dates(rt):
    history=[json.loads(line) for line in V3_LOG.read_text().splitlines()]
    starts=[e["prior_blocks"] for e in history if e.get("event")=="SEGMENT_START"]
    ends=[e["committed_blocks"] for e in history if "committed_blocks" in e]
    need(starts==[0,12,24,36,48,60] and ends==[12,24,36,48,60,63],"ORIGINAL_SIX_PHASE_GEOMETRY")
    return [rt["days"][251-4*start] for start in starts]


class Captured(Exception):
    pass


def native_inputs(rt,day):
    lane,api=rt["lane"],rt["api"]
    scoped=lane.MATCH.candidate.endpoint_scope(api,rt["bound"],rt["prov"],lane.PROFILE)
    view,slots,visible,opens=lane.PRODUCER.clip(rt["bound"],rt["cal"],rt["observed"],rt["opening"],rt["windows"],day)
    invoke=lane.PRODUCER.recursive_dispatch(rt["base"])
    anchor=lane.PRODUCER.anchor(api,view,slots,visible,rt["prov"])
    active,state,_=invoke.__globals__["prefix_view"](view,anchor,day)
    a=rt["lookup"][day]
    need(state is None and a["quote_ready_at"]==a["qualification_asof_at"]==slots[-1]["ready_at"],
         "ORIGINAL_C131_DATE_CLOCK_AND_ANCHOR")
    prepared=api.prepare(N,slots,visible,opens,provenance=rt["prov"])
    ctx=prepared.context
    sources=list(SOURCES.values())
    spec=api.engine.bind(prepared,[dict(period_id=day,observation_endpoint=day,signal_at=a["score_at"],
                                      output_ids=[f"SHARADAR:{N}"])],sources)
    q,=spec["schedules"]
    seed=prepared.index[active]
    blobs={}
    details={}
    with lane.MATCH.candidate.using_reuse(api,scoped) as pool, api.engine.public.session(),api.engine.recursive.isolated():
        def capture(name,values,build):
            need(all(type(v) is float and __import__("math").isfinite(v) for v in values),
                 "ORIGINAL_TYPED_FINITE_BINARY64")
            blob=struct.pack(f">{len(values)}d",*values)
            label=name[1] if name[0]=="ht" else "STC"
            need(label==scanning and name[2][3]==seed and len(values)==q["index"]-seed+1,
                 "SAME_ORIGINAL_B28_PREFIX_BINDING")
            blobs[label]=blob
            details[label]=dict(label=label,source=SOURCES[label],origin=api.origin,seed=active,
                 seed_index=seed,terminal_session=day,terminal_index=q["index"],bars=len(values),
                 input_binary64_sha256=sha256(blob).hexdigest(),scope=list(name[2]),score_at=a["score_at"])
            raise Captured(label)
        pool.get=capture
        for scanning in KINDS:
            ctx.reset(f"SHARADAR:{N}",q)
            try:
                api.engine.recursive.evaluate(api.engine.rec["records"][SOURCES[scanning]],ctx,seed,api.engine.runtime)
            except Captured as signal:
                need(str(signal)==scanning,"WRONG_INTERCEPTED_NUMERIC_REQUEST")
            else:
                raise ValueError("MISSING_ACTUAL_CACHE_KEY "+scanning)
    return details,blobs


def endpoint(rt,day,*,restored=None,observe=None):
    lane,api=rt["lane"],rt["api"]
    scoped=lane.MATCH.candidate.endpoint_scope(api,rt["bound"],rt["prov"],lane.PROFILE)
    view,slots,visible,opens=lane.PRODUCER.clip(rt["bound"],rt["cal"],rt["observed"],rt["opening"],rt["windows"],day)
    invoke=lane.PRODUCER.recursive_dispatch(rt["base"])
    with lane.MATCH.candidate.using_reuse(api,scoped) as pool:
        pool.require_scope(lane.MATCH.candidate.endpoint_scope(api,view,rt["prov"],lane.PROFILE))
        if restored:
            pool.trajectories.update(restored(scoped,pool))
        if observe:
            observe("before",pool)
        app=rt["lookup"][day]
        prefix=rt["batch"].NativePrefix(rt["rt"],N,slots,visible,opens,rt["prov"])
        rows=prefix.rows([app],[day],rt["routes"])
        rows.extend(invoke(api,view,slots,visible,opens,rt["prov"],[app],rt["recursive"],
                           stc_profile=lane.PRODUCER.STC_PROFILE))
        rt["core"].validate_rows(rows,rt["plan"],{})
        rows.sort(key=lambda row:tuple(row[k] for k in lane.KEY))
        catalog={(r["source_id"],v) for r in rt["plan"]["sources"] for v in r["components"]}
        need({tuple(row[k] for k in lane.KEY) for row in rows}==lane.expected_grid(catalog,N,[day])
             and len(rows)==316 and all(row["actual_published_at"] is None and row["actual_available_at"] is None
                                       for row in rows),"EXACT_FULL_PRICE265_CLOCK_AND_KEYS")
        if observe:
            observe("after",pool)
        return rows,dict(pool.counts)

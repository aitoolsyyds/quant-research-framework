"""Compute the six single-security daily definitions from pinned local carriers."""
from __future__ import annotations

import argparse
from collections import Counter
from contextlib import ExitStack
from datetime import timedelta
from hashlib import sha256
import gzip
import io
import json
from math import isfinite
import os
from pathlib import Path
import resource
import shutil
import sys

import numpy as np
import pyarrow as pa

from support import (CAPS,C47,CARRIER,CTL,HERE,PIPELINE,SOURCES,STATE_CODES,SUPPLY,UNITS,VERSION,
                     clock,consume,document,head,key,load,need,pin,save,wire)


def peak():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (1 if sys.platform=="darwin" else 1024)


def request(path,digest,out):
    need(path.is_absolute() and path.resolve()==path and path.is_relative_to(HERE) and
         out.is_absolute() and out.resolve()==out and out.parent==HERE/"outputs" and not out.exists(),
         "owned_new_run_location")
    ref=pin(path)
    need(ref["sha256"]==digest,"exact_request_digest")
    body=document(ref)
    head(body)
    need(body["output"]==str(out) and body["mode"] in {"synthetic","prepared_real"},"exact_request_scope")
    if body["mode"]=="synthetic":
        need(body["origin"]=="ARTIFICIAL" and body["execution_enabled"] is False and
             path.parent.parent==HERE/"synthetic","artificial_isolation")
        carrier=body["carrier"]
        numeric=[carrier["qual_npz"],carrier["calendar"],*carrier["parts"]]
        need(all(Path(r["path"]).is_relative_to(path.parent) for r in numeric),"artificial_carrier_roots")
    else:
        need(body["origin"]=="REAL" and body["execution_enabled"] is True,"real_execution_not_adopted")
        carrier=document(body["plan"])
        head(carrier)
        need(body["plan"]["path"]==str(HERE/"FIRST_BUCKET_PLAN.json"),"exact_first_candidate_plan")
        authority=Path(body["adoption"]["path"])
        need(authority.parent==CTL or authority.parent==PIPELINE/"controller_checks",
             "controller_one_time_adoption_location")
        need(Path(body["independent_ready"]["path"]).is_relative_to(PIPELINE/"validation") and
             os.environ.get("PIPELINE_TASK_ID")=="other39-daily6.44.2010" and
             os.environ.get("PIPELINE_RUN_MODE")=="fresh","bound_formal_scheduler_and_oracle")
        approval=document(body["adoption"])
        need(approval["status"]=="ADOPTED_OTHER39_DAILY6_FIRST_BUCKET" and
             approval["plan"]==body["plan"] and approval["independent_ready"]==body["independent_ready"] and
             approval["efficacy_authorized"] is False and approval["raw_archive_opens"]==0,
             "one_time_real_scope_adoption")
        gold=document(body["independent_ready"])
        need(gold["status"]=="OTHER39_DAILY6_INDEPENDENT_EXPECTED_READY" and
             gold["origin"]=="REAL" and gold["plan"]==body["plan"] and gold["effects"] is False,
             "independent_ready_scope")
    return ref,body,carrier


def check_input_model(carrier,body):
    need(carrier["code"]["runtime"]["path"]==str(C47/"runtime.py") and
         carrier["code"]["runtime_request"]["path"]==str(C47/"readset_plan.json") and
         carrier["code"]["supply"]["path"]==str(SUPPLY) and
         carrier["code"]["carrier"]["path"]==str(CARRIER/"annual.py"),"effective_callable_paths")
    document(carrier["code"]["runtime_request"])
    need(carrier["caps"]==CAPS and {r["source_id"] for r in carrier["sources"]}==set(SOURCES),
         "full_source_scope_and_prior_budget")
    for control in carrier.get("controls",[]):
        document(control)
    req=dict(carrier,mode=body["mode"],year=carrier["scope"]["year"],bucket=carrier["scope"]["bucket"])
    refs=[req["qual_npz"],req["calendar"],*req["parts"]]
    need(len({r["path"] for r in refs})==len(refs) and
         sum(r["bytes"] for r in refs)==req["logical_encoded_bytes"]<=CAPS["logical_input_bytes"],
         "unique_bounded_prepared_inputs")
    return req


def cutoff_apps(apps,calendar):
    index={r["date"]:r for r in calendar}
    need(len(index)==len(calendar) and [r["date"] for r in calendar]==sorted(index),"calendar_unique_order")
    result={}
    for app in apps:
        session=app["observation_session"]
        c=index[session]
        need(app["actual_available_at"] is app["actual_published_at"] is None and
             clock(app["qualification_asof_at"])==clock(app["quote_ready_at"])==clock(c["ready_at"]) and
             clock(app["score_at"])==clock(c["ready_at"])+timedelta(seconds=1) and
             clock(c["close_at"])<clock(c["ready_at"]),"qualification_quote_score_model_mismatch")
        result[session]=app
    return result


def prefix_windows(index,lower,upper,expected):
    observed=index["observations"]
    result={}
    count=0
    for native,info in observed.items():
        subset=[w for w in info["windows"] if w["day_end"]>=lower and w["day_start"]<=upper]
        count+=len(subset)
        result[native]=dict(info,windows=subset)
    need(count==expected,"shared_prepared_frame_set")
    return dict(index,observations=result)


def raw_by_date(raw,native,body,req):
    days={}
    ordinals=set()
    for q in raw:
        day=q["date"].isoformat()
        oid=q["source_row_id"]
        need(day not in days and type(oid) is int and oid>=0 and oid not in ordinals
             and q["native_security_id"]==native and q["source_namespace_id"]==1
             and q["published_at"] is q["available_at"] is None,
             "native_date_namespace_actual_or_duplicate_source_ordinal")
        if body["mode"]=="prepared_real":
            need("origin" not in q or q["origin"]=="REAL","mixed_real_carrier_origin")
        else:
            need(q["origin"]=="ARTIFICIAL","mixed_artificial_carrier_origin")
        days[day]=dict(q,date=day)
        ordinals.add(oid)
    return days


def quote_source(supply,native,cal,rows,covered,input_pin):
    def leaf(p,t,field):
        need(p==f"SHARADAR:{native}" and field in supply.PRICE_UNITS,"single_native_frozen_field_binding")
        c=cal[t]
        date=c["period_id"]
        q=rows.get(date)
        if q is None and covered:
            return None,"SOURCE_NULL",c["input_ready_at"],["NO_OBSERVATION_IN_ACCEPTED_CENSUS",native,date,field,input_pin]
        if q is not None:
            purpose=q[field+"_purpose_quality_ready"]
            bits = q["field_issue_mask"]
            need(type(bits) is int and type(purpose) is bool and purpose == ((bits&supply.PRICE_MASKS[field])==0),
                 "source_mask_and_purpose_flag_drift")
            v=q[field]
            domain=q[field+"_domain_ready"]
            need(domain is None if v is None else domain == (isfinite(v) and (v>=0 if field=="volume" else v>0)),
                 "source_domain_flag_drift")
        cell=supply.quote_leaf(q,field,date,c["input_ready_at"],c["input_ready_at"])
        state=cell["state"] if cell["state"]!="HELD" else cell["reason"]
        assumed=cell.get("assumed_at")
        return cell["value"],state,None if assumed is None else clock(assumed).isoformat(),cell.get("locator")
    return leaf


def calculate_native(core,source,rt,native,slots,days,apps,quotes,covered,input_pin,origin):
    name=f"SHARADAR:{native}"
    cal=[dict(period_id=r["date"],close_at=r["close_at"],input_ready_at=r["ready_at"]) for r in slots]
    bydate={r["period_id"]:i for i,r in enumerate(cal)}
    # These six descriptors cannot call rank or count. Failing here prevents an
    # accidental binding to any of the 26 reference-pool consumers.
    def forbidden(*unused):
        raise ValueError("single_security_source_cannot_consume_reference_pool")
    initial=days[0]
    def schedule(day):
        a=apps[day]
        return dict(period_id=day,asof_index=bydate[day],signal_available_at=a["score_at"],
                    output_ids=[name],eligibility_known_at=a["qualification_asof_at"])
    ctx=core.RealContext([name],cal,[{"members":[]} for _ in cal],schedule(initial),"daily",
                         test_only=origin=="ARTIFICIAL")
    ctx.dto["origin"]=origin
    ctx.pool=forbidden
    ctx.count_provider=forbidden
    ctx.leaf_provider=quote_source(source,native,cal,quotes,covered,input_pin)
    ctx.schedules={day:schedule(day) for day in days}
    requests={s:rt.c.request(s) for s in SOURCES}
    for day in days:
        for spec in SOURCES:
            ctx.reset(day)
            pos=bydate[day]
            calc, short=rt.c.daily(ctx,spec,pos)
            raw=calc.value(short,name,pos)
            used=[]
            for tag,native_key,index,field in sorted(ctx.refs):
                lo=pos-SOURCES[spec][0]+1
                need(tag=="LEAF" and native_key==name and field in SOURCES[spec][1] and lo<=index<=pos,
                     "unexpected_formula_dependency")
                loc=ctx.refs[tag,native_key,index,field]
                used.append(dict(field=field,observation=cal[index]["period_id"],locator=loc))
            _, split_fields = SOURCES[spec]
            held=sorted(set(ctx.unknown))
            status="HELD" if held else "SOURCE_NULL" if raw is None else "FINITE"
            value=None if held or raw is None else float(raw)
            need(value is None or isfinite(value),"finite_batch_output")
            max_input=None if ctx.max_clock is None else ctx.max_clock.isoformat()
            qual=ctx.schedule["eligibility_known_at"]
            a=requests[spec]
            yield dict(source_id=spec,component_id="raw",native_security_id=native,security_id=name,
                       period_id=day,origin=origin,state=status,raw=value,
                       exact_fraction=str(raw) if status=="FINITE" and hasattr(raw,"denominator") else None,
                       source_version=a["source_version"],project_version=a["project_version"],
                       parameters=a["parameters"],variant_key=a["variant_key"],unit="dimensionless",
                       economic_unit=UNITS[spec],units_by_field={f:source.PRICE_UNITS[f] for f in split_fields},
                       latest_input_available_at=max_input,qualification_model_at=qual,
                       latest_required_at=max([clock(qual)]+([clock(max_input)] if max_input else [])).isoformat(),
                       signal_available_at=ctx.schedule["signal_available_at"],actual_published_at=None,
                       actual_available_at=None,dependencies=used,input_manifest_sha256=input_pin,
                       reasons=held or (sorted(ctx.known_nulls) if raw is None else []),
                       known_undefined_reason=("SOURCE_OR_DOMAIN_UNDEFINED" if ctx.known_nulls else
                            "PROJECT_MATH_UNDEFINED") if status=="SOURCE_NULL" else None,effects=False)


def compute(request_ref,body,carrier,out):
    req=check_input_model(carrier,body)
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    core=load(req["code"]["runtime"],"_other39_c47_runtime")
    rt=core.Runtime()
    source=load(req["code"]["supply"],"_other39_d67_supply")
    backing=load(req["code"]["carrier"],"_other39_shared_annual_carrier")
    frame=load(req["code"]["frame"],"_other39_c89_frame_hash")
    declared={r["source_id"]:r for r in req["sources"]}
    for sid,(window,fields) in SOURCES.items():
        a=rt.c.request(sid)
        b=declared[sid]
        need(all(a[k]==b[k] for k in ("source_version","project_version","parameters","variant_key")) and
             b["window"]==window and tuple(b["fields"])==fields,"actual_runtime_registered_definitions")
    calendar_raw=consume(req["calendar"],CAPS["control_bytes"])
    if body["mode"]=="synthetic":
        calendar=json.loads(calendar_raw)["calendar"]
    else:
        calendar=load(req["code"]["calendar"],"_other39_exact_public_calendar").as_sessions(calendar_raw)
    scope=req["scope"]
    days=[r for r in calendar if scope["calendar_start"]<=r["date"]<=scope["last_session"]]
    index=document(req["qual_index"])
    mask=consume(req["qual_npz"],req["mask_encoded_cap"])
    with np.load(io.BytesIO(mask),allow_pickle=False) as arr:
        apps,targets=backing.selected_targets(req,index,{k:arr[k] for k in ("native","date","state")},document(req["census"]))
        need(len(apps)==scope["observations"] and len(arr["native"])==scope["candidates"]
             if body["mode"]=="synthetic" else
             len(apps)==scope["observations"] and sum(int(n)%64==scope["bucket"] for n in arr["native"])==scope["candidates"],
             "roster_expected_area")
        all_counts=Counter(map(int,arr["state"][:,arr["native"]%64==scope["bucket"]].ravel()))
    apps=cutoff_apps(apps,days)
    require_study=set(apps)
    need(require_study and min(require_study)==scope["first_session"] and max(require_study)==scope["last_session"],
         "expected_observation_axis")
    nindex=document(req["native_index"])
    need(nindex["blocking_input_issues"] is False and not nindex["native_coverage_unresolved"] and
         not nindex["duplicate_native_date_rows"],"prepared_index_quality")
    narrowed=prefix_windows(nindex,scope["calendar_start"],scope["last_session"],req["exact_candidate_frame_count"])
    requirec={w["path"] for r in narrowed["observations"].values() for w in r["windows"]}
    need(requirec=={r["path"] for r in req["parts"]},"prepared_projected_file_set")
    out.parent.mkdir(exist_ok=True)
    need(shutil.disk_usage(out.parent).free>=CAPS["min_free_disk_bytes"]+CAPS["output_bytes"],"output_disk_floor")
    out.mkdir()
    pins=[]
    counters=Counter()
    observed=sha256()
    bytes_written=0
    with ExitStack() as stack:
        frames=backing.Frames(req,narrowed,stack,frame,CAPS["active_arrow_bytes"])
        for native,obs in sorted(targets.items()):
            seen=str(native) in nindex["observations"]
            proven_missing=native in nindex["natives_without_observations"]
            need(seen != proven_missing,"unknown_or_conflicting_native_observation_census")
            raw=frames.native(native,obs[-1])
            quotes=raw_by_date(raw,native,body,req)
            result=list(calculate_native(core,source,rt,native,days,obs,apps,quotes,seen or proven_missing,
                                         req["native_index"]["sha256"],body["origin"]))
            expected=len(obs)*6
            need(len(result)==expected and len({tuple(key(r)) for r in result})==expected,"owned_unique_source_endpoint_keys")
            for r in result:observed.update(wire(key(r))+b"\n")
            counters.update(r["state"] for r in result)
            data=gzip.compress(b"".join(wire(r)+b"\n" for r in result),mtime=0)
            need(bytes_written+len(data)+2**20<=CAPS["output_bytes"] and peak()<=CAPS["rss_bytes"],"bounded_production")
            path=out/f"native={native}.jsonl.gz"
            with path.open("xb") as f:f.write(data)
            bytes_written+=len(data)
            pins.append(dict(pin=pin(path,data),native=native,keys=expected))
        used_frames=len(frames.used)
        source_reads=frames.reads
    expected=sum(map(len,targets.values()))*6
    need(sum(counters.values())==expected==all_counts[STATE_CODES["ELIGIBLE"]]*6,"complete_roster_key_union")
    ready=dict(schema_version=1,status="PRODUCED_AWAITING_INDEPENDENT_CHECK",request=request_ref,
            origin=body["origin"],version=VERSION,scope=scope,states=counters,keys=expected,
            mask_counts={k:all_counts[v] for k,v in STATE_CODES.items()},partitions=pins,
            canonical_key_sha256=observed.hexdigest(),reads=dict(source_archives=0,
              prepared=source_reads,calendar=req["calendar"],mask=req["qual_npz"],row_groups=used_frames),
            source_count=6,bytes_written=bytes_written,peak_rss_bytes=peak(),pid=os.getpid(),effects=False)
    return save(out/"RESULT_READY.json",ready),ready


def cli():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("request",type=Path);p.add_argument("sha256");p.add_argument("output",type=Path)
    args=p.parse_args()
    ref,body,input_plan=request(args.request,args.sha256,args.output)
    r,report=compute(ref,body,input_plan,args.output)
    print(json.dumps(dict(ready=r,keys=report["keys"],pid=report["pid"],effects=False),ensure_ascii=False))


if __name__=="__main__":
    cli()

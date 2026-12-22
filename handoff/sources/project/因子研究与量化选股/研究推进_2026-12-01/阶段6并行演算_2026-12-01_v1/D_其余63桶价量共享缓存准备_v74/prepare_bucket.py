"""D74: one accepted typed base bucket -> the existing A73 full-schema cache."""
import argparse
import csv
import gzip
import io
import json
import os
from collections import Counter, defaultdict
from datetime import date, datetime
from pathlib import Path
import shutil
import sys
import time
import traceback
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

from build_plan import H, CTL, CAPS, digest, load, wire, write

START, END = date(1997,12,31), date(2025,12,31)
CONTROL_CAP = 64*2**20
REF_CAP = 301548
AUDIT_RESERVE = 2**20
PREPARED_CONTRACT = 'D74_SHARED_BASE_QUOTE_INPUT_V1'
FULL_SCHEMA = 'A73_SHARED_FULL_14_COLUMNS_NORMALIZED_V1'
CACHE_STATUS = 'D74_BUCKET_PREPARED_WAIT_INDEPENDENT_INPUT_QA'


def need(ok, message):
    if not ok:
        raise ValueError(message)


def stat(path):
    s = path.stat()
    return (s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns)


def read_pin(pin):
    path = Path(pin['path'])
    before = stat(path)
    need(path.resolve()==path and before[2]==pin['bytes'], 'PIN_PATH_OR_SIZE:'+path.name)
    data = path.read_bytes()
    need(stat(path)==before and len(data)==pin['bytes'] and digest(data)==pin['sha256'],
         'PIN_DATA_OR_STAT:'+path.name)
    return data


def settings():
    for key in ('OPENBLAS_NUM_THREADS','OMP_NUM_THREADS','VECLIB_MAXIMUM_THREADS','MKL_NUM_THREADS'):
        os.environ[key]='2'
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)


def checked_release(path, expected, stage):
    need(path.parent==CTL and path.resolve()==path and path.suffix=='.json'
         and 0 < path.stat().st_size <= 65536,'EXACT_CONTROLLER_PATH')
    raw, first = load(path,expected)
    ticket = json.loads(raw)
    prep, preparation = load(H/'delivery_manifest.json',ticket['manifest_sha256'])
    code = json.loads(prep)['members']
    need(ticket['status']==stage and ticket['factor_label_effect_authorized'] is False,
         'INPUT_ONLY_RELEASE_REQUIRED')
    for filename in ('prepare_bucket.py','build_plan.py','market_plan.json','prepare_atoms.py'):
        need(Path(code[filename]['path'])==H/filename,'EXACT_D74_CODE_ROOT')
    for filename in ('prepare_bucket.py','build_plan.py','prepare_atoms.py'):
        read_pin(code[filename])
    plan_pin = code['market_plan.json']
    need(ticket['market_plan_sha256']==plan_pin['sha256'],'D74_RELEASE_PLAN_PIN')
    plan=json.loads(read_pin(plan_pin))
    return ticket,first,preparation,plan


def a73_components(plan, out, body, footer):
    # Reuse the frozen functions. H and caps are private module globals of this process.
    pth = Path(plan['a73_code']['path'])
    import importlib.util
    spec = importlib.util.spec_from_file_location('_d74_frozen_a73',pth)
    a = importlib.util.module_from_spec(spec)
    exec(compile(read_pin(plan['a73_code']),str(pth),'exec'),vars(a))
    a.H=out
    a.CAP=dict(control=CONTROL_CAP,body=body,footer=footer,references=REF_CAP,
               rss=CAPS['rss_bytes'],output=CAPS['output_bytes']-AUDIT_RESERVE,disk=CAPS['disk_reserve_bytes'],threads=2)
    rx=a.Inputs()
    return a,rx


def projection_components(a,rx):
    p = rx.import_member('_d74_a68_projection',a.A68,'projection_domain.py')
    g = a.module('_d74_g2',a.G2/'legacy_stocks.py',rx.read(a.G2/'legacy_stocks.py',a.LEGACY))
    desc=rx.json(a.G2/'source_descriptor.json',a.DESC)
    g2=object.__new__(g.LegacyStocks)
    g2.spec=desc
    schema=pa.schema([*p.SCHEMA,('open',pa.float64()),('open_purpose_quality_ready',pa.bool_()),('open_domain_ready',pa.bool_())])
    return p,g2,desc,schema


def timeline(raw):
    with gzip.open(io.BytesIO(raw),'rt',encoding='utf-8',newline='') as stream:
        rows = list(csv.DictReader(stream))
    dates=[date.fromisoformat(x['session_date']) for x in rows]
    closes=[datetime.fromisoformat(x['close']) for x in rows]
    need(dates==sorted(set(dates)) and all(t.utcoffset() is not None for t in closes),
         'STRICT_ORDERED_DATE_AND_AWARE_CLOSE')
    return dates,closes


def exact_calendar(calendar_bytes):
    dates,closes=timeline(calendar_bytes)
    following={d:(n,t) for d,n,t in zip(dates[:-1],dates[1:],closes[1:],strict=True) if START<=d<=END}
    need(END in following and following[END][0]==date(2026,1,2) and len(following)<=7400,
         'MODEL_NEXT_SESSION_THROUGH_2026_01_02')
    return {d:clock for d,(_,clock) in following.items()}


def check_footer(c,meter,part,cols):
    md,end=c.parquet_footer(meter)
    evidence=part['source_identity']['footer_span']
    sizes=part['pin']
    events=meter.record['events']
    need(md.num_row_groups==sizes['row_groups'] and md.num_rows==sizes['rows']
         and end==evidence['start'] and len(events)==3
         and events[-1]['offset']==end and events[-1]['bytes']==evidence['bytes']
         and events[-1]['sha256']==evidence['sha256'],'EXACT_PREBODY_FOOTER')
    schema=md.schema.to_arrow_schema()
    for g in part['groups']:
        rg=md.row_group(g['row_group'])
        need(rg.num_rows==g['rows'] and all(list(c.chunk(rg,k,schema.get_field_index(k),end))==g['chunks'][k]
               for k in cols),'EXACT_RG_COLUMN_SPAN')
    return md,schema


def exact_reads(spans,events):
    # RangeFile rejects out-of-window reads; also reject duplicates/holes that sum to the same byte count.
    def merged(xs):
        result=[]
        for lo,hi in sorted(xs):
            if result and lo < result[-1][1]:
                return None
            if result and lo==result[-1][1]:
                result[-1]=(result[-1][0],hi)
            else:
                result.append((lo,hi))
        return result
    actual=[(e['offset'],e['offset']+e['bytes']) for e in events if e['bytes']]
    return all(e['phase']=='body' for e in events) and bool(actual) and merged(actual)==merged(spans)


def audit_and_select(p,raw,bucket,canonical,census,counts):
    # Scan identity/date controls over each physical row. Only the native, bucket and
    # date determine inclusion; field quality must never remove the rest of a bar.
    ids=raw['permaticker'].to_pylist()
    days=raw['date'].to_pylist()
    accepted=set()
    for n,d in zip(ids,days,strict=True):
        axis=('UNBOUND_NATIVE' if n is None or n<=0 else
              'WRONG_BUCKET' if n%64!=bucket else
              'CANONICAL_A66' if n in canonical else 'PROVIDER_ONLY_OUTSIDE_A66')
        time_state=('UNKNOWN_DATE' if d is None else 'BEFORE' if d<START else 'AFTER' if d>END else 'IN_RANGE')
        census[n][axis+':'+time_state]+=1
        counts['date_'+time_state]+=1
        counts['axis_'+axis]+=1
        if time_state=='IN_RANGE' and axis in ('CANONICAL_A66','PROVIDER_ONLY_OUTSIDE_A66'):
            accepted.add(n)
            counts['retain_'+axis]+=1
        if (time_state in ('IN_RANGE','UNKNOWN_DATE') and axis in ('UNBOUND_NATIVE','WRONG_BUCKET')
                or time_state=='UNKNOWN_DATE'):
            counts['unresolved_in_research_date_or_date_unknown']+=1
    return p.select(raw,dict.fromkeys(accepted,END))


def read_bounded_group(reader,meter,g,cols):
    spans=[g['chunks'][f][:2] for f in cols]
    meter.enable_body(spans)
    before=len(meter.record['events'])
    raw=reader.read_row_group(g['row_group'],columns=cols,use_threads=False)
    need(raw.column_names==cols and len(raw)==g['rows']
         and exact_reads(spans,meter.record['events'][before:]),'RG_EXACT_ONCE')
    return raw


def make_index(run_id,selected,ever,counts,out_idx,phys):
    base={str(n):dict(observations=sum(r['rows'] for r in windows),windows=windows,
                     ever_nasdaq_candidate=n in ever)
          for label,windows in out_idx.items() if (n:=int(label)) in selected}
    extra={str(n):dict(observations=sum(r['rows'] for r in windows),windows=windows,
                      ever_nasdaq_candidate=False,census_role='PROVIDER_ONLY_OUTSIDE_A66')
           for label,windows in out_idx.items() if (n:=int(label)) not in selected}
    alleged_missing=sorted(selected-set(map(int,base)))
    bad_identity=counts['unresolved_in_research_date_or_date_unknown']
    clocks_bad=counts['assumed_clock_nonmatching_calendar']+counts['outside_frozen_calendar_observations']
    dup=counts['duplicate_native_date_observations']
    absence=alleged_missing if not bad_identity else []
    unresolved=alleged_missing if bad_identity else []
    return dict(run_id=run_id,observations=base,provider_only_observations=extra,
                source_carriers={f'1:{g["row_group"]}':dict(start=g['file_row_start'],rows=g['rows']) for g in phys},
                accepted_range=[START.isoformat(),END.isoformat()],
                native_reference_only=sorted(selected-ever),
                natives_without_observations=absence,native_coverage_unresolved=unresolved,
                base_clock_inconsistency_rows=clocks_bad,unknown_assumed_clocks=counts['assumed_clock_unknown'],
                duplicate_native_date_rows=dup,blocking_input_issues=bool(bad_identity or clocks_bad or dup),
                provider_reference_domain='Base typed native observations only; overlay and other vendor assets out of scope.')


def execute(args):
    ticket,release,manifest,plan=checked_release(args.release,args.release_sha256,'D74_EXACT_ONE_BUCKET_BASE_INPUT_RELEASED')
    b=args.bucket
    need(b!=8 and str(b) in plan['buckets'],'BUCKET08_PREPARED_REUSE_ONLY')
    row=plan['buckets'][str(b)]
    out=H/row['output_child']
    need(ticket['bucket']==b and ticket['output_child']==out.name and ticket['part_sha256']==row['part_sha256']
         and ticket['source_body_bytes']==row['body_bytes'] and ticket['source_footer_bytes']==row['footer_bytes']
         and ticket['caps']==CAPS and ticket['parallel_workers_max']==2,'EXACT_RELEASE_BUCKET_AND_CAPS')
    need(not out.exists() and not out.is_symlink() and shutil.disk_usage(H).free>=CAPS['disk_reserve_bytes']+CAPS['output_bytes'],
         'EXISTING_ATTEMPT_OR_DISK_RESERVE')
    a,rx=a73_components(plan,out,row['body_bytes'],row['footer_bytes'])
    source=Path(row['path'])
    expected=tuple(row['source_stat'])
    cols=plan['columns']
    run_id=f'D74_B{b:02d}_'+uuid4().hex
    begin=time.monotonic()
    counts=Counter()
    census=defaultdict(Counter)
    out_idx=defaultdict(list)
    date_by_name=defaultdict(set)
    ordinals=set()
    groups=[]
    record=dict(path=str(source),opens=0,body_bytes=0,footer_bytes=0,events=[],groups=groups)
    out.mkdir()
    (out/'parts').mkdir()
    a.save(out/'started.json',dict(run_id=run_id,pid=os.getpid(),bucket=b,release=release,manifest=manifest,
                                   caps=CAPS,command=[sys.executable,*sys.argv]))
    stage='controls'
    try:
        part=next(p for p in rx.json(Path(plan['d62_readset']['path']),plan['d62_readset'])['physical_parts'] if p['pin']['bucket']==b)
        need(digest(wire(part))==row['part_sha256'] and part['pin']['path']==str(source)
             and tuple(part['source_identity']['before_after_stat'])==expected,'BOUND_PHYSICAL_PLAN')
        c=rx.import_member('_d74_a66_io',a.A66,'local_io.py')
        p,g2,desc,schema=projection_components(a,rx)
        accepted=rx.json(a.OPEN_RECEIPT,a.OPEN_SHA)
        need(accepted['status']=='ACCEPTED_EXACT_REAL_OPEN_INPUT_PROJECTION_NOT_PRICE_FACTORS','OPEN_ROLE_ACCEPTANCE')
        need(part['source_identity']['source_file_id']==desc['source']['source_file_id']
             and part['source_identity']['source_snapshot_id']==desc['source']['source_snapshot_id'],'SOURCE_SNAPSHOT_NOT_OVERLAY')
        calendar=exact_calendar(rx.read(Path(plan['calendar']['path']),plan['calendar'],'references'))
        selected,ever=set(row['candidate_ids']),set(row['ever_qualified_ids'])
        need(source.resolve()==source and stat(source)==expected and cols==[*p.COLUMNS,'open'],'BOUND_SOURCE_FILE_AND_COLUMNS')
        stage='footer'
        with source.open('rb',buffering=0) as fd:
            s=os.fstat(fd.fileno())
            record['opens']=1
            need((s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns)==expected,'SOURCE_STAT_ON_OPEN')
            meter=a.open_meter(c,fd,s.st_size,record)
            md,s_phys=check_footer(c,meter,part,cols)
            source_schema=a.schema_for_source(p,s_phys,cols)
            with pq.ParquetFile(pa.PythonFile(meter,mode='r'),metadata=md,pre_buffer=False) as reader:
                for g in part['groups']:
                    i=g['row_group']
                    stage=f'rg_{i:02d}'
                    a.save(out/f'{stage}_started.json',dict(source_group=i,body_before=record['body_bytes'],run_id=run_id))
                    raw=read_bounded_group(reader,meter,g,cols)
                    counts.update(source_rows_decoded=len(raw),source_arrow_bytes=raw.nbytes)
                    filtered,offset=audit_and_select(p,raw,b,selected,census,counts)
                    del raw
                    ready=a.convert(p,g2,desc,schema,filtered,offset,i,g['file_row_start'])
                    del filtered
                    need(ready['published_at'].null_count==ready['available_at'].null_count==len(ready)
                         and ready['ordinary_observation_ready'].null_count==len(ready),'ACTUAL_AND_OVERLAY_FIELDS_MUST_STAY_NULL')
                    counts['normalized_arrow_bytes']+=ready.nbytes
                    a.classify(ready,calendar,counts,date_by_name,ordinals)
                    for field in (*p.PRICES,'open'):
                        counts[field+'_purpose_quality_unknown']+=ready[field+'_purpose_quality_ready'].null_count
                        counts[field+'_domain_unknown']+=ready[field+'_domain_ready'].null_count
                    dest=out/'parts'/f'source_rg{i:02d}.parquet'
                    saved=a.write_native_groups(p,schema,ready,dest,run_id,i)
                    del ready
                    commit=dest.with_suffix('.commit.json')
                    a.save(commit,saved)
                    groups.append(dict(source_group=i,source_rows=g['rows'],selected_rows=saved['rows'],
                                       facts=saved['facts'],commit=a.pin(commit)))
                    for n,w in saved['records'].items():
                        out_idx[n].append(dict(w,source_group=i,path=str(dest),part_sha256=saved['facts']['sha256']))
                    need(a.rss()<=CAPS['rss_bytes'],'ACTUAL_RSS_CAP')
                    print(json.dumps(dict(stage='D74_RG_COMMITTED',pid=os.getpid(),bucket=b,rg=i,
                                          selected=saved['rows'],body_bytes=record['body_bytes'],rss_bytes=a.rss())),flush=True)
        need(stat(source)==expected and len(groups)==row['row_groups']
             and record['body_bytes']==row['body_bytes'] and record['footer_bytes']==row['footer_bytes'],'SOURCE_ONCE_COMPLETENESS')
        need(counts['source_rows_decoded']==row['physical_rows']
             and sum(x['selected_rows'] for x in groups)==len(ordinals)==counts['native_observed_rows']
             ==counts['retain_CANONICAL_A66']+counts['retain_PROVIDER_ONLY_OUTSIDE_A66'],'PHYSICAL_AND_RETENTION_CENSUS')
        stage='controls_output'
        ix=make_index(run_id,selected,ever,counts,out_idx,part['groups'])
        a.save(out/'native_index.json',ix)
        census_rows=[dict(native=n,counts=x) for n,x in sorted(census.items(),key=lambda x:(x[0] is None,x[0] or 0))]
        need(sum(sum(r['counts'].values()) for r in census_rows)==row['physical_rows'],'COMPLETE_INPUT_NATIVE_CENSUS')
        a.save(out/'native_census.json',dict(run_id=run_id,rows=census_rows,scope_date=plan['date_bounds'],
                                           fields_are_not_row_filters=True,count_reconciled=True))
        a.save(out/'input_contract.json',dict(source=desc['source'],unit_version=desc['unit_version'],units=desc['units'],
            assumed_model_id=desc['availability_model_id'],actual_available_at=None,actual_published_at=None,
            open_mask=a.OPEN_MASK,source_ordinal='original cleaned archive Parquet physical ordinal',
            carrier_namespace={'1':str(source)},raw_flags_preserved=True,
            base_only=True,overlay_namespace_2_used=False,provider_full_domain_certified=False))
        a.save(out/'source_read_ledger.json',dict(run_id=run_id,source=record,controls=rx.ledger,counts=counts,source_schema=source_schema,
            original_vendor_archive_opens=0,legacy_B5_or_overlay_opens=0,source_whole_file_hash=0,formula_calls=0))
        group_receipts=[dict(facts=r['facts'],commit=r['commit'],rows=r['selected_rows']) for r in groups]
        names=('native_index.json','native_census.json','source_read_ledger.json','input_contract.json')
        status='D74_BUCKET_PREPARED_WITH_INPUT_ISSUES' if ix['blocking_input_issues'] else CACHE_STATUS
        a.save(out/'INPUT_COMPLETE.json',dict(status=status,bucket=b,run_id=run_id,pid=os.getpid(),
            observations=len(ordinals),candidate_natives=len(selected),provider_only_natives=len(ix['provider_only_observations']),
            natives_without_observations=ix['natives_without_observations'],native_coverage_unresolved=ix['native_coverage_unresolved'],
            source_groups=group_receipts,controls=[a.pin(out/n) for n in names],public_references=plan['public_references'],
            counts=counts,peak_rss_bytes=a.rss(),elapsed_seconds=time.monotonic()-begin,strict_PIT_claim=False,
            consumer_certified=False,formula_calls=0))
        a.save(out/'INPUT_DATA_MANIFEST.json',dict(status=status,bucket=b,contract=PREPARED_CONTRACT,schema=FULL_SCHEMA,
            input_complete=a.pin(out/'INPUT_COMPLETE.json'),run_id=run_id,source_body_read_once=True,
            no_fallback_to_source=True,prepared_observation_rows=len(ordinals)))
        print(json.dumps(dict(stage=status,pid=os.getpid(),bucket=b,rows=len(ordinals),body_bytes=record['body_bytes'],
                              peak_rss_bytes=a.rss())),flush=True)
    except BaseException:
        failed=dict(stage=stage,pid=os.getpid(),run_id=run_id,source=record,controls=rx.ledger,
                    previous_commits=groups,counts=counts,rss_bytes=a.rss(),traceback=traceback.format_exc(),
                    recovery='Keep committed RGs; reconcile any read-started, uncommitted RG. No blind raw reread.')
        write(out/'failed.json',failed)
        raise


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--bucket',type=int,required=True)
    ap.add_argument('--release',type=Path,required=True)
    ap.add_argument('--release-sha256',required=True)
    args=ap.parse_args()
    settings()
    execute(args)


if __name__=='__main__':
    main()

"""One-bucket input preparation. Explicit release; no pricing formula evaluation."""
import argparse
from collections import defaultdict
import csv
from datetime import date, datetime, timezone
import gzip
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import resource
import shutil
import sys
import time

from supply import need

H=Path(__file__).resolve().parent
ROOT=H.parent
MIB=1<<20
CAP=32*MIB
RAW_START=date(1997,12,31)
RAW_END=date(2025,12,31)
LEGACY_BETA_LAST=date(2020,12,31)
CACHE_COLUMNS=('native_security_id','date','source_row_id','field_issue_mask',
               'assumed_available_at','carrier_physical_ordinal','closeadj','closeunadj',
               'open','high','low','close','volume','published_at','available_at')
BASE_PROJECTION=('permaticker','date','source_row_id','field_issue_mask','available_at',
                 'closeadj','closeunadj','open','high','low','close','volume')


def sha(b):return hashlib.sha256(b).hexdigest()


def identity(path):
    s=path.stat()
    return [s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns]


def rss():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)


def read_bound(pin, ledger, kind):
    path=Path(pin['path'])
    before=identity(path)
    need(before[2]==pin['bytes'] and ('stat' not in pin or pin['stat']==before),'FILE_PREOPEN_PIN')
    need(not any(x['path']==str(path) for x in ledger),'FILE_ONCE')
    cap=64*MIB if kind=='control' else 80*MIB
    used=sum(x['bytes'] for x in ledger if x['kind']==kind)
    need(used+before[2]<=cap,'CONTROL_OR_PREPARED_READ_CAP')
    entry=dict(path=str(path),kind=kind,bytes=0)
    ledger.append(entry)
    with path.open('rb') as stream:
        raw=stream.read(before[2]+1)
    entry['bytes']=len(raw)
    need(len(raw)==before[2] and sha(raw)==pin['sha256'] and identity(path)==before,'FILE_CONTENT_PIN')
    return raw


def mod(pin, ledger, name):
    b=read_bound(pin,ledger,'control')
    path=pin['path']
    spec=importlib.util.spec_from_file_location(name,path)
    m=importlib.util.module_from_spec(spec)
    sys.modules[name]=m
    exec(compile(b,path,'exec'),m.__dict__)
    return m


def parquet_shard(pa, pq, t, out, catalog):
    pending=out.with_suffix('.pending')
    pq.write_table(t,pending,compression='zstd',row_group_size=32768)
    size=pending.stat().st_size
    need(sum(x['bytes'] for x in catalog.values())+size+65536<=CAP,'OUTPUT_CAP')
    os.replace(pending,out)
    catalog[out.name]=dict(bytes=size,rows=t.num_rows,sha256=sha(out.read_bytes()),
                          schema=[(f.name,str(f.type)) for f in t.schema])


def base_blocks(pa,pq,pc,rng,part,columns,raw_ledger):
    path=Path(part['pin']['path'])
    expected=part['source_identity']['before_after_stat']
    need(identity(path)==expected,'RAW_SOURCE_STAT')
    need(part['pin']['bucket']!=8,'A73_ORIGINAL_BUCKET08_WILL_NEVER_OPEN')
    record=dict(path=str(path),body_bytes=0,footer_bytes=0,row_groups=[])
    raw_ledger.append(record)
    with path.open('rb',buffering=0) as stream:
        s=os.fstat(stream.fileno())
        need([s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns]==expected,'RAW_FD_SWAP')
        footer_hashes=[]
        class FrozenRanges(rng.RangeFile):
            def read(self,n=-1):
                result=super().read(n)
                if self.phase=='footer':
                    footer_hashes.append(sha(result))
                return result
        source=FrozenRanges(stream,s.st_size,part['footer_bytes'],part['body_bytes'])
        try:
            md,stop=rng.parquet_footer(source)
            prior=part['source_identity']['footer_span']
            need(stop==prior['start'] and md.num_rows==part['pin']['rows']
                 and md.num_row_groups==part['pin']['row_groups']
                 and source.counts['footer']==part['footer_bytes']
                 and footer_hashes[-1]==prior['sha256'],'RAW_FOOTER_EXACT_RANGE_AND_SHA')
            schema=md.schema.to_arrow_schema()
            for g in part['groups']:
                group=md.row_group(g['row_group'])
                need(group.num_rows==g['rows'] and all(list(rng.chunk(group,f,schema.get_field_index(f),stop))
                     ==g['chunks'][f] for f in columns),'RAW_RG_FROZEN_PHYSICAL_SPANS')
            with pq.ParquetFile(pa.PythonFile(source,mode='r'),metadata=md,pre_buffer=False) as reader:
                for g in part['groups']:
                    source.enable_body([tuple(g['chunks'][f][:2]) for f in columns])
                    start=source.counts['body']
                    tab=reader.read_row_group(g['row_group'],columns=columns,use_threads=False)
                    read=source.counts['body']-start
                    need(read==sum(g['chunks'][f][1]-g['chunks'][f][0] for f in columns)
                         and len(tab)==g['rows'],'ONE_READ_EXACT_RAW_RG')
                    record['row_groups'].append(dict(group=g['row_group'],bytes=read,rows=len(tab)))
                    ordinal=pa.array(range(g['file_row_start'],g['file_row_start']+len(tab)),pa.int64())
                    yield (tab.select(BASE_PROJECTION).append_column('typed_bucket_physical_ordinal',ordinal))
        finally:
            record.update(body_bytes=source.counts['body'],footer_bytes=source.counts['footer'],
                          range_ledger=source.events)
    need(identity(path)==expected,'RAW_SOURCE_EXIT_STAT')
    need(record['body_bytes']==part['body_bytes'],'RAW_SOURCE_COMPLETE')


def cached_blocks(pa,pq,plan,ledger):
    for pin in plan['bucket08_cache']:
        wb=read_bound(pin,ledger,'prepared')
        table=pq.read_table(pa.BufferReader(wb),columns=list(CACHE_COLUMNS),use_threads=False)
        need(table['published_at'].null_count==table['available_at'].null_count==len(table),
             'A73_ACTUAL_CLOCKS_MUST_STAY_NULL')
        names={'native_security_id':'permaticker','assumed_available_at':'available_at',
               'carrier_physical_ordinal':'typed_bucket_physical_ordinal'}
        names0=[c for c in CACHE_COLUMNS if c not in ('published_at','available_at')]
        yield table.select(names0).rename_columns([names.get(c,c) for c in names0])


def pool_geometry(np, plan, axes, bucket):
    ids,days,flags=(axes[name] for name in ('native','date','state'))
    need(len(ids)==21052 and flags.shape==(109,21052),'D66_FULL_CANONICAL_AXIS')
    offset={str(d):i for i,d in enumerate(days)}
    relevant=ids%64==bucket
    natives=set(int(v) for v in ids[relevant])
    by_anchor=defaultdict(set)
    month_targets=set()
    anchor_full=defaultdict(set)
    starts={}
    for row in plan['necessary_price_intervals']:
        left=row.get('earliest_price_session')
        if left:
            a=row['anchor']
            starts[a]=min(starts.get(a,left),left)
    nodes={n['key']:n for n in plan['nodes']}
    claims={(e['anchor'],e['use'],e['node']) for e in plan['edges']
            if e['use'] in ('DAILY_RANK_OR_SCALE','SELECTED_DELAYED_OUTPUT_ROSTER')}
    for a,kind,key in sorted(claims):
        node=nodes[key]
        eligible=ids[relevant & (flags[offset[node['date_key']]]==1)]
        if kind=='DAILY_RANK_OR_SCALE':
            by_anchor[a].update(int(v) for v in eligible)
        else:
            roster=set(int(v) for v in eligible)
            month_targets.update(roster)
            by_anchor[a].update(roster)
            anchor_full[a].update(roster)
    for a,anchor in plan['anchors'].items():
        by_anchor[a].update(n for n in anchor['selected_native_ids'] if n in natives)
    bounds=[(date.fromisoformat(starts[a]),date.fromisoformat(plan['anchors'][a]['endpoint']),v)
             for a,v in by_anchor.items()]
    return natives,month_targets,bounds,dict(anchor_full)


def prepare_tapes(parts, projection, dates, score, natives, month_targets, bounds, out):
    import numpy as np
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    inputs=[]
    raw_off_axis=0
    for block in parts:
        keys=pc.is_in(block['permaticker'],value_set=pa.array(sorted(natives),pa.int64()))
        times=pc.and_(pc.greater_equal(block['date'],pa.scalar(RAW_START)),
                      pc.less_equal(block['date'],pa.scalar(RAW_END)))
        axis=pc.fill_null(pc.and_(keys,times),False)
        raw_off_axis+=int(pc.sum(pc.fill_null(pc.and_(pc.invert(keys),times),False)).as_py() or 0)
        inputs.append(block.filter(axis))
        need(rss()<=1024*MIB,'INPUT_ACCUMULATION_RSS_CAP')
    source=pa.concat_tables(inputs)
    del inputs
    retain=pa.array(np.zeros(source.num_rows,dtype=bool))
    for start,end,members in bounds:
        in_pool=pc.is_in(source['permaticker'],value_set=pa.array(sorted(members),pa.int64()))
        in_period=pc.and_(pc.greater_equal(source['date'],pa.scalar(start)),
                          pc.less_equal(source['date'],pa.scalar(end)))
        retain=pc.or_(retain,pc.and_(in_pool,in_period))
    manifest={}
    market=source.filter(retain)
    clock_index=market.schema.get_field_index('available_at')
    market=market.set_column(clock_index,'assumed_available_at',market['available_at'])
    market=market.append_column('available_at',pa.nulls(len(market),pa.timestamp('ns',tz='UTC')))
    market=market.append_column('published_at',pa.nulls(len(market),pa.timestamp('ns',tz='UTC')))
    parquet_shard(pa,pq,market,out/'daily_quote_atoms.parquet',manifest)
    del market
    date_values=np.array([np.datetime64(r['session_date'],'D').astype(np.int64) for r in dates],dtype=np.int64)
    close_times=np.array([int(datetime.fromisoformat(r['close']).timestamp())*10**9 for r in dates],dtype=np.int64)
    day,months,qc=projection.derive(source,date_values,close_times,score)
    del source
    need(rss()<=1024*MIB,'V16_DERIVATION_RSS_CAP')
    if day.num_columns:
        extension=day.filter(pc.greater(day['date'],pa.scalar(LEGACY_BETA_LAST)))
        parquet_shard(pa,pq,extension,out/'beta_post2020_daily_atoms.parquet',manifest)
        del extension
        month_scope=pc.is_in(months['permaticker'],value_set=pa.array(sorted(month_targets),pa.int64()))
        parquet_shard(pa,pq,months.filter(month_scope),out/'monthly_observed_atoms.parquet',manifest)
    return dict(tapes=manifest,noncanonical_raw_dated_rows=raw_off_axis,V16_input_qc=qc,
                beta_reference_is_not_complete='Require full per-month native census and post2020 acceptance.',
                monthly_volume_assembly_required='daily quote atoms remain source; qualify complete six month source-volume leaf separately.',
                quote_coverage_limit='Confirmed absence cannot be inferred from base tape alone where overlay/identity unresolved.')


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bucket',type=int,required=True)
    parser.add_argument('--out',type=Path,required=True)
    parser.add_argument('--release',type=Path,required=True)
    parser.add_argument('--release-sha256',required=True)
    parser.add_argument('--geometry',type=Path,required=True)
    args=parser.parse_args()
    node=args.bucket
    out=args.out.resolve()
    need(0<=node<64 and out.parent==H and not out.exists(),'EXACT_BUCKET_OR_EXCLUSIVE_OUTPUT')
    ctl=ROOT.parents[1]/'中控/新中控接手_2026-12-01'
    need(args.release.resolve().parent==ctl,'CONTROLLER_RELEASE_PATH')
    token=args.release.read_bytes()
    need(sha(token)==args.release_sha256,'CONTROLLER_RELEASE_SHA')
    auth=json.loads(token)
    manifest_file=H/'readset.json'
    plan_b=manifest_file.read_bytes()
    need(auth.get('status')=='D67_INPUT_ONLY_ONE_BUCKET_RELEASED'
         and auth.get('bucket')==node and auth.get('readset_sha256')==sha(plan_b)
         and auth.get('output_cap')==CAP,'NO_SCOPED_REAL_INPUT_RELEASE')
    plan=json.loads(plan_b)
    market=plan['stage1_market']
    part=next((p for p in market['original_quote_parts'] if p['pin']['bucket']==node),None)
    body=0 if part is None else part['body_bytes']
    footer=0 if part is None else part['footer_bytes']
    owned=market['bucket08_cache_encoded_bytes'] if node==8 else 0
    need((auth.get('raw_body_bytes'),auth.get('raw_footer_bytes'),auth.get('A73_encoded_bytes'))==(body,footer,owned),
         'CONTROLLER_EXACT_BUCKET_BYTES')
    geo=args.geometry.resolve()
    need(geo.parent.parent==H and isinstance(auth.get('geometry'),dict)
         and auth['geometry']['path']==str(geo),'BOUND_ACCEPTED_GEOMETRY')
    need(shutil.disk_usage(H).free>=8*1024*MIB,'DISK_RESERVE')
    for var in ('OPENBLAS_NUM_THREADS','VECLIB_MAXIMUM_THREADS','OMP_NUM_THREADS','MKL_NUM_THREADS'):
        os.environ[var]='2'
    import numpy as np
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    ledger=[]
    source_reads=[]
    out.mkdir()
    report=dict(pid=os.getpid(),status='PARTIAL',bucket=node,real_factor_calls=0)
    try:
        calendar=list(csv.DictReader(io.StringIO(gzip.decompress(read_bound(plan['XNAS_calendar'],ledger,'control')).decode())))
        nodes=json.loads(read_bound(plan['pins']['nodes'],ledger,'control'))
        geometry=json.loads(read_bound(auth['geometry'],ledger,'control'))
        need(geometry.get('roster_sha256')==plan['roster']['sha256']
             and geometry.get('nodes_sha256')==plan['pins']['nodes']['sha256']
             and geometry.get('origin')=='REAL','GEOMETRY_D66_LINEAGE_OR_ORIGIN')
        group=geometry['buckets'][str(node)]
        natives=set(group['candidate_ids'])
        month_targets=set(group['monthly_reference_union'])
        bounds=[(date.fromisoformat(d1),date.fromisoformat(d2),set(ids)) for d1,d2,ids in group['daily_bounds']]
        anchor_full=group['monthly_reference_by_anchor']
        derived=mod(plan['public_code_pins']['input_kernel.py'],ledger,'d67_v16_dependency')
        if node==8:
            parts=cached_blocks(pa,pq,market,ledger)
        else:
            ranges=mod(plan['public_code_pins']['local_io.py'],ledger,'d67_range_dependency')
            parts=base_blocks(pa,pq,pc,ranges,part,market['original_quote_columns'],source_reads)
        score=int(max(datetime.fromisoformat(a['score_at']) for a in nodes['anchors'].values()).timestamp())*10**9
        report.update(prepare_tapes(parts,derived,calendar,score,natives,month_targets,bounds,out))
        report['volume_full_pool_members_by_anchor']={k:len(v) for k,v in anchor_full.items()}
        report['status']='INPUT_TAPES_ONLY_WAIT_QA'
    except BaseException as error:
        report['error']=repr(error)
        raise
    finally:
        report.update(bound_reads=ledger,raw_reads=source_reads,rss=rss(),
                      stored_utc=datetime.now(timezone.utc).isoformat())
        (out/'receipt.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')


if __name__=='__main__':
    main()

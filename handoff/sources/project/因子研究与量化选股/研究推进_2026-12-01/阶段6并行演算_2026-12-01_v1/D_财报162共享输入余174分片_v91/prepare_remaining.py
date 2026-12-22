"""D91 one-pass typed preparation of the 174 physical parts after the frozen D90 prefix."""
import argparse
from bisect import bisect_right
from collections import Counter, defaultdict
from datetime import date, datetime
import gzip
import hashlib
import json
import os
from pathlib import Path
import shutil
import sys
import time
from types import ModuleType, SimpleNamespace

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

H=Path(__file__).resolve().parent
B=H.parent
CTL=B.parents[1]/'中控/新中控接手_2026-12-01'
D90=B/'D_财报162共享输入首三分片_v90'
D89=B/'D_财报162正式计算扩展排程_v89'
TOKEN=CTL/'D91财报162共享输入余174分片准备放行_v1.json'
RELEASE_SHA='49db0c8784bd2bbc5e824632cf313243ac01aa305322cd52826687778216cc7e'
ORD='parquet_physical_ordinal'
ROLES=('facts','quality','keys')


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def pin(path):
    with path.open('rb') as file:
        h=hashlib.file_digest(file,'sha256').hexdigest()
    return dict(path=str(path),bytes=path.stat().st_size,sha256=h)


def stat(path):
    p=Path(path).stat()
    return [p.st_dev,p.st_ino,p.st_size,p.st_mtime_ns]


def control(path,ledger,expected=None):
    p=Path(path)
    prior=stat(p)
    require(p.resolve()==p and sum(r['bytes'] for r in ledger)+prior[2]<=64<<20,'CONTROL_PATH_OR_CAP')
    with p.open('rb') as f:
        raw=f.read(prior[2]+1)
    out=dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
    ledger.append(out)
    require(prior==stat(p) and len(raw)==prior[2] and
            (not expected or all(out[k]==expected[k] for k in out)), 'CONTROL_PIN_OR_SHORT_READ')
    if expected and 'mtime_ns' in expected:
        require(prior[3]==expected['mtime_ns'],'CONTROL_MTIME')
    return raw


def read(expected,ledger):
    return json.loads(control(expected['path'],ledger,expected))


def checked_fixed(path,digest,ledger):
    raw=control(path,ledger)
    require(ledger[-1]['sha256']==digest,'FIXED_CONTROL_SHA')
    return json.loads(raw)


def preflight(release,ledger):
    require(release==TOKEN,'EXACT_CONTROLLER_TOKEN')
    cap=checked_fixed(release,RELEASE_SHA,ledger)
    require(cap['status']=='D91_REMAINING174_SHARED_FISCAL_TYPED_INPUT_PREPARATION_RELEASED'
         and Path(cap['output_directory'])==H and cap['original_total_parts']==177 and cap['remaining_parts']==174
         and cap['reference_original_reopens'] is cap['source_ZIP_or_string_raw_reads'] is
             cap['formula_calls'] is cap['effects'] is False
         and cap['reuse_reference_snapshot'] is cap['shared_union30columns'] is True
         and cap['threads']==2 and cap['parallel_preparers']==1,'EXACT_SCOPE_CAPS')
    prior=read(cap['first3_reuse'],ledger)
    qa=read(cap['first3_root_acceptance'],ledger)
    require(prior['first_three_original_pages_no_reopen'] and prior['three_original_references_no_reopen_needed']
            and qa['status']=='PASS_FIRST3_PREPARED_STRUCTURE_ORDINAL_CLOCK_DECIMAL_SCHEMA_AND_READ_LEDGER_ONLY'
            and not qa['independent_original_numeric_cell_comparison'] and qa['retained_rows']==15001,
            'PREFIX_LIMITED_ACCEPTANCE')
    m90=checked_fixed(D90/'delivery_manifest.json','df1d29de50f2f033615fb0c3f0f2a73d8db0a24a802bb5fff56ceb4fbc96514d',ledger)
    m89=checked_fixed(D89/'delivery_manifest.json','57f054f90446f8c654d6f11fcab0ab2a3dd1dda309695da76666e20e4a9342e5',ledger)
    source=read(cap['physical_plan'],ledger)
    plan=read(m89['members']['first_batch_plan.json'],ledger)
    require(m89['members']['shared_physical_ceiling.json']==cap['physical_plan']
         and m90['members']['prefix_reuse.json']==cap['first3_reuse']
         and prior['reusable_reference_snapshot']==m90['members']['run_v1/reference_snapshot.json.gz'],
         'LINKED_CONTROL_MANIFEST')
    pp=prior['first3_exact_parts']
    skip=cap['excluded_first3']
    require([p['part_id'] for p in pp]==[p['part_id'] for p in source['parts'][:3]]==skip,'NO_PREFIX_REPLAY')
    prefix=[]
    for p in pp:
        commit=read(p['commit'],ledger)
        require(commit['part_id']==p['part_id'] and commit['ordinal_range']==p['ordinal_range'],'PREFIX_COMMIT_IDENTITY')
        prefix.append(dict(p,rows=commit['counts']['retained'],counts=commit['counts']))
    parts=source['parts'][3:]
    require(len(parts)==len({p['part_id'] for p in parts})==cap['remaining_parts']
         and not set(skip)&{p['part_id'] for p in parts},'EXACT_DISJOINT_REMAINING')
    body=0
    for p in parts:
        for role,r in p['roles'].items():
            src=r['source']
            q=Path(src['path'])
            require(q.resolve()==q and q.parent.name==p['part_id'] and q.name==role+'.parquet'
                    and stat(q)==src['identity'],'SOURCE_STAT_AND_ROLE')
            body+=sum(s[1] for g in r['groups'] for s in g['spans'])
    require(body==cap['typed_body_cap']==963590944,'EXACT_SCOPED_BODY')
    require(shutil.disk_usage(H).free>=cap['reserve_bytes']+cap['output_cap'],'OUTPUT_AND_RESERVE_AT_START')
    dp=m90['members']['prepare.py']
    raw=control(dp['path'],ledger,dp)
    d90=ModuleType('_d91_frozen_d90')
    d90.__file__=dp['path']
    exec(compile(raw,dp['path'],'exec'),d90.__dict__)
    d90.control=control  # only the allowed control cap changes. Source ranges come from the D91 receipt.
    d57,d68,d55=d90.obtain_code(plan,ledger,dict(cap,typed_body_bytes=cap['typed_body_cap']))
    cols=source['columns']
    num=[f for f in cols['facts'] if 'domain__'+f in cols['quality'] and
          f not in ('ticker','dimension','calendardate','date','reportperiod','fiscalperiod','lastupdated')]
    require(len(num)==30 and {k:len(v) for k,v in cols.items()}==dict(keys=5,facts=46,quality=75),'EXACT_NAMED_FIELDS')
    exact=dict(parts=parts,columns=cols,numeric=num,body_bytes=body,excluded_prefix=prefix,
               snapshot=prior['reusable_reference_snapshot'],release_sha256=RELEASE_SHA,
               prepared_formula_calls=0,source_refs_original_reopens=False,d90_producer=dp)
    return SimpleNamespace(d90=d90,d57=d57,d68=d68,d55=d55,cap=cap,parts=parts,ledger=ledger,
                           columns=cols,numeric=num,exact=exact,public_fixture_pin=m90['members']['test_public.py'])


def load_references(raw):
    data=json.loads(gzip.decompress(raw))
    require(data['origin']=='REFERENCE_SNAPSHOT_ONLY' and data['qualification_asserted'] is False
         and data['report_catalog_complete'] is False and set(data['master'])==set(data['routes']),
         'D90_REFERENCE_SNAPSHOT_SCOPE')
    master,routes=data['master'],data['routes']
    tickers=defaultdict(set)
    for sid,row in routes.items():
        for ticker in row['tickers']:
            tickers[ticker].add(sid)
    notes=defaultdict(list)
    for note in data['notices']['selected']:
        for sid in (set(note['candidate_security_ids'])|{note['snapshot_notice_native_id']})-{None}:
            require(sid in master,'CANDIDATE_SNAPSHOT_NAMESPACE')
            notes[sid].append(note)
    days=[date.fromisoformat(x[0]) for x in data['calendar']]
    clocks=[datetime.fromisoformat(x[1]) for x in data['calendar']]
    require(len(days)>0 and days==sorted(set(days)) and all(t.tzinfo is not None for t in clocks),'SNAPSHOT_CALENDAR_AXIS')
    return SimpleNamespace(master=master,routes=routes,tickers=tickers,notes_by_native=notes,
                           days=days,clocks=clocks)


def verify_same_buffer(src,dst,numeric,bounds):
    """Independently align output persisted rows to the still-live decoded buffers."""
    f,q,k=src
    lo,hi=bounds
    start=pa.array(range(lo,hi+1),type=pa.int64())
    require(all(t[ORD].combine_chunks().equals(start) for t in src),'DENSE_SOURCE_ORDINAL_AXIS')
    same=pa.array([True]*len(f),type=pa.bool_())
    for field,label in zip(('ticker','dimension','date','reportperiod'),('k0','k1','k2','k3'),strict=True):
        a,b=pc.cast(f[field],pa.string()),k[label]
        equal=pc.or_(pc.fill_null(pc.equal(a,b),False),pc.and_(pc.is_null(a),pc.is_null(b)))
        same=pc.and_(same,equal)
    trusted=pc.fill_null(pc.and_(pc.equal(q['dimension'],0),pc.equal(q['domain__dimension'],0)),False)
    outside=pc.is_in(f['dimension'],value_set=pa.array(['ART','MRY','MRQ','MRT']))
    keep=pc.invert(pc.and_(same,pc.and_(trusted,outside)))
    pos=pc.indices_nonzero(keep)
    require(all(t[ORD].combine_chunks().equals(pc.take(start,pos)) for t in dst),'OUTPUT_RETAINED_ORDER_OR_MASK')
    for role,s,t in zip(ROLES,src,dst,strict=True):
        require(set(s.schema.names)<=set(t.schema.names),'OUTPUT_SCHEMA_COLUMN_LOSS')
        for field in s.schema.names:
            actual=t[field].combine_chunks()
            sample=pc.take(s[field],pos).combine_chunks()
            require(actual.type==sample.type and actual.equals(sample),'SAME_BUFFER_ROW_DIFF:'+role+':'+field)
    require(dst[2]['source_key_context_equal'].combine_chunks().equals(pc.take(same,pos).combine_chunks()),
            'KEY_EQUALITY_EVIDENCE_DIFF')
    require(all(dst[0].schema.field(n).type==pa.decimal256(76,18) for n in numeric),'DECIMAL_EXACT_TYPE')
    n=len(pos)
    return dict(retained_rows=n,amount_decimal_slots=n*len(numeric),quality_slots=n*len(q.schema.names),
                ordinal_slots=n*3,all_input_field_slots=n*sum(len(t.schema.names) for t in src),
                original_source_reopen=False,compared_persisted_outputs=True)


def stage_part(b,p,folder,refs,events,meter,footers,d57):
    pid=p['part_id']
    sdir=folder/'staging'
    tables=[]
    for role in ROLES:
        r=p['roles'][role]
        events.write(dict(event='LANE_STARTED',part_id=pid,role=role,source=r['source']))
        seen=meter.body
        tables.append(b.d68.scan_projection(pa,pq,d57,footers,role,dict(r,metadata=r['footer_metadata']),
                  b.columns[role],meter,dict(body_cap=b.cap['typed_body_cap'])))
        expected=sum(s[1] for g in r['groups'] for s in g['spans'])
        require(meter.body-seen==expected,'LANE_BODY_BYTES')
        events.write(dict(event='LANE_RETURNED',part_id=pid,role=role,rows=len(tables[-1]),bytes=expected))
    ctx=sdir/(pid+'.context.pending')
    with ctx.open('xb') as stream:
        with gzip.GzipFile(filename='',mode='wb',compresslevel=4,fileobj=stream,mtime=0) as g:
            taken,counts=b.d90.project(b,refs,pid,tables,p['roles']['keys']['groups'],lambda x:g.write(b.d90.compact_json(x)))
        stream.flush();os.fsync(stream.fileno())
    _,pins=b.d68.commit_part(pq,sdir,pid,taken,counts,b.cap['output_cap']-b.d90.out_bytes(folder))
    part=sdir/pid
    dest=folder/'committed'/pid
    with pa.memory_map(pins['facts']['path'],'r') as ff, pa.memory_map(pins['quality']['path'],'r') as qq, \
         pa.memory_map(pins['keys']['path'],'r') as kk:
        reopened=[pq.read_table(v,use_threads=False) for v in (ff,qq,kk)]
        matches=verify_same_buffer(tables,reopened,b.numeric,p['ordinal'])
    del reopened,tables,taken
    context_path=part/'report_context.jsonl.gz'
    ctx.rename(context_path)
    pins['report_context']=dict(pin(context_path),rows=counts['retained'])
    pins={k:dict(v,path=str(dest/Path(v['path']).name)) for k,v in pins.items()}
    commit=dict(status='COMPLETE_SHARED_FISCAL_INPUT_TAPE',part_id=pid,ordinal_range=p['ordinal'],
                files=pins,counts=counts,same_buffer_comparison=matches,qualification_asserted=False,report_catalog_complete=False)
    b.d90.install_json(part/'part_commit.json',commit)
    b.d90.check_budget(b.cap,b.ledger,folder)
    require(not dest.exists(),'EXCLUSIVE_PART_COMMIT')
    part.rename(dest)
    return commit,pin(dest/'part_commit.json')


def execute(b):
    cap=b.cap
    out=H/'run_v1'
    require(not out.exists(),'EXCLUSIVE_RUN_CHILD')
    pa.set_cpu_count(cap['threads']);pa.set_io_thread_count(cap['threads'])
    out.mkdir()
    (out/'staging').mkdir()
    (out/'committed').mkdir()
    started=time.monotonic()
    b.d90.install_json(out/'launch.json',dict(status='D91_REAL_NATIVE_START',pid=os.getpid(),argv=sys.argv,
            release_sha256=RELEASE_SHA,code_ready=pin(H/'CODE_READY.json'),body_counter_before=0))
    committed=[]
    aggregate=defaultdict(Counter)
    snapshot_reads=0
    with (out/'read_ledger.jsonl').open('xb') as stream:
        events=b.d90.Events(stream)
        meter=b.d90.Meter(events)
        events.write(dict(event='STARTED',pid=os.getpid(),planned_parts=len(b.parts),
                          planned_body_bytes=cap['typed_body_cap'],prefix_original_body_opens=0))
        print('D91_STARTED',os.getpid(),flush=True)
        try:
            p=b.exact['snapshot']
            events.write(dict(event='REUSED_SNAPSHOT_STARTED',pin=p))
            refs=load_references(control(p['path'],b.ledger,p))
            snapshot_reads=1
            events.write(dict(event='REUSED_SNAPSHOT_RETURNED',pin=p))
            footers=b.d68.FooterInputs(b.ledger)
            d57=b.d90.wrap_page_start(b.d57,events)
            for i,part in enumerate(b.parts,1):
                c,cp=stage_part(b,part,out,refs,events,meter,footers,d57)
                committed.append(dict(part_id=part['part_id'],ordinal_range=part['ordinal'],commit=cp,
                                      rows=c['counts']['retained'],counts=c['counts'],
                                      same_buffer_comparison=c['same_buffer_comparison']))
                for k,v in c['counts'].items():
                    if isinstance(v,dict):
                        aggregate[k].update(v)
                aggregate['same_buffer'].update({k:v for k,v in c['same_buffer_comparison'].items() if type(v) is int})
                events.write(dict(event='PART_COMMITTED',part_id=part['part_id'],number=i,rows=c['counts']['retained'],
                                  rss_bytes=b.d90.rss(),body_bytes_so_far=meter.body,commit=cp))
                if i<=3 or i%10==0 or i==len(b.parts):
                    print('D91_PARTS_COMMITTED',i,'/',len(b.parts),'BODY',meter.body,'RSS',b.d90.rss(),flush=True)
            require(meter.body==cap['typed_body_cap'] and len(committed)==174,'ALL_RELEASED_BODY_EXACT')
            total_index=[*b.exact['excluded_prefix'],*committed]
            require(len(total_index)==177 and total_index[0]['ordinal_range'][0]==0 and
                 total_index[-1]['ordinal_range'][1]==3240441 and
                 all(a['ordinal_range'][1]+1==c['ordinal_range'][0] for a,c in zip(total_index,total_index[1:])),
                 'COMPLETE_ORDERED_177_WITH_PINNED_PREFIX')
            b.d90.install_json(out/'combined_177_index.json',dict(
                 status='COMPLETE_TYPED_PREPARATION_PREFIX_AND_REMAINDER_PENDING_INDEPENDENT_QA',
                 total_physical_parts=177,total_physical_rows=3240442,
                 retained_total=sum(x['rows'] for x in total_index),prefix_structural_qa_scope_only=True,
                 same_buffer_comparison_only_for_remaining_174=True,report_catalog_complete=False,
                 qualification_asserted=False,final_pit_claim=False,ordered_parts=total_index,
                 reference_snapshot=b.exact['snapshot'],original_reference_rereads=0))
            b.d90.install_json(out/'result.json',dict(status='D91_ALL174_COMMITTED_SAME_BUFFER_VERIFIED_INPUT_ONLY',
                body_bytes=meter.body,body_pages=meter.returned,parts=174,retained_rows=sum(x['rows'] for x in committed),
                control_bytes=sum(x['bytes'] for x in b.ledger),control_ledger=b.ledger,counts=aggregate,
                prefix_original_page_reopens=0,original_reference_reopens=0,pinned_reference_snapshot_reads=snapshot_reads,
                source_footer_reopens=0,formula_calls=0,labels_effects=0,report_catalog_complete=False,
                qualification_asserted=False,peak_rss_bytes=b.d90.rss(),actual_threads=pa.cpu_count(),
                actual_io_threads=pa.io_thread_count(),seconds=time.monotonic()-started))
            events.write(dict(event='COMPLETE',body_bytes=meter.body,parts=len(committed)))
            b.d90.check_budget(cap,b.ledger,out)
        except BaseException as error:
            events.write(dict(event='FAILED_RETAINED',committed=len(committed),body_bytes=meter.body,
                              pinned_reference_snapshot_reads=snapshot_reads,error=repr(error),auto_retry=False))
            raise


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--release',type=Path,required=True)
    ap.add_argument('--execute',action='store_true')
    args=ap.parse_args()
    ledger=[]
    b=preflight(args.release,ledger)
    if args.execute:
        r=json.loads(control(H/'CODE_READY.json',ledger))
        require(r['status']=='D91_PUBLIC_LOADER_AND_EXACT174_READSET_FROZEN' and r['release_sha256']==RELEASE_SHA
                and r['producer']==pin(H/'prepare_remaining.py') and r['artificial']==pin(H/'artificial_result.json'),
                'FROZEN_ARTIFICIAL_AND_EXECUTION_CODE')
        require(read(r['readset'],ledger)==b.exact,'FROZEN_MT_AND_FULL_READSET')
        execute(b)
    else:
        from test_public import check
        check(b)


if __name__=='__main__':
    main()

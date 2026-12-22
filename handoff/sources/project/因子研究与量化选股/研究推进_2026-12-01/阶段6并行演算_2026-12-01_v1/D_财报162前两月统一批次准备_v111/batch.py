"""Two-month bounded runner over one frozen native financial provider."""
import argparse
from collections import Counter
from datetime import datetime
import hashlib
from io import BytesIO
import json
import os
from pathlib import Path
import shutil
import sys
from types import ModuleType, SimpleNamespace

import numpy as np
import pyarrow as pa

HERE=Path(__file__).resolve().parent
BASE=HERE.parent
D109=BASE/'D_财报162首201001月统一生产准备_v109'
D110=BASE/'D_财报162首201001完整池实际计算_v110'
D109_READY_SHA='71911562b3fd856c77907460740e82b64f457cd3f2a91df8ecc0694ff6797e50'
D110_DELIVERY_SHA='32c437fada4fa194c38a9fb01fbff0b0700abbb0a95f91f6559a202819d4f76d'
D110_ACCEPTANCE_SHA='cf85b73153cbceff57590e4e862886a0d9269a4d422e95ae03ffa464aa7a1b58'
C110_SAMPLE_SHA='6b5c39989141b7fa1a4292e2bb15b2d0b9088b629d521c10ebd990d0187bee7a'
PERIODS=('201002','201003')
COURSE='D111_TWO_MONTHS_ONE_NATIVE_PROVIDER_V1'


def need(v, message):
    if not v:
        raise ValueError(message)


def pin(path, expected=None):
    p=Path(path)
    need(p.resolve()==p,'D111_EXACT_FILE_PATH')
    raw=p.read_bytes()
    desc=dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
    if expected is not None:
        need(expected in (desc,desc['sha256']),'D111_BOUND_PIN:'+p.name)
    return desc,raw


def save(path, data):
    with path.open('x') as f:
        json.dump(data,f,ensure_ascii=False,indent=2)
        f.write('\n')


def bound(desc):
    return json.loads(pin(desc['path'],desc)[1])


def setup(periods=PERIODS):
    need(len(periods)==2 and tuple(periods)==tuple(sorted(set(periods))) and
         not {'201001','202012'}.intersection(periods),'D111_EXPLICIT_TWO_NEW_MONTHS')
    rp,raw=pin(D109/'CODE_READY.json',D109_READY_SHA)
    ready=json.loads(raw)
    manifest=bound(ready['manifest'])
    p=manifest['members']['unified_month.py']
    old=ModuleType('_d111_d109')
    old.__file__=p['path']
    exec(compile(pin(p['path'],p)[1],p['path'],'exec'),vars(old))
    runtime=old.setup()
    axis=bound(runtime.public['axis'])
    schedule=bound(axis['schedule'])['months']
    sample_file=BASE/'C_财报162全历史预期样本与共享载体规划_v110'/'monthly_sample_schedule.json'
    sample_pin, sample_raw=pin(sample_file,C110_SAMPLE_SHA)
    samples={r['period']:r for r in json.loads(sample_raw)['months']}
    runtime.sample_by_month={}
    _,raw=pin(axis['axis']['path'],axis['axis'])
    with np.load(BytesIO(raw),allow_pickle=False) as axes:
        ns=axes['ids'].tolist()
        months=axes['periods'].tolist()
        mask=np.unpackbits(axes['next_session_eligible'],axis=1,bitorder='little')[:,:len(ns)]
        unknown=np.unpackbits(axes['next_session_unknown'],axis=1,bitorder='little')[:,:len(ns)]
        transition=np.unpackbits(axes['next_session_transition'],axis=1,bitorder='little')[:,:len(ns)]
        plans={}
        for period in periods:
            i=months.index(period)
            r=schedule[i]
            ids=[f'SHARADAR:{n}' for n,include in sorted(zip(ns,mask[i],strict=True)) if include]
            need(r['period']==period and len(ids)==r['eligible_natives'] and
                 len(ids)*162==r['total_keys'] and not np.any(mask[i]&unknown[i])
                 and int(unknown[i].sum())==r['unknown_outside_required_axis'] and
                 int((mask[i]&transition[i]).sum())==r['included_transition_uncertain'],'D111_QUALIFICATION_CENSUS')
            plans[period]=dict(runtime.plan,period=period,decision_at=r['decision_at'],targets=ids,
                              expected_keys=r['total_keys'],qualification=r)
            sample=[f'SHARADAR:{i}' for i in samples[period]['sample_native_ids']]
            need(len(sample)==len(set(sample))==18 and set(sample)<=set(ids),'D111_PRESPECIFIED_SAMPLE_NS')
            runtime.sample_by_month[period]=sample
    old_result, raw=pin(D110/'delivery_manifest.json',D110_DELIVERY_SHA)
    d110=bound(json.loads(raw)['members']['readback.json'])
    need(d110['actual_keys']==420390 and d110['native_exit']==0,'D111_D110_PRODUCER_RESOURCE_BASELINE')
    ap,accept=pin(old.CTL/'D110财报162首201001完整池中控限定验收_v1.json',D110_ACCEPTANCE_SHA)
    a=json.loads(accept)
    need(a['producer_manifest']==old_result and a['keys']==420390 and a['independent_cases']==2916 and
         a['status']=='ACCEPTED_201001_FULL_POOL_STRUCTURE_AND_PRESPECIFIED_ARITHMETIC','D111_FIRST_MONTH_ADOPTED')
    need(len({p['path'] for p in runtime.pins})==709 and
         (tuple(periods)!=PERIODS or sum(m['expected_keys'] for m in plans.values())==836568),'D111_FIRST_BATCH_SHAPE')
    return old,runtime,plans,dict(D109=rp,D110=old_result,D110_acceptance=ap,axis=axis['axis'],
        schedule=axis['schedule'],sample_schedule=sample_pin,D107=runtime.public['codec_acceptance'],previous_run=d110)


def batch_scope(plans):
    ordered=list(plans.values())
    clock=[datetime.fromisoformat(p['decision_at']) for p in ordered]
    need(len(plans)==2 and clock==sorted(set(clock)) and all(t.tzinfo for t in clock),
         'D111_EXPLICIT_TWO_ASCENDING_CUTOFFS')
    return dict(ordered[-1],targets=sorted({n for p in ordered for n in p['targets']}))


def prepare(old,runtime,plans,reader,origin):
    union=batch_scope(plans)
    return old.prepare(runtime,union,reader,origin,old.CAPS['rss_bytes'])


def month_view(old,plan,shared,native):
    """Lazily reconstruct the D109 per-native view at this month's decision."""
    t=datetime.fromisoformat(plan['decision_at'])
    future=lambda r:old.known_future(r,t)
    diag=[r for r in shared.diagnostics.get(native,()) if not future(r)]
    reports={}
    for key, versions in shared.reports.get(native,{}).items():
        bounded=[r for r in versions if not future(r)]
        if bounded:
            reports[key]=bounded
    invalid=set(shared.uncertain_report_axis.get(native,()))
    earlier={r['ordinal'] for r in diag if r['ordinal'] in invalid and
             (r['clock']<=t if r['clock'] is not None else
              r['filing'] is None or r['filing']<=t.date())}
    return SimpleNamespace(**(vars(shared)|dict(query_scope=old.scope_id(plan),
          diagnostics={native:diag},reports={native:reports},
          uncertain_report_axis={native:sorted(earlier)} if earlier else {})))


def write_month(old,runtime,plan,shared,origin,out,batch_root,event,reused_bytes):
    d92=runtime.provider.d92
    bucket=runtime.provider.bucket
    # Keep the cumulative output cap even when D109 writes a month directory.
    budget=lambda _,caps,d92:bucket.Budget(batch_root,
        dict(caps,output_bytes=caps['output_bytes']-reused_bytes),d92)
    writer_runtime=SimpleNamespace(**(vars(runtime)|{
        'provider':SimpleNamespace(**(vars(runtime.provider)|{
            'bucket':SimpleNamespace(**(vars(bucket)|{'Budget':budget}))}))}))
    def calculate(rt, req, union, mode, native, mixed=None):
        view=month_view(old,req,union,native)
        return old.calculate_native(rt,req,view,mode,native,mixed)
    writer=d92.clone(old.write_output,calculate_native=calculate)
    return writer(writer_runtime,plan,shared,origin,out,event)


def verified_commit(old,runtime,pinned,plan,origin,read_payload, *, expected_dir=None):
    c=bound(pinned)
    n=c['bucket']
    parent=Path(pinned['path']).parent
    if expected_dir is not None:
        need(parent==expected_dir/f'bucket={n:02d}','D111_PRIOR_COMMIT_DIRECTORY')
    ids=runtime.provider.bucket.layout(plan)[n]
    keys=runtime.provider.bucket.keys_for(plan,ids)
    need(c['status']=='COLUMNAR_BUCKET_ROUNDTRIP_VERIFIED' and c['period']==plan['period'] and
         c['decision_at']==plan['decision_at'] and c['origin']==origin and
         c['key_sha256']==runtime.provider.bucket.key_digest(keys) and len(keys)==c['keys'] and
         c['samples']==len(set(ids)&set(runtime.samples))*len(plan['sources']) and
         sum(c['states'].values())==len(keys) and set(c['files'])==set(runtime.codec.SCHEMAS),
         'D111_COMMIT_EXACT_AXIS')
    for table,p in c['files'].items():
        f=parent/(table+'.parquet')
        need(str(f)==p['path'] and not f.is_symlink() and f.stat().st_size==p['bytes'],'D111_COMMIT_STAT')
    if read_payload:
        def verified(p):
            return pin(p,c['files'][p.stem])[1]
        dec=runtime.codec.Decoder(runtime.codec.read_tables(parent,verified))
        dig=hashlib.sha256()
        observed=set()
        states=Counter()
        for r in dec.rows():
            key=runtime.codec.key(r)
            need(key in keys and key not in observed and r['signal_available_at']==c['decision_at']
                 and r['origin']==origin,'D111_PRIOR_FULL_TYPED_SCOPE')
            observed.add(key)
            dig.update(runtime.codec.line(r))
            states[r['state']]+=1
        need(observed==keys and dig.hexdigest()==c['typed_rows_sha256'] and states==c['states'],
             'D111_PRIOR_CANONICAL_DRIFT')
    return c


def execute(old,runtime,plans,reader,origin,out,event,prior=None):
    if prior is None:
        prior={}
    reused_bytes=sum(p['bytes']+sum(f['bytes'] for f in bound(p)['files'].values())
                     for commits in prior.values() for p in commits.values())
    need(reused_bytes<=old.CAPS['output_bytes'],'D111_PRIOR_OUTPUT_CAP')
    shared=None
    if any(set(runtime.provider.bucket.layout(p))!=set(prior.get(m,{})) for m,p in plans.items()):
        shared=prepare(old,runtime,plans,reader,origin)
        need(len(reader.seen)==len(old.prepared_pins(batch_scope(plans))) and
             reader.bytes==sum(p['bytes'] for p in old.prepared_pins(batch_scope(plans))),'D111_ONE_PASS')
        event(dict(event='SHARED_PROVIDER_COMMITTED_IN_MEMORY',reads=len(reader.seen),bytes=reader.bytes,
                   future=shared.pruned_future,counts=shared.counts,rss_bytes=runtime.provider.d92.rss()))
    result={}
    for month,plan in plans.items():
        runtime.samples=runtime.sample_by_month[month]
        previous=prior.get(month,{})
        want=runtime.provider.bucket.layout(plan)
        missing=set(want)-set(previous)
        commits=dict(previous)
        if missing:
            p=dict(plan,targets=[n for n in plan['targets'] if int(n.split(':')[1])%64 in missing])
            month_out=out/f'period={month}'
            month_out.mkdir()
            actual=write_month(old,runtime,p,shared,origin,month_out,out,
                               lambda e:event(dict(e,period=month)),reused_bytes)
            for cp in actual['buckets']:
                c=verified_commit(old,runtime,cp,plan,origin,False,expected_dir=month_out)
                need(c['bucket'] in missing and c['bucket'] not in commits,'D111_NO_REWRITE')
                commits[c['bucket']]=cp
        need(set(commits)==set(want),'D111_COMPLETE_MONTH_PARTITIONS')
        stats=Counter()
        buckets=[]
        for b,cp in sorted(commits.items()):
            c=bound(cp)
            stats.update(c['states'])
            buckets.append(dict(bucket=b,commit=cp,keys=c['keys'],sample_keys=c['samples'],
                                typed_rows_sha256=c['typed_rows_sha256']))
        need(stats.total()==plan['expected_keys'],'D111_COMPLETE_MONTH_KEYS')
        # This is the ordered manifest root. It does not claim to be the SHA of
        # concatenated canonical row bytes across two different attempts.
        root_hash=hashlib.sha256(json.dumps([x['typed_rows_sha256'] for x in buckets],
                           separators=(',',':')).encode()).hexdigest()
        result[month]=dict(keys=stats.total(),states=dict(stats),buckets=buckets,
                           ordered_bucket_digests_sha256=root_hash,
                           retained_buckets=len(previous),new_buckets=len(missing))
        atomic_json(out/f'commit_{month}.json',result[month])
        event(dict(event='MONTH_COMMITTED',period=month,keys=stats.total(),buckets=len(buckets)))
    atomic_json(out/'result.json',dict(status='COMPUTED_PENDING_INDEPENDENT_VALUE_QA',months=result,
         keys=sum(v['keys'] for v in result.values()),prepared_objects=len(reader.seen),
         prepared_bytes=reader.bytes,original_inputs=0,independent_answer_reads=0,effects=False))
    need(sum(f.stat().st_size for f in out.rglob('*') if f.is_file())+reused_bytes<=old.CAPS['output_bytes'],
         'D111_TWO_MONTH_LINKED_OUTPUT_CAP')
    return result


def inspect_run(old,runtime,plans,out,origin):
    result={}
    for month,plan in plans.items():
        runtime.samples=runtime.sample_by_month[month]
        folder=out/f'period={month}'
        c={}
        pending=[]
        for p in sorted(folder.glob('bucket=*')):
            if p.name.endswith('.pending') or not (p/'commit.json').is_file():
                pending.append(str(p))
                continue
            descriptor=pin(p/'commit.json')[0]
            item=verified_commit(old,runtime,descriptor,plan,origin,False,expected_dir=folder)
            need(item['bucket'] not in c,'D111_INSPECTION_DUPLICATE')
            c[item['bucket']]=descriptor
        result[month]=dict(commits=c,pending=pending,
              uncommitted=sorted(set(runtime.provider.bucket.layout(plan))-set(c)))
    return result


def atomic_json(path, obj):
    p=path.with_name(path.name+'.pending')
    need(not path.exists(),'D111_EXCLUSIVE_CONTROL_COMMIT')
    save(p,obj)
    p.rename(path)


def sample_digest(runtime,plan):
    keys=runtime.provider.bucket.keys_for(plan,runtime.sample_by_month[plan['period']])
    return hashlib.sha256(json.dumps(sorted(keys),separators=(',',':')).encode()).hexdigest()


def plan_summary(old,runtime,plans,inputs):
    union=batch_scope(plans)
    runs={}
    for m,p in plans.items():
        r=dict(p['qualification'],targets=p['targets'],sample_natives=runtime.sample_by_month[m],
               sample_keys=2916,sample_key_sha256=sample_digest(runtime,p))
        r['key_sha256']=runtime.provider.bucket.key_digest(
            runtime.provider.bucket.keys_for(p,p['targets']))
        runs[m]=r
    return dict(status='D111_PUBLIC_PLAN_ONLY',version=COURSE,periods=list(plans),months=runs,
         month_keys=sum(r['total_keys'] for r in runs.values()),source_count=162,targets_union=len(union['targets']),
         prepared=runtime.pins,caps=old.CAPS,inputs={k:v for k,v in inputs.items() if k!='previous_run'},
         max_pruning_cutoff=union['decision_at'],read_once_prepared_bytes=350760923,
         independent_answer_body_reads=0,effects=False)


def authorize(args,old,runtime,plans,inputs):
    rpath=args.release
    need(rpath is not None and rpath.parent==old.CTL and args.release_sha256 and
         args.out is not None and args.out.parent==HERE and args.out.resolve()==args.out
         and not args.out.exists(),'D111_CANONICAL_RELEASE_AND_FRESH_OUT')
    rp,raw=pin(rpath,args.release_sha256)
    r=json.loads(raw)
    ready,raw=pin(HERE/'CODE_READY.json')
    code_ready=json.loads(raw)
    manifest=bound(code_ready['manifest'])
    for f in manifest['members'].values():
        pin(f['path'],f)
    proposed=plan_summary(old,runtime,plans,inputs)
    frozen_plan=bound(code_ready['plan'])
    need(r['status']=='ROOT_RELEASED_D111_EXACT_TWO_MONTH_CORRECTNESS_ONLY' and r['code_ready']==ready and
         r['plan']==code_ready['plan'] and frozen_plan==proposed and r['periods']==list(plans) and
         r['caps']==old.CAPS and r['keys']==proposed['month_keys'] and r['out']==str(args.out) and
         r['prepared_passes'] in (0,1) and r['effects'] is False,'D111_RELEASE_EXACT_BATCH')
    qa=r['independent_ready']
    need(set(qa)==set(plans),'D111_INDEPENDENT_METADATA_BOTH_MONTHS')
    for m,p in plans.items():
        ready_pin=qa[m]
        path=Path(ready_pin['path'])
        need(path.is_relative_to(BASE) and (path.parent.name.startswith('C_') or path.parts[-3].startswith('C_'))
             and path.name.endswith('READY.json') and ready_pin['bytes']<65536,
             'D111_ORACLE_READY_METADATA_ONLY')
        obj=bound(ready_pin)
        item=obj['months'][m]
        need(item['keys']==2916 and item['source_count']==162 and item['native_count']==18 and
             item['decision_at']==p['decision_at'] and item['expected_key_sha256']==sample_digest(runtime,p)
             and obj['effects'] is False,'D111_INDEPENDENT_READY_SCOPE')
    return rp,r,code_ready['plan']


def collect_prior(old,runtime,plans,spec,plan_pin):
    if spec is None:
        return {}
    prior=Path(spec['directory'])
    need(prior.parent==HERE and prior.resolve()==prior and not prior.is_symlink(),'D111_PRIOR_ATTEMPT_SCOPE')
    marker=spec['attempt']
    need(Path(marker['path'])==prior/'attempt.json','D111_PRIOR_MARKER_EXACT_PATH')
    old_attempt=bound(marker)
    need(old_attempt['plan']==plan_pin and old_attempt['origin']=='REAL','D111_PRIOR_SAME_PLAN')
    need(set(spec['commits'])<=set(plans),'D111_PRIOR_PERIOD_SCOPE')
    descriptors=[p for month in spec['commits'].values() for p in month]
    expected_bytes=sum(p['bytes']+sum(f['bytes'] for f in bound(p)['files'].values()) for p in descriptors)
    need(expected_bytes==spec['committed_bytes'] and expected_bytes<=old.CAPS['output_bytes'],
         'D111_PRIOR_OUTPUT_REREAD_SCOPE')
    checked={}
    for m,p in plans.items():
        runtime.samples=runtime.sample_by_month[m]
        checked[m]={}
        for desc in spec['commits'].get(m,()):
            c=verified_commit(old,runtime,desc,p,'REAL',True,expected_dir=prior/f'period={m}')
            need(c['bucket'] not in checked[m],'D111_DUPLICATE_PRIOR_BUCKET')
            checked[m][c['bucket']]=desc
    return checked


def real(args,old,runtime,plans,inputs):
    rp,r,plan_pin=authorize(args,old,runtime,plans,inputs)
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    need(shutil.disk_usage(HERE).free>=old.CAPS['disk_reserve_bytes']+old.CAPS['output_bytes'],'D111_FREE_DISK_PREFLIGHT')
    out=args.out
    oracle_roots={Path(p['path']).parent for p in r['independent_ready'].values()}
    def audit(event,args):
        if event=='open' and isinstance(args[0],(str,bytes,os.PathLike)):
            target=Path(os.fsdecode(args[0]))
            if not target.is_absolute():
                target=Path.cwd()/target
            if any(target.is_relative_to(root) for root in oracle_roots):
                raise ValueError('D111_INDEPENDENT_BODY_PROHIBITED')
    sys.addaudithook(audit)
    out.mkdir()
    save(out/'attempt.json',dict(plan=plan_pin,release=rp,origin='REAL',pid=os.getpid()))
    with (out/'ledger.jsonl').open('x') as log:
        def note(e):
            log.write(json.dumps(e,ensure_ascii=False)+'\n')
            log.flush()
            if e['event'] in ('START','SHARED_PROVIDER_COMMITTED_IN_MEMORY','MONTH_COMMITTED'):
                print('D111',e,flush=True)
        note(dict(event='START',pid=os.getpid(),threads=[pa.cpu_count(),pa.io_thread_count()]))
        reader=runtime.provider.d92.PreparedReader(runtime.pins,note,old.CAPS['prepared_bytes'])
        try:
            prior=collect_prior(old,runtime,plans,r.get('prior'),plan_pin)
            missing=any(set(prior.get(m,{}))!=set(runtime.provider.bucket.layout(p)) for m,p in plans.items())
            need(int(missing)==r['prepared_passes'],'D111_RELEASED_PASSES_FOR_UNFINISHED_BUCKETS')
            reused=sum(f['bytes'] for commits in prior.values() for cp in commits.values()
                       for f in bound(cp)['files'].values())
            note(dict(event='PRIOR_VERIFIED',counts={m:len(cs) for m,cs in prior.items()},reused_table_bytes=reused))
            result=execute(old,runtime,plans,reader,'REAL',out,note,prior)
            need(len(reader.seen)==709*int(missing) and reader.bytes==350760923*int(missing),
                 'D111_EXACT_REAL_SINGLE_SCAN_OR_NO_SCAN')
            note(dict(event='COMPLETE',keys=sum(v['keys'] for v in result.values()),rss_bytes=runtime.provider.d92.rss()))
        except BaseException as e:
            note(dict(event='FAILED_KEEP_COMMITS_NO_AUTOMATIC_REOPEN',why=repr(e),
                      prepared_started=len(reader.seen),prepared_completed_bytes=reader.bytes,
                      rss_bytes=runtime.provider.d92.rss()))
            raise


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('mode',choices=('plan','inspect','real'))
    p.add_argument('--period',action='append',help='One of two periods in ascending order')
    p.add_argument('--out',type=Path)
    p.add_argument('--release',type=Path)
    p.add_argument('--release-sha256')
    a=p.parse_args()
    old,runtime,plans,inputs=setup(tuple(a.period) if a.period else PERIODS)
    if a.mode=='plan':
        result=plan_summary(old,runtime,plans,inputs)
    elif a.mode=='inspect':
        need(a.out is not None and a.out.parent==HERE and a.out.resolve()==a.out,'D111_INSPECTION_PATH')
        result=inspect_run(old,runtime,plans,a.out,'REAL')
    else:
        real(a,old,runtime,plans,inputs)
        return
    print(json.dumps(result,ensure_ascii=False,indent=2))


if __name__=='__main__':
    main()

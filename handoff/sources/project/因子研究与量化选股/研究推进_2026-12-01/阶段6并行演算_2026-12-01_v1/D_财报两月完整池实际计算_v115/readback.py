"""Validate D115 receipt scope, source-read ledger and committed table pins."""
from collections import Counter, defaultdict
from datetime import datetime
import hashlib
import json
from pathlib import Path
import re
import shutil

H=Path(__file__).resolve().parent
B=H.parent
D111=B/'D_财报162前两月统一批次准备_v111'
D109=B/'D_财报162首201001月统一生产准备_v109'
D114=B/'D_财报两月生产放行待签发_v114'
RUN=D111/'real_201002_201003_v1'
PERIODS=('201002','201003')


def read(p):
    return json.loads(Path(p).read_bytes())


def pin(p):
    p=Path(p)
    raw=p.read_bytes()
    return dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())


def wire(p):
    return json.dumps(p,ensure_ascii=False,separators=(',',':')).encode()


def write(p,obj):
    with Path(p).open('x') as out:
        json.dump(obj,out,ensure_ascii=False,indent=2)
        out.write('\n')


def key_digest(rows):
    s=hashlib.sha256()
    for row in sorted(rows):
        s.update(('\t'.join(row)+'\n').encode())
    return s.hexdigest()


def full_axes(p):
    ax=defaultdict(list)
    for n in p['targets']:
        ax[int(n.split(':',1)[1])%64].append(n)
    return dict(ax)


def read_control():
    plan_path=D111/'production_plan.json'
    plan=read(plan_path)
    draft=read(D114/'preflight.json')
    signing=pin(draft['intended_controller_path'])
    assert signing['sha256']==draft['draft']['sha256'] and signing['bytes']==1973
    assert draft['plan']==pin(plan_path)
    release=read(signing['path'])
    assert release['prepared_passes']==1 and release['prior'] is None
    assert release['periods']==list(PERIODS) and release['keys']==836568
    assert release['independent_ready']['201002']==release['independent_ready']['201003']==draft['independent_ready']
    assert release['out']==str(RUN) and release['caps']==plan['caps']
    return plan,draft,signing


def read_events(plan, launch, term):
    counts=Counter()
    staged=[]
    readback=[]
    committed=[]
    moment={}
    with (RUN/'ledger.jsonl').open() as f:
        for line in f:
            row=json.loads(line)
            name=row['event']
            counts[name]+=1
            if name=='PREPARED_STARTED':
                staged.append((row['path'],row['bytes']))
            elif name=='PREPARED_RETURNED':
                readback.append((row['path'],row['bytes'],row['sha256']))
            elif name=='BUCKET_COMMITTED':
                committed.append(row)
            else:
                moment[name]=row
    assert counts['START']==1 and moment['START']==launch['start']
    pins=plan['prepared']
    expected=[pins[0]]
    for group in range(1,len(pins),4):
        one={Path(p['path']).name:p for p in pins[group:group+4]}
        expected.extend(one[s] for s in ('keys.parquet','report_context.jsonl.gz','facts.parquet','quality.parquet'))
    spec=[(p['path'],p['bytes'],p['sha256']) for p in expected]
    start_match=staged==[p[:2] for p in spec[:len(staged)]]
    return_match=readback==spec[:len(readback)]
    unique_start=len({p[0] for p in staged})
    unique_end=len({p[0] for p in readback})
    byte_count=sum(p[1] for p in readback)
    if term['exit']==0:
        assert start_match and return_match and unique_start==unique_end==len(staged)==len(readback)==709
        assert byte_count==plan['read_once_prepared_bytes']==350760923
        assert counts['SHARED_PROVIDER_COMMITTED_IN_MEMORY']==1 and counts['COMPLETE']==1
        assert counts['FAILED_KEEP_COMMITS_NO_AUTOMATIC_REOPEN']==0
        assert moment['PRIOR_VERIFIED']['reused_table_bytes']==0
        assert moment['COMPLETE']['rss_bytes']<=plan['caps']['rss_bytes']
    return counts,dict(started=len(staged),returned=len(readback),unique_started=unique_start,
        unique_returned=unique_end,bytes=byte_count,start_exact_order=start_match,return_exact_order=return_match),committed,moment


def per_bucket(plan,m,b,natives,src,expected):
    here=RUN/f'period={m}'/f'bucket={b:02d}'
    marker=here/'commit.json'
    c=read(marker)
    cp=pin(marker)
    assert c['status']=='COLUMNAR_BUCKET_ROUNDTRIP_VERIFIED' and c['origin']=='REAL'
    assert c['period']==m and c['decision_at']==plan['decision_at'] and c['bucket']==b
    assert c['files']==expected['paths'] and expected['keys']==c['keys']==len(natives)*len(src)
    keys={(n,s,m,'raw_exact') for n in natives for s in src}
    assert c['key_sha256']==key_digest(keys) and len(keys)==c['keys']==sum(c['states'].values())
    assert c['samples']==len(set(plan['sample_natives']).intersection(natives))*len(src)
    assert set(c['files'])=={'facts','envelopes','leaf_paths','leaves','refs','version_paths','versions'}
    assert re.fullmatch('[a-f0-9]{64}',c['typed_rows_sha256'])
    cols=[]
    for t,f in c['files'].items():
        path=here/(t+'.parquet')
        assert f['path']==str(path) and f['bytes']==path.stat().st_size and not path.is_symlink()
        assert re.fullmatch('[a-f0-9]{64}',f['sha256'])
        cols.append(f)
    return dict(bucket=b,commit=cp,keys=c['keys'],sample_keys=c['samples'],typed_rows_sha256=c['typed_rows_sha256'],
                states=c['states'],key_sha256=c['key_sha256']),cols,keys


def write_delivery():
    plan,draft,signing=read_control()
    term=read(H/'terminal_receipt.json')
    launch=read(H/'launch_receipt.json')
    assert term['exit']==int((H/'producer_native.exit').read_text()) and term['pid']==launch['pid']
    assert term['pty_session']==launch['pty_session'] and launch['attempt']['release']==signing
    assert launch['attempt']['plan']==draft['plan']
    counts,reads,events,moments=read_events(plan,launch,term)
    src=read(D109/'production_plan.json')['sources']
    assert len(src)==len(set(src))==162
    all_tables=[]
    keep={}
    aux={}
    for m in PERIODS:
        p=plan['months'][m]
        ax=full_axes(p)
        done={}
        keys=set()
        state=Counter()
        for e in (e for e in events if e['period']==m):
            b=e['bucket']
            assert b not in done
            row,cols,got=per_bucket(p,m,b,ax[b],src,e)
            done[b]=row
            state.update(row['states'])
            assert not keys.intersection(got)
            keys.update(got)
            all_tables.extend(cols)
        ordered=[done[i] for i in sorted(done)]
        missing=sorted(set(ax)-set(done))
        pending=[str(f) for f in sorted((RUN/f'period={m}').glob('bucket=*.pending'))]
        physical={p.name for p in (RUN/f'period={m}').glob('bucket=*') if not p.name.endswith('.pending')}
        unledgered=sorted(physical-{f'bucket={i:02d}' for i in done})
        rid=RUN/f'commit_{m}.json'
        picked=sum(r['sample_keys'] for r in ordered)
        n=sum(r['keys'] for r in ordered)
        keep[m]=dict(keys=n,sample_keys=picked,states=dict(state),pending=pending,uncommitted=missing,
                     unledgered=unledgered,buckets=len(ordered),month_commit=pin(rid) if rid.exists() else None)
        aux[m]=ordered
        if term['exit']==0:
            assert not (pending or missing or unledgered)
            assert len(ordered)==64 and key_digest(keys)==p['key_sha256']
            assert n==p['total_keys'] and picked==2916
            final=read(rid)
            assert final['states']==state and final['keys']==n and final['new_buckets']==64 and final['retained_buckets']==0
            assert final['buckets']==[{k:v for k,v in t.items() if k not in ('states','key_sha256')} for t in ordered]
            assert final['ordered_bucket_digests_sha256']==hashlib.sha256(wire([r['typed_rows_sha256'] for r in ordered])).hexdigest()
    assert len({t['path'] for t in all_tables})==len(all_tables)
    report=RUN/'result.json'
    root_report=pin(report) if report.exists() else None
    ready_keys=sum(g['keys'] for g in keep.values())
    total_size=sum(p.stat().st_size for p in RUN.rglob('*') if p.is_file())
    if term['exit']==0:
        assert root_report is not None and total_size<=plan['caps']['output_bytes']
        final=read(report)
        assert final['status']=='COMPUTED_PENDING_INDEPENDENT_VALUE_QA'
        assert final['keys']==ready_keys==836568 and len(all_tables)==896
        assert final['prepared_objects']==reads['returned']==709
        assert final['prepared_bytes']==reads['bytes']==350760923
        assert final['original_inputs']==final['independent_answer_reads']==0 and final['effects'] is False
        assert set(final['months'])==set(PERIODS)
        assert all(final['months'][m]==read(keep[m]['month_commit']['path']) for m in PERIODS)
    elapsed=None
    observed=(H/'native_start_observation.txt').read_text()
    mm=re.search(r'^\s*70590\s+(\w{3}\s+\w{3}\s+\d{1,2}\s+\d{2}:\d{2}:\d{2}\s+\d{4})',observed)
    if mm:
        started=datetime.strptime(mm.group(1),'%a %b %d %H:%M:%S %Y').timestamp()
        elapsed=round((H/'producer_native.exit').stat().st_mtime-started,1)
    receipt=dict(status='D115_STRUCTURE_AND_PRODUCER_ROUNDTRIP_COMPLETE_QA_PENDING' if term['exit']==0 else 'D115_FAILED_NO_AUTO_REREAD',
          launch=launch,terminal=term,scope=PERIODS,planned=836568,committed=ready_keys,monthly=keep,
          source_reads=reads,ledger=pin(RUN/'ledger.jsonl'),events=counts,milestones=moments,run_bytes=total_size,
          resource=dict(approx_wall_seconds_ps_lstart_to_wrapper_exit=elapsed,
                        peak_rss_bytes=moments.get('COMPLETE',{}).get('rss_bytes'),threads=launch['start']['threads'],
                        disk_free_at_readback=shutil.disk_usage(RUN).free),
          producer_result=root_report,prior_attempts=0,real_inputs_reopened_by_readback=0,
          old_result_body_reads=0,independent_answer_reads=0,effects=0)
    write(H/'readback.json',receipt)
    write(H/'output_index.json',dict(run=str(RUN),release=signing,buckets=aux,files=all_tables,
                                     status=receipt['status'],producer_result=root_report))
    members={p.name:pin(p) for p in sorted(H.iterdir()) if p.is_file()}
    write(H/'delivery_manifest.json',dict(status='D115_FROZEN',members=members,producer_result=root_report,
           run_index=pin(H/'output_index.json'),batch_ledger=receipt['ledger'],committed=ready_keys,
           independent_numeric_accepted=False,effects=False))
    m=pin(H/'delivery_manifest.json')
    n='RESULT_READY.json' if term['exit']==0 else 'FAILURE_READY.json'
    write(H/n,dict(status=receipt['status'],manifest=m,index=pin(H/'output_index.json'),readback=pin(H/'readback.json')))
    assert all(pin(H/k)==v for k,v in members.items())
    print('D115_READBACK',m['sha256'],len(members),ready_keys,reads,receipt['resource'])


if __name__=='__main__':
    write_delivery()

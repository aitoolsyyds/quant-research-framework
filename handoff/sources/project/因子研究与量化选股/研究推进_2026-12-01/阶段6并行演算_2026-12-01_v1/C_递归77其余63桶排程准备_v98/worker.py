"""Two independent lanes, exact metadata scope, no prepared reads during public checks."""
import argparse,fcntl,json,os,shutil,traceback
from collections import Counter
from pathlib import Path
from types import SimpleNamespace
from basis import H,up,require,sha,wire,save
from bucket_run import real

ROOT=H/'buckets'
PLAN=H/'batch_plan.json'
MANIFEST=H/'delivery_manifest.json'
STATUS='C98_RECURSIVE77_FIXED_SEED_REMAINING_BUCKETS_RELEASED'
def set_up():
    raw=PLAN.read_bytes();p=json.loads(raw)
    u=up.setup()
    require(p['scope']==u.a['scope_plan'] and len(p['buckets'])==63 and p['bucket0_frozen_not_repeated'],'PARENT_MATCH')
    buckets={v['bucket']:v for v in u.s['buckets']}
    release_buckets={v['bucket']:v for v in p['buckets']}
    require(set(release_buckets)==set(range(1,64)) and len(p['source_ids'])==77
            and p['source_ids']==u.idsources,'RECURSIVE_SCOPE')
    covered=set()
    for i in range(2):
        for k in p['lanes'][i]:
            b=buckets[k]; v=release_buckets[k]
            require(k not in covered and v['lane']==i and v['ids']==[t['native'] for t in b['targets']]
                    and v['key_sha256']==b['key_sha256'] and v['keys']==b['expected_keys']
                    and v['encoded_bytes']==b['encoded_bytes_upper']
                    and v['authorized_parts_candidate']==[x['pin'] for x in b['parts']],'EXACT_BUCKET_PLAN')
            covered.add(k)
    require(covered==set(release_buckets),'COMPLETE_LANE_PARTITION')
    return p,sha(raw),u,buckets,release_buckets
def context(u,bucket):
    k=bucket['bucket']
    require(type(k)is int and 1<=k<=63,'BUCKET00_FROZEN')
    ids=[t['native'] for t in bucket['targets']]
    require(len(ids)*107==bucket['expected_keys'] and ids==sorted(set(ids)) and all(n%64==k for n in ids),
            'BUCKET_NATIVE_AXIS')
    return SimpleNamespace(**{**vars(u),'bucket':bucket,'ids':ids,'parts':[x['pin'] for x in bucket['parts']],
                             'worker_sha':sha(Path(__file__).read_bytes())})
def public(p,u,buckets):
    api=u.b56.NativeAPI(u.b56.FIXTURE)
    proof=u.cal.preflight(api,u.windows['2018-01-02'][-200:],u.raw[-201:])
    require(len(u.raw)==5790 and all(api.engine.finite.CLOCK(v)==up.datetime.fromisoformat(raw)
            for v,raw in zip(u.normalized,u.raw,strict=True)),'ALL_CLOCKS_EQUIVALENT')
    for k in (1,63):
        a=context(u,buckets[k]); require(len(a.ids)*107==a.bucket['expected_keys'],'BUCKET_POSITIVE')
    fails=[]
    for b in (buckets[0],dict(buckets[1],expected_keys=1)):
        try: context(u,b)
        except ValueError as e: fails.append(str(e))
        else: raise AssertionError('BUCKET_NEGATIVE_UNEXPECTED_PASS')
    report=dict(pid=os.getpid(),scope_buckets=63,calendars=2,n_event_clocks=5790,positive_buckets=[1,63],
                negatives=fails,prepared_parent_opens=0,real_factor_calls=0,public_legacy_prepare=proof)
    save(H/'public_check.json',wire(report))
    print(report,flush=True)
def authority(args,p,digest):
    require(args.release is not None and args.release_sha256 is not None,'MISSING_CONTROLLER_RELEASE')
    q=args.release
    require(q.resolve()==q and q.parent==up.CTL,'EXACT_CONTROLLER_RELEASE_PATH')
    raw=q.read_bytes(); require(sha(raw)==args.release_sha256,'EXACT_CONTROLLER_RELEASE_SHA')
    f=json.loads(raw)
    require(f['status']==STATUS and f['batch_plan_sha256']==digest and f['caps']==p['caps']
        and f['effects_authorized'] is False and f['source_reads_authorized'] is False
        and f['condition_seed_fallback'] is False and f['bucket_ids']==list(range(1,64)),
        'EXACT_AUTHORIZED_RECURSIVE_SET')
    manifest=MANIFEST.read_bytes()
    require(sha(manifest)==f['delivery_manifest_sha256'],'C98_RELEASE_CODE_MANIFEST')
    m=json.loads(manifest)
    require(all((H/k).stat().st_size==v['bytes'] and sha((H/k).read_bytes())==v['sha256']
                for k,v in m['members'].items()),'C98_FROZEN_CODE_AND_PUBLIC_PROBE')
    return sha(raw)
def commit(root,p,authority,status):
    result=root/'result.json'; raw=result.read_bytes(); r=json.loads(raw)
    require(r['keys']==p['keys'] and r['key_sha256']==p['key_sha256'],'RESULT_SCOPE')
    members={}
    for q in root.iterdir():
        if q.is_file():
            b=q.read_bytes();members[q.name]=dict(bytes=len(b),sha256=sha(b))
    return dict(bucket=p['bucket'],authority=authority,status='COMPLETE_MATCH' if status==0 else 'COMPLETE_LITERAL_DIFF',
                output_dir=str(root),keys=r['keys'],result=dict(bytes=len(raw),sha256=sha(raw)),members=members)
def check_existing(root,p,authority):
    c=json.loads((root/'bucket_commit.json').read_bytes())
    require(c['bucket']==p['bucket'] and c['authority']==authority and c['keys']==p['keys'],'COMMIT_IDENTITY')
    path=Path(c['output_dir'])
    require(path.parent==root and path.name in ('run1','checkpoint_recovery'),'COMMIT_ROOT')
    for name,v in c['members'].items():
        require((path/name).stat().st_size==v['bytes'],'COMMIT_FILE_SIZE')
    require(sha((path/'result.json').read_bytes())==c['result']['sha256'],'COMMIT_RESULT_SHA')
    return c
def main():
    cli=argparse.ArgumentParser()
    mode=cli.add_mutually_exclusive_group(required=True)
    mode.add_argument('--public-check',action='store_true')
    mode.add_argument('--lane',type=int,choices=(0,1))
    mode.add_argument('--resume-bucket',type=int,choices=range(1,64))
    cli.add_argument('--release',type=Path)
    cli.add_argument('--release-sha256')
    a=cli.parse_args()
    p,d,u,bs,meta=set_up()
    if a.public_check:
        public(p,u,bs)
        return 0
    auth=authority(a,p,d)
    ROOT.mkdir(exist_ok=True)
    lane=a.lane if a.resume_bucket is None else meta[a.resume_bucket]['lane']
    lock=(ROOT/f'lane_{lane}.lock').open('a+b')
    try:
        fcntl.flock(lock,fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        lock.close()
        raise ValueError('C98_LANE_ALREADY_RUNNING')
    selected=[a.resume_bucket] if a.resume_bucket is not None else p['lanes'][lane]
    print('C98_WORKER_STARTED',os.getpid(),selected,flush=True)
    records=[]
    for k in selected:
        root=ROOT/f'bucket_{k:02d}'
        try:
            if (root/'bucket_commit.json').is_file():
                c=check_existing(root,meta[k],auth)
                records.append(dict(bucket=k,status=('ALREADY_COMMITTED' if c['status']=='COMPLETE_MATCH' else c['status']),keys=c['keys']))
                continue
            if a.resume_bucket is None and root.exists():
                records.append(dict(bucket=k,status='EXISTING_UNCOMMITTED_RETAINED_NO_CACHE_REOPEN'))
                continue
            caps=p['caps']; total=sum(q.stat().st_size for q in ROOT.rglob('*') if q.is_file())
            require(total+2*caps['output_each']<=caps['output_total']
                and shutil.disk_usage(H).free>=caps['reserve']+2*caps['output_each'],'OUTPUT_OR_RESERVE')
            if a.resume_bucket is None:
                root.mkdir(exist_ok=False)
            else:
                require((root/'run1/window_manifest.json').is_file() and (root/'run1/window.parquet').is_file(),
                        'NO_OWNED_PREFIX_TO_RESUME_WITHOUT_NEW_READ')
            ret=real(context(u,bs[k]),root,auth,a.resume_bucket is not None)
            output=root/('checkpoint_recovery' if a.resume_bucket is not None else 'run1')
            c=commit(output,meta[k],auth,ret)
            pending=root/'bucket_commit.json.pending'
            save(pending,wire(c))
            pending.rename(root/'bucket_commit.json')
            records.append(dict(bucket=k,status=c['status'],keys=c['keys']))
        except Exception as e:
            traceback.print_exc()
            records.append(dict(bucket=k,status='FAILED_RETAINED_NO_CACHE_REOPEN',error=repr(e)))
            if str(e) in ('OUTPUT_OR_RESERVE','C98_RSS_CAP'):break
    name=f'lane_{a.lane}' if a.resume_bucket is None else f'resume_{a.resume_bucket:02d}'
    save(H/f'{name}_{os.getpid()}_result.json',wire(dict(pid=os.getpid(),status=Counter(v['status'] for v in records),records=records)))
    lock.close()
    return 0 if len(records)==len(selected) and all(v['status'] in ('ALREADY_COMMITTED','COMPLETE_MATCH') for v in records) else 2
if __name__=='__main__':raise SystemExit(main())

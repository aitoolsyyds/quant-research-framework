from collections import Counter
from datetime import datetime
from hashlib import sha256
import gzip,json,math,os,time

from basis import require,sha,wire,rss,disk,save,oracle

def real(c,bucket_dir,authority,resume=False):
    start=time.monotonic()
    root=bucket_dir/('checkpoint_recovery' if resume else 'run1')
    root.mkdir(exist_ok=False)
    def put(name,b):
        require(disk(root)+len(b)<=c.cap['output'],'C98_OUTPUT_CAP')
        return save(root/name,b)
    put('started.json',wire(dict(pid=os.getpid(),resume=resume,release=authority,code=c.worker_sha)))
    print('C98_STARTED',os.getpid(),flush=True)
    s=c.s['date_axis']; signal=datetime.fromisoformat(s['signal_at'])
    ready={x['date']:datetime.fromisoformat(x['ready_at']) for x in c.windows['1997-12-31']}
    binding=dict(authority=authority,cache_inputs=c.parts,native_ids=c.ids,calendar=s['calendar_pin'],
        day=s['observation'],score=s['signal_at'],session_clock_hash=sha(wire(c.windows['1997-12-31'])),
        profile=c.a['profile'])
    opened=set(); encoded=0
    if resume:
        payload,win=c.ck.load(bucket_dir/'run1',binding)
        status=dict(mode='OWN_WINDOW_ONLY',body_opens=0,bytes=0)
    else:
        with (root/'read_ledger.jsonl').open('xb') as ledger:
            def event(x):
                ledger.write(wire(x));ledger.flush();os.fsync(ledger.fileno())
            def read_once(pin):
                nonlocal encoded
                path=Path(pin['path'])
                require(pin in c.parts and path not in opened,'CACHE_EXACT_ONCE')
                before=path.stat()
                require(before.st_size==pin['bytes'],'CACHE_STAT_SIZE')
                opened.add(path)
                event(dict(event='STARTED',**pin))
                b=read(path)
                encoded+=len(b);after=path.stat()
                event(dict(event='RETURNED',path=str(path),bytes=len(b),sha256=sha(b)))
                require((before.st_dev,before.st_ino,before.st_mtime_ns,before.st_size)==
                        (after.st_dev,after.st_ino,after.st_mtime_ns,after.st_size),'CACHE_STAT_DRIFT')
                return b
            payload=c.bridge.load_bucket(c.bucket,read_once,c.frame.frame_digest)
        require(len(opened)==len(c.parts) and encoded==c.bucket['encoded_bytes_upper'] and rss()<=c.cap['rss'],'CACHE_COMPLETE_AND_RSS')
        for ids in payload.values():
            require(len({r['date'] for r in ids})==len(ids) and all(
              r['assumed_available_at']==ready[r['date'].isoformat()] and r['published_at'] is None
              and r['available_at'] is None for r in ids),'REAL_CLOCK_OR_KEY_SCOPE')
        win=c.ck.save(root,payload,binding)
        status=dict(mode='PREPARED_WINDOW_ONE_PASS',body_opens=len(opened),bytes=encoded)
    put('cache_receipt.json',wire(status))
    print('C98_WINDOW_COMMITTED',win['parquet'],flush=True)
    if resume and (bucket_dir/'run1/phase0_oracles.json').is_file():
        original=(bucket_dir/'run1/phase0_oracles.json').read_bytes()
        oracle_set=json.loads(original)
        require(oracle_set['window']==win['parquet'],'C98_RESUME_ORACLE_CHECKPOINT')
    else:
        oracle_set=dict(policy=oracle.POLICY,window=win['parquet'],refs=[
          dict(native=n,**oracle.reference(payload[n],c.windows['2018-01-02'],signal)) for n in c.ids])
    require([x['native'] for x in oracle_set['refs']]==c.ids,'C98_ORACLE_ALL40')
    phase=put('phase0_oracles.json',wire(oracle_set))
    print('C98_ORACLE_FROZEN',phase['sha256'],flush=True)
    api=c.b56.NativeAPI(c.b56.REAL); diff=[]; comparisons=Counter(); states=Counter(); key=sha256()
    outputs=[]; reason=Counter(); leaf_count=0; maxdiff=0
    meta={r['source_id']:r for r in c.s['sources']}
    expect=[(r['source_id'],component) for r in c.s['sources'] for component in r['components']]
    for native,t,ref in zip(c.ids,c.bucket['targets'],oracle_set['refs'],strict=True):
        rows=payload.pop(native); obs,op=c.bridge.cache_rows(rows,native,(t['start'],t['end']),api,origin=c.b56.REAL)
        sid=f'SHARADAR:{native}'
        q=dict(period_id=s['observation'],observation_endpoint=s['observation'],signal_at=s['signal_at'],output_ids=[sid])
        prov=dict(origin=c.b56.REAL,snapshot='B54_REAL_C98_D74_FIXED_SNAPSHOT',calendar_id='B54_REAL_C98_XNAS',
                  open_projection_sha=c.a['scope_plan']['sha256'],base_supply_sha=c.bucket['input_manifest']['sha256'])
        out=c.fixed.calculate(api,native,c.windows,obs,op,prov,q,c.idsources)
        require([(r['source_id'],r['component_id']) for r in out]==expect,'C98_NATIVE_EXACT_KEYS')
        # The frozen engine emits field-major ordered full-prefix dependencies.
        # Verify against the actual physical rows and explicit absent slots.
        expected_loc={}
        for seed,calendar in c.windows.items():
            for f in {field for m in meta.values() if m['prefix_seed_date']==seed for field in m['actual_dependency_fields']}:
                ls=[]
                for bar in calendar:
                    from datetime import date
                    d=bar['date']; obsrow=obs.get(date.fromisoformat(d))
                    ls.append('B54_REAL:ABSENT:'+str(native)+':'+d+':'+f if obsrow is None else
                              'B54_REAL:P:'+':'.join(obsrow['locator'].split(':')[-3:])+':'+f)
                expected_loc[seed,f]=ls
        for r in out:
            m=meta[r['source_id']]; component=r['component_id']; seed=m['prefix_seed_date']
            require(r['seed_identity']['seed_date']==seed and r['prefix_bars']==m['prefix_sessions']
                    and r['minimum_prefix_bars']==m['min_bars'] and r['route_id']==m['route_id']
                    and r['source_version']==m['source_version'] and r['project_version']==m['project_version']
                    and r['parameters']==m['parameters'] and r['origin']=='REAL' and r['security_id']==sid
                    and r['history_profile']==c.a['profile'] and r['actual_published_at'] is None
                    and r['actual_available_at'] is None and r['signal_available_at']==s['signal_at']
                    and r['period_id']==s['observation'] and r['score'] is None and
                    r['status'] in ('FINITE','SOURCE_NULL','HELD') and
                    r['scalar_kind']==m['scalar_kinds'][component] and (r['raw'] is not None)==(r['status']=='FINITE'),
                    'C98_EXACT_OUTPUT_CONTRACT')
            if r['latest_input_available_at'] is not None:
                require(datetime.fromisoformat(r['latest_input_available_at'])<=signal,'C98_FUTURE_OUTPUT_CLOCK')
            ls=[x for field in m['actual_dependency_fields'] for x in expected_loc[seed,field]]
            require(r['dependency_locators']==ls,'C98_ORDERED_FULL_PREFIX_LOCATORS')
            leaf_count+=len(ls);states[r['status']]+=1
            reason.update(r['reason_codes'])
            key.update(wire([r['source_id'],r['period_id'],sid,component]))
            if r['source_id'] in ref['expected']:
                expected=oracle.as_float(ref['expected'][r['source_id']]);actual=r['raw']
                comparisons['numeric' if expected is not None else 'nonfinite']+=1
                ok=r['status']==ref['state']
                if expected is not None and actual is not None:
                    maxdiff=max(maxdiff,abs(actual-expected))
                    ok=ok and math.isclose(actual,expected,abs_tol=oracle.POLICY['atol'],rel_tol=oracle.POLICY['rtol'])
                else:ok=ok and actual is None and expected is None
                if not ok:diff.append(dict(native=native,source=r['source_id'],actual=actual,expected=expected,
                                           actual_state=r['status'],expected_state=ref['state']))
        canonical=b''.join(map(wire,out)); gz=gzip.compress(canonical,compresslevel=4,mtime=0)
        require(gzip.decompress(gz)==canonical,'C98_GZIP_CANONICAL')
        pin=put(f'{native}.jsonl.gz',gz)
        outputs.append(dict(native=native,keys=len(out),canonical_bytes=len(canonical),canonical_sha256=sha(canonical),**pin))
        print('C98_NATIVE_COMMITTED',native,dict(Counter(r['status'] for r in out)),
              'STC',next(r['status'] for r in out if r['source_id']=='TALIB::STC'),flush=True)
        require(rss()<=c.cap['rss'],'C98_RSS_CAP')
    require(sum(states.values())==c.bucket['expected_keys'] and key.hexdigest()==c.bucket['key_sha256'],'C98_FINAL_KEYS')
    result=dict(pid=os.getpid(),keys=c.bucket['expected_keys'],key_sha256=key.hexdigest(),native_count=len(c.ids),components=107,source_count=77,
        states=states,reason_codes=reason,planned_scope=s['observation'],ordered_exact_leaf_count=leaf_count,
        comparisons=comparisons,differences=diff,max_abs_diff=maxdiff,peak_rss_bytes=rss(),time_seconds=time.monotonic()-start,
        parent_cache=status,original_source_reads=0,effect_calls=0,window=win['parquet'],phase0=phase,outputs=outputs)
    put('result.json',wire(result))
    print('C98_TERMINAL',dict(keys=result['keys'],states=states,comparisons=comparisons,differences=diff,
          peak_rss_bytes=rss(),time_seconds=result['time_seconds']),flush=True)
    return 2 if diff else 0


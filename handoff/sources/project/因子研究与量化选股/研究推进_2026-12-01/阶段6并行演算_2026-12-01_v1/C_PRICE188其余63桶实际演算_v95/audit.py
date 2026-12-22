"""Reopen only C95-owned outputs and public frozen scope to close the batch."""
from collections import Counter
from hashlib import sha256
from pathlib import Path
from datetime import datetime
import gzip,json,math,os,resource,time

HOME=Path(__file__).resolve().parent
N=HOME.parent
CTL=N.parents[1]/'中控/新中控接手_2026-12-01'
ROOT=HOME/'buckets'

def read(p,pin=None):
    p=Path(p); b=p.read_bytes()
    if pin:
        assert (len(b),sha256(b).hexdigest())==(pin['bytes'],pin['sha256']),p
    return b

def member(p):
    b=read(p)
    return dict(path=str(p),bytes=len(b),sha256=sha256(b).hexdigest())

def emit(x):
    return json.dumps(x,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()+b'\n'

def main():
    st=time.monotonic()
    auth=read(CTL/'C95技术188其余63桶实际演算放行索引_v1.json')
    assert sha256(auth).hexdigest()=='38d5c10881103c4adba503ce29b48a32a00b6d0674a1d3921c28f1f757e2c6f1'
    rel=json.loads(auth)
    plan=json.loads(read(rel['parent_scope']['path'],rel['parent_scope']))
    routes={r['source_id']:r for r in plan['sources']}
    signal=datetime.fromisoformat(plan['date_axis']['signal_at'])
    lane={}
    for i in range(2):
        q=json.loads(read(HOME/f'lane_{i}_result.json'))
        assert q['lane']==i
        for b in q['buckets']:
            k=b['bucket']; assert k%2==i and k not in lane
            lane[k]=(q['pid'],b)
    assert set(lane)==set(range(1,64))
    timeline=Counter(); counts=Counter(); own_reads=Counter(); roster=[]
    summary=[]; all_parent_paths=set(); agg=sha256(); max_err=0.; max_rss=0
    differences=[]
    for scope in rel['buckets']:
        k=scope['bucket']; parent_dir=ROOT/f'bucket_{k:02d}'
        lease={p['path']:p for p in scope['input_parts']}
        pid,registered=lane[k]
        used={}; started=set()
        for line in read(parent_dir/'read_ledger.jsonl').splitlines():
            x=json.loads(line); path=x['path']
            assert path in lease and path not in all_parent_paths
            if x['event']=='STARTED':
                assert path not in started and path not in used
                started.add(path)
            else:
                assert x['event']=='RETURNED' and path in started and path not in used
                assert all(x[f]==lease[path][f] for f in ('bytes','sha256'))
                used[path]=x['bytes']
        all_parent_paths.update(started)
        timeline['actual_cache_opens']+=len(started)
        timeline['actual_cache_bytes']+=sum(used.values())
        root=parent_dir
        recovered=root.with_name(root.name+'_checkpoint_recovery')
        if (recovered/'result.json').is_file():
            root=recovered
            assert (root/'read_ledger.jsonl').stat().st_size==0
        if not (root/'result.json').is_file():
            summary.append(dict(bucket=k,status=registered['status'],native_pid=pid,
                                cache_starts=len(started),cache_bytes=sum(used.values())))
            continue
        assert started==set(lease)==set(used)
        mp=member(root/'delivery_manifest.json')
        m=json.loads(read(mp['path'],mp))
        seen=set()
        for name,pin in m['files'].items():
            if name.endswith('.jsonl.gz'):
                continue
            read(root/name,pin)
            seen.add(name)
        r=json.loads(read(root/'result.json',m['files']['result.json']))
        assert r['bucket']==k and (r['pid']==pid or root==recovered) and r['keys']==scope['expected_keys']
        keyhash=sha256()
        oracle_clock=Path(r['phase0']['path']).stat().st_mtime_ns
        expected=[(s,c) for s in rel['source_ids'] for c in routes[s]['components']]
        bcounts=Counter()
        assert [p['native'] for p in r['output_parts']]==scope['native_ids']
        for p in r['output_parts']:
            path=Path(p['path']); native=p['native']; roster.append(native)
            assert path.parent==root and oracle_clock<=path.stat().st_mtime_ns
            assert (p['bytes'],p['sha256'])==tuple(m['files'][path.name][label] for label in ('bytes','sha256'))
            b=read(path,p); seen.add(path.name)
            own_reads['gzip_bytes']+=len(b)
            decoded=gzip.decompress(b); own_reads['uncompressed_jsonl_bytes']+=len(decoded)
            rows=[json.loads(l) for l in decoded.splitlines()]
            assert [(x['source_id'],x['component_id']) for x in rows]==expected
            for x in rows:
                c=routes[x['source_id']]
                assert x['security_id']==f'SHARADAR:{native}' and x['native_security_id']==native
                assert x['period_id']==x['observation_endpoint']==plan['date_axis']['observation']
                assert x['signal_available_at']==plan['date_axis']['signal_at'] and x['score'] is None
                assert x['actual_published_at'] is None and x['actual_available_at'] is None and x['origin']=='REAL'
                assert x['route_id']==c['route_id'] and x['project_version']==c['project_version'] and x['parameters']==c['parameters']
                assert x['source_version']==c['source_version']
                if x['latest_input_available_at']:
                    assert datetime.fromisoformat(x['latest_input_available_at'])<=signal
                kind=c['raw_kind']; kind=kind[x['component_id']] if isinstance(kind,dict) else kind
                assert x['scalar_kind']==('float64' if kind=='float' else kind)
                assert x['status'] in ('FINITE','SOURCE_NULL','HELD')
                if x['status']=='FINITE':
                    assert math.isfinite(x['raw']) and type(x['raw']) is (float if x['scalar_kind']=='float64' else int)
                else:
                    assert x['raw'] is None and x['reason_codes']
                bcounts[x['status']]+=1
                keyhash.update(emit([x['source_id'],x['period_id'],x['security_id'],x['component_id']]))
        assert seen==set(m['files']) and keyhash.hexdigest()==r['key_sha256']==scope['expected_key_sha256']
        assert dict(bcounts)==r['states'] and sum(bcounts.values())==scope['expected_keys']
        assert r['original_source_reads']==0 and r['effect_calls']==0 and r['rss']<=rel['caps']['rss_each']
        counts.update(bcounts)
        timeline['produced_keys']+=r['keys']
        timeline.update({'literal_'+x:y for x,y in r['literals'].items()})
        differences.extend(dict(bucket=k,**x) for x in r['differences'])
        max_err=max(max_err,r['max_abs_diff']); max_rss=max(max_rss,r['rss'])
        summary.append(dict(bucket=k,status=r['status'],pid=r['pid'],keys=r['keys'],key_sha256=r['key_sha256'],
            states=r['states'],cache_opens=len(used),cache_bytes=sum(used.values()),window=r['window'],
            phase0=r['phase0'],manifest=mp,literals=r['literals'],differences=len(r['differences'])))
        agg.update(emit([k,r['key_sha256'],r['keys']]))
    assert len(roster)==len(set(roster))
    complete=len(roster)==rel['native_targets'] and timeline['produced_keys']==rel['expected_keys']
    if complete:
        assert (timeline['actual_cache_bytes']==rel['cache_encoded_total']
                and timeline['actual_cache_opens']==sum(len(x['input_parts']) for x in rel['buckets']))
        assert timeline['literal_numeric']+timeline['literal_nonfinite']==2550+63*10
    result=dict(status='COMPLETE_NO_LITERAL_DIFF' if complete and not differences else 'PARTIAL_OR_LITERAL_DIFF',
        pid=os.getpid(),cache_and_keys=timeline,original_source_opens=0,effect_calls=0,
        source_count=len(routes),native_count=len(roster),state_counts=counts,bucket_count=len(summary),
        independent_numerical_scope='all native SMA30 literal, two endpoint native IDs per bucket add five literal sources',
        oracle_max_abs_diff=max_err,all_differences=differences,output_readback=own_reads,
        per_bucket=summary,readonly_keyset_index_sha256=agg.hexdigest(),peak_worker_rss=max_rss,
        audit_peak_rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,audit_seconds=time.monotonic()-st)
    f=HOME/'batch_readback.json'
    with f.open('xb') as w:w.write(emit(result))
    print(result['status'],timeline,counts,'maxerr',max_err,'peakWorker',max_rss,'secs',result['audit_seconds'],flush=True)
    return 0 if complete and not differences else 2

if __name__=='__main__':
    raise SystemExit(main())

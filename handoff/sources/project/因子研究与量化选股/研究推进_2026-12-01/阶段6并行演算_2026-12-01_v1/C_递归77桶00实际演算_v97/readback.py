"""Check the owned artifacts without reopening any prepared or source cache."""
from collections import Counter
from datetime import date,datetime
from hashlib import sha256
from pathlib import Path
import gzip,json,math,os,resource

H=Path(__file__).resolve().parent; N=H.parent
from run import setup,sha,wire
c=setup()
root=H/'checkpoint_recovery' if (H/'checkpoint_recovery/result.json').exists() else H/'run1'
result=json.loads((root/'result.json').read_bytes())
wm=json.loads((H/'run1/window_manifest.json').read_bytes())
payload=c.ck.verify((H/'run1/window.parquet').read_bytes(),wm)
phase=Path(result['phase0']['path'])
b=phase.read_bytes()
assert (len(b),sha(b))==(result['phase0']['bytes'],result['phase0']['sha256'])
oracles=json.loads(b)
counter=Counter(); certified=Counter(); type_counts=Counter(); reasons=Counter(); source_states={}
seeds=Counter(); leaf_counts=Counter(); empty_details=[]
phase_ts=phase.stat().st_mtime_ns; key=sha256()
expected=[(v['source_id'],p) for v in c.s['sources'] for p in v['components']]
meta={v['source_id']:v for v in c.s['sources']}; calendar=c.windows
assert [v['native'] for v in result['outputs']]==c.ids
for pin,ref in zip(result['outputs'],oracles['refs'],strict=True):
    f=Path(pin['path']); native=pin['native']; assert native==ref['native'] and f.parent==root
    assert phase_ts<=f.stat().st_mtime_ns
    data=f.read_bytes(); assert (len(data),sha(data))==(pin['bytes'],pin['sha256'])
    canon=gzip.decompress(data); assert (len(canon),sha(canon))==(pin['canonical_bytes'],pin['canonical_sha256'])
    rows=[json.loads(line) for line in canon.splitlines()]
    assert len(rows)==107 and [(r['source_id'],r['component_id']) for r in rows]==expected
    obs={x['date'].isoformat():x for x in payload[native]}
    metrics={k:Counter() for k in calendar}
    leaf_map={}
    for start,grid in calendar.items():
        seeds[start+'_observed' if start in obs else start+'_not_observed']+=1
        for field in {f0 for m in meta.values() if m['prefix_seed_date']==start for f0 in m['actual_dependency_fields']}:
            loc=[]
            for day in grid:
                d=day['date']; r=obs.get(d)
                loc.append('B54_REAL:ABSENT:'+str(native)+':'+d+':'+field if r is None else
                           'B54_REAL:P:'+':'.join(str(r[v]) for v in ('original_row_group','original_row_offset','source_row_id'))+':'+field)
            leaf_map[start,field]=loc
    for r in rows:
        m=meta[r['source_id']]; start=m['prefix_seed_date']; status=r['status']
        assert r['origin']=='REAL' and r['native_security_id']==native and r['security_id']==f'SHARADAR:{native}'
        assert r['route_id']==m['route_id'] and r['source_version']==m['source_version']
        assert r['project_version']==m['project_version'] and r['parameters']==m['parameters']
        assert r['actual_published_at'] is None and r['actual_available_at'] is None and r['score'] is None
        assert r['seed_identity']['seed_date']==start and r['prefix_bars']==m['prefix_sessions'] and r['minimum_prefix_bars']==m['min_bars']
        assert r['period_id']==c.s['date_axis']['observation'] and r['signal_available_at']==c.s['date_axis']['signal_at']
        if r['latest_input_available_at'] is not None:
            assert datetime.fromisoformat(r['latest_input_available_at'])<=datetime.fromisoformat(r['signal_available_at'])
        assert r['scalar_kind']==m['scalar_kinds'][r['component_id']]
        if status=='FINITE':
            assert math.isfinite(r['raw']) and type(r['raw']) is (int if r['scalar_kind']=='integer' else float)
        else: assert r['raw'] is None and r['reason_codes']
        want=[p for field in m['actual_dependency_fields'] for p in leaf_map[start,field]]
        assert want==r['dependency_locators']
        leaf_counts.update(x.split(':')[1] for x in want)
        key.update(wire([r['source_id'],r['period_id'],r['security_id'],r['component_id']]))
        counter[status]+=1; type_counts[r['scalar_kind']]+=1;reasons.update(r['reason_codes'])
        source_states.setdefault(r['source_id'],Counter())[status]+=1
        if r.get('certificate') is not None:certified[r['source_id']]+=1
        metrics[start][status]+=1
        if r['source_id']=='TALIB::STC':
            empty_details.append(dict(native=native,fixed_seed_observed=start in obs,status=status,reason_codes=r['reason_codes'],
                  calendar_observed=sum(bar['date'] in obs for bar in calendar[start])))
assert key.hexdigest()==result['key_sha256']==c.bucket['key_sha256'] and dict(counter)==dict(result['states'])
assert sum(leaf_counts.values())==result['ordered_exact_leaf_count']
readback=dict(status='C97_OWN_CHECKPOINT_AND_FULL_CANONICAL_OUTPUT_PASS',pid=os.getpid(),keys=sum(counter.values()),
    key_sha256=key.hexdigest(),state_counts=counter,scalar_kinds=type_counts,source_states=source_states,
    seed_presence=seeds,stc_per_native=empty_details,reason_counts=reasons,certificate_counts=certified,
    exact_ordered_leaf_occurrences=leaf_counts,lossless_storage='gzip per native with exact canonical SHA and full ordered leaves',
    output_gzip_bytes=sum(x['bytes'] for x in result['outputs']),output_canonical_bytes=sum(x['canonical_bytes'] for x in result['outputs']),
    own_checkpoint_rows=sum(len(v) for v in payload.values()),cache_parent_reads=0,source_reads=0,
    max_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
(H/'readback.json').write_bytes(wire(readback))
print(dict(keys=readback['keys'],states=counter,seeds=seeds,stc=source_states['TALIB::STC'],
      locators=leaf_counts,gzip_bytes=readback['output_gzip_bytes'],canonical_bytes=readback['output_canonical_bytes']),flush=True)

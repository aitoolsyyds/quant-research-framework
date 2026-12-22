"""Freeze public fixed seed contracts and exact existing cache frames, no data pages."""
from collections import Counter,defaultdict
from datetime import datetime
from hashlib import sha256
from pathlib import Path
import csv,gzip,io,json,os

H=Path(__file__).resolve().parent; N=H.parent
C92=N/'C_PRICE188正式首批准备_v92'
LEDGER={}
def read(path,expected=None,parse=True):
    path=Path(path); b=path.read_bytes()
    pin=dict(path=str(path),bytes=len(b),sha256=sha256(b).hexdigest())
    if expected is not None:
        assert (pin['bytes'],pin['sha256'])==(expected['bytes'],expected['sha256']),path
    LEDGER[str(path)]=pin
    return json.loads(b) if parse else b
def register(path,hash_expected):
    d=read(path)
    assert LEDGER[str(path)]['sha256']==hash_expected,path
    return d
def wire(x):return json.dumps(x,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()+b'\n'

def main():
    prior=register(C92/'scope_and_readplan.json','b9b9d762993c655814f118663c7485a8cded2e07d0fce01d90942ebf756037ae')
    d28=N/'B_递归77共享上下文_v28'; m=read(d28/'delivery_manifest.json')
    rawm=m.get('files',m.get('members'))
    m=rawm if isinstance(rawm,dict) else {x.get('relative_path',Path(x.get('path','')).name):x for x in rawm}
    b28=read(d28/'bindings.json',m['bindings.json'])
    cat=read(N/'D_REAL统一计算入口_v46/catalog.json')['records']
    base=read(N/'C_REAL价格265共享接入_v44/plan.json')
    cp=prior['date_axis']['calendar_pin']
    raw=read(cp['path'],cp,False)
    sessions=[(next(row[k] for k in ('session_date','date','session') if k in row),row['close'])
       for row in csv.DictReader(io.StringIO(gzip.decompress(raw).decode('utf-8-sig')))]
    calendar_axis={d:i for i,(d,_) in enumerate(sessions)}
    axis=prior['date_axis']; end=axis['observation']; ei=calendar_axis[end]
    assert datetime.fromisoformat(sessions[ei+1][1])==datetime.fromisoformat(axis['quote_ready'])
    del axis['maximum_sessions']; del axis['history_start']
    a=[]
    for sid in prior['recursive_deferred']:
        r=b28['records'][sid]; d=cat[sid]; h=base['records'][sid]; route=r['accepted_route']
        seed='2018-01-02' if sid=='TALIB::RSI' else '1997-12-31' if sid=='TALIB::STC' else route['registered_seed_start']
        n=ei-calendar_axis[seed]+1
        s=route.get('source_entry') or {}
        assert h['group']=='S03' and route['route_id']==h['selected_route_id']==d['native_variant_binding']['native_route_id']
        assert route['parameters']==d['parameters'] and r['outputs']==d['components'] and (
            r['source_fixed_project_reference']==d['effective_project_version'])
        a.append(dict(source_id=sid,components=r['outputs'],scalar_kinds=r['declared_types'],
            parameters=d['parameters'],route_id=route['route_id'],group=route['group'],source_version=d['source_version'],
            project_version=d['effective_project_version'],prepared_context_project_version=r['effective_project_version'],
            actual_dependency_fields=r['fields'],prefix_seed_date=seed,prefix_sessions=n,min_bars=r['minimum_prefix_bars'],
            seed_policy=r['seed_policy'],frozen_source_lookback=s.get('source_lookback',s.get('lookback')),
            frozen_source_minimum=s.get('source_minimum'),source_init=s.get('seed'),source_settings=s.get('settings'),
            source_export_version=route.get('execution_export_version',route.get('engineering_version')),
            tolerance_or_state_rules=('RSI unstable0, compatibility0, no auto stabilization, Wilder and flat50' if sid=='TALIB::RSI' else
                '23/50/10, aligned seed, 256-bit certificate, no conditional fallback' if sid=='TALIB::STC' else
                'Use frozen route params and source defaults; no extra user-imposed unstable trim or compatibility override')))
    keys_n=sum(len(x['components']) for x in a)
    assert len(a)==77 and keys_n==107 and len(base['source_ids'])==265
    populations=Counter((x['prefix_seed_date'],x['prefix_sessions']) for x in a)
    assert set(populations.values())=={76,1}
    start=min(x[0] for x in populations)
    assert start=='1997-12-31'
    ids=prior['pool']['native_ids']; assert len(ids)==len(set(ids))==2590
    buckets=[]
    for old in prior['cache_buckets']:
        b=old['bucket']; complete=read(old['complete']['path'],old['complete'])
        idx=read(old['index']['path'],old['index'])
        assert idx['run_id']==complete['run_id'] and idx['accepted_range'][0]==start and idx['accepted_range'][1]>=end
        parts={p['facts']['path']:p['facts'] for p in complete['source_groups'] if p.get('facts')}
        by_path=defaultdict(list); targets=[]; hash_keys=sha256()
        for target in old['targets']:
            native=target['native']; windows=[]
            assert native%64==b and native not in prior['pool']['overlay_targets']
            obs=idx['observations'].get(str(native))
            for w in (obs or {}).get('windows',[]):
                if w['day_start']<=end and w['day_end']>=start:
                    assert w['part_sha256']==parts[w['path']]['sha256']
                    ref=dict(native=native,cache_rg=w['cache_row_group'],source_group=w['source_group'],
                             rows=w['rows'],frame_hash=w['hash'],day_start=w['day_start'],day_end=w['day_end'])
                    windows.append([w['source_group'],w['cache_row_group']]); by_path[w['path']].append(ref)
            first=min((w['day_start'] for w in (obs or {}).get('windows',[]) if w['day_start']<=end),default=None)
            earliest=('ARCHIVE_FIRST_SESSION_OBSERVED' if first==start else
                      'REGISTERED_STC_SEED_ABSENT_BY_CACHE_CENSUS' if first is not None else
                      'NO_OBSERVATION_BY_ENDPOINT' if str(native) in idx['observations'] or
                      native in complete['natives_without_observations'] else 'UNRESOLVED_COVERAGE_NO_READ_FALLBACK')
            targets.append(dict(native=native,start=start,end=end,frames=windows,first_archive_observation=first,
                               fixed_stc_seed_metadata=earliest,early_2018_session_case='requires decoded exact slot',
                               pre_archive_or_ipo_proof=False))
            for r in a:
                for k in r['components']:
                    hash_keys.update(wire([r['source_id'],end,f'SHARADAR:{native}',k]))
        files=[dict(pin=parts[p],frames=frames) for p,frames in sorted(by_path.items())]
        for p in files:
            assert Path(p['pin']['path']).stat().st_size==p['pin']['bytes']
            assert len({x['cache_rg'] for x in p['frames']})==len(p['frames'])
        buckets.append(dict(bucket=b,targets=targets,parts=files,index=old['index'],complete=old['complete'],
            input_manifest=old['input_manifest'],expected_keys=keys_n*len(targets),key_sha256=hash_keys.hexdigest(),
            encoded_bytes_upper=sum(x['pin']['bytes'] for x in files),frames=sum(len(x['frames']) for x in files)))
    assert sorted(t['native'] for b in buckets for t in b['targets'])==ids
    budget=dict(parts=sum(len(b['parts']) for b in buckets),frames=sum(b['frames'] for b in buckets),
      total_once_encoded_bytes=sum(b['encoded_bytes_upper'] for b in buckets),
      max_bucket_encoded_bytes=max(b['encoded_bytes_upper'] for b in buckets),
      max_native_archive_sessions=max(x['prefix_sessions'] for x in a),
      leaf_occurrence_upper=len(ids)*sum(x['prefix_sessions']*len(x['actual_dependency_fields'])*len(x['components']) for x in a),
      storage_measured=False,original_source_reads=0,parquet_bodies_read=0,additional_cache_copies=0)
    # The meta ledger is reviewable. Source cache members were only stat'ed above.
    n1=sum(b['expected_keys'] for b in buckets); assert n1==277130
    result=dict(status='C96_METADATA_AND_ARTIFICIAL_ONLY',pid=os.getpid(),date_axis=axis,pool=prior['pool'],sources=a,
        expected_sources=77,components=107,expected_keys=n1,
        prefix_distribution=[dict(seed=s,session_count=n,routes=v) for (s,n),v in sorted(populations.items())],
        fixed_stc_seed_metadata=Counter(t['fixed_stc_seed_metadata'] for b in buckets for t in b['targets']),
        seed_profiles=dict(active_plan='REGISTERED_B57_SEEDS_FIXED_NO_RESET_V1',
          alternative_non_STC='PRICE265_NATIVE_HISTORY_ASOF_XNAS_DAILY_V1_CANDIDATE',
          alternative_STC='PRICE_STC_RATIONAL_UNITY_256_NATIVE_START_NO_RESET_V1_CANDIDATE',
          alternatives_only_public_artificial=True,no_seamless_fallback=True,
          prefix_quantities='archive left censor is not proof of any pre-archive observation or IPO'),
        encoded_budget=budget,read_ledger=list(LEDGER.values()),buckets=buckets,real_factor_calls=0,effect_calls=0)
    (H/'scope_and_readplan.json').write_bytes(wire(result))
    print(json.dumps({k:result[k] for k in ('pid','expected_keys','prefix_distribution','fixed_stc_seed_metadata','encoded_budget')}),flush=True)
if __name__=='__main__':main()

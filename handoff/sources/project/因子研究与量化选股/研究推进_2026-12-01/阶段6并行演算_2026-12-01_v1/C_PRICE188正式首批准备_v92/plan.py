"""Read frozen control metadata and qualified ID bitmap only. Never open a Parquet."""
from collections import Counter, defaultdict
from datetime import datetime
from hashlib import sha256
from pathlib import Path
import csv
import gzip
import io
import json
import os

import numpy as np
from bridge import DAY, READY, SCORE, PROFILE

HOME = Path(__file__).resolve().parent
N = HOME.parent
CTL = N.parents[1] / '中控/新中控接手_2026-12-01'
LEDGER = {}

def h(data):
    return sha256(data).hexdigest()

def read(path, expected=None, *, parse=True):
    path = Path(path)
    assert path.suffix in ('.json','.npz','.gz','.py'), path
    raw = path.read_bytes()
    pin = dict(path=str(path),bytes=len(raw),sha256=h(raw))
    if expected is not None:
        assert (pin['bytes'],pin['sha256'])==(expected['bytes'],expected['sha256']), path
    LEDGER[str(path)] = pin
    return (json.loads(raw) if parse else raw), pin

def source_contract():
    base,_ = read(N/'C_REAL价格265共享接入_v44/plan.json')
    cat,_ = read(N/'D_REAL统一计算入口_v46/catalog.json')
    candles,_ = read(N/'C_蜡烛61共享上下文_v41/actual_OHLC_dependencies.json')
    routes,_ = read(N/'C_有限窗口135共享上下文_v39/routes135.json')
    finite = dict(zip(routes['source_ids'],routes['routes'],strict=True))
    assert all((r.get('source_entry') or {}).get('source_id',s)==s for s,r in finite.items())
    # Use the frozen route's actual dependency walker. No module or math
    # entry is executed during scope compilation.
    import ast
    import re
    code, _ = read(N/'C_有限窗口135共享上下文_v39/component.py',parse=False)
    fn, = [x for x in ast.parse(code).body if isinstance(x,ast.FunctionDef) and x.name=='qdeps']
    env = dict(ast=ast,re=re,defaultdict=defaultdict)
    exec(compile(ast.Module(body=[fn],type_ignores=[]),'qdeps-frozen','exec'),env)
    selected, deferred = [], []
    for sid in base['source_ids']:
        rec = base['records'][sid]
        if rec['group']=='S03':
            deferred.append(sid)
            continue
        d=cat['records'][sid]
        assert rec['parameters']==d['parameters'] and rec['selected_route_id']==d['native_variant_binding']['native_route_id']
        fields=rec['fields']
        if rec['group']=='S02':
            obj=candles[sid]
            n=obj['container_bars']
            detail=obj['confirmation_kind']
            fields=['stocks.'+f for f in obj['actual_fields']]
        else:
            route=finite[sid]
            kind=route['kind']
            if kind.startswith('technical'):
                e=route['source_entry']
                n=e.get('container_bars',e.get('window_container_bars'))
                detail='frozen container, runtime leaf selector applies'
            elif kind=='quick3':
                n=2 if sid.endswith(':012') else 1
                detail='quick source exact positions'
            elif route['group']=='momroc':
                n=11
                detail='t and t-10'
            elif sid.startswith('FORMULAIC101:'):
                n={'009':6,'024':200,'046':21,'049':21,'051':21}[sid[-3:]]
                detail='frozen full dependency container'
            elif sid.startswith('QLIB::'):
                text=rec['parameters']['formula']
                ds=env['qdeps'](text,20000)
                n=20001-min(i for xs in ds.values() for i in xs)
                detail={k:sorted(20000-i for i in xs) for k,xs in ds.items()}
            else:
                raise AssertionError((sid,kind))
        assert type(n)is int and 1<=n<=7400
        selected.append(dict(source_id=sid, route_id=rec['selected_route_id'],group=rec['group'],
            components=d['components'], raw_kind=d['raw_kind_contract'],contract_hash=d['contract_hash'],
            source_version=d['source_version'],project_version=d['effective_project_version'],
            parameters=d['parameters'],fields=fields,field_masks=rec['field_masks'], sessions=n, window_detail=detail))
    assert len(selected)==188 and len(deferred)==77
    return selected,deferred

def main():
    selected, deferred=source_contract()
    manifests={}
    for b in range(64):
        home=(N/'A_首完整桶年共享输入与薄接入_v73' if b==8 else
              N/'D_其余63桶价量共享缓存准备_v74'/f'bucket_{b:02d}_input_v1')
        manifest,mp=read(home/'INPUT_DATA_MANIFEST.json')
        complete,cp=read(manifest['input_complete']['path'],manifest['input_complete'])
        idx_pin=next(x for x in complete['controls'] if Path(x['path']).name=='native_index.json')
        manifests[b]=(mp,cp,complete,idx_pin)
    calendar_pin=manifests[8][2]['public_references']['XNAS_alias_schedule_1971_2026.csv.gz']
    raw,_=read(calendar_pin['path'],calendar_pin,parse=False)
    calendar=[]
    for row in csv.DictReader(io.StringIO(gzip.decompress(raw).decode('utf-8-sig'))):
        calendar.append((row.get('session_date',row.get('date',row.get('session'))),row['close']))
    ds=[d for d,_ in calendar]
    t=ds.index(DAY)
    assert datetime.fromisoformat(calendar[t+1][1])==datetime.fromisoformat(READY)
    maximum=max(x['sessions'] for x in selected)
    start=ds[t-maximum+1]
    for route in selected:
        route['window_first_session']=ds[t-route['sessions']+1]
    roster,_=read(N/'D_四锚点109日资格名册恢复_v66/delivery_manifest.json')
    links=roster['linked_producer_outputs']
    index,_=read(links['index.json']['path'],links['index.json'])
    packed,_=read(links['rosters.npz']['path'],links['rosters.npz'],parse=False)
    decision=datetime.fromisoformat(SCORE).date().isoformat()
    item=next(d for d in index['dates'] if d['date']==decision)
    node=next(x for x in item['nodes'] if x['key']=='DELAYED:202012')
    assert datetime.fromisoformat(node['known_at'])==datetime.fromisoformat(SCORE)
    with np.load(io.BytesIO(packed),allow_pickle=False) as z:
        days=list(z['date'])
        native=z['native']
        state=z['state']
        assert len(native)==len(set(native))==21052
        i=days.index(decision)
        pool=sorted(int(x) for x in native[state[i]==1])
        observed_pool={int(x) for x in native[state[days.index(DAY)]==1]}
        assert dict(Counter(map(int,state[i])))=={0:18056,1:2590,2:406}
    assert len(pool)==item['counts']['ELIGIBLE']==2590
    plan_results=[]
    for b,(mp,cp,complete,idx_pin) in manifests.items():
        selected_ids=[u for u in pool if u%64==b]
        idx,_=read(idx_pin['path'],idx_pin)
        assert idx['run_id']==complete['run_id'] and idx['accepted_range'][0]<=start<=DAY<=idx['accepted_range'][1]
        parts={p['facts']['path']:p['facts'] for p in complete['source_groups'] if p.get('facts')}
        absent=set(complete['natives_without_observations'])
        obs=idx['observations']
        targets=[]
        artifact=defaultdict(list)
        for sid in selected_ids:
            windows=[]
            for w in obs.get(str(sid),{}).get('windows',[]):
                if w['day_start']<=DAY and w['day_end']>=start:
                    assert w['part_sha256']==parts[w['path']]['sha256']
                    windows.append([w['source_group'],w['cache_row_group']])
                    artifact[w['path']].append(dict(native=sid,cache_rg=w['cache_row_group'],rows=w['rows'],
                                                    frame_hash=w['hash'],source_group=w['source_group']))
            state0=('FRAME_CANDIDATE' if windows else 'PROVEN_NO_OBSERVATION_WINDOW' if sid in absent or str(sid) in obs
                    else 'HELD_NO_NATIVE_COVERAGE_PROOF')
            targets.append(dict(native=sid,start=start,end=DAY,frames=windows,coverage=state0))
        wanted=[dict(pin=parts[p],frames=v) for p,v in sorted(artifact.items())]
        plan_results.append(dict(bucket=b,targets=targets,input_manifest=mp,complete=cp,index=idx_pin,parts=wanted,
               fallback='NONE',encoded_full_selected_part_upper=sum(x['pin']['bytes'] for x in wanted),
               cache_frame_rows_upper=sum(y['rows'] for x in wanted for y in x['frames'])))
    overlay=sorted(set(pool)&{641563,641950})
    assert sum(len(b['targets']) for b in plan_results)==len(pool)
    n=sum(len(x['components']) for x in selected)
    result=dict(status='C92_PRICE188_SCOPE_AND_CACHE_PLAN_NO_PRODUCTION',pid=os.getpid(),profile=PROFILE,
       date_axis=dict(observation=DAY,quote_ready=READY,qualification_day=decision,signal_at=SCORE,actual_available_at=None,
        maximum_sessions=maximum,history_start=start,calendar_pin=calendar_pin),
       pool=dict(node=node,counts=item['counts'],native_ids=pool,axis_sha256=h(json.dumps(pool,separators=(',',':')).encode()),
                 switched_in=sorted(set(pool)-observed_pool),switched_out=sorted(observed_pool-set(pool)),overlay_targets=overlay),
       sources=selected,recursive_deferred=deferred,components=n,expected_keys=len(pool)*n,
       cache_buckets=plan_results,control_bytes=sum(x['bytes'] for x in LEDGER.values()),read_ledger=list(LEDGER.values()),
       original_source_reads=0,cache_parquet_reads=0,formula_calls=0,approval_for_execution=False)
    result['cache_budget']=dict(full_file_upper=sum(b['encoded_full_selected_part_upper'] for b in plan_results),
      peak_bucket_full_file_upper=max(b['encoded_full_selected_part_upper'] for b in plan_results),
      selected_parts=sum(len(b['parts']) for b in plan_results),
      selected_frames=sum(len(p['frames']) for b in plan_results for p in b['parts']),
      frame_rows_upper=sum(b['cache_frame_rows_upper'] for b in plan_results),
      precise_range_bytes='pending footer-only metadata planning if physical minimization required; no page budget inferred',
      disk_copies=0)
    key_order='ascending numeric native, source registration order, declared component order, compact UTF-8 JSON lines'
    built_pool=set()
    for bucket in plan_results:
        stream=sha256()
        pairs=set()
        for target in bucket['targets']:
            native=target['native']
            assert native not in built_pool and native%64==bucket['bucket']
            built_pool.add(native)
            for route in selected:
                for component in route['components']:
                    key=[route['source_id'],DAY,f'SHARADAR:{native}',component]
                    stream.update((json.dumps(key,separators=(',',':'))+'\n').encode())
        for part in bucket['parts']:
            path=Path(part['pin']['path'])
            assert path.stat().st_size==part['pin']['bytes']
            for frame in part['frames']:
                pair=(str(path),frame['cache_rg'])
                assert pair not in pairs
                pairs.add(pair)
        bucket.update(expected_key_count=len(bucket['targets'])*n,expected_key_sha256=stream.hexdigest(),key_order=key_order)
    assert sorted(built_pool)==pool
    assert sum(b['expected_key_count'] for b in plan_results)==result['expected_keys']
    result['cache_budget'].update(window_calendar_slots_upper=len(pool)*maximum,
        physical_strategy='group by bucket, then cache part; once per selected native row-group, verify full-frame hash before clipping date rows; share each native window among all 188 routes; no source fallback or cache copies')
    with (HOME/'scope_and_readplan.json').open('x') as f:
        json.dump(result,f,ensure_ascii=False,separators=(',',':'))
        f.write('\n')
    print(json.dumps({k:result[k] for k in ('pid','date_axis','components','expected_keys','cache_budget','control_bytes')}),
          {s:sum(x['coverage']==s for b in plan_results for x in b['targets']) for s in ('FRAME_CANDIDATE','PROVEN_NO_OBSERVATION_WINDOW','HELD_NO_NATIVE_COVERAGE_PROOF')},flush=True)
if __name__=='__main__':
    main()

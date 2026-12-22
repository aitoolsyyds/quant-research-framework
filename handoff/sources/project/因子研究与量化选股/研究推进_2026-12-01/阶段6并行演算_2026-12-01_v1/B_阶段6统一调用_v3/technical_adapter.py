"""A's existing source/stable kernels, one packet and process per accepted batch."""
from pathlib import Path
from datetime import datetime
import math,sys

def calculate(group,c,routes,*,module,read_parquet,row,checked,NUM):
 folder=Path(group['folder']);kind=group['technical_kind'];sys.path.insert(0,str(folder))
 # Source modules have generic names; this isolated group process owns their namespace.
 for name in ['native','stable_project','stable_fosc','dependencies','consumer','input_checks']:sys.modules.pop(name,None)
 native=module('native',checked(group['operator']));checks=stable=None
 if kind=='v3':checks=module('dependencies',folder/'dependencies.py');stable=module('stable_project',folder/'stable_project.py')
 if kind in ['v5','v6']:checks=module('input_checks',(folder if kind=='v5'else NUM/'A_复合时序与Hilbert组件_v5')/'input_checks.py')
 if kind=='v5':stable=module('stable_project',folder/'stable_project.py')
 if kind=='v7':checks=module('consumer',folder/'consumer.py');stable=module('stable_project',folder/'stable_project.py')
 if kind=='v4':stable=module('rickshaw_project',folder/'rickshaw_project.py')
 fields=sorted({f for r in routes for f in r['source_entry'].get('fields',['close'])})
 cols=['session_date','native_security_id',*fields,'source_observation_present','field_issue_mask','assumed_available_at','published_at','available_at','parquet_physical_ordinal']
 rows=read_parquet(c.get('packet',c.get('input')),columns=cols).to_pylist();assert len(rows)==17367
 score=datetime.fromisoformat(c['score_at']);out=[]
 for pid in c['fixed_IDs']:
  seq=sorted([r for r in rows if r['native_security_id']==pid],key=lambda r:r['session_date']);assert len(seq)==5789 and str(seq[-1]['session_date'])[:10]==c['endpoint']
  for route in routes:
   d=route['source_entry'];ver=route['execution_version'];window=seq
   prefix=(d.get('category',d.get('kind'))=='STRICT_PREFIX_STATE')
   if prefix:
    if kind=='v3':start='2018-01-02'if '20180102'in ver else c['strict_prefix_start']
    else:start=next(v['start']for v in c['state_starts']if v['version']==ver)
    window=[r for r in seq if str(r['session_date'])[:10]>=start]
   else:window=seq[-d['container_bars']:]
   if kind=='v3':state=checks.status(d,window,score);leaf=checks.positions(d,len(window));dep=[window[i]for f,positions in leaf.items()for i in positions]
   elif kind in ['v5','v6']:state=checks.status(d,window,score);dep=window
   elif kind=='v7':state=checks.status(d,window);dep=window
   else:
    dep=window;state='VALID'
    if any(not r['source_observation_present']for r in window):state='MISSING_REQUIRED_WINDOW'
    elif any(r[f]is None or not math.isfinite(r[f])or r[f]<=0 for r in window for f in d['fields']):state='NONFINITE_OR_NONPOSITIVE_REQUIRED_OHLC'
    elif any(r['field_issue_mask']is None or int(r['field_issue_mask'])&911 for r in window):state='OHLC_PURPOSE_MASK_REJECT'
    elif any(r['assumed_available_at']is None or r['assumed_available_at']>score for r in window):state='ASSUMED_TIME_UNAVAILABLE'
   values=None
   if state=='VALID':
    assert all(r['published_at']is None and r['available_at']is None for r in dep)
    columns={f:[float(r[f])if r[f]is not None else float('nan')for r in window]for f in d.get('fields',['close'])}
    if route['primary_lane']=='stable_project_raw':values=stable.compute(d['name'],columns,d['parameters'])
    elif route['primary_lane']=='project_exact':values=[stable.evaluate(columns)['raw']]
    elif route['primary_lane']=='project_raw':
     if kind=='v5':values=stable.endpoint(d['name'],columns['close'],d['parameters'])
     else:begin,v=stable.call_project(route['_sid'],columns);assert begin==d['lookback'];values=v[-1]
    else:
     begin,v=native.call(route['_sid'],columns['close']if kind in ['v5','v6']else columns);assert begin==d.get('source_lookback',d.get('lookback'))
     values=[x[-1]for x in v.values()]if isinstance(v,dict)else[v[-1]]if kind=='v4'else v[-1]
    assert len(values)==len(route['outputs'])
   available=max((r['assumed_available_at']for r in dep if r['assumed_available_at']is not None),default=None)
   units=d.get('output_units',d.get('units','bound source units'));units=[units]*len(route['outputs'])if isinstance(units,str)else units
   for j,component in enumerate(route['outputs']):
    out.append(row(route,c,'SHARADAR:'+str(pid),None if values is None else values[j],state,()if state=='VALID'else(state,),available,component=component,unit=units[j]))
 return out

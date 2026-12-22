from pathlib import Path
import json,gzip,hashlib
from collections import Counter
HERE=Path(__file__).resolve().parent
plan=json.loads((HERE/'plan.json').read_bytes());ready=json.loads((HERE/'READY.json').read_bytes());oldyears={r['year']:r for r in plan['years']};periods={};total=0;annual=0;changes={};refs={}
def read(ref):
 p=Path(ref['path']);raw=p.read_bytes();assert len(raw)==ref['bytes'] and hashlib.sha256(raw).hexdigest()==ref['sha256'];return raw
def key(x):return tuple(x[k] for k in ['security_id','source_id','period_id','component_id'])
def rows(ref):
 rr=[json.loads(x) for x in gzip.decompress(read(ref)).splitlines()];d={key(x):x for x in rr};assert len(rr)==len(d)==2916;return d
entries=[HERE/'year_2010/expected_candidate/READY.json']+[Path(s['ready']) for s in ready['completed_slices']]
for path in entries:
 c=json.loads(path.read_bytes());annual+=c['former_rows_reproduced'];assert c['producer_result_opens']==c['original_table_opens']==0 and c['effects'] is False
 if path.parts[-3].startswith('slice_'):
  tag=path.parts[-3][6:];native=json.loads((HERE/(tag+'.native.json')).read_bytes());done=json.loads((path.parents[1]/'NATIVE_DONE.json').read_bytes());assert native['exit']==0 and native['reason'] is None and done['peak_rss_bytes']<=2*(1<<30)
 for m,meta in c['monthly_rows'].items():
  assert m not in periods
  old=json.loads(read(oldyears[m[:4]]['ready']))['months'][m]
  a,b=rows(old['expected_rows']),rows(meta['expected_rows']);assert a.keys()==b.keys()
  changed=[k for k in a if a[k]!=b[k]];assert len(changed)==len(c['changed_rows'][m]);assert all(k[1].startswith('OSAP:') for k in changed)
  for k in changed:
   allowed={'raw_exact','raw_numerator','raw_denominator','used','latest_input_available_at','state','reason','raw_value'}
   fields={f for f in set(a[k])|set(b[k]) if a[k].get(f)!=b[k].get(f)};assert fields<=allowed,(m,k,fields)
  realraw=sum(a[k]['state']!=b[k]['state'] or a[k]['raw_exact']!=b[k]['raw_exact'] for k in changed);assert realraw==c['raw_or_state_changes'][m]
  assert dict(Counter(x['state'] for x in b.values()))==meta['states'];assert {k:v for k,v in old.items() if k not in ['states','expected_rows']}=={k:v for k,v in meta.items() if k not in ['states','expected_rows']}
  periods[m]=dict(expected=meta,original_expected=old['expected_rows'],candidate_control=dict(path=str(path),bytes=path.stat().st_size,sha256=hashlib.sha256(path.read_bytes()).hexdigest()));total+=len(b)
  if changed:changes[m]=dict(all_rows=len(changed),raw_or_state=realraw)
assert len(periods)==188 and total==548208 and annual==94752
out=dict(status='FULL188_CANDIDATE_INTEGRITY_AND_OLD_REPLAY_VERIFIED_NOT_ADOPTED',months=188,sample_keys=total,annual_old_rows_reproduced=annual,changes=changes,periods=periods,excluded_existing4=plan['excluded_existing4'],effects=False,limits=['Independent predeclared sample expectations, not all historical output arithmetic','Four baseline months handled separately','Metadata/state/clock changes preserved; old expectations untouched'])
with (HERE/'VERIFIED.json').open('x') as f:json.dump(out,f,ensure_ascii=False,indent=2)
print(json.dumps(dict(status=out['status'],months=188,keys=total,changed_months=len(changes),raw_changed_months=sum(v['raw_or_state']>0 for v in changes.values()),raw_changed_rows=sum(v['raw_or_state'] for v in changes.values())),ensure_ascii=False))

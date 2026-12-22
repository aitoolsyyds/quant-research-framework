"""Independent1000-row month/source-locator/fullmask audit, no quote payload reopen."""
from pathlib import Path
from datetime import datetime
import json,gzip,hashlib,sys
from collections import Counter
import numpy as np
H=Path(__file__).resolve().parent;G=H.parents[1];D=G/'momrev_own_null_scope_v2/runs/bucket_00/batch_00';Q=G.parent/'本地自动流水线_2026-12-03/history2_rolling_batches_v1/qualification_owned'
assert sys.argv[1:]==['audit','momrev.own.null.bucket00.batch00']
def doc(p):return json.loads(p.read_text())
def pin(p):return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def checked(r):p=Path(r['path']);assert pin(p)==r;return p
def rows(r):
 with gzip.open(checked(r),'rt')as f:
  for s in f:yield json.loads(s)
for r in doc(H/'RELEASE.json')['pins']:checked(r)
ready=doc(Q/'READY.json');assert pin(Q/'axis.npz')['sha256']==ready['axis']['sha256']
with np.load(Q/'axis.npz',allow_pickle=False)as a:index={int(n):i for i,n in enumerate(a['native'])}
cache={};count=0;witnesses=Counter();p=doc(D/'PREPARED.json');made=doc(D/'PRODUCED.json')
for b,r in zip(rows(p['inputs']),rows(made['output']),strict=True):
 n,m=b['native'],b['month'];y,mo=map(int,m.split('-'));current=y*12+mo-1
 node='DELAYED:'+m.replace('-','');v=ready['nodes'][node];part=v['part']
 if part not in cache:
  folder=Q/part;commit=doc(folder/'COMMIT.json');assert pin(folder/'raster.npz')['sha256']==commit['raster']['sha256']
  with np.load(folder/'raster.npz',allow_pickle=False)as a:cache[part]=dict(keys=a['keys'].copy(),state=a['state'].copy())
 a=cache[part];assert str(a['keys'][v['index']])==node and int(a['state'][v['index'],index[n]])==1
 own=r['own_qualification'];assert own['axis_index']==index[n]and own['row_index']==v['index']and own['node']==node and own['known_at']==v['node']['known_at_model'];checked(own['raster'])
 points=b['points'];assert [z['lag']for z in points]==[1,2,3,4,5,6]+list(range(13,38))
 for z in points:
  yy,mm=map(int,z['month'].split('-'));assert current-(yy*12+mm-1)==z['lag']
 for dep in r['necessary_own_index_dependencies']:
  z,=[x for x in points if x['lag']==dep['lag']];row=z['row'];assert dep==dict(lag=z['lag'],month=z['month'],event_ready_at=z['event_ready_at'],observation=z['observation'],source_artifact=row['source_artifact']if row else None,endpoint_source_row_id=row['endpoint_source_row_id']if row else None)
 if r['state_candidate']=='SOURCE_NULL':
  z,=[x for x in points if x['lag']==r['witness_lag']];row=z['row']
  if row is None:witnesses['CONFIRMED_ABSENT']+=1
  elif not row['last_price_is_calendar_final_session']:witnesses['NOT_CALENDAR_FINAL']+=1
  elif row['endpoint_field_issue_mask']&800:witnesses['MASK800']+=1
  elif row['last_observed_closeadj']is None:witnesses['EXPLICIT_CELL_NULL_OR_TAGGED_NONFINITE']+=1
  else:assert row['last_observed_closeadj']<=0;witnesses['NONPOSITIVE']+=1
 count+=1
assert count==1000
with (H/'RESULT.json').open('x')as f:json.dump(dict(status='INDEPENDENT_1000_REAL_FULLMASK_IDENTITY_AND_CALENDAR_LAG_AND_SOURCE_LOCATOR_READBACK',keys=count,ownmask1_checked=count,calendar_index_points_checked=count*31,necessary_dependency_bindings_checked=True,NULL_witness_types=dict(witnesses),quote_payload_reopened=False,all_keys_independent_arithmetic=False,formal_credit=0),f,indent=2)

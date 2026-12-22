from collections import defaultdict
from hashlib import sha256
import json
from pathlib import Path
H=Path(__file__).resolve().parent
B=H.parent
D67=B/'D_剩余39共享输入适配_v67'
D66=B/'D_四锚点109日资格名册恢复_v66'
D63=B/'D_四锚点参考节点与资格供给_v63'

def pin(p):
 b=p.read_bytes()
 return dict(path=str(p),bytes=len(b),sha256=sha256(b).hexdigest())
def load(p):
 return json.loads(p.read_bytes())
def save(name,x):
 with (H/name).open('x') as f:
  json.dump(x,f,indent=2,ensure_ascii=False);f.write('\n')

def main():
 g=D67/'geometry_v1/geometry.json'
 r=D67/'geometry_v1/receipt.json'
 n=D63/'scope/nodes.json'
 c=D66/'readback.json'
 geo,receipt,plan,d66=(load(p) for p in (g,r,n,c))
 pgeo=pin(g);pr=pin(r);pl=pin(n);pd=pin(c)
 assert receipt['actual_exit']==0 and receipt['pid']==15364 and receipt['geometry_sha256']==pgeo['sha256']
 assert pgeo['bytes']==receipt['geometry_bytes']==343678 and geo['origin']=='REAL'
 assert geo['roster_sha256']=='5f25af372b41f50192adf62013fb25e9a27679afeb81d27a49188d94d4a87e3a'
 assert geo['nodes_sha256']==pl['sha256']=='99fff2d96b33d899a1d4b7a35f78dd2f547033bf9011d0c62e458a02d932696a'
 assert [(q['kind'],q['bytes']) for q in receipt['ledger']]==[('control',667343),('roster',9909318)]
 pools=defaultdict(set);daily=defaultdict(set);allids=set()
 ends={p:a['endpoint'] for p,a in plan['anchors'].items()}
 start={p:min(x['earliest_price_session'] for x in plan['necessary_price_intervals']
             if x['anchor']==p and 'earliest_price_session' in x) for p in ends}
 day_bounds={(start[p],ends[p]):p for p in ends}
 for k,block in geo['buckets'].items():
  axis=block['candidate_ids']
  assert axis==sorted(set(axis)) and not allids.intersection(axis) and all(u%64==int(k) for u in axis)
  allids.update(axis)
  ms=block['monthly_reference_union']
  assert ms==sorted(set(ms)) and set(ms)<=set(axis)
  assert set(ms)=={u for ids in block['monthly_reference_by_anchor'].values() for u in ids}
  local_daily={}
  for lo,hi,ids in block['daily_bounds']:
   a=day_bounds[lo,hi]
   assert a not in local_daily and ids==sorted(set(ids)) and set(ids)<=set(axis)
   local_daily[a]=set(ids);daily[a].update(ids)
  assert set(local_daily)==set(ends)
  for p,ids in block['monthly_reference_by_anchor'].items():
   assert ids==sorted(set(ids)) and set(ids)<=local_daily[p]
   pools[p].update(ids)
 assert sorted(map(int,geo['buckets']))==list(range(64)) and len(allids)==21052
 nodes={v['key']:v for v in plan['nodes']}
 census={v['day']:v['counts']['ELIGIBLE'] for v in d66['date_counts']}
 mids={}
 for p,a in plan['anchors'].items():
  target=set(a['selected_native_ids'])
  rank_days={nodes[e['node']]['date_key'] for e in plan['edges']
             if e['anchor']==p and e['use']=='DAILY_RANK_OR_SCALE'}
  assert len(pools[p])==a['delayed_eligible_count']==census[a['delayed_date']]
  assert target<=pools[p]<=daily[p] and len(daily[p])>=max(census[d] for d in rank_days)
  mids[p]=dict(output_targets=len(target),full_delayed_reference_count=len(pools[p]),
               daily_reference_union_count=len(daily[p]),unique_daily_reference_dates=len(rank_days),
               daily_window=[start[p],ends[p]])
 result=dict(status='D69_INDEX_READY_LOCAL_OUTPUT_READBACK_WAIT_INDEPENDENT_DATA_QA',
   terminal=dict(pid=15364,pty=True,session=None,chunk='9be3ad',exit=0),
   buckets=64,full_axis=len(allids),roster_read_bytes_once=9909318,readback_reopened_roster=False,
   price_fiscal_beta_formula_reads=0,rss_peak_bytes=receipt['rss'],four_anchors=mids,
   metadata_pins=[pd,pl],linked_outputs=[pgeo,pr],
   interpretation='Local shape/full-domain and anchor count comparisons. Exact independent rederivation of member unions remains controller QA.')
 save('readback.json',result)
 own=[pin(H/f) for f in ['README.md','preflight.json','verify.py','readback.json','native.log']]
 save('delivery_manifest.json',dict(status=result['status'],members=own,linked_outputs=[pgeo,pr],source_body_reopens=0,formal_39_values_released=False))
 save('DATA_READY.json',dict(status=result['status'],manifest=pin(H/'delivery_manifest.json')))
 print(json.dumps(dict(anchors=mids,geometry=pgeo,manifest=pin(H/'delivery_manifest.json')),ensure_ascii=False))
if __name__=='__main__':main()

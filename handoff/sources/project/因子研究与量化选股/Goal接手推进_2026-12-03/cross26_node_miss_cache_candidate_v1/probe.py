"""Future bounded real037 baseline/persist and cold replay. Import never runs formulas."""
from pathlib import Path
from datetime import timedelta
from fractions import Fraction
from time import perf_counter
import inspect,importlib.util,json,os,sys
import cache
HERE=Path(__file__).resolve().parent;G=HERE.parent;PIPE=G.parent/'本地自动流水线_2026-12-03'
def doc(p):return json.loads(Path(p).read_bytes())
def save(p,v):
 with Path(p).open('x')as f:json.dump(v,f,ensure_ascii=False,indent=2);f.write('\n')
 return cache.pin(p)
def metadata():
 p=doc(HERE/'PLAN.json')
 for r in p['pins']+doc(HERE/'CODE_RELEASE.json')['pins']:cache.checked(r)
 own=Path(p['owner']);assert not(own/'production_output').exists(),'ORIGINAL_SCOPE_ALREADY_PRODUCED'
 for parent in [G/'cross26_2011_remaining_queue_v1/native',G/'cross26_2011_segmented_controller_candidate_v1/native']:
  assert not(parent/'cross26.04.2011/compute.launch.json').exists(),'SCOPE_ALREADY_ATTEMPTED'
 for root in G.glob('cross26_2011_bucket04_segments*'):
  assert not any(root.glob('segments/*/COMPLETED.json')),'SCOPE_SEGMENTS_ALREADY_ACCEPTED'
 return p

def execute(mode):
 plan=metadata();assert mode in['baseline','coldhit'];destination=HERE/mode;assert not destination.exists(),'NO_RETRY';destination.mkdir()
 if mode=='coldhit':
  e=doc(HERE/'native/cache037.baseline/baseline.exit.json');l=doc(HERE/'native/cache037.baseline/baseline.launch.json');old=doc(HERE/'baseline/RESULT.json');assert e['source']=='OWN_SUBPROCESS_WAIT'and e['native_exit']==0 and e['reason']is None and e['pid']==l['pid']==old['pid']and e['identity']==l['identity']
  for r in old['node_files']+[old['exact_state']]:cache.checked(r)
 sys.path.insert(0,str(PIPE/'other39_cross26'));import run as producer
 from common import doc as bound_doc,load,at
 from prepare import geometry,npz
 times={};start=perf_counter();r=bound_doc(plan['request']);cp=bound_doc(plan['capsule']);assert cp['request']==plan['request'];cal=bound_doc(r['input']['calendar'])['calendar'];roster=npz(r['input']['reference_mask']);mask=npz(r['input']['output_mask']);axis,rs,oset,_,di=geometry(r,cal,roster,mask);assert len(axis)==21052
 proof=bound_doc(r['input']['node_proofs']);supply=load(r['code']['supply'],'_probe_original_d67');nodes=producer.reference_pools(r,supply,{x['period_id']:x for x in cal},axis,rs,roster['dates'].tolist(),proof);mm=producer.Market(Path(plan['capsule']['path']).parent,cp,axis);runtime=load(r['code']['runtime'],'runtime');overlay=load(r['code']['overlay'],'_probe_original_033');rt=overlay.NativeRuntime();times['original_setup_and_carrier_verify']=perf_counter()-start
 day=plan['day'];t=di[day];row=mask['observations'].tolist().index(day);names=sorted(int(n)for n in axis[(axis%64==4)&(oset[row]==1)]);assert plan['native']in names
 gate=cal[t]['input_ready_at'];schedule=dict(period_id=day,asof_index=t,output_ids=[f"SHARADAR:{n}"for n in names],eligibility_known_at=gate,signal_available_at=(at(gate)+timedelta(seconds=1)).isoformat())
 # Full annual schedules are retained; output is the single preselected original target only.
 schedules={}
 for i,d in enumerate(mask['observations'].tolist()):
  who=sorted(int(n)for n in axis[(axis%64==4)&(oset[i]==1)])
  if who:
   g=cal[di[d]]['input_ready_at'];schedules[d]=dict(period_id=d,asof_index=di[d],output_ids=[f'SHARADAR:{n}'for n in who],eligibility_known_at=g,signal_available_at=(at(g)+timedelta(seconds=1)).isoformat())
 ctx=runtime.RealContext(sorted(mm.row),cal,nodes,schedule,'daily',test_only=False);ctx.dto['origin']='REAL';ctx.leaf_provider=mm.for_dates(cal);ctx.schedules=schedules;ctx.trace_nodes={};ctx.current_source_id='FORMULAIC101:037';ctx.runtime=rt;ctx.reset(day)
 spec=next(x for x in r['sources']if x['source_id']=='FORMULAIC101:037');assert all(rt.c.request(spec['source_id'])[k]==spec[k]for k in['source_version','project_version','parameters','variant_key'])
 op,short=rt.c.daily(ctx,spec['source_id'],t);assert short=='037'and type(op).__name__=='Special'
 contract=dict(schema='C47_037_FULL_MISS_TRANSACTION_V1',source_id=spec['source_id'],source_pins=plan['source_pins'],input_pins=plan['cache_input_pins'],carrier_shape=cp['shape'],carrier_native_columns=cp['native_columns'],context_ids=ctx.ids,namespace_candidates=21052,full_reference_pool_confirmed=False,source_version=spec['source_version'],project_version=spec['project_version'],parameters=spec['parameters'],variant_key=spec['variant_key'],window_rule=dict(full_slots=spec['full_slots'],fields=spec['fields'],rank_prefix=producer.RANK_PREFIX),calendar_order=[x['period_id']for x in cal],tie_order=dict(context_ids=ctx.ids,reference_members_order='Original reference_pools sorted eligible IDs'),scope_policy='2011_EXACT037_REGISTERED_HISTORY_CURRENT_ONLY_OUTPUT_IDS_NOT_CAPTURED')
 events=[];original=op.ranked
 def checked_callback(label,index,fn,ranker=None):
  want={cache.LABELS[0]:'hist037',cache.LABELS[1]:'current037'};assert label in want and ranker is None and fn.__code__.co_names==(want[label],)and fn.__code__.co_freevars==('self','t')
  cells=dict(zip(fn.__code__.co_freevars,[x.cell_contents for x in fn.__closure__],strict=True));assert cells['self']is op and cells['t']==index and Path(fn.__code__.co_filename)==Path(plan['source_component']['path'])
  return cached(label,index,fn,ranker)
 if mode=='baseline':cached=cache.bind(op,original,HERE/'node_cache',contract,events)
 else:
  def no_math(label,index,fn,ranker=None):
   if (label,index)not in op.ranks:raise AssertionError('COLD_NODE_MISS_WOULD_RECOMPUTE')
   return original(label,index,fn,ranker)
  cached=cache.bind(op,no_math,HERE/'node_cache',contract,events)
 stack=[]
 def guarded(label,index,fn,ranker=None):
  top=ctx.schedule['asof_index'];assert max(0,top-producer.RANK_PREFIX)<=index<=top and(not stack or index<=stack[-1]);stack.append(index)
  try:return checked_callback(label,index,fn,ranker)
  finally:stack.pop()
 op.ranked=guarded;outputs=[];start=perf_counter()
 for native in names:
  ctx.reset(day);ctx.refs={};ctx.unknown=[];ctx.max_clock=None;ctx.known_nulls=set();raw=op.value(short,f'SHARADAR:{native}',t)
  held=sorted(set(ctx.unknown));state='HELD'if held else'SOURCE_NULL'if raw is None else'FINITE';output=dict(period=day,native=native,source_id=spec['source_id'],component='raw',source_version=spec['source_version'],project_version=spec['project_version'],parameters=spec['parameters'],variant_key=spec['variant_key'],unit=spec['unit'],state=state,raw=float(raw)if state=='FINITE'else None,exact=str(raw)if state=='FINITE'and isinstance(raw,Fraction)else None,signal_at=schedule['signal_available_at'],qualification_model_at=gate,latest_input_at=ctx.max_clock.isoformat()if ctx.max_clock is not None else None,origin=cp['origin'],actual_available_at=None,actual_published_at=None,trace=runtime.trace_root(ctx.refs),reasons=held or sorted(ctx.known_nulls)if state!='FINITE'else[],effects=False)

  outputs.append(output)
 times['original_node_miss_or_cold_replay']=perf_counter()-start
 gold=bound_doc(plan['gold']);sample=[x for x in gold['values']if x['key']==[day,plan['native'],spec['source_id'],'raw']];assert len(sample)==1
 output=next(x for x in outputs if x['native']==plan['native']);assert output['state']==sample[0]['state']and output['exact']==sample[0]['exact'],'ORIGINAL_PRESPEC_STATE_EXACT'
 import struct
 payload=dict(rows=outputs,finite_rawbits=[None if x['raw']is None else struct.pack('>d',x['raw']).hex()for x in outputs],full_state=cache.snapshot(op));state_ref=save(destination/'EXACT_STATE.json',payload)
 if mode=='coldhit':
  assert payload==doc(HERE/'baseline/EXACT_STATE.json'),'FULL_STATE_ROW_TRACE_OR_VALUE_DIFFERENCE';assert [x['kind']for x in events]==['COLD_FULL_MISS_REPLAY']*2
 else:assert [x['kind']for x in events]==['ORIGINAL_FULL_MISS_PERSISTED']*2
 return save(destination/'RESULT.json',dict(status='DIAGNOSTIC_SINGLE037_ORIGINAL_SAMPLE_AND_FULL_MISS_STATE_ONLY',pid=os.getpid(),mode=mode,contract=contract,exact_state=state_ref,node_files=[x['cache']for x in events],events=events,times=times,sample_count=1,source_formula_called=mode=='baseline',cold_math_calls=0 if mode=='coldhit'else None,full_namespace_candidates=21052,full_reference_pool_confirmed=False,qualified_reference_not_shrunk=True,speedup_established=False,formal_credit=0))
if __name__=='__main__':assert len(sys.argv)==3 and sys.argv[2]=='cache037.'+sys.argv[1];print(json.dumps(execute(sys.argv[1]),ensure_ascii=False))

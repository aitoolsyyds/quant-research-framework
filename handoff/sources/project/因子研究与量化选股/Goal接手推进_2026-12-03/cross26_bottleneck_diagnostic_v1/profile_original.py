"""CPU diagnosis on one unaccepted bucket35/day; no speed comparison or formal output."""
from pathlib import Path
from datetime import timedelta
import sys,json,cProfile,pstats,io,os,time
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;PIPE=GOAL.parent/'本地自动流水线_2026-12-03';OLD=GOAL/'cross26_first_production_v1'
sys.path.insert(0,str(PIPE/'other39_cross26'));import run as producer
from common import doc,pin,load,at,save
from prepare import geometry,npz

def main():
 assert not (HERE/'PROFILE_READY.json').exists()
 ref=pin(OLD/'REQUEST.json');r=doc(ref);cp=doc(pin(OLD/'shared_market/INPUT_READY.json'));assert cp['request']==ref
 cal=doc(r['input']['calendar'])['calendar'];roster=npz(r['input']['reference_mask']);mask=npz(r['input']['output_mask']);axis,rs,oset,_,di=geometry(r,cal,roster,mask);proof=doc(r['input']['node_proofs']);supply=load(r['code']['supply'],'_diagnostic_original_d67');nodes=producer.reference_pools(r,supply,{x['period_id']:x for x in cal},axis,rs,roster['dates'].tolist(),proof)
 market=producer.Market(OLD/'shared_market',cp,axis);available=set(market.row);selected=None
 for i,day in enumerate(mask['observations'].tolist()):
  choices=[int(n) for n in axis[(axis%64==35)&(oset[i]==1)] if f'SHARADAR:{int(n)}' in available]
  if choices:selected=(day,sorted(choices)[0]);break
 assert selected;day,native=selected;t=di[day];gate=cal[t]['input_ready_at'];schedule=dict(period_id=day,asof_index=t,output_ids=[f'SHARADAR:{native}'],eligibility_known_at=gate,signal_available_at=(at(gate)+timedelta(seconds=1)).isoformat());assert native%64==35
 runtime=load(r['code']['runtime'],'runtime');overlay=load(r['code']['overlay'],'_diagnostic_original_overlay');rt=overlay.NativeRuntime();core=runtime.RealContext(sorted(available),cal,nodes,schedule,'daily',test_only=False);core.dto['origin']='REAL';core.leaf_provider=market.for_dates(cal);core.schedules={day:schedule}
 profile=cProfile.Profile();events=[];start=time.monotonic();profile.enable()
 for spec in sorted(r['sources'],key=lambda x:x['source_id']):
  sid=spec['source_id'];core.trace_nodes={};core.current_source_id=sid;core.runtime=rt;core.reset(day);op,short=rt.c.daily(core,sid,t);original=op.ranked;stack=[]
  def ranked(label,node,fn,ranker=None):
   top=core.schedule['asof_index'];assert max(0,top-9)<=node<=top and (not stack or node<=stack[-1]);stack.append(node)
   try:return original(label,node,fn,ranker)
   finally:stack.pop()
  op.ranked=ranked;core.refs={};core.unknown=[];core.max_clock=None;core.known_nulls=set()
  before=time.monotonic();exception=None
  try:value=op.value(short,f'SHARADAR:{native}',t)
  except ValueError as e:
   if str(e)!='UNPROVEN_DISTINCT_ROOT_ORDER':raise
   core.mark(str(e));value=None;exception=str(e)
  state='HELD' if core.unknown else 'SOURCE_NULL' if value is None else 'FINITE';events.append(dict(source_id=sid,state=state,nodes=len(core.trace_nodes),profiled_elapsed_seconds=time.monotonic()-before,expected_registered_exception=exception))
 profile.disable();elapsed=time.monotonic()-start;assert len(events)==26
 profile.dump_stats(str(HERE/'profile.pstats'));buf=io.StringIO();stats=pstats.Stats(profile,stream=buf).sort_stats('cumulative');stats.print_stats(40);(HERE/'PROFILE_CUMULATIVE.txt').write_text(buf.getvalue())
 records=[]
 for (file,line,name),(primitive,calls,self_time,cumulative,callers) in stats.stats.items():records.append(dict(path=file,line=line,function=name,primitive_calls=primitive,calls=calls,self_seconds=self_time,cumulative_seconds=cumulative))
 result=dict(status='ORIGINAL_RUNTIME_CPU_DIAGNOSTIC_ONLY_NOT_SPEED_BENCHMARK',pid=os.getpid(),scope=dict(bucket=35,period=day,native=native,sources=26),events=events,profiled_seconds=elapsed,top_self=sorted(records,key=lambda x:x['self_seconds'],reverse=True)[:35],top_cumulative=sorted(records,key=lambda x:x['cumulative_seconds'],reverse=True)[:35],capsule=pin(OLD/'shared_market/INPUT_READY.json'),request=ref,profiled_region='Only original per-source daily op creation and actual value consumption;setup/hash/market staging excluded',concurrent_research_programs_running=True,original_archives_opened=0,formal_credit=0,not_measured=['unprofiled throughput','before_after speed','full scope completion time'],efficacy_authorized=False,effects=False)
 save(HERE/'PROFILE_READY.json',result);print(json.dumps({k:v for k,v in result.items() if k not in ['events','top_self','top_cumulative','capsule','request']},ensure_ascii=False))
if __name__=='__main__':main()

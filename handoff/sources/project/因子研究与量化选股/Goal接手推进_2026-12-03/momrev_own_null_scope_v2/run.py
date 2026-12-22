"""Original accepted lookup reused once/bucket; input batches capped1000 facts."""
from pathlib import Path
from collections import Counter
from datetime import datetime
import importlib.util,json,argparse,math,csv,gzip,ast
import kernel,oracle
H=Path(__file__).resolve().parent;G=H.parent
s=importlib.util.spec_from_file_location('_momrev_v2_existing_fullmask',G/'fam_final_state_context_v2/context.py');F=importlib.util.module_from_spec(s);s.loader.exec_module(F)
pin,doc,checked,save,rows=F.pin,F.doc,F.checked,F.save,F.rows
SV=F.SV;PV='PROJECT_DECISION20210104_NASDAQ202012_COMPLETE_MOMREV_STRICT_INDEX_QCUT_v1';CV='REAL_MOMREV_STRICT_INDEX_OWN_NULL_CANDIDATE_V2'
COLS=['permaticker','month','source_observed_month_row','last_price_is_calendar_final_session','endpoint_field_issue_mask','last_observed_closeadj','assumed_available_at','endpoint_source_row_id']
def lagmonth(m,j):
 y,n=map(int,m.split('-'));y,n=divmod(y*12+n-1-j,12);return f'{y:04d}-{n+1:02d}'
def verify():
 for r in doc(H/'RELEASE.json')['pins']:checked(r)
def event_calendar():
 source=doc(H/'SOURCE_EVIDENCE.json');p=checked(source['calendar_parser']);node,=[n for n in ast.parse(p.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='as_sessions']
 env={'csv':csv,'gzip':gzip,'ss':F.clock};exec(compile(ast.fix_missing_locations(ast.Module(body=[node],type_ignores=[])),str(p)+':original_as_sessions','exec'),env)
 events={}
 for r in env['as_sessions'](checked(source['calendar']).read_bytes()):events[r['date'][:7]]=dict(last_session=r['date'],event_ready_at=r['ready_at'])
 return events

def prepare(bucket,plan):
 import pyarrow.parquet as pq
 import pyarrow as pa
 pa.set_cpu_count(2);pa.set_io_thread_count(2)
 root=H/'runs'/f'bucket_{bucket:02d}';root.mkdir(parents=True,exist_ok=False)
 ready=doc(checked(plan['input_ready']));exp=doc(checked(plan['own_expected']));factref=exp['inputs'][0];lookup={};by_native={}
 for kind in ['prefix','monthly_extension']:
  ref=ready[kind];p=checked(ref)
  for r in pq.read_table(p,columns=COLS,use_threads=False).to_pylist():
   n,m=r['permaticker'],r['month'];key=n,m;assert key not in lookup and r['source_observed_month_row']is True
   assert r['last_price_is_calendar_final_session']in[True,False,None]and(r['endpoint_field_issue_mask']is None or type(r['endpoint_field_issue_mask'])is int)
   at=r['assumed_available_at'];r['assumed_available_at']=at.isoformat()if at is not None else None
   v=r['last_observed_closeadj'];r['closeadj_nonfinite_wire']=str(v)if v is not None and not math.isfinite(v)else None
   if r['closeadj_nonfinite_wire']is not None:r['last_observed_closeadj']=None
   r['source_artifact']=ref;lookup[key]=r;by_native.setdefault(n,[]).append(m)
 events=event_calendar();masks,mp,axis,arrays=F.fullmasks();buffer=[];count=0;made=[]
 def emit(batch):
  task=root/f'batch_{len(made):02d}';task.mkdir();assert 0<len(batch)<=1000
  ref=F.V.write_rows(task/'INPUTS.jsonl.gz',iter(batch));meta=dict(inputs=ref,keys=len(batch),input_ready=plan['input_ready'],own_expected=plan['own_expected'],release=pin(H/'RELEASE.json'),bucket=bucket,fullmask_pins=mp,columns_read=COLS,return_value_reads=0)
  made.append(save(task/'PREPARED.json',meta))
 for ordinal,f in enumerate(rows(factref)):
  assert f['origin']=='REAL'and f['source_version']==SV and f['actual_available_at']is f['actual_published_at']is None
  n,m=f['native'],f['month'];signal=f['signal_available_at'];assert n%64==bucket and f['prefix_complete']is True
  assert F.clock(f['latest_input_available_at'])<=F.clock(signal)
  own=F.ownmask(n,m,signal,masks,axis,arrays);assert F.clock(f['own_qualification']['known_at'])==F.clock(own['known_at'])==F.clock(signal)
  known=[v for v in by_native.get(n,[])if v<=m];assert len(known)==f['observed_prefix_count'];assert lagmonth(m,37)>='1997-12'
  points=[]
  for lag in kernel.LAGS:
   lm=lagmonth(m,lag);event=events[lm];assert F.clock(event['event_ready_at'])<=F.clock(signal)
   r=lookup.get((n,lm));points.append(dict(lag=lag,month=lm,event_ready_at=event['event_ready_at'],event_last_session=event['last_session'],observation='OBSERVED'if r is not None else'CONFIRMED_ABSENT',row=r))
  b=dict(native=n,month=m,complete_prefix_proven=True,observed_prefix_count=len(known),points=points,target_observed=m in known,own_qualification=own,signal_available_at=signal,latest_input_available_at=own['known_at'],snapshot_id=f['input_bundle']['sha256'],source_fact=dict(artifact=factref,line=ordinal),input_ready=plan['input_ready'],input_pins={k:ready[k]for k in ['prefix','monthly_extension']},prefix_clock_verification='INHERITED_ROOT_ACCEPTED_FULL_PREFIX_COMPLETENESS_ASOF_TARGET',reference_unknown=masks[m]['unknown'])
  buffer.append(b);count+=1
  if len(buffer)==1000:emit(buffer);buffer=[]
 if buffer:emit(buffer)
 assert count==plan['keys'];save(root/'PREPARED_BUCKET.json',dict(keys=count,batches=made,source_plan=plan,formal_credit=0))

def canonical(b,a):
 # Relevant dependency evidence only. Unknown unrelated leaves remain diagnostic.
 assert b['own_qualification']['state']==1 and F.clock(b['own_qualification']['known_at'])==F.clock(b['latest_input_available_at'])==F.clock(b['signal_available_at'])
 if a['state_candidate']=='SOURCE_NULL':points=[p for p in b['points']if p['lag']==a['witness_lag']]
 else:points=b['points']
 assert all(F.clock(p['event_ready_at'])<=F.clock(b['signal_available_at'])for p in points),'NECESSARY_EVENT_AFTER_SIGNAL'
 deps=[dict(lag=p['lag'],month=p['month'],event_ready_at=p['event_ready_at'],observation=p['observation'],source_artifact=p['row']['source_artifact']if p['row']else None,endpoint_source_row_id=p['row']['endpoint_source_row_id']if p['row']else None)for p in points]
 return dict(native=b['native'],month=b['month'],period=b['month'].replace('-',''),component='value',source_id='OSAP:2026.10:MomRev',source_version=SV,project_version=PV,context_version=CV,origin='REAL',snapshot_id=b['snapshot_id'],raw_kind='float64',value=None,**a,signal_available_at=b['signal_available_at'],latest_input_available_at=b['latest_input_available_at'],actual_available_at=None,actual_published_at=None,own_qualification=b['own_qualification'],source_fact=b['source_fact'],source_inputs=b['input_pins'],input_ready=b['input_ready'],necessary_own_index_dependencies=deps,endpoint_states_are_diagnostic=True,clock_validation=b['prefix_clock_verification']+';ORIGINAL_C47_EVENT_READY_AND_GOOD_ONLY_OBSERVED_CLOCK_RULE',whole_reference_pool_used=False,full_factor_state_certified=False,finite_arithmetic_cases=0,formal_credit=0,qcut_calls=0,momentum_calls=0,return_zero_fill_calls=0)

def main():
 p=argparse.ArgumentParser();p.add_argument('phase',choices=['prepare','expected','produce','check']);p.add_argument('bucket',type=int);p.add_argument('--batch',type=int);a=p.parse_args();verify();assert 0<=a.bucket<64
 plan=doc(H/'PLAN.json')['buckets'][a.bucket];root=H/'runs'/f'bucket_{a.bucket:02d}'
 if a.phase=='prepare':assert a.batch is None;prepare(a.bucket,plan);return
 assert a.batch is not None;bucket=doc(root/'PREPARED_BUCKET.json');assert bucket['keys']==plan['keys']and bucket['source_plan']==plan;ref=bucket['batches'][a.batch];folder=checked(ref).parent;assert folder==root/f'batch_{a.batch:02d}';prepared=doc(checked(ref));assert prepared['release']==pin(H/'RELEASE.json')and prepared['keys']<=1000
 if a.phase in ['expected','produce']:
  if a.phase=='expected':assert not(folder/'PRODUCED.json').exists();fn=oracle.expected;name='EXPECTED'
  else:checked(doc(folder/'EXPECTED_READY.json')['expected']);fn=kernel.produce;name='CANDIDATES'
  ref=F.V.write_rows(folder/(name+'.jsonl.gz'),(canonical(b,fn(b))for b in rows(prepared['inputs'])))
  save(folder/('EXPECTED_READY.json'if a.phase=='expected'else'PRODUCED.json'),dict(expected=ref,inputs=prepared['inputs'])if a.phase=='expected'else dict(output=ref,expected_ready=pin(folder/'EXPECTED_READY.json')));return
 ready=doc(folder/'EXPECTED_READY.json');made=doc(folder/'PRODUCED.json');assert made['expected_ready']==pin(folder/'EXPECTED_READY.json')and ready['inputs']==prepared['inputs'];counts=Counter();seen=set()
 for r,w in zip(rows(made['output']),rows(ready['expected']),strict=True):
  assert r==w;k=r['native'],r['month'];assert k not in seen;seen.add(k);counts[r['state_candidate']]+=1
 assert len(seen)==prepared['keys'];save(folder/'CHECK.json',dict(keys=len(seen),counts=dict(counts),full_key_state_comparison=True,finite_arithmetic_cases=0,all_keys_independent_arithmetic=False,formal_credit=0,final_factor_certified=False))
if __name__=='__main__':main()

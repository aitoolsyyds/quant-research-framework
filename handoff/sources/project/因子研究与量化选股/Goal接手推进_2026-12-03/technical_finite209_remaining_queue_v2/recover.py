"""Native metadata/finite block/cold storage; no recursive production and no automatic retry."""
from pathlib import Path
from collections import Counter
import json,os,sys,hashlib
import api
HERE=Path(__file__).resolve().parent;ROOT=HERE.parents[1];GOAL=ROOT.parent

def scope_plan():
 master=api.control_checks();p=api.doc(HERE/'PLAN.json');assert next(b for b in master['blocks']if b['id']==p['id'])['pending_days']==p['pending_days'];return p

def prepare():
 p=scope_plan();ns,proof=api.bound(HERE);values=ns['context']();items=[]
 for day in p['pending_days']:
  dayroot=HERE/'days'/day;dayroot.mkdir(parents=True);v=list(values);v[0]=dict(values[0],day=day);ns['context']=lambda v=v:tuple(v);ns['HERE']=dayroot;ns['NUMERIC_SAMPLES']=len(p['sample_keys'][day]);result=ns['prepare']();assert result['components']==209 and result['original_gold_keys']==p['sample_keys'][day];items.append(dict(day=day,prepared=api.save(dayroot/'PREPARED.json',result)))
 return dict(status='ORIGINAL_DAY200_METADATA_PREPARED_NO_FACTOR',pid=os.getpid(),days=p['pending_days'],items=items,private_binding=proof,api_runtime_not_constructed=True,factor_calls=0)

def compute():
 p=scope_plan();api.phase_evidence(HERE,'prepare','PREPARED.json');ns,proof=api.bound(HERE);values=ns['context']();plan,production,annual,base,req,spec,oracle,targets,batch,core,catalog,cal,raw,boundary,windows=values
 # Original first8/Jan3 initialization, once per <=4-day finite-only native batch.
 batch,codec,rt,frame=base.runtime(req);api_instance=rt[2]
 provenance=dict(origin=api_instance.origin,snapshot=req['snapshot'],calendar_id=api_instance.origin_prefix+'CAL_'+req['calendar']['sha256'],open_projection_sha=req['native_index']['sha256'],base_supply_sha=req['input_manifest_sha256'])
 obs,opening=rt[3].cache_rows(raw,109467,(cal[0]['date'],targets[109467][-1]),api_instance,origin=api_instance.origin);del raw
 original_evaluate=api_instance.engine._evaluate;values=list(values);values[12]=None
 caps=dict(combined_outputs_bytes=req['output_cap'],output_bytes_per_bucket=req['arrow_cap'],disk_reserve_bytes=req['disk_reserve']);ns['RESOURCE_ROOM']=lambda pending:core.room(api.HERE,HERE,caps,pending)
 records=[];total=0
 for day in p['pending_days']:
  v=list(values);v[0]=dict(plan,day=day);ns['context']=lambda v=v:tuple(v);ns['HERE']=HERE/'days'/day;ns['NUMERIC_SAMPLES']=len(p['sample_keys'][day]);ns['SHARED_RUNTIME']=(batch,codec,rt,frame,provenance,obs,opening)
  try:result=ns['compute']()
  finally:api_instance.engine._evaluate=original_evaluate
  assert result['keys']==209 and result['day']==day and result['original_numeric_samples']==len(p['sample_keys'][day]);total+=result['group_wire']['bytes'];assert total<=128<<20,'RAW_BLOCK_BUDGET'
  ref=api.save(ns['HERE']/'GROUP_RESULT.json',result);records.append(dict(day=day,result=ref,wire=result['group_wire']));api.save(HERE/('DAY_DONE_'+day+'.json'),records[-1])
 assert len(records)==len(p['pending_days'])and sum(api.doc(r['result']['path'])['keys']for r in records)==p['new_finite_keys']
 return dict(status='FINITE_ONLY_NUMERICAL_BLOCK_COMPLETE_WAIT_COLD_STORAGE',pid=os.getpid(),days=p['pending_days'],records=records,keys=p['new_finite_keys'],runtime_initializations=1,per_day_NativePrefix_calls=len(records),shared_selected_multi_day=False,raw_bytes=total,private_binding=proof,full265_complete=False,formal_credit=0)

def storage():
 p=scope_plan();chain=api.phase_evidence(HERE,'compute','NUMERICAL_RESULT.json');numerical=api.doc(HERE/'NUMERICAL_RESULT.json');ns,_=api.bound(HERE);values=ns['context']();plan,_,annual,base,req,spec,oracle,targets,batch,core,catalog,*_=values
 # Original existing compact aggregate encode/pack/write/Reader path, whole-block budget.
 sys.path.insert(0,str(api.GOAL.parent/'本地自动流水线_2026-12-03/technical_adapter/price265_full_native_adapter_v1'));sys.path.insert(0,str(api.GOAL.parent/'本地自动流水线_2026-12-03/tech265_capacity_checkpoint_wire_v2'));import compact;from wire_book import WireBook
 c=ns['module'](Path(next(r['path']for r in plan['source_pins']if r['path'].endswith('/C_技术265列式有界对照入口_v140/codec.py'))),'_finite_remaining_original_codec');window=c.Window(c.table_from_pin(p['window'],'window',16<<20));rows=[]
 assert len(numerical['records'])==len(p['pending_days'])and numerical['days']==p['pending_days']
 for record in numerical['records']:
  result=api.doc(api.checked(record['result']));assert result['group_wire']==record['wire']and result['day']==record['day']
  with api.checked(record['wire']).open('rb')as f:
   for line in f:rows.append(json.loads(line))
 assert sum(r['wire']['bytes']for r in numerical['records'])<=128<<20
 rows.sort(key=lambda r:tuple(r[k]for k in c.KEY));expected={(day,'SHARADAR:109467',sid,component)for day in p['pending_days']for sid,component in p['component_pairs']};assert len(rows)==len(expected)==p['new_finite_keys']and{tuple(r[k]for k in c.KEY)for r in rows}==expected;core.validate_rows(rows,catalog,{})
 states=dict(Counter(r['status']for r in rows));tables,canonical=c.encode(rows,window);packed=WireBook(c).pack(tables);folder=HERE/'aggregate';folder.mkdir();refs={}
 for name,t in packed.items():
  core.room(api.HERE,HERE,dict(combined_outputs_bytes=req['output_cap'],output_bytes_per_bucket=req['arrow_cap'],disk_reserve_bytes=req['disk_reserve']),t.nbytes+(1<<20))
  refs[name]=c.write_parquet(folder/(name+'.parquet'),t);assert sum(r['bytes']for r in refs.values())<=req['codec_cap'],'ORIGINAL_CODEC_ENCODED_CAP'
 del rows,packed,tables
 sys.path.insert(0,str(api.GOAL/'technical_daily_compact_assembly_candidate_v4'));from bounded_reader import Reader
 commit=dict(keys=len(expected),canonical=canonical,states=states,tables=refs,window=p['window'],scope='FINITE_ONLY_ORIGINAL_BLOCK_'+str(p['offset']),sources=188,full265_complete=False,production_chain=chain)
 qa=ns['module'](api.GOAL/'technical_27_2024_firstblock_qa_v1/qa.py','_remaining_finite_original_qa');entry,_,_,_,_,_,checker,_=qa.metadata_dependencies();gold={tuple(x['key']):x for x in oracle['expected_rows']if x['key'][0]in p['pending_days']and x['key'][1]=='SHARADAR:109467'and x['key'][2]in p['sources']};deps={tuple(x['key']):x['ordered_close_role_dependencies']for x in api.doc(api.checked(oracle['ordered_dependencies']))if tuple(x['key'])in gold};found=set();visitor,_=qa.original_visit(entry,gold,deps,oracle,checker,found)
 daily_digests={day:hashlib.sha256()for day in p['pending_days']};daily_bytes={day:0 for day in p['pending_days']}
 def visit(row):
  core.validate_rows([row],catalog,{});visitor(row);line=c.fiscal.line(row);day=row['period_id'];daily_digests[day].update(line);daily_bytes[day]+=len(line)
 reader=Reader(compact);got,hit=reader(c,commit,folder,WireBook(c),window,absorb=True,visit=visit);assert got==expected and hit==states and found==set(gold)and len(found)==sum(len(p['sample_keys'][d])for d in p['pending_days'])
 for record in numerical['records']:
  day=record['day'];assert daily_digests[day].hexdigest()==record['wire']['sha256']and daily_bytes[day]==record['wire']['bytes'],'EXACT_EACH_ORIGINAL_RAW_BYTE_STREAM_AFTER_COLD_DECODE'
 # Original128MiB whole logical admission includes window once; no per-source allowance.
 assert reader.events[-1]['whole_block_admission']and reader.events[-1]['full_expanded_arrow_bytes']<=128<<20
 cref=api.save(folder/'COMMIT.json',commit)
 return dict(status='FINITE209_ONLY_LOSSLESS_COLD_STORAGE_AND_PROJECTED_GOLD_PASS',pid=os.getpid(),keys=len(expected),days=p['pending_days'],commit=cref,tables=refs,states=states,original_samples=len(found),original_expected_sample_keys=[list(k)for k in sorted(gold)],logical_admission=reader.events[-1],source_compute=chain,raw_refs=[r['wire']for r in numerical['records']],cold_daily_wire_sha={d:daily_digests[d].hexdigest()for d in p['pending_days']},new_raw_cleanup_allowed_only_after_native0=True,full265_complete=False,annual_QA_started=False,formal_credit=0)

def main():
 assert len(sys.argv)==3 and sys.argv[1]in ['prepare','compute','storage'];p=api.doc(HERE/'PLAN.json');assert sys.argv[2]==p['task'];kind=sys.argv[1]
 result=globals()[kind]();api.save(HERE/dict(prepare='PREPARED.json',compute='NUMERICAL_RESULT.json',storage='STORAGE_RESULT.json')[kind],result)
if __name__=='__main__':main()

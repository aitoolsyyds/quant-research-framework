from pathlib import Path
import json,hashlib,sys,importlib.util,os,datetime,math
from dataclasses import asdict
from decimal import Decimal
import pyarrow.parquet as pq
from price_kernel import project_endpoint
from oracle import reference
from native_reference import native
H=Path(__file__).resolve().parent;R=H.parents[2]
load=lambda p:json.loads(Path(p).read_text());sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def dump(n,d):(H/n).write_text(json.dumps(d,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def ready_check():
 r=load(H/'READY.json')
 for n,b in r['core_files'].items():
  if (H/n).stat().st_size!=b['bytes'] or sha(H/n)!=b['sha256']:raise RuntimeError('READY core drift '+n)
 return r

def main():
 ready=ready_check();contract=load(H/'contract.json');out=H/'raw_results.json'
 if out.exists() or(H/'run_started.json').exists():raise RuntimeError('no blind real rerun')
 log=open(H/'run.log','x',buffering=1)
 def say(d):
  text=json.dumps(d,ensure_ascii=False,default=str);print(text,flush=True);log.write(text+'\n')
 dump('run_started.json',{'pid':os.getpid(),'at':datetime.datetime.now(datetime.timezone.utc).isoformat(),'READY_sha256':sha(H/'READY.json'),'argv':sys.argv,'source_body_read_authorized':0})
 say({'stage':'START','pid':os.getpid(),'argv':[sys.executable,str(H/'run.py')],'source_commit':contract['source_commit'],'source_ids':list(contract['sources']),'period':10,'endpoint':contract['endpoint'],'origin':'REAL_EXISTING_ACCEPTED_PACKET','new_source_table_body_reads':0})
 for key in ['input_receipt','packet']:
  b=contract[key];p=Path(b['path']);assert p.stat().st_size==b['bytes'] and sha(p)==b['sha256']
 stage5=R/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1';sys.path.insert(0,str(stage5));loader=importlib.util.spec_from_file_location('bound_stage5_MOM_ROC',stage5/'reader.py');m=importlib.util.module_from_spec(loader);loader.loader.exec_module(m);reader=m.Stage5Reader();identity=reader.guard_identity();approval=contract['source_guard']['stage5_approval'];approval={k:approval[k]for k in ['path','sha256']};guard=[];negative=[]
 for sid in contract['sources']:
  kwargs=dict(purpose='stage6_numeric_validation',**identity,binding={'fields':['stocks.close']},stage5_approval=approval);decision=reader.read_for_use(sid,'inReal',**kwargs);assert decision.allowed;guard.append(asdict(decision));say({'stage':'ACTUAL_STAGE5_GUARD','source_id':sid,'code':decision.code,'allowed':decision.allowed})
  for name,role,changes in [('wrong_role','nominal_price',{}),('wrong_field','inReal',{'binding':{'fields':['stocks.closeadj']}}),('effects','inReal',{'purpose':'stage8_effects'})]:
   bad=dict(kwargs);bad.update(changes);d=reader.check_use(sid,role,**bad);assert not d.allowed;negative.append({'source_id':sid,'case':name,'code':d.code,'allowed':d.allowed})
 dump('stage5_guard_actual.json',{'positive':guard,'negative':negative,'guard_metadata_only_no_source_facts_read':True})
 # Guard passed before this bounded packet read. Full truth is retained in previous output.
 packet=Path(contract['packet']['path']);columns=['session_date','native_security_id','close','source_observation_present','field_issue_mask','assumed_available_at','published_at','available_at','parquet_physical_ordinal','bar_close_at'];table=pq.read_table(packet,columns=columns);assert len(table)==2268;rows=table.to_pylist();ids=contract['IDs'];score=datetime.datetime.fromisoformat(contract['score_at']);results=[];traces=[]
 for pid in ids:
  allrows=sorted([r for r in rows if r['native_security_id']==pid],key=lambda r:r['session_date']);assert len(allrows)==756 and len({r['session_date']for r in allrows})==756;assert str(allrows[-1]['session_date'])[:10]==contract['endpoint'];window=allrows[-11:];deps=[window[0],window[-1]]
  for sid,definition in contract['sources'].items():
   result=project_endpoint(sid,window,period=10,score_at=score);comparison={};source_value=None;oracle_decimal=None
   if result['status']=='VALID':
    start,values=native(sid,[float(r['close']) if r['close']is not None else float('nan')for r in window],10);assert start==10 and len(values)==1;source_value=values[0];q,dec=reference(sid,window[-1]['close'],window[0]['close']);oracle_decimal=str(dec);diff=abs(Decimal.from_float(result['raw'])-dec);limit=Decimal('1e-12')+Decimal('1e-10')*abs(dec);assert result['raw']==source_value and diff<=limit;comparison={'native_C_exact_match':True,'oracle_fraction':str(q),'oracle_Decimal80':str(dec),'abs_error_Decimal80':str(diff),'preregistered_limit':str(limit),'pass':True}
   output={'origin':'REAL','source_id':sid,'source_version':contract['source_commit'],'project_version':sid.split('::')[1]+'10_DAILY_FIXED_SNAPSHOT_ENDPOINT_v1','native_security_id':pid,'endpoint':contract['endpoint'],'score_at':score.isoformat(),'raw':result['raw'],'value_status':result['status'],'unit':definition['output_unit'],'period_bars':10,'window_start':str(window[0]['session_date'])[:10],'window_container_rows':11,'actual_value_dependencies':2,'direction':None,'score':None,'weight':None,'labels':None,'max_dependency_assumed_available':max(r['assumed_available_at']for r in deps if r['assumed_available_at']is not None).isoformat(),'actual_published_or_available':'NULL_UNKNOWN','comparison':comparison,'packet_sha256':contract['packet']['sha256'],'guard_code':'ALLOW_SCOPED_STAGE6_NUMERIC_VALIDATION_ONLY'};results.append(output)
   traces.append({'source_id':sid,'native_security_id':pid,'dependency_positions':[0,10],'window':[{'date':str(r['session_date'])[:10],'close':r['close'],'source_present':r['source_observation_present'],'mask776':r['field_issue_mask'],'ordinal':r['parquet_physical_ordinal'],'assumed_available_at':str(r['assumed_available_at'])}for r in window],'interior_missing_count':sum(not r['source_observation_present']for r in window[1:-1]),'full_prefix_gaps_irrelevant_to_direct_endpoints':sum(not r['source_observation_present']for r in allrows[:-11])});say({'stage':'REAL_RAW_COMPLETE','source_id':sid,'native_id':pid,'raw':result['raw'],'status':result['status'],'oracle_match':comparison.get('pass',False),'window_start':output['window_start']})
 assert len(results)==6;assert sha(packet)==contract['packet']['sha256'];ready_check();dump('raw_results.json',results);dump('dependency_windows.json',traces)
 before=load(H/'coverage533_before.json')
 for entry in before:
  if entry['source_id']in contract['sources']:
   entry['status']='EXECUTOR_REAL_NUMERIC_VERIFIED_PENDING_CONTROLLER_SCOPED_3_ENDPOINT_CASES';entry['acceptance_evidence']=[{'path':str(out),'sha256':sha(out),'scope':'three native endpoint cases/default10 only; no controller numeric signoff yet'}];entry['resolved_local_registration_this_case']={'TA_INPUT_SERIES_ROLES':'actual Stage5guard inReal->stocks.close allowed','source_period':10,'numeric_tests':'252 artificial +native C+Decimal80 realendpoint comparisons'}
 dump('coverage533_effective.json',before);counts={}
 for x in before:counts[x['status']]=counts.get(x['status'],0)+1
 dump('run_result.json',{'status':'EXECUTOR_SCOPED_REAL_RAW_PASS_PENDING_CONTROLLER','pid':os.getpid(),'actual_exit':0,'raw_rows':6,'valid':sum(x['value_status']=='VALID'for x in results),'source_ids':list(contract['sources']),'input_rows_read':len(table),'logical_container_rows_used':33,'unique_value_dependency_points':6,'new_source_table_body_reads':0,'coverage533_counts':counts,'READY_sha256':sha(H/'READY.json'),'native_C_matches':sum(x['comparison'].get('native_C_exact_match',False)for x in results),'Decimal80_matches':sum(x['comparison'].get('pass',False)for x in results),'effects':0,'RSI_input_35files_modified':False});say({'stage':'COMPLETE','rows':6,'valid':sum(x['value_status']=='VALID'for x in results),'coverage_total':len(before),'effects':0})
 log.close()
if __name__=='__main__':main()

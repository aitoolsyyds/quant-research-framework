"""Read-only firstblock QA; never computes a factor or changes producer outputs."""
from pathlib import Path
from collections import Counter
from datetime import datetime
import ast,hashlib,importlib.util,json,os,sys
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;BASE=GOAL.parent;PIPE=BASE/'本地自动流水线_2026-12-03';OLD=GOAL/'technical_ns2_production_candidate_v3/scopes/bucket_27/2024/ns1';EXEC=GOAL/'technical_27_2024_firstblock_execution_v2';DAILY=GOAL/'technical_daily_compact_assembly_candidate_v4';TASK='tech265.27.2024.109467.dailycompact.firstblock';NATIVE=109467

def need(ok,why):
 if not ok:raise ValueError(why)
def pin(p):
 p=Path(p);need(p.name!='dependency_windows.json','PROHIBITED_SOURCE');b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def checked(ref):need(pin(ref['path'])==ref,'SOURCE_PIN_DRIFT');return Path(ref['path'])
def doc(p):return json.loads(Path(p).read_bytes())
def load(path,name):
 sp=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(sp);sys.modules[name]=m;sp.loader.exec_module(m);return m
def save(p,x):
 with p.open('x')as f:json.dump(x,f,ensure_ascii=False,indent=2);f.write('\n')
 return pin(p)
def static():
 plan=doc(HERE/'PLAN.json')
 for ref in plan['source_pins']+doc(HERE/'CODE_RELEASE.json')['pins']:checked(ref)
 target=doc(OLD/'TARGETS.json');days=target['targets'][str(NATIVE)];offset=list(reversed(range(0,len(days),4)))[0];slots=days[offset:offset+4]
 need(offset==plan['offset'] and slots==plan['dates'] and 316*len(slots)==plan['keys'],'FIXED_ORIGINAL_FIRSTBLOCK_GEOMETRY')
 gold=doc(OLD/'EXPECTED_READY.json');need(gold['before_production'] is True and gold['all_keys_independent_arithmetic'] is False and gold['prespecified']==doc(OLD/'SCOPE_READY.json')['prespecified'] and gold['prespecified'] in plan['source_pins'] and checked(gold['prespecified']).read_bytes()==(OLD/'PRESPECIFIED_READY.json').read_bytes(),'ORIGINAL_FROZEN_EXPECTATION_BINDING');sample={tuple(x['key']):x for x in gold['expected_rows']+gold['stc_expected_rows']if x['key'][1]=='SHARADAR:109467'and x['key'][0]in slots}
 need(sorted(map(list,sample))==plan['sample_keys'] and len(sample)==plan['original_prespecified_samples'],'ORIGINAL_SAMPLE_PROJECTION_NO_ADDITION')
 return plan,target,gold,sample

def producer_chain():
 launch=doc(EXEC/'native'/TASK/'compute.launch.json');exit=doc(EXEC/'native'/TASK/'compute.exit.json');result=doc(EXEC/'FIRSTBLOCK_RESULT.json');terminal=doc(EXEC/'TERMINAL.json')
 need(exit['source']=='OWN_SUBPROCESS_WAIT' and exit['native_exit']==0 and exit['reason']is None and exit['pid']==launch['pid']==result['pid'] and exit['identity']==launch['identity'],'ACTUAL_PRODUCER_OWNWAIT0_IDENTITY')
 need(launch['argv']==['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(EXEC/'recover.py'),'compute',TASK] and launch['rss_cap']==1<<30 and exit['peak_sampled_rss']<=1<<30,'EXACT_PRODUCER_CODE_TASK_BUDGET')
 need(terminal['status']=='FIRSTBLOCK_NATIVE0_ONLY_PENDING_ROOT_READBACK' and terminal['firstblock']==result and result['result']['published']==1 and result['result']['complete']is False,'REAL_FIRSTBLOCK_TERMINAL_NOT_YEAR_PASS')
 need(result['publisher_applied']is False and result['all_year_complete']is False and result['formal_credit']==0 and result['all_key_arithmetic']is False,'FIRSTBLOCK_SCOPE_ONLY')
 return result,dict(launch=pin(EXEC/'native'/TASK/'compute.launch.json'),exit=pin(EXEC/'native'/TASK/'compute.exit.json'),result=pin(EXEC/'FIRSTBLOCK_RESULT.json'),terminal=pin(EXEC/'TERMINAL.json'))

def original_visit(entry,samples,deps,oracle,checker,found):
 raw=Path(entry.__file__).read_text();fn=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='check_product');nodes=[n for n in ast.walk(fn)if isinstance(n,ast.FunctionDef)and n.name=='visit'];need(len(nodes)==1,'EXACT_ORIGINAL_SAMPLE_VISITOR')
 node=nodes[0];ns=dict(vars(entry),samples=samples,deps=deps,oracle=oracle,checker=checker,found=found)
 exec(compile(ast.Module(body=[node],type_ignores=[]),str(entry.__file__)+':original_firstblock_sample_visitor_only','exec'),ns)
 return ns['visit'],hashlib.sha256(ast.dump(node,include_attributes=False).encode()).hexdigest()

def metadata_dependencies():
    # Original runtime reads exactly this frozen batch.PLAN JSON; no API/runtime creation.
    sys.path.insert(0,str(PIPE/'technical_adapter/price265_full_native_adapter_v1'));sys.path.insert(0,str(PIPE/'tech265_capacity_checkpoint_wire_v2'));import entry,compact
    req=doc(OLD/'requests/109467.json');base=entry.PRODUCER.frozen_base();batch=base.module(req['code']['batch'],'_qa_original_batch')
    need(req['component_catalog']==pin(batch.PLAN) and req['component_catalog']['sha256']==batch.PLAN_SHA,'EXACT_RUNTIME_CATALOG_BYTES_VERSION')
    runtime_catalog=json.loads(batch.pinned(batch.PLAN,batch.PLAN_SHA));catalog=base.obj(req['component_catalog']);need(runtime_catalog==catalog,'RUNTIME_PLAN_UNTRANSFORMED_CONTENT')
    need(pin(batch.BASE)['sha256']==batch.BASE_SHA,'EXACT_RUNTIME_CORE_SOURCE')
    core=base.module(base.pin(batch.BASE),'_qa_original_row_validator');codec=base.module(req['code']['codec'],'_qa_original_codec')
    checker=base.module(base.pin(PIPE/'validation/price265_2010_44/stc_supplement/stc_reference.py'),'_qa_original_stc_certificate_checker')
    need(callable(core.validate_rows)and callable(entry.MATCH.probe.CHECK.compare_sample)and callable(checker.check_result_certificate),'ACTUAL_ORIGINAL_VALIDATOR_DEPENDENCIES_AVAILABLE')
    proof=dict(runtime_catalog=req['component_catalog'],batch_plan_sha=batch.PLAN_SHA,runtime_plan_equal=True,runtime_not_called=True,core=pin(batch.BASE),sample_comparator=pin(Path(entry.MATCH.probe.CHECK.__file__)),certificate_checker=pin(Path(checker.__file__)))
    return entry,compact,base,core,codec,catalog,checker,proof

def main():
 need(sys.argv[1:]==['check'],'READ_ONLY_QA_ACTION');plan,target,oracle,samples=static();result,phase=producer_chain()
 sys.path.insert(0,str(PIPE/'scheduler_v2'));from processes import process_identity
 l=doc(EXEC/'native'/TASK/'compute.launch.json');need(process_identity(l['pid'])!=tuple(l['identity']),'SOURCE_OWNER_STILL_LIVE')
 # Input reuse/source clock namespace inherited from verified C94 gate, not a new vendor CSV audit.
 reuse=doc(EXEC/'INPUT_REUSE_ACCEPTANCE.json')
 for ref in reuse['destination_members']:checked(ref)
 req=doc(OLD/'requests/109467.json');binding=doc(EXEC/'runs/109467/SCOPE.json');need(binding==reuse['original_binding'],'REQUEST_REUSE_BINDING')
 folder=EXEC/f"runs/109467/109467/block_{plan['offset']:03}";ref=result['commit'];need(checked(ref)==folder/'COMMIT.json','EXACT_ACTUAL_COMPUTE_COMMIT');cm=doc(folder/'COMMIT.json');coord=pin(EXEC/'runs/109467/109467/coordinate_window.parquet')
 need(cm['binding']==binding and cm['native']==NATIVE and cm['dates']==plan['dates'] and cm['window']==coord and cm['keys']==plan['keys'],'EXACT_FIRSTBLOCK_COMMIT_SCOPE')
 need(not(EXEC/'runs/109467/READY.json').exists() and not(EXEC/'runs/109467/109467/READY.json').exists(),'NO_YEAR_READY')
 entry,compact,base,core,codec,catalog,checker,runtime_plan_proof=metadata_dependencies();from wire_book import WireBook
 depref=oracle['ordered_dependencies'];deps={tuple(x['key']):x['ordered_close_role_dependencies']for x in json.loads(checked(depref).read_bytes())if tuple(x['key'])in samples};need(set(deps)==set(samples),'EXACT_OLD_ORDERED_SAMPLE_DEPENDENCIES')
 found=set();visit_sample,visitor_ast_sha=original_visit(entry,samples,deps,oracle,checker,found)
 window=codec.Window(codec.table_from_pin(coord,'window',16<<20));need(all(x['security_id']=='SHARADAR:109467'and x['locator'].startswith('B54_REAL:')for x in window.coordinates),'SOURCE_WINDOW_NATIVE_NAMESPACE')
 apps={x['observation_session']:x for x in target['appointments']};seen=set();raw_types=Counter();namespace_fields=Counter();states=Counter();bit_digest=hashlib.sha256()
 def visit(row):
  key=tuple(row[k]for k in codec.KEY);need(key not in seen,'QA_DUPLICATE_KEY');seen.add(key)
  core.validate_rows([row],catalog,{})
  need(row['origin']=='REAL'and row['native_security_id']==NATIVE,'REAL_ORIGINAL_NATIVE')
  if 'source_namespace_id'in row:need(type(row['source_namespace_id'])is int and row['source_namespace_id']==1,'EXPLICIT_ROW_NAMESPACE1');namespace_fields['explicit1']+=1
  else:namespace_fields['not_emitted_by_original_finite_schema']+=1
  app=apps[row['period_id']];need(row['signal_available_at']==app['score_at']and row['qualification_asof_at']==app['qualification_asof_at'],'ORIGINAL_MODELED_OUTPUT_CLOCK')
  need(row['latest_input_available_at']is None or datetime.fromisoformat(row['latest_input_available_at'])<=datetime.fromisoformat(row['signal_available_at']),'ORIGINAL_CAUSAL_CLOCK')
  visit_sample(row)
  payload=codec.raw_payload(row);raw_types[str(payload[0])]+=1;states[row['status']]+=1;bit_digest.update(codec.wire([list(key),row['status'],payload]))
 sys.path.insert(0,str(DAILY));from bounded_reader import Reader
 reader=Reader(compact);keys,counts=reader(codec,cm,folder,WireBook(codec),window,absorb=True,visit=visit)
 catalog_pairs={tuple(x)for x in doc(OLD/'PRESPECIFIED_READY.json')['catalog_components']};expected={(d,'SHARADAR:109467',s,c)for d in plan['dates']for s,c in catalog_pairs}
 need(len(catalog_pairs)==316 and keys==seen==expected and len(keys)==1264 and counts==dict(states)and found==set(samples),'FIRSTBLOCK_FULL_GRID_AND_ORIGINAL_SAMPLE_AXES')
 need(all(not p.exists()for p in (EXEC/'runs/109467/109467').glob('.daily_compact_*')),'SUCCESS_SPOOL_CLEANED')
 for ref in plan['source_pins']:checked(ref)
 output=dict(status='FIRSTBLOCK_FULL_STRUCTURE_AND_ORIGINAL4_PRESPECIFIED_SAMPLES_PASS_NOT_YEAR',native_pid=os.getpid(),producer=phase,commit=result['commit'],structure=dict(keys=len(keys),states=counts,raw_payload_types=dict(raw_types),rawbits_state_digest=bit_digest.hexdigest(),namespace_fields=dict(namespace_fields),namespace_input_source='C94 gate source1 inherited, Window exact; absent original row field not fabricated'),numeric=dict(mode='original_prespecified_sample',checked=len(found),expected=len(samples),keys=sorted(map(list,found)),differences=0,all_keys_independent_arithmetic=False),original_visitor_ast_sha256=visitor_ast_sha,runtime_plan_proof=runtime_plan_proof,reader_admissions=reader.events,year_complete=False,formal_credit=0,factor_computations=0,vendor_csv_reaudit=False)
 save(HERE/'QA_RESULT.json',output);print(json.dumps(output,ensure_ascii=False))
if __name__=='__main__':main()

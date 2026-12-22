"""Run frozen B101 mathematics; extend only input namespace/schema validation."""
from pathlib import Path
import json,ast,sys,copy,hashlib
HERE=Path(__file__).resolve().parent;PIPE=HERE.parents[1]/'本地自动流水线_2026-12-03'
sys.path.insert(0,str(PIPE/'month61_autonomous_v1'))
from controls import B101,read,module,doc,publish

def mixed_metadata(mod,r,bucket,plan):
 original=plan['mixed_lineage']['original_readset'];base_plan=r.json(original['path'],original)
 _,manifest,complete,index,contract=mod.original_metadata(r,bucket,base_plan)
 complete=copy.deepcopy(complete);expected=copy.deepcopy(index)
 overlay_ref=plan['mixed_lineage']['prepared_overlay'];prepared=r.json(overlay_ref['path'],overlay_ref)
 selected,=(x for x in prepared['parts'] if x['native']%64==bucket)
 ref=selected['facts'];native=selected['native'];window=dict(path=ref['path'],part_sha256=ref['sha256'],cache_row_group=0,rows=selected['rows'],day_start=selected['day_start'],day_end=selected['day_end'],hash=selected['hash'])
 assert str(native) not in expected['observations']
 expected['observations'][str(native)]=dict(observations=selected['rows'],windows=[window])
 expected['source_carriers'].update(prepared['source_carriers']);expected['natives_without_observations']=[n for n in expected['natives_without_observations'] if n!=native]
 mixed=r.json(plan['input_index']['path'],plan['input_index']);assert mixed==expected,'INDEPENDENT_MIXED_INDEX_RECONSTRUCTION'
 complete['source_groups'].append(dict(facts=ref,rows=selected['rows']))
 return {},manifest,complete,mixed,contract

def adapt(program,b,bindings):
 source_ref,=(x for x in bindings if x['path'].endswith('/run_bucket00.py'))
 raw=program.get(source_ref['path'],source_ref).decode();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='input_pass');text=ast.get_source_segment(raw,node)
 adapter_raw=(B101/'adapter.py').read_text();fn=next(n for n in ast.parse(adapter_raw).body if isinstance(n,ast.FunctionDef) and n.name=='adapt_input');assignment=next(n for n in fn.body if isinstance(n,ast.Assign) and any(isinstance(t,ast.Name) and t.id=='changes' for t in n.targets));common=ast.literal_eval(assignment.value)
 for old,new in common.items():assert text.count(old)==1,old;text=text.replace(old,new)
 changes={
  'schema,logical_hash=rich_contract(r)':'schema,logical_hash=rich_contract(r)\n    base_schema=schema',
  "raw=r.get(path,cache,'payload');pf=pq.ParquetFile(pa.BufferReader(raw))":"raw=r.get(path,cache,'payload');pf=pq.ParquetFile(pa.BufferReader(raw))\n            namespace=2 if path==OVERLAY_FILE else 1\n            carrier_group=0 if namespace==2 else i\n            schema=OVERLAY_SCHEMA if namespace==2 else base_schema",
  "bounds=idx['source_carriers'][f'1:{i}']":"bounds=idx['source_carriers'][f'{namespace}:{carrier_group}']",
  'np.all(ns==1) and np.all(cache_rg==i)':'np.all(ns==namespace) and np.all(cache_rg==carrier_group)',
  "frame['ordinary_observation_ready'].null_count==len(frame)":"(frame['ordinary_observation_ready'].null_count==len(frame) if namespace==1 else frame['ordinary_observation_ready'].to_pylist()==[True]*len(frame))",
  "carrier=set(map(int,cache_ord[:count]))":"carrier={(namespace,int(v)) for v in cache_ord[:count]}",
 }
 for old,new in changes.items():assert text.count(old)==1,old;text=text.replace(old,new)
 marker="validator['validate_domain'](frame,qual)";assert text.count(marker)==1
 text=text.replace(marker,"""if namespace==2:
                    need(n==OVERLAY_NATIVE and all(day>=OVERLAY_START for day in raw_date) and set(frame['ticker'].to_pylist())=={OVERLAY_TICKER},'INDEPENDENT_ORDINARY_OVERLAY_SEPARATION_AND_TICKER')
                """+marker)
 marker="validator['validate_domain'](frame,qual)";assert text.count(marker)==1
 text=text.replace(marker,"""if namespace==2:
                    from types import FunctionType
                    check=validator['validate_domain'];masks=check.__globals__['MASKS']
                    need(set(masks)-{'open'}=={'high','low','close','closeadj','closeunadj','volume'} and 'open' not in oracle.KEEP,'EXACT_SIX_MONTHLY_FIELDS_NO_OPEN')
                    FunctionType(check.__code__,check.__globals__|{'MASKS':{k:v for k,v in masks.items() if k!='open'}})(frame,qual)
                else:validator['validate_domain'](frame,qual)""")
 text=text.replace('full_schema_fields=37,',"full_schema_fields_by_namespace={'1':37,'2':34},")
 exec(compile(text,source_ref['path']+':mixed_input_validation_only','exec'),vars(b))

def main():
 bucket=int(sys.argv[1]);mode=sys.argv[2];assert bucket in [27,30] and mode in ['input','expected','readback']
 own=HERE/'numerical_v2'/f'bucket_{bucket:02d}';release_path=own/'execution_scope.json';release,ref=doc(release_path)
 program=module('_exact_mixed_b101',B101/'adapter.py',release['adapter']);source=(B101/'adapter.py').read_text();fn=next(n for n in ast.parse(source).body if isinstance(n,ast.FunctionDef) and n.name=='phase_run');text=ast.get_source_segment(source,fn)
 changes={
  'release_path.parent==CTL':'release_path==OWN_PLAN',
  "'RELEASED_A97_INDEPENDENT_EXPECTATION_SCOPE'":"'EXACT_MIXED_ORACLE_INPUT_EXPECTED_READBACK_ONLY'",
  'own.parent.is_relative_to(HERE) and own.parent.parent==HERE':'own==OWN_HOME',
  "scope['source_readset']==inv[bucket]['readset']":"scope['original_readset']==inv[bucket]['readset']",
  "all((bucket,int(y)) not in OVERLAY for y in scope['years'])":"set(scope['years'])=={'2024','2025'} and release['prepared_overlay']==scope['prepared_overlay']",
  'r0,m,complete,index,contract=mod.original_metadata(r,bucket,plan)':'r0,m,complete,index,contract=MIXED_METADATA(mod,r,bucket,plan)',
 }
 for old,new in changes.items():assert text.count(old)==1,old;text=text.replace(old,new)
 prepared=json.loads(Path(release['prepared_overlay']['path']).read_bytes());part,=(x for x in prepared['parts'] if x['native']%64==bucket)
 audit=json.loads((HERE/'CANDIDATE_INPUT_READBACK.json').read_bytes());mapping=json.loads(Path(audit['conversion']['path']).read_bytes())['carrier_namespace']['2']['mappings'][str(part['native'])]
 # Recover the pinned base projection schema without using production factor code.
 domain=module('_mixed_b101_input_schema',HERE.parents[1]/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/A_MONTH61校准输入物化_v68/projection_domain.py',audit['validator'])
 original_bootstrap=program.bootstrap
 def bootstrap(root,bucket):
  result=original_bootstrap(root,bucket);b=result[2]
  b.OVERLAY_FILE=Path(part['facts']['path']);b.OVERLAY_SCHEMA=domain.SCHEMA;b.OVERLAY_NATIVE=part['native'];b.OVERLAY_START=program.datetime.fromisoformat(mapping['ordinary_observation_start']).date();b.OVERLAY_TICKER=mapping['source_ticker']
  oracle=result[4];bindings=result[5];path=Path(oracle.__file__);ref,=(r for r in bindings if r['path']==str(path));raw=program.get(path,ref).decode()
  fn=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='compute');body=ast.get_source_segment(raw,fn)
  old="row['source_namespace_id']==1";assert body.count(old)==1
  body=body.replace(old,"row['source_namespace_id']==(2 if n in {641563,641950} else 1)")
  assert body.count('63*MIB')==2;body=body.replace('63*MIB','B92_OUTPUT_LIMIT')
  exec(compile(body,str(path)+':explicit_two_overlay_namespace_guard_only','exec'),vars(oracle))
  return result
 program.bootstrap=bootstrap
 program.adapt_input=lambda b,bindings:adapt(program,b,bindings)
 vars(program).update(OWN_PLAN=release_path,OWN_HOME=own,MIXED_METADATA=mixed_metadata)
 exec(compile(text,str(B101/'adapter.py')+':exact_mixed_ownership_binding','exec'),vars(program))
 program.phase_run(mode,bucket,release_path,ref['sha256'])
if __name__=='__main__':main()

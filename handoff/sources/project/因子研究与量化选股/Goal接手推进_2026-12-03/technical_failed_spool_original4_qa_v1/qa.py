"""Original four-sample QA of one completed failed-producer spool; no producer success claim."""
from pathlib import Path
from collections import Counter
from datetime import datetime
import gzip,json,hashlib,importlib.util,os,sys
H=Path(__file__).resolve().parent;G=H.parent;E=G/'technical_27_2024_firstblock_execution_v2';OLD=G/'technical_ns2_production_candidate_v3/scopes/bucket_27/2024/ns1';TASK='tech265.27.2024.109467.dailycompact.firstblock';QA_TASK='failed.spool.109467.2024.12.31.original4';PY=G.parent.parent/'.venv-qlib/bin/python'
def need(ok,label):
 if not ok:raise ValueError(label)
def pin(path):
 path=Path(path).resolve();h=hashlib.sha256();n=0
 with path.open('rb')as f:
  for b in iter(lambda:f.read(1<<20),b''):n+=len(b);h.update(b)
 return dict(path=str(path),bytes=n,sha256=h.hexdigest())
def checked(ref):need(pin(ref['path'])==ref,'PIN_DRIFT');return Path(ref['path'])
def doc(path):return json.loads(Path(path).read_bytes())
def load(path,name):
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m

def main():
 need(sys.argv[1:]==['check'],'QA_ONLY');plan=doc(H/'PLAN.json')
 for ref in plan['pins']+doc(H/'CODE_RELEASE.json')['pins']:checked(ref)
 launch=doc(H/'native'/QA_TASK/'check.launch.json');need(launch['pid']==os.getpid()and launch['rss_cap']==1<<30 and launch['argv']==[str(PY),'-B','-u',str(H/'qa.py'),'check'],'EXACT_NATIVE_QA_PID_ARGV_CAP')
 source=doc(checked(plan['root_spool_integrity']));spool=checked(source['source']);need(source['gzip_crc_and_footer_read_to_eof']is True and source['line_count']==316 and source['final_newline']is True,'ROOT_ORIGINAL_CLOSED_ONE_DAY_SOURCE')
 compute_launch=doc(E/'native'/TASK/'compute.launch.json');compute_exit=doc(E/'native'/TASK/'compute.exit.json')
 need(compute_exit['source']=='OWN_SUBPROCESS_WAIT'and compute_exit['native_exit']==-15 and compute_exit['reason']=='RESOURCE_OR_TIME_LIMIT'and compute_exit['pid']==compute_launch['pid']==30438 and compute_exit['identity']==compute_launch['identity'],'ORIGINAL_PRODUCER_FAILURE_PRESERVED_NOT_SUCCESS')
 need(not list((E/'runs/109467/109467').glob('block_*/COMMIT.json')),'SOURCE_STILL_ZERO_COMMIT')
 reuse=doc(E/'INPUT_REUSE_ACCEPTANCE.json');gate=doc(E/'native'/TASK/'gate.exit.json');gl=doc(E/'native'/TASK/'gate.launch.json')
 need(gate['source']=='OWN_SUBPROCESS_WAIT'and gate['native_exit']==0 and gate['reason']is None and gate['pid']==gl['pid']==reuse['native_pid']and gate['identity']==gl['identity']and gl['argv']==[str(PY),'-B','-u',str(E/'recover.py'),'gate',TASK],'ORIGINAL_C94_GATE_NATIVE0_ONLY')
 for ref in reuse['destination_members']:checked(ref)
 original=load(G/'technical_27_2024_firstblock_qa_v1/qa.py','_original_four_sample_qa_failed_spool')
 # Static and metadata helpers only. Never original.producer_chain/main.
 old_plan,target,oracle,samples=original.static();need(len(samples)==4 and all(k[0]=='2024-12-31'for k in samples),'ORIGINAL4_PRESPECIFIED_ONE_DAY_NO_NEW_SELECTION')
 entry,compact,base,core,codec,catalog,checker,dependencies=original.metadata_dependencies()
 req=doc(checked(reuse['request']));binding=doc(E/'runs/109467/SCOPE.json');need(binding==reuse['original_binding']and req['target_sha256']==binding['schedule']and req['chunk_days']==4,'ORIGINAL_REQUEST_C94_BINDING')
 checkpoint=base.module(catalog['upstream_code']['checkpoint'],'_failed_spool_original_c94_reader');values,manifest=checkpoint.load(E/'runs/109467/109467/source_frame',binding|dict(native=109467,end=target['targets']['109467'][-1]))
 need(set(values)=={109467}and len(values[109467])==6794 and all(r['native_security_id']==109467 and r['source_namespace_id']==1 and r['published_at']is r['available_at']is None for r in values[109467]),'EXACT_C94_NATIVE6794_NAMESPACE1_ACTUAL_NULL');del values
 coord=pin(E/'runs/109467/109467/coordinate_window.parquet');window=codec.Window(codec.table_from_pin(coord,'window',16<<20));need(len(window.coordinates)==47558 and all(r['security_id']=='SHARADAR:109467'and r['locator'].startswith('B54_REAL:')for r in window.coordinates),'EXACT_ORIGINAL_NAMESPACE_WINDOW')
 depref=oracle['ordered_dependencies'];deps={tuple(x['key']):x['ordered_close_role_dependencies']for x in json.loads(checked(depref).read_bytes())if tuple(x['key'])in samples};need(set(deps)==set(samples),'ORIGINAL_ORDERED4_DEPENDENCIES')
 found=set();visitor,visitor_ast=original.original_visit(entry,samples,deps,oracle,checker,found)
 app=next(a for a in target['appointments']if a['observation_session']=='2024-12-31');catalog_pairs={tuple(x)for x in doc(OLD/'PRESPECIFIED_READY.json')['catalog_components']};expected={('2024-12-31','SHARADAR:109467',s,c)for s,c in catalog_pairs};need(len(expected)==316,'ORIGINAL_COMPONENT316_AXIS')
 seen=set();states=Counter();raw_types=Counter();namespaces=Counter();canonical=hashlib.sha256();bits=hashlib.sha256();wire_bytes=0;previous=None
 with gzip.open(spool,'rb')as stream:
  for line in stream:
   need(line.endswith(b'\n'),'COMPLETE_CANONICAL_ROW');row=json.loads(line);need(codec.fiscal.line(row)==line,'CANONICAL_JSON_TYPES_FIELDS_FLOAT_RAWBITS');key=tuple(row[k]for k in codec.KEY)
   need(key in expected and key not in seen and(previous is None or previous<key),'EXACT_DAY_ORDER_UNIQUE_KEYS');seen.add(key);previous=key
   core.validate_rows([row],catalog,{});need(row['origin']=='REAL'and row['native_security_id']==109467,'REAL_ORIGINAL_NATIVE')
   if 'source_namespace_id'in row:need(type(row['source_namespace_id'])is int and row['source_namespace_id']==1,'EXPLICIT_NAMESPACE1');namespaces['explicit1']+=1
   else:namespaces['not_emitted_by_original_finite_schema']+=1
   need(row['signal_available_at']==app['score_at']and row['qualification_asof_at']==app['qualification_asof_at'],'ORIGINAL_MODELED_OUTPUT_CLOCK')
   need(row['latest_input_available_at']is None or datetime.fromisoformat(row['latest_input_available_at'])<=datetime.fromisoformat(row['signal_available_at']),'ORIGINAL_CAUSAL_CLOCK')
   # Check every dependency locator through the original Window's exact native mapping.
   atoms=row.get('dependency_locators')
   if atoms is not None:need(type(atoms)is list and all(('SHARADAR:109467',x)in window.ids for x in atoms),'EXACT_WINDOW_LOCATOR_MEMBERSHIP')
   visitor(row);payload=codec.raw_payload(row);raw_types[str(payload[0])]+=1;states[row['status']]+=1;canonical.update(line);wire_bytes+=len(line);bits.update(codec.wire([list(key),row['status'],payload]))
 need(seen==expected and len(seen)==source['line_count']==316 and wire_bytes==source['uncompressed_bytes']and canonical.hexdigest()==source['uncompressed_sha256']and found==set(samples),'FULL_CRC_WIRE316_AND_ORIGINAL4_SAMPLE_CLOSURE');checked(source['source'])
 for ref in plan['pins']:checked(ref)
 result=dict(status='FAILED_PRODUCER_COMPLETE_ONE_DAY_FULL316_AND_ORIGINAL4_SAMPLES_PASS_NOT_PRODUCER0_4DAY_OR_YEAR',native_pid=os.getpid(),source_spool=source['source'],source_root_integrity=plan['root_spool_integrity'],original_failed_compute=pin(E/'native'/TASK/'compute.exit.json'),original_producer_native_exit=-15,producer_success_claimed=False,source_commits=0,structure=dict(day='2024-12-31',keys=len(seen),states=dict(states),raw_payload_types=dict(raw_types),rawbits_state_digest=bits.hexdigest(),canonical=canonical.hexdigest(),wire_bytes=wire_bytes,namespace_fields=dict(namespaces)),numeric=dict(checked=len(found),expected=4,keys=sorted(map(list,found)),differences=0,mode='original_prespecified_sample',all_keys_independent_arithmetic=False),original_visitor_ast_sha256=visitor_ast,runtime_plan_proof=dependencies,original_tolerance=oracle['tolerance'],source_gate=pin(E/'native'/TASK/'gate.exit.json'),source_c94_6794_verified=True,source_window=coord,factor_computations=0,original_producer0=False,complete4day=False,year_complete=False,formal_credit=0)
 with(H/'QA_RESULT.json').open('x')as f:json.dump(result,f,indent=2)
 print(json.dumps(dict(status=result['status'],keys=316,samples=len(found),states=dict(states),differences=0,factor_computations=0)))
if __name__=='__main__':main()

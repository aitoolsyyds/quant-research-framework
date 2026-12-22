"""Prepared two-block candidate; actual compute/check only after ROOT review."""
from pathlib import Path
from collections import Counter
import json,os,sys
import integration
T=integration.tx;HERE=integration.HERE;G=HERE.parent;PIPE=integration.PIPE

def doc(p):return json.loads(Path(p).read_bytes())
def save(p,x):
 with Path(p).open('x')as f:json.dump(x,f,ensure_ascii=False,indent=2);f.write('\n')
 return T.pin(p)
def metadata():
 p=doc(HERE/'PLAN.json')
 for r in p['pins']+doc(HERE/'CODE_RELEASE.json')['pins']:T.checked(r)
 assert not(Path(p['owner'])/'production_output').exists(),'OLD_SCOPE_OUTPUT_EXISTS'
 for parent in [G/'cross26_2011_segmented_controller_candidate_v1/native',G/'cross26_2011_remaining_queue_v1/native']:assert not(parent/'cross26.04.2011/compute.launch.json').exists(),'ORIGINAL_SCOPE_ALREADY_ATTEMPTED'
 assert not any((G/'cross26_2011_bucket04_segments_v1').glob('segments/*/COMPLETED.json')),'ORIGINAL_SEGMENTS_ALREADY_ACCEPTED'
 for r in p['seed_pins']:T.checked(r)
 return p

def compute():
 p=metadata();sys.path.insert(0,str(PIPE/'other39_cross26'));producer=integration.load(PIPE/'other39_cross26/run.py','_original_037_cache_segment_producer');r=doc(p['request']['path']);assert r['caps']['output_bytes']==256<<20 and r['caps']['rss_bytes']==1<<30 and r['caps']['threads']==2 and r['endpoint_block']==8
 code,extra,proof=integration.compiled_segment(p);assert proof==doc(HERE/'AST_PROOF.json');events=integration.Events(HERE/'CACHE_EVENTS.jsonl');ns=vars(producer)|extra|dict(CAPS=producer.CAPS|dict(output_bytes=256<<20),INSTALL_037=integration.hook(p,events));exec(code,ns);result=ns['compute'](r,p['request'],Path(p['capsule']['path']).parent,HERE/'production_output');ready=doc(result['path']);assert ready['offsets']==p['offsets']and ready['keys']==p['expected_keys']
 records=[json.loads(x)for x in(HERE/'CACHE_EVENTS.jsonl').read_text().splitlines()];seed=[x for x in records if x['period']=='2011-01-03'];assert len(seed)==2 and all(x['kind']=='COLD_FULL_MISS_REPLAY'and x['readonly_seed']for x in seed),'ADOPTED_JAN3_MUST_NOT_RECOMPUTE'
 total=sum(x['bytes']for x in ready['files'])+sum(x.stat().st_size for x in(HERE/'private_node_cache').glob('*.json'))+(HERE/'CACHE_EVENTS.jsonl').stat().st_size;assert total<256<<20,'PAIR_PLUS_NEW_CACHE_OUTPUT_CAP'
 return save(HERE/'COMPUTE_METHOD.json',dict(status='037_ONLY_CACHE_SEGMENT_COMPUTED_PENDING_ORIGINAL_CHECK',pid=os.getpid(),ready=result,source_hook_proof=T.pin(HERE/'AST_PROOF.json'),private_code_release=T.pin(HERE/'CODE_RELEASE.json'),seed_provenance=p['seed_adoption'],cache_events=T.pin(HERE/'CACHE_EVENTS.jsonl'),private_cache=[T.pin(x)for x in sorted((HERE/'private_node_cache').glob('*.json'))],combined_bytes=total,other25_original_path=True,full_year_pass=False,formal_credit=0))

def check():
 p=metadata();e=doc(HERE/'native'/p['task']/'compute.exit.json');l=doc(HERE/'native'/p['task']/'compute.launch.json');method=doc(HERE/'COMPUTE_METHOD.json');ready=doc(T.checked(method['ready']));assert e['source']=='OWN_SUBPROCESS_WAIT'and e['native_exit']==0 and e['reason']is None and e['pid']==l['pid']==ready['native_pid']==method['pid']and e['identity']==l['identity'];assert l['argv']==[str(G.parent.parent/'.venv-qlib/bin/python'),'-B','-u',str(HERE/'recover.py'),'compute',p['task']]
 for r in ready['files']+method['private_cache']+[method['cache_events'],method['source_hook_proof'],method['private_code_release']]:T.checked(r)
 sys.path.insert(0,str(PIPE/'other39_cross26'));original=integration.load(PIPE/'other39_cross26/check.py','_original037_partial_stream_check');sys.path.insert(0,str(G/'cross26_check_stream_v3'));from check_entry import source_function;from stream_trace import stream_trace
 adapter=integration.load(integration.V6/'adapter.py','_original_v6_037_partial_checker');code,extra=adapter.partial_checker(source_function((PIPE/'other39_cross26/check.py').read_text()),p['selected_days']);out=HERE/'production_output';v=dict(path=str(out/'RESULT_READY.json'),bytes=-1,sha256='VIRTUAL_EXPLICIT_PARTIAL_SEGMENT_METADATA_NOT_FILE');oldpin=original.pin;olddoc=original.doc;ns=vars(original)|extra|dict(pin=lambda x:v if x==out/'RESULT_READY.json'else oldpin(x),doc=lambda x:ready if x==v else olddoc(x),STREAM_TRACE=lambda ref,cap:stream_trace(ref,cap,original.read));exec(code,ns);receipt=ns['compare'](p['request'],p['gold'],out,HERE/'PARTIAL_CHECK.json');actual=doc(receipt['path']);assert actual['complete']is False and actual['full_keys']==p['expected_keys']and actual['independent_samples']==len(p['sample_keys'])and actual['differences']==0
 return save(HERE/'CHECK_METHOD.json',dict(status='CANDIDATE037_CACHE_ORIGINAL_PARTIAL_ASSERTIONS_PASSED_WAIT_ROOT',pid=os.getpid(),compute_exit=T.pin(HERE/'native'/p['task']/'compute.exit.json'),compute_launch=T.pin(HERE/'native'/p['task']/'compute.launch.json'),compute_method=T.pin(HERE/'COMPUTE_METHOD.json'),partial_check=receipt,private_code_release=T.pin(HERE/'CODE_RELEASE.json'),scope=doc(p['request']['path'])['scope'],offsets=p['offsets'],keys=p['expected_keys'],independent_samples=len(p['sample_keys']),finite_arithmetic_cases=0,full_year_pass=False,formal_credit=0,not_original_v6_program_receipt=True))

def main():
 assert len(sys.argv)==3;kind,task=sys.argv[1:];p=metadata();assert task==p['task']and kind in['tests','tests_v2','compute','check']
 if kind in['tests','tests_v2']:
  tests=integration.load(HERE/'tests.py','_037_cache_fixture');result=tests.main();save(HERE/'TEST_RESULT.json',result)
 else:print(json.dumps(globals()[kind](),ensure_ascii=False))
if __name__=='__main__':main()

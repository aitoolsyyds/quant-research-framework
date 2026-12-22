"""2012 only: frozen native groups plus one independently adopted orphan artifact, no fake compute0."""
from pathlib import Path
from types import FunctionType
import ast,hashlib,importlib.util,json,sys
H=Path(__file__).resolve().parent;G=H.parent;V=G/'cross26_block_continuation_candidate_v6';PIPE=H.parents[1]/'本地自动流水线_2026-12-03';CONT=G/'cross26_2012_artifact_continuation_v1';SID='080_088';TASK='cross26.00.2012';NATIVE_TASK=TASK+'.mixed_full_collection_v1'
def pin(p):
 p=Path(p);b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def checked(r):assert pin(r['path'])==r,'PIN_DRIFT';return Path(r['path'])
def doc(r):return json.loads(checked(r).read_bytes())
def save(p,j):
 with Path(p).open('x')as f:json.dump(j,f,indent=2);f.write('\n')
 return pin(p)
def load(p,name):
 if name in sys.modules:assert Path(sys.modules[name].__file__)==Path(p);return sys.modules[name]
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m

def services():
 expected={name:V/(name+'.py')for name in ['adapter','pair_validation','receipts','runtime_binding','execution']};expected|={'check':PIPE/'other39_cross26/check.py','common':PIPE/'other39_cross26/common.py','check_entry':G/'cross26_check_stream_v3/check_entry.py','stream_trace':G/'cross26_check_stream_v3/stream_trace.py'}
 for name,p in expected.items():
  if name in sys.modules:assert Path(getattr(sys.modules[name],'__file__','')).resolve()==p,'ORIGINAL_IMPORT_POLLUTION:'+name
 B=load(G/'cross26_2012_runner_candidate_v1/runner.py','_mixed2012_original_runner');A=load(CONT/'run.py','_mixed2012_original_artifact_continuation');E=load(V/'execution.py','_mixed2012_original_full_execution')
 return B,A,E

def preflight():
 p=doc(pin(H/'PLAN.json'))
 for r in p['pins']+doc(pin(H/'CODE_RELEASE.json'))['pins']:checked(r)
 B,A,E=services();selection,q,job,d=A.admission();assert q['scope']==TASK and q['keys']==279162 and q['sample_count']==312 and len(q['jobs'])==16 and q['full_offsets']==list(range(0,250,8))
 assert pin(CONT/'ORPHAN_ARTIFACT_PROOF.json')==p['orphan_proof']and pin(CONT/'ORPHAN_ARTIFACT_COMPLETED.json')==p['orphan_completed']
 return p,B,A,E,q

def marker(job):return CONT/'ORPHAN_ARTIFACT_COMPLETED.json'if job['id']==SID else Path(job['directory'])/'COMPLETED.json'
def envelope(job):
 path=marker(job);r=doc(pin(path));category='ORPHAN_ARTIFACT_EXIT_UNKNOWN'if job['id']==SID else'NEW_NATIVE_COMPUTE_CHECK0'
 assert r['status']==('ARTIFACT_INDEPENDENT_CHECK0_ADOPTED_ORIGINAL_EXIT_UNKNOWN'if job['id']==SID else'SEGMENT_NATIVE_AND_ORIGINAL_PARTIAL_CHECK_PASSED_NOT_FULL_SCOPE')
 return dict(job_id=job['id'],category=category,completion=pin(path),record=r['validated_group'])

def native_admitter(E):
 source=(V/'execution.py').read_text();node=next(n for n in ast.parse(source).body if isinstance(n,ast.FunctionDef)and n.name=='collect');text=ast.get_source_segment(source,node);start=text.index("  proof=doc(item['proof'])");end=text.index("  seen.extend(proof['offsets'])",start);body=text[start:end];fn='def native_group(plan,item,r,total):\n'+'\n'.join(line[1:]for line in body.rstrip().splitlines())+'\n return proof\n';ns=dict(vars(E));exec(compile(fn,str(V/'execution.py')+':original_native_admission_only','exec'),ns);return ns['native_group'],body

def admit(plan,entry):
 B,A,E=services();q=doc(pin(G/'cross26_2012_bucket00_segments_v2/QUEUE.json'));job=next(j for j in q['jobs']if j['id']==entry['job_id']);assert entry==envelope(job),'ACTUAL_COMPLETION_ENVELOPE_DRIFT';item=entry['record'];sp=doc(job['plan']);r=doc(plan['request']);proof=doc(item['proof'])
 if job['id']==SID:
  assert entry['category']=='ORPHAN_ARTIFACT_EXIT_UNKNOWN'and Path(entry['completion']['path'])==CONT/'ORPHAN_ARTIFACT_COMPLETED.json'and not(Path(job['directory'])/'COMPLETED.json').exists(),'ORPHAN_MARKER_ONLY_NEW_RECOVERY_DIRECTORY'
  _,actual_q,actual_job,d=A.admission();assert actual_q==q and actual_job==job and proof==doc(pin(CONT/'ORPHAN_ARTIFACT_PROOF.json'))
  assert proof['kind']=='ROOT_ADOPTED_ORPHAN_ARTIFACT_ORIGINAL_EXIT_UNKNOWN'and proof['original_compute_exit']is None and proof['scope']==TASK and proof['offsets']==job['offsets']and proof['keys']==job['expected_keys']and proof['request']==plan['request']and proof['gold']==plan['gold']and proof['full_output_endpoints']==250
  report=doc(proof['partial_check']);assert report['independent_samples']==job['sample_count']and report['differences']==0 and proof['pairs']==d['files']
 else:
  assert entry['category']=='NEW_NATIVE_COMPUTE_CHECK0';assert B.validated_job(q,job,item)==proof
  normal,_=native_admitter(E);assert normal(plan,item,r,250)==proof and proof['kind']=='NEW_NATIVE_SEGMENT'
 assert proof['offsets']==job['offsets']and proof['keys']==job['expected_keys']
 for ref in proof['pairs']:checked(ref)
 return proof

def build_plan():
 p,B,A,E,q=preflight();missing=[j['id']for j in q['jobs']if not marker(j).exists()]
 if missing:return dict(status='WAITING_ALL16_CLOSED_GROUPS',missing=missing,full_check_started=False)
 if not(CONT/'TERMINAL.json').exists():return dict(status='WAIT_CONTINUATION_TERMINAL',full_check_started=False)
 started=doc(pin(CONT/'STARTED.json'));sys.path.insert(0,str(PIPE/'scheduler_v2'));process=load(PIPE/'scheduler_v2/processes.py','_mixed2012_original_processes');
 actual=process.process_identity(started['pid'])
 if actual is not None and list(actual)==started['identity']:return dict(status='WAIT_CONTINUATION_OWNER_GONE',full_check_started=False)
 entries=[envelope(j)for j in q['jobs']];first=doc(q['jobs'][0]['plan']);plan={k:first[k]for k in ['scope','request','gold','shared_manifest','original_input_closure','producer','checker','rss_bytes','threads','output_bytes','source_pins']};plan.update(validated_groups=entries,expected_keys=q['keys'],expected_sample_count=312,full_offsets=q['full_offsets'],single_native_compute_success_claimed=False)
 proofs=[admit(plan,item)for item in entries];verify_union(proofs,q)
 terminal=doc(pin(CONT/'TERMINAL.json'));assert terminal['scope']==TASK and terminal['validated_groups']==[entry['record']for entry in entries]
 return dict(status='COMPLETE16_MIXED_SOURCE_METADATA_READY_NOT_FULLCHECK',plan=plan,continuation_terminal=pin(CONT/'TERMINAL.json'),continuation_started=pin(CONT/'STARTED.json'))

def collector_source():
 _,_,E=services();source=(V/'execution.py').read_text();node=next(n for n in ast.parse(source).body if isinstance(n,ast.FunctionDef)and n.name=='collect');original=ast.get_source_segment(source,node);_,block=native_admitter(E);changed=original.replace(block,'  proof=ADMIT_GROUP(plan,item)\n');assert original.count(block)==1 and ast.dump(ast.parse(changed.replace('  proof=ADMIT_GROUP(plan,item)\n',block)),include_attributes=False)==ast.dump(ast.parse(original),include_attributes=False),'ONLY_GROUP_PROVENANCE_ADMISSION_CHANGED'
 return changed,E

def collector():
 changed,E=collector_source();ns=dict(vars(E),ADMIT_GROUP=admit);exec(compile(changed,str(V/'execution.py')+':only_mixed_group_admission','exec'),ns);return ns['collect']

def verify_union(proofs,q):
 seen=[offset for proof in proofs for offset in proof['offsets']];assert len(proofs)==len(q['jobs'])==16 and sorted(seen)==q['full_offsets']and len(seen)==len(set(seen))and sum(proof['keys']for proof in proofs)==q['keys']==279162 and sum(j['sample_count']for j in q['jobs'])==312,'EXACT_DISJOINT_FULL_SCOPE_KEY_SAMPLE_UNION'
 return True

def source_owner_state():
 plan=doc(pin(H/'PLAN.json'));started=json.loads((CONT/'STARTED.json').read_bytes());assert started==plan['continuation_started_document'],'CONTINUATION_OWNER_BINDING_DRIFT'
 sys.path.insert(0,str(PIPE/'scheduler_v2'));proc=load(PIPE/'scheduler_v2/processes.py','_mixed2012_original_processes');actual=proc.process_identity(started['pid']);return dict(pid=started['pid'],expected_identity=started['identity'],actual_identity=actual,exact_live=actual is not None and list(actual)==started['identity'],original_owner_gone=actual is None or list(actual)!=started['identity'])

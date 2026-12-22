"""Small exact scope index, streaming master verification and original frozen guard."""
from pathlib import Path
import importlib.util,json,hashlib
H=Path(__file__).resolve().parent;G=H.parent;V2=G/'technical_recursive77_remaining_queue_v2';V1=G/'technical_recursive77_remaining_queue_v1'
def load(p,n):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);__import__('sys').modules[n]=m;s.loader.exec_module(m);return m
module=load
A=load(V2/'api.py','_original_v2_frozen_stat_guard');B=A.BASE
pin,checked,doc,save=A.pin,A.checked,A.doc,A.save

def canonical(value):return hashlib.sha256(json.dumps(value,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode()).hexdigest()
def index():return doc(H/'SCOPE_INDEX.json')
def inspection():return doc(H/'CANONICAL_INSPECTION.json')
def control(require_root=True):
 for ref in doc(H/'RELEASE.json')['pins']:checked(ref)
 idx=index();checked(idx['source_master']) # streaming O.pin, never json.loads(full master)
 if require_root:
  r=doc(H/'ROOT_RECOVERY_ADOPTION.json');assert r['status']=='ROOT_69_SOURCE_ARTIFACTS_AND_EXACT_SCOPE_INDEX_ADOPTED'and r['scope_index']==pin(H/'SCOPE_INDEX.json')and r['source_master']==idx['source_master']and r['inspection']==pin(H/'CANONICAL_INSPECTION.json')and r['original_failed_exit']==-15,'EXACT_ROOT_ARTIFACT_AND_FULL_MEMBERSHIP_ADOPTION'
 return idx

def scope(scope_dir,require_root=True):
 idx=control(require_root);ref=doc(Path(scope_dir)/'PLAN_REF.json');row=next(r for r in idx['scopes']if r['id']==Path(scope_dir).name);assert ref==row['source_scope_plan'];p=doc(checked(ref));assert canonical(p)==row['full_record_canonical_sha256']and p['id']==row['id']and p['days']==row['days']and p['keys']==row['keys']and p['original_gold_keys']==row['samples'];return p,row

def budget(p):
 idx=index();payloads=[]
 for ref in idx['adopted_payloads']:checked(ref);payloads.append((Path(ref['path']),ref['bytes'],ref['sha256']))
 roots=(H,V2,V1,B.FINITE,B.OLD,G/'technical_block248_composite_assembly_v1',G/'technical_recursive_20240102_preparation_v1',G/'technical_finite_remaining_queue_v1',G/'technical_finite188_20240103_candidate_v1',G/'technical_finite_date_queue_v1',G/'technical_finite_first8_preparation_v1')
 ref=idx['source_master'];return A.BudgetMetadata(p['id'],(ref['path'],ref['bytes'],ref['sha256']),roots,tuple(payloads),256<<20,int(p['disk_reserve']))
def annual_guard(p):return A.stat_budget(budget(p))
def preflight(scope_dir,require_root=True):
 p,row=scope(scope_dir,require_root)
 for ref in p['source_pins']:checked(ref)
 assert len(p['sources'])==77 and 1<=len(p['days'])<=4 and p['keys']==107*len(p['days']);annual_guard(p);return p

def selection(kind,p):
 control(True);r=doc(H/'ROOT_SELECTION.json');assert r['status']=='ROOT_RECURSIVE77_RECOVERY_SELECTED'and r['release']==pin(H/'RELEASE.json')and r['scope_index']==pin(H/'SCOPE_INDEX.json')and kind in r['phases']and p['id']in r['allowed_blocks']

def bound(scope_dir,require_root=True):
 p,row=scope(scope_dir,require_root);snap=budget(p);source=Path(row['source_scope_plan']['path']).parent;ns,proof=B.bound(source);ns.update(H=Path(scope_dir),TASK=p['task'],selection=selection,guard=A.frozen_guard(snap))
 # All source metadata/spool hashes verified before numeric public.session.
 rec=inspection()
 for group in rec['groups']:checked(group['ready']);checked(group['spool'])
 from source_reuse import bind as bind_reuse,sink_class
 original_load=ns['load'];sink=load(G/'technical_recursive_source_sink_candidate_v1/sink.py','_original_recovery_sink');adapter=load(G/'technical_recursive_source_sink_candidate_v1/adapter.py','_original_recovery_adapter');new_sink=sink_class(sink.SourceSink,rec)
 from types import SimpleNamespace
 def loader(path,name):
  if Path(path)==G/'technical_recursive_source_sink_candidate_v1/sink.py':return SimpleNamespace(SourceSink=new_sink)
  if Path(path)==G/'technical_recursive_source_sink_candidate_v1/adapter.py':return SimpleNamespace(bind=lambda original,sink,observe:bind_reuse(adapter,original,sink,observe,rec))
  return original_load(path,name)
 ns['load']=loader;proof['recovery']=dict(source_index_exact=True,master_stream_hash=True,inherited_sources=69,old_native_exit=-15,master_JSON_loaded=False,public_readlist_unchanged=True);return ns,proof

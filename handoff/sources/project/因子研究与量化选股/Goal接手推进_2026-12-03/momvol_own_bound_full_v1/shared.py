"""Reuse existing source interfaces, MomRev native proof, bounded JSON readers."""
from pathlib import Path
import importlib.util,sys,json,hashlib,gzip
H=Path(__file__).resolve().parent;G=H.parent;V=G/'momvol_own_filter_v2';FIRST=G/'momvol_own_filter_execution_v2'
def load(n,p):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
M=load('_momvol_existing_native_helper',G/'momrev_own_null_queue_v1/evidence.py');native=M.native
sys.path.insert(0,str(FIRST));W=load('_momvol_existing_bounded12_io',FIRST/'work.py');sys.path.remove(str(FIRST))
pin,doc,checked,save,rows,write,need=W.pin,W.doc,W.checked,W.save,W.rows,W.write,W.need
sys.path.insert(0,str(V));import interface
PV='PROJECT_NASDAQ_2010_2025_MOMVOL_OWN_OBS24_BOUND_FILTER_v1';CV='REAL_MOMVOL_FULL_OWN_BOUND_CANDIDATE_V1'
def verify():
 for r in doc(H/'RELEASE.json')['pins']:checked(r)
 return doc(H/'PLAN.json')
def task(b,i=None):return f'momvol.own.bound.b{b:02d}.'+('prepare'if i is None else f'batch{i:02d}')
def canonical(f,r,b):
 out=W.canonical(f,r,b);out.update(snapshot_id=f['input_bundle']['sha256'],input_project_version=r['project_version'],project_version=PV,input_context_version=r['gate_protocol'],context_version=CV,historical_scope_version='HISTORICAL_NASDAQ_2010_2025_192MONTH_64BUCKET_MOMVOL_OWN_BOUND_V1',raw_kind='float64')
 return out

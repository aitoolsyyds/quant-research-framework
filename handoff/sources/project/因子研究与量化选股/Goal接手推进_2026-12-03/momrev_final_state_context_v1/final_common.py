"""Reuse frozen MomRev native/artifact helpers and FAM full qualification reader."""
from pathlib import Path
import importlib.util,json,hashlib
H=Path(__file__).resolve().parent;G=H.parent;Q=G/'momrev_own_null_queue_v1';C=G/'momrev_own_null_scope_v2'
def load(name,path):
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
E=load('_momrev_final_existing_native_evidence',Q/'evidence.py');F=load('_momrev_final_existing_fullmask',G/'fam_final_state_context_v2/context.py')
pin,doc,checked,save,rows,need=E.pin,E.doc,E.checked,E.save,E.rows,E.need
SOURCE='OSAP:2026.10:MomRev';SV='9f053398c4995651d822e90d81526d0644c6f3e5';INPUT_PV='PROJECT_DECISION20210104_NASDAQ202012_COMPLETE_MOMREV_STRICT_INDEX_QCUT_v1'
PV='PROJECT_NASDAQ_2010_2025_MOMREV_STRICT_PRICEINDEX31_QCUT5_v1';CV='REAL_MOMREV_FULL_OWN_NULL_AND_FULL_REFERENCE_STATE_CONTEXT_V1'
SCOPE_VERSION='HISTORICAL_NASDAQ_COMMON_2010_2025_192MONTHS_64BUCKETS_MOMREV_v1'
LAGS=[1,2,3,4,5,6]+list(range(13,38))
def verify():
 for r in doc(H/'RELEASE.json')['pins']:checked(r)
 return doc(Q/'PLAN.json')
def stream(path,items):return F.V.write_rows(path,items)

def collection():
 d=doc(H/'COLLECTION.json');need(d['status']=='ALL525_ORIGINAL_BATCHES_NATIVE_AND_FROZEN_EXPECTATIONS_VERIFIED'and d['keys']==489677 and d['buckets']==64 and d['batches']==525,'COMPLETE_COLLECTION_REQUIRED')
 need(d['source_queue_release']==pin(Q/'RELEASE.json')and d['source_context_release']==pin(C/'RELEASE.json'),'SOURCE_RELEASE_DRIFT')
 for r in d['records']:
  for ref in r['artifacts']:checked(ref)
  for native in r['native'].values():checked(native['exit']);checked(native['launch'])
 for refs in d['prepare_natives']:
  checked(refs['exit']);checked(refs['launch'])
 checked(d['queue_terminal']);checked(d['queue_started']);checked(d['queue_launch']);checked(d['first_root_acceptance'])
 return d

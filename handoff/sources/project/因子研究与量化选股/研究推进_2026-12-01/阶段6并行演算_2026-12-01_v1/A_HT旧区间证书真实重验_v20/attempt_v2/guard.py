"""Exact receipt/hash/scope guard. This module never opens a real trace."""
from pathlib import Path
import json,hashlib,sys,importlib.util
from dataclasses import asdict
H=Path(__file__).resolve().parent
STATUS='CONTROLLER_AUTHORIZE_EXACT_TWO_FROZEN_REAL_TRACE_CERTIFICATE_RECHECK_NO_PRICE_OR_RECURRENCE'
def read_pin(ref):
 p=Path(ref['path']);raw=p.read_bytes()
 if len(raw)!=ref['bytes']or hashlib.sha256(raw).hexdigest()!=ref['sha256']:raise ValueError('PIN_REJECT:'+str(p))
 return raw

def check_scope(authority,request,contract,purpose,files):
 if authority['status']!=STATUS:raise ValueError('AUTHORITY_STATUS_REJECT')
 if purpose!='stage6_numeric_certificate_patch_existing_results_only':raise ValueError('PURPOSE_REJECT')
 if files!=authority['files']or files!=request['files']:raise ValueError('EXACT_TWO_FILES_REJECT')
 if request['existing_results_scope']!=authority['existing_results_scope']:raise ValueError('SOURCE_SCOPE_REJECT')
 if contract['budgets']!={k:authority['budgets'][k]for k in contract['budgets']}:raise ValueError('BUDGET_REJECT')
 if len(files)!=2 or sum(x['bytes']for x in files)!=10833439:raise ValueError('EXACT_BYTES_REJECT')
 for x in files:
  if Path(x['path']).name not in ['HT_full_state.json','MAMA_full_state.json']:raise ValueError('TRACE_NAME_REJECT')
 return True

def preflight():
 c=json.loads((H/'contract.json').read_text());ready=json.loads((H/'READY.json').read_text())
 for ref in ready['core_files']:read_pin(ref)
 if c['authority']['sha256']!='64904728242e6bfbf6e86ab48cebf27d4d2f16b44dec0e55acab65e358f2cbc9':raise ValueError('EXACT_AUTHORITY_PIN_REJECT')
 a=json.loads(read_pin(c['authority']));r=json.loads(read_pin(c['request']));pm=json.loads(read_pin(c['patch_manifest']));old=json.loads(read_pin(c['old_manifest']))
 if a['request']!=c['request']or a['public_patch_manifest']!=c['patch_manifest']:raise ValueError('AUTHORITY_CHILD_PIN_REJECT')
 check_scope(a,r,c,c['purpose'],a['files'])
 for ref in pm['files']:read_pin(ref)
 oldmap={x['path']:x for x in old['files']}
 for ref in a['files']:
  if ref!=oldmap.get(ref['path']):raise ValueError('OLD_MANIFEST_TRACE_REJECT')
 metadata={}
 for ref in c['small_old_metadata']:
  if ref!=oldmap.get(ref['path']):raise ValueError('OLD_METADATA_MEMBERSHIP_REJECT')
  metadata[Path(ref['path']).name]=json.loads(read_pin(ref))
 # Actual original source-role guard, before opening the two accepted results.
 sc=metadata['contract.json'];path=Path(sc['stage5_approval']['path']);read_pin(dict(path=str(path),bytes=path.stat().st_size,sha256=sc['stage5_approval']['sha256']))
 stage5=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1')
 sys.path.insert(0,str(stage5));spec=importlib.util.spec_from_file_location('ht20_stage5',stage5/'reader.py');m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);reader=m.Stage5Reader();identity=reader.guard_identity();decisions=[]
 for sid in a['existing_results_scope']['source_ids']:
  dec=reader.read_for_use(sid,'inReal',purpose='stage6_numeric_validation',**identity,binding={'fields':['stocks.close']},stage5_approval=sc['stage5_approval'])
  if not dec.allowed:raise ValueError('STAGE5_ROLE_REJECT:'+sid)
  decisions.append(asdict(dec))
 return c,a,r,metadata,dict(before_real_trace=True,original_source_role_decisions=decisions,controller_receipt=c['authority'],pin_is_hash_binding_not_crypto_signature=True)

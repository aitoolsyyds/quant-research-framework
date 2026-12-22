"""Controller-receipt binding plus original Stage5 qualifications, no payload bypass."""
from pathlib import Path
import json,hashlib,sys,importlib.util
from dataclasses import asdict
H=Path(__file__).resolve().parent
class ScopeReject(ValueError):pass
def verify_contract(request):
 c=json.loads((H/'contract.json').read_text())
 if json.dumps(request,sort_keys=True)!=json.dumps(c['run_scope'],sort_keys=True):raise ScopeReject('EXACT_RUN_SCOPE_REJECT')
 for b in c['small_input_pins']:
  p=Path(b['path'])
  if p.stat().st_size!=b['bytes']or hashlib.sha256(p.read_bytes()).hexdigest()!=b['sha256']:raise ScopeReject('SMALL_DEPENDENCY_PIN_REJECT:'+str(p))
 receipt=json.loads(Path(c['authority']['path']).read_text())
 if receipt['status']!='CONTROLLER_ADOPT_NATIVE_OBSERVED_HISTORY_AND_BROAD_PRICEINDEX_INPUT_PROFILES_AUTHORIZE_BOUNDED_SHARED_PREPARATION_ONLY':raise ScopeReject('CONTROLLER_STATUS_REJECT')
 if receipt['native_project_versions']!=c['native_project_versions']:raise ScopeReject('PROJECT_DEFINITION_VERSION_REJECT')
 if receipt['global_source_limits']['source_columns']!=request['source_columns']:raise ScopeReject('FIELD_SCOPE_REJECT')
 p=Path(c['stage5_reader']);sys.path.insert(0,str(p.parent));s=importlib.util.spec_from_file_location('history_source_stage5',p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);reader=m.Stage5Reader();identity=reader.guard_identity();out=[]
 for sid,role,fields in c['original_qualifications']:
  d=reader.read_for_use(sid,role,purpose='stage6_numeric_validation',**identity,binding={'fields':fields},stage5_approval=c['stage5_approval'])
  if not d.allowed:raise ScopeReject('ORIGINAL_QUALIFICATION_REJECT:'+sid+':'+role+':'+d.code)
  out.append(asdict(d))
 return {'original_qualifications':out,'controller_native_delta':c['authority'],'native_project_versions':c['native_project_versions'],'original_registry_unchanged':True,'before_source_body':True,'receipt_hash_binding_not_cryptographic_signature':True}

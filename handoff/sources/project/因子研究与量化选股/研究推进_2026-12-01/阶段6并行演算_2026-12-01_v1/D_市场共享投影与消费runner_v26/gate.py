"""Exact controller adoption and original Stage5 guard BEFORE payload access."""
from pathlib import Path
from dataclasses import asdict
import hashlib,importlib.util,json,sys
HERE=Path(__file__).resolve().parent
class GateError(ValueError): pass

def sha(p): return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def load_module(name,path):
    s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m

def check_receipt(receipt,contract,receipt_contract_sha):
    if receipt.get('status')!='CONTROLLER_ADOPT_D26_SHARED_PROJECTION_AND_NATIVE_CONSUMPTION': raise GateError('NOT_EXPLICIT_D26_CONSUMPTION_ADOPTION')
    if receipt.get('contract_sha256')!=receipt_contract_sha: raise GateError('CONTRACT_PIN_MISMATCH')
    for k in ('source_ids','versions','purpose','target','columns','budgets'):
        if receipt.get(k)!=contract[k]: raise GateError('ADOPTION_SCOPE_MISMATCH:'+k)
    if receipt.get('policy') not in contract['allowed_policy_candidates']: raise GateError('POLICY_NOT_IMPLEMENTED')
    if receipt.get('effective_versions')!=contract['effective_versions_by_policy'][receipt['policy']]:raise GateError('EFFECTIVE_VERSION_SCOPE_MISMATCH')
    for k in ('math_adoption','budget_adoption','native_roles_adoption'):
        if receipt.get(k) is not True: raise GateError('MISSING_ADOPTION:'+k)
    required=set(contract['implementation_files'])
    actual={Path(x['path']).name for x in receipt.get('implementation_pins',[])}
    if actual!=required: raise GateError('EXACT_CODE_PIN_SET_REQUIRED')
    return receipt['policy']

def preflight(receipt_path,expected_sha):
    p=Path(receipt_path).resolve();controller=HERE.parents[2]/'中控/新中控接手_2026-12-01'
    if p.parent!=controller.resolve(): raise GateError('RECEIPT_MUST_BE_CONTROLLER_OWNED_PATH')
    if not expected_sha or sha(p)!=expected_sha: raise GateError('RECEIPT_PIN_MISMATCH')
    c=json.loads((HERE/'run_contract.json').read_text());r=json.loads(p.read_text())
    policy=check_receipt(r,c,sha(HERE/'run_contract.json'))
    for pin in r['implementation_pins']:
        f=Path(pin['path']).resolve()
        if f.parent!=HERE or sha(f)!=pin['sha256'] or f.stat().st_size!=pin['bytes']: raise GateError('CODE_DRIFT')
    for pin in c['small_input_pins']:
        f=Path(pin['path'])
        if f.stat().st_size!=pin['bytes'] or sha(f)!=pin['sha256']: raise GateError('SMALL_INPUT_DRIFT:'+str(f))
    original=json.loads(Path(c['v16_contract']).read_text())
    sys.path.insert(0,str(Path(original['stage5_reader']).parent))
    m=load_module('d26_stage5',original['stage5_reader']);reader=m.Stage5Reader();identity=reader.guard_identity();decisions=[]
    for sid,role,fields in original['original_qualifications']:
        d=reader.read_for_use(sid,role,purpose=c['purpose'],**identity,binding={'fields':fields},stage5_approval=original['stage5_approval'])
        if not d.allowed: raise GateError('ORIGINAL_STAGE5_REJECT:'+sid+':'+role)
        decisions.append(asdict(d))
    return {'contract':c,'policy':policy,'original_stage5_decisions':decisions,'receipt_sha256':expected_sha,'before_payload':True,'cryptographic_signature':False}

"""Specific controller monthly-only receipt. No daily or Beta adoption implied."""
from pathlib import Path
import json,sys
from dataclasses import asdict
from gate import GateError,sha,load_module
HERE=Path(__file__).resolve().parent

def preflight_monthly(receipt_path,expected_sha,code_ready_sha):
    c=json.loads((HERE/'monthly_contract.json').read_text());p=Path(receipt_path).resolve()
    if str(p)!=c['authority']['path']or expected_sha!=c['authority']['sha256']or sha(p)!=expected_sha:raise GateError('MONTHLY_AUTHORITY_PIN_REJECT')
    r=json.loads(p.read_text())
    if r['status']!='CONTROLLER_ADOPT_MONTHLY_ONLY_SHARED_INPUT_AND_TWO_NATIVE_METHODS_WITH_PRE_RUN_GATES':raise GateError('NOT_MONTHLY_ADOPTION')
    for key in ['purpose','source_ids','project_versions','scope','budgets','target_pool','exact_monthly_whitelist']:
        if r[key]!=c[key]:raise GateError('MONTHLY_EXACT_SCOPE_REJECT:'+key)
    if r['full_A18_daily512MiB_budget_adopted']is not False:raise GateError('UNEXPECTED_BROAD_BUDGET')
    ready=HERE/'CODE_READY.json'
    if sha(ready)!=code_ready_sha:raise GateError('CODE_READY_PIN_REJECT')
    m=json.loads(ready.read_text())['manifest']
    if sha(m['path'])!=m['sha256']:raise GateError('CODE_MANIFEST_DRIFT')
    for pin in json.loads(Path(m['path']).read_text())['files']:
        f=Path(pin['path'])
        if f.stat().st_size!=pin['bytes']or sha(f)!=pin['sha256']:raise GateError('FROZEN_CODE_DRIFT:'+str(f))
    contract=json.loads((HERE/'run_contract.json').read_text())
    for pin in contract['small_input_pins']:
        if Path(pin['path']).stat().st_size!=pin['bytes']or sha(pin['path'])!=pin['sha256']:raise GateError('DEPENDENCY_DRIFT:'+pin['path'])
    for key in ['A_math_manifest','A_projection_plan','C_independent_public_code','C_independent_public_result','root_public58','root_public_code','independent_footer_evidence','existing_input_acceptance','V16_manifest']:
        pin=r[key]
        if Path(pin['path']).stat().st_size!=pin['bytes']or sha(pin['path'])!=pin['sha256']:raise GateError('CONTROLLER_EVIDENCE_DRIFT:'+key)
    plan=json.loads((HERE/'strict_footer_plan.json').read_text());parts=[x for x in plan['parts']if x['kind']=='monthly'];whitelist=r['exact_monthly_whitelist']
    if len(parts)!=64 or len(whitelist)!=64:raise GateError('NOT_64_MONTHLY')
    for item,ref in zip(sorted(parts,key=lambda x:x['bucket']),sorted(whitelist,key=lambda x:x['bucket'])):
        actual={'path':item['path'],'bytes':item['bytes'],'sha256':item['existing_checksum'],'bucket':item['bucket'],'rows':item['rows'],'row_groups':len(item['row_groups']),'columns':item['columns']}
        if actual!=ref:raise GateError('MONTHLY_WHITELIST_DRIFT')
        s=Path(item['path']).stat()
        if(s.st_size,s.st_mtime_ns)!=(item['bytes'],item['mtime_ns']):raise GateError('SOURCE_STAT_DRIFT')
    old=json.loads(Path(contract['v16_contract']).read_text());sys.path.insert(0,str(Path(old['stage5_reader']).parent));m=load_module('d26_monthly_original_stage5',old['stage5_reader']);reader=m.Stage5Reader();identity=reader.guard_identity();decisions=[]
    for sid,role,fields in old['original_qualifications']:
        if sid not in c['source_ids']:continue
        d=reader.read_for_use(sid,role,purpose=c['purpose'],**identity,binding={'fields':fields},stage5_approval=old['stage5_approval'])
        if not d.allowed:raise GateError('ORIGINAL_STAGE5_REJECT:'+sid+':'+role)
        decisions.append(asdict(d))
    if len(decisions)!=2:raise GateError('EXPECTED_TWO_ORIGINAL_QUALIFICATIONS')
    return {'status':'MONTHLY_EXACT_AUTHORITY_AND_ORIGINAL_STAGE5_PASS_BEFORE_BODY','receipt_sha256':expected_sha,'CODE_READY_sha256':code_ready_sha,'original_stage5_decisions':decisions,'native_roles_basis':c['authority'],'cryptographic_signature':False,'daily_adoption':False,'plan':dict(plan,parts=parts),'contract':c}

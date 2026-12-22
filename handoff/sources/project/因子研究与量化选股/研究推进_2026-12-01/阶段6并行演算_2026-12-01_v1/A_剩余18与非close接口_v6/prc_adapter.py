"""Single authorized source-role delta; validates pins before any Arrow decode."""
from pathlib import Path
from datetime import datetime
import json,hashlib,math,sys,importlib.util
H=Path(__file__).resolve().parent
D=json.loads((H/'prc_effective_delta.json').read_text())
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def check_request(source_id,role,field,unit,purpose,version,identity,input_path):
    expected=(D['source_id'],D['role'],D['field'],D['unit'],D['purpose'],D['version'])
    if (source_id,role,field,unit,purpose,version)!=expected:raise ValueError('PRC_SCOPED_ROLE_VERSION_UNIT_PURPOSE_REJECT')
    if identity.get('registry_sha256')!=D['base_registry_sha256'] or identity.get('stage5_approval_sha256')!=D['stage5_approval_sha256']:raise ValueError('BASE_ACCEPTANCE_IDENTITY_REJECT')
    sd=H.parents[2]/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1'
    sys.path.insert(0,str(sd));sp=importlib.util.spec_from_file_location('prc_base_stage5_reader',sd/'reader.py');mod=importlib.util.module_from_spec(sp);sp.loader.exec_module(mod);base=mod.Stage5Reader();observed=base.guard_identity()
    if observed.get('registry_sha256')!=D['base_registry_sha256']:raise ValueError('BASE_LIVE_IDENTITY_REJECT')
    approval=H.parents[2]/'中控/新中控接手_2026-12-01/阶段5总体中控验收_v1.json'
    if sha(approval)!=D['stage5_approval_sha256']:raise ValueError('STAGE5_RECEIPT_PIN_REJECT')
    a=D['authority'];p=Path(a['path'])
    if sha(p)!=a['sha256']:raise ValueError('AUTHORITY_PIN_REJECT')
    auth=json.loads(p.read_text())
    if auth['source_id']!=source_id or auth['source_role']!=role or auth['approved_actual_field']!=field or auth['quality_mask']!=832 or auth['purpose']!=purpose:raise ValueError('AUTHORITY_CONTENT_REJECT')
    prop=auth['proposal']
    if sha(prop['path'])!=prop['sha256']:raise ValueError('PROPOSAL_PIN_REJECT')
    b=D['input'];p=Path(input_path)
    if p.resolve()!=Path(b['path']).resolve() or p.stat().st_size!=b['bytes'] or sha(p)!=b['sha256']:raise ValueError('INPUT_PIN_REJECT')
    return {'allowed':True,'authority_sha256':a['sha256'],'input_sha256':b['sha256'],'delta_version':D['version'],'before_decode':True}
def row_status(r):
    if r['native_security_id'] not in D['fixed_IDs'] or str(r['session_date'])[:10]!=D['endpoint']:return 'IDENTITY_ENDPOINT_REJECT'
    if not r['source_observation_present']:return 'MISSING_ENDPOINT'
    x=r['closeunadj']
    if x is None or not math.isfinite(x) or x<=0:return 'INVALID_NOMINAL_PRICE'
    if r['field_issue_mask'] is None or int(r['field_issue_mask'])&832:return 'NOMINAL_PURPOSE_MASK_REJECT'
    t=r['assumed_available_at'];score=datetime.fromisoformat(D['score_at'])
    if t is None or t.tzinfo is None or t>score:return 'ASSUMED_TIME_UNAVAILABLE'
    if r['published_at'] is not None or r['available_at'] is not None:return 'UNEXPECTED_ACTUAL_TIME_CLAIM'
    return 'VALID'
def decode(**request):
    receipt=check_request(**request)
    import pyarrow.parquet as pq
    cols=['session_date','native_security_id','closeunadj','source_observation_present','field_issue_mask','assumed_available_at','published_at','available_at','parquet_physical_ordinal']
    rows=pq.read_table(request['input_path'],columns=cols).to_pylist()
    if len(rows)>17367:raise ValueError('ROW_BUDGET')
    return receipt,[r for r in rows if str(r['session_date'])[:10]==D['endpoint']]

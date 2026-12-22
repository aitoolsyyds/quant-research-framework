"""Explicit temporary interface fixtures; do not read any C repair artifact."""
from pathlib import Path
import io
import json
import hashlib
import tempfile
from unittest.mock import patch
import sys
sys.dont_write_bytecode=True
import pandas as pd
import report as r
import status_inputs as s

checks=[]
def check(name,ok):checks.append({'check':name,'passed':bool(ok)})
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def dump(p,x):p.write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
def reference(p):return {'path':str(p),'bytes':p.stat().st_size,'sha256':sha(p)}
def rejects(name,call):
    try:call()
    except (ValueError,FileNotFoundError):check(name,True)
    else:check(name,False)

with tempfile.TemporaryDirectory(prefix='explicit_status_interface_fixture_',dir=r.HERE) as temp:
    root=Path(temp);owner=root/'controller';owner.mkdir();source=root/'original_C_run';source.mkdir();statuses=root/'repaired_status';statuses.mkdir()
    state=source/'state.json';dump(state,{'status':'COMPLETED_FROZEN_RESEARCH'})
    months=pd.period_range('2010-01','2025-12',freq='M').strftime('%Y%m').tolist()
    frame=pd.DataFrame({'period_id':['201001'],'security_id':['SHARADAR:1'],'horizon_id':['1m'],'entry_zero_volume':[0],'exit_zero_volume':[0],'missing_reason':[''],'route':[s.RUN_ID]})
    file=statuses/'201001.csv';frame.to_csv(file,index=False)
    refs={month:{'path':str(statuses/(month+'.csv')),'bytes':file.stat().st_size,'sha256':sha(file),'original_status_sha256':'a'*64} for month in months}
    manifest={'status':'COMPLETE_STATUS_SCHEMA_REPAIR','source_C_run':str(source),'source_C_state_sha256':sha(state),'months':refs,'original_status_hashes':{m:'a'*64 for m in months}}
    manifest_path=root/'status_input_manifest.json';dump(manifest_path,manifest)
    approval={'status':s.APPROVAL_STATUS,'run_id':s.RUN_ID,'source_C_run':str(source),'source_C_state_sha256':sha(state),
        'statistical_code_sha256':{n:sha(r.HERE/n) for n in s.CODE_FILES},'status_input_manifest':reference(manifest_path)}
    approved=owner/'approval.json';dump(approved,approval)
    kwargs=dict(controller_dir=owner,source_run=source,source_state_path=state,expected_months=months,code_dir=r.HERE,run_id=s.RUN_ID)
    def load():return s.load_approved_statuses(approved,**kwargs)
    original_verified=s.verified_status_bytes;calls=[]
    def traced(ref):calls.append(ref['path']);return original_verified(ref)
    with patch.object(s,'verified_status_bytes',side_effect=traced):loaded=load()
    check('approved_complete_mapping_metadata_only',len(loaded['months'])==192 and calls==[str(manifest_path)])
    check('source_original_hashes_preserved',loaded['binding']['approved_manifest_content']['original_status_hashes']==manifest['original_status_hashes'])
    check('mapped_path_is_explicit',loaded['months']['201001']['path']==str(file))
    data=s.verified_status_bytes(loaded['months']['201001']);parsed=pd.read_csv(io.BytesIO(data),dtype={'period_id':str},keep_default_na=False)
    check('approved_status_bytes_exact_and_parse',data==file.read_bytes() and parsed.columns.tolist()==frame.columns.tolist() and parsed.security_id.iloc[0]=='SHARADAR:1')
    rejects('missing_controller_approval',lambda:s.load_approved_statuses(None,**kwargs))
    outside=root/'outside_approval.json';dump(outside,approval)
    rejects('noncontroller_approval_rejected',lambda:s.load_approved_statuses(outside,**kwargs))
    rejects('old_run_name_rejected',lambda:s.load_approved_statuses(approved,**{**kwargs,'run_id':'first_pair_statistics_v1'}))
    rejects('unapproved_new_run_name_rejected',lambda:s.load_approved_statuses(approved,**{**kwargs,'run_id':'another_v2'}))
    def bad_approval(name,changes):
        dump(approved,{**approval,**changes});rejects(name,load);dump(approved,approval)
    bad_approval('draft_receipt_rejected',{'status':'DRAFT_NOT_APPROVED'})
    bad_approval('approval_C_run_mismatch',{'source_C_run':str(root/'other_C')})
    bad_approval('approval_C_state_hash_mismatch',{'source_C_state_sha256':'0'*64})
    codes=dict(approval['statistical_code_sha256']);codes['status_inputs.py']='0'*64
    bad_approval('input_guard_code_unbound_rejected',{'statistical_code_sha256':codes})
    bad_approval('missing_input_guard_code_binding_rejected',{'statistical_code_sha256':{k:v for k,v in codes.items() if k!='status_inputs.py'}})
    bad_approval('mapping_hash_mismatch_rejected',{'status_input_manifest':{**reference(manifest_path),'sha256':'0'*64}})
    bad_approval('mapping_size_mismatch_rejected',{'status_input_manifest':{**reference(manifest_path),'bytes':1}})
    def bad_manifest(name,changes):
        dump(manifest_path,{**manifest,**changes});dump(approved,{**approval,'status_input_manifest':reference(manifest_path)})
        before=[]
        with patch.object(s,'verified_status_bytes',side_effect=lambda ref:(before.append(ref['path']),original_verified(ref))[1]):rejects(name,load)
        check(name+':no_status_payload_read',before==[str(manifest_path)])
        dump(manifest_path,manifest);dump(approved,{**approval,'status_input_manifest':reference(manifest_path)})
    bad_manifest('unfinished_repair_rejected',{'status':'RUNNING'})
    bad_manifest('missing_month_rejected',{'months':{m:v for m,v in refs.items() if m!='202512'}})
    bad_manifest('extra_month_rejected',{'months':{**refs,'202601':refs['201001']}})
    bad_manifest('mapping_C_state_mismatch',{'source_C_state_sha256':'0'*64})
    bad_manifest('mapping_C_run_mismatch',{'source_C_run':str(root/'other_C')})
    invalid=dict(refs);invalid['201001']={**refs['201001'],'path':'relative.csv'}
    bad_manifest('relative_status_path_rejected',{'months':invalid})
    invalid=dict(refs);invalid['201002']=refs['201001']
    bad_manifest('duplicate_status_path_rejected',{'months':invalid})
    invalid=dict(refs);invalid['201001']={**refs['201001'],'path':str(statuses/'201001.parquet')}
    bad_manifest('implicit_status_format_change_rejected',{'months':invalid})
    rejects('status_size_mismatch_rejected',lambda:s.verified_status_bytes({**refs['201001'],'bytes':1}))
    rejects('status_hash_mismatch_rejected',lambda:s.verified_status_bytes({**refs['201001'],'sha256':'0'*64}))
    dump(state,{'status':'RUNNING'});rejects('C_success_state_required_before_mapping',load)
receipt={'status':'PASS' if all(c['passed'] for c in checks) else 'ISSUES','checks':len(checks),'passed':sum(c['passed'] for c in checks),'details':checks,'fixtures':'explicit temporary controller/source/status metadata only','real_C_repair_files_read':False,'real_report_run':False}
r.dump(r.HERE/'status_interface_checks.json',receipt)
print(json.dumps({k:receipt[k] for k in ['status','checks','passed','real_C_repair_files_read']},ensure_ascii=False))
raise SystemExit(0 if all(c['passed'] for c in checks) else 1)

"""Controller-bound status serialization paths; no statistical or repair logic."""
from pathlib import Path
import hashlib
import json
import re

CODE_FILES={'report.py','statistics_backend.py','frozen_report_plan.json','status_inputs.py'}
APPROVAL_STATUS='PASS_STATISTICAL_REPORT_V2_STATUS_INPUT'
RUN_ID='first_pair_statistics_v2'


def require(ok,message):
    if not ok:raise ValueError(message)


def digest_bytes(data):return hashlib.sha256(data).hexdigest()


def reference_shape(ref):
    require(isinstance(ref,dict) and {'path','bytes','sha256'}.issubset(ref),'explicit path/size/hash reference required')
    require(isinstance(ref['path'],str) and Path(ref['path']).is_absolute(),'absolute status/reference path required')
    require(type(ref['bytes']) is int and ref['bytes']>0,'positive exact reference size required')
    require(isinstance(ref['sha256'],str) and re.fullmatch(r'[0-9a-f]{64}',ref['sha256']) is not None,'sha256 required')


def verified_status_bytes(ref):
    """Same approved bytes are checked and returned for the caller to parse; no skipping."""
    reference_shape(ref)
    raw=Path(ref['path']).read_bytes()
    require(len(raw)==ref['bytes'] and digest_bytes(raw)==ref['sha256'],'approved status/reference bytes mismatch')
    return raw


def load_approved_statuses(approval_path,*,controller_dir,source_run,source_state_path,expected_months,code_dir,run_id):
    """All metadata gates pass before any mapped status file is read."""
    require(run_id==RUN_ID,'only explicitly approved unique v2 run ID allowed')
    require(approval_path is not None,'WAIT_CONTROLLER_STATUS_INTERFACE_APPROVAL')
    approval_path=Path(approval_path)
    require(approval_path.is_absolute() and approval_path.resolve().is_relative_to(Path(controller_dir).resolve()),'status interface approval must be owned by controller')
    require(approval_path.is_file(),'WAIT_CONTROLLER_STATUS_INTERFACE_APPROVAL')
    approval_bytes=approval_path.read_bytes();approval=json.loads(approval_bytes)
    require(approval.get('status')==APPROVAL_STATUS and approval.get('run_id')==run_id,'WAIT_EXACT_CONTROLLER_STATUS_INTERFACE_APPROVAL')
    require(approval.get('source_C_run')==str(Path(source_run).resolve()),'approval source C run differs')
    state_bytes=Path(source_state_path).read_bytes();state_hash=digest_bytes(state_bytes)
    require(json.loads(state_bytes).get('status')=='COMPLETED_FROZEN_RESEARCH','original C success terminal required')
    require(approval.get('source_C_state_sha256')==state_hash,'approval source C state hash differs')
    codes=approval.get('statistical_code_sha256',{})
    require(isinstance(codes,dict) and set(codes)==CODE_FILES,'exact four status/statistical code bindings required')
    require(all(digest_bytes((Path(code_dir)/name).read_bytes())==codes[name] for name in CODE_FILES),'approved v2 code/plan bytes differ')
    manifest_ref=approval.get('status_input_manifest')
    reference_shape(manifest_ref)
    manifest_bytes=verified_status_bytes(manifest_ref);manifest=json.loads(manifest_bytes)
    require(manifest.get('status')=='COMPLETE_STATUS_SCHEMA_REPAIR','WAIT_COMPLETE_STATUS_SCHEMA_REPAIR')
    require(manifest.get('source_C_run')==str(Path(source_run).resolve()),'mapping source C run differs')
    require(manifest.get('source_C_state_sha256')==state_hash,'mapping source C state hash differs')
    months=manifest.get('months')
    require(isinstance(months,dict) and set(months)==set(expected_months) and len(months)==192,'complete exact 192-month status mapping required')
    paths=[]
    for month in expected_months:
        reference_shape(months[month])
        require(Path(months[month]['path']).suffix.lower()=='.csv','mapped status must remain CSV; no implicit format change')
        paths.append(str(Path(months[month]['path']).resolve()))
    require(len(set(paths))==len(paths),'one distinct status file per month required')
    # Extra provenance in the approved mapping (including original source hashes) is retained whole.
    binding={'interface_version':'D_status_input_v2','approval':{'path':str(approval_path.resolve()),'bytes':len(approval_bytes),'sha256':digest_bytes(approval_bytes)},
        'status_input_manifest':manifest_ref,'source_C_run':str(Path(source_run).resolve()),'source_C_state_sha256':state_hash,
        'statistical_code_sha256':codes,'run_id':run_id,'approved_manifest_content':manifest,
        'other_inputs':'labels/scores/groups/metrics remain original frozen sources','new_trial':False,'parameter_change':False}
    return {'months':months,'binding':binding}

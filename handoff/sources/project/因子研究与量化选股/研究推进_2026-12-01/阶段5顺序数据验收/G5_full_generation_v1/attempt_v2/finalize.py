"""New generation evidence; never rewrites old manifests or accepted core."""
from pathlib import Path
from datetime import datetime,timezone
import sys,json
HERE=Path(__file__).resolve().parent;CORE=HERE.parent.parent/'全局公共清洗有界扩展_v2';sys.path.insert(0,str(CORE))
from legacy import read_json,atomic_json,digest
ROOT=CORE/'production';M=CORE.parents[2]/'中控/新中控接手_2026-12-01'

def main():
    r=read_json(HERE/'run_result.json');v=read_json(HERE/'validation.json');state=read_json(ROOT/'state.json');assert state['status']=='COMPLETE' and v['full_reader_rows']==3240442
    old=read_json(HERE/'previous_generation.json');now=datetime.now(timezone.utc).isoformat()
    paths=[CORE/'production/spec.json',CORE/'production/state.json',CORE/'production/catalog.json',CORE/'delivery_manifest.json',CORE/'adopted_configs_117.json',CORE/'G2_registration.json',CORE/'public_api.py',CORE/'bounded_store.py',CORE/'bounded_kernel.py',CORE/'source.py',CORE/'key_qc.py',CORE/'legacy.py',CORE/'domain.py',HERE.parent/'run_generation.py',HERE.parent/'failure_manifest.json',M/'G5_财报剩余26行组运行授权_v2.json',M/'全局有界清洗程序_v2中控验收_v1.json',M/'G5_财报首块独立中控验收_v1.json',CORE.parent/'B_全局清洗底座/field_coverage_303.json']
    def bind(p):return {'path':str(p.resolve()),'bytes':p.stat().st_size,'sha256':digest(p)}
    atomic_json(HERE/'input_manifest.json',{'at_utc':now,'inputs':[bind(p) for p in paths],'source_large_file':{'path':read_json(ROOT/'spec.json')['source_path'],'inherited_sha256':read_json(ROOT/'spec.json')['source_file_id'],'whole_source_rehash':False},'unchanged_core':read_json(HERE/'preflight.json')['core_code'],'old_generation_metadata_scope':'old v2 manifest is historical RG0-only;new state/catalog arebound here,not falselyclaimed as oldacceptedhash','supersedes_failure':'v1 hash mismatch stopped before source read;v2 exact nativecanonicalhash fixed bycontroller;originalfailurebundle unchanged'})
    atomic_json(HERE/'issues.json',{'at_utc':now,'closed':[{'id':'G5_AUTH_HASH_MISMATCH','status':'FIXED_BY_CONTROLLER_AND_REAL_RUN_VERIFIED','evidence':'pre_source_preflight.json / fullvalidation / v2 authorization;failedv1preserved'}],'unresolved':[{'id':'HISTORICAL_REAL_TIMESTAMPS','status':'LOCAL_USE_HOLD','detail':'published/available/assumed actualunknown NULL; AR public_date dateonly; MRnotfuturebackfilled'},{'id':'HISTORICAL_IDENTITY_ENTITY','status':'CONDITIONAL_USE_ONLY','detail':'native snapshot directticker mapping not complete historicalissuerME or transitions'},{'id':'OTHER8TABLES','status':'NOT_BUILT','detail':'117fieldconfig adopted but no production scan or sourceQA here'},{'id':'HOLDINGS_SCALE_RESOURCES','status':'UNVERIFIED','detail':'financial QCfullrun doesnot prove84mholdingcapacity'},{'id':'INDEPENDENT_ACCEPTANCE','status':'PENDING_CONTROLLER','detail':'fullfinancial currentgeneration dataQA executorPASS only; stage5overall notsigned'}],'no_factor_or_return_work':True})
    atomic_json(HERE/'generation_transition.json',{'at_utc':now,'previous':{'rows':122880,'status':'PARTIAL','parts':7,'archived_metadata':str(HERE/'previous_generation.json')},'current':{'rows':3240442,'status':'COMPLETE','parts':len(state['committed_parts']),'state':bind(ROOT/'state.json'),'catalog':bind(ROOT/'catalog.json')},'transition':'same fixeddata contract and existing7parts;new explicit run_scope generation;source RG1..26 only','effective_entry':str(HERE/'README.md'),'old_manifest':{'path':str(CORE/'delivery_manifest.json'),'status':'HISTORICAL_RG0_SCOPE_KEEP_BYTES;mutableoriginalreferences superseded byarchivedsnapshot andnewgenerationbindings'},'controller_full_generation_signoff':None,'stage5_signoff':None})
    atomic_json(HERE.parent/'CURRENT.json',{'status':'CURRENT_EFFECTIVE_GENERATION_PENDING_CONTROLLER_ACCEPTANCE','entry':str(HERE/'README.md'),'generation_transition':str(HERE/'generation_transition.json'),'superseded_but_preserved':str(HERE.parent/'README.md'),'formal_project_state_changed':False})
    files=[]
    for p in sorted(HERE.rglob('*')):
        if p.is_file() and '__pycache__' not in p.parts and p.name!='delivery_manifest.json':files.append(bind(p))
    # Exact committed whitelist; no failed-attempt glob.
    production=[bind(ROOT/'spec.json'),bind(ROOT/'state.json'),bind(ROOT/'catalog.json')]
    for part in state['committed_parts']:
        for name in ['facts','quality','errors','keys','qc']:production.append(bind(ROOT/part[name]['path']))
    for name in ['global_key_flags','global_key_qc']:production.append(bind(ROOT/state[name]['path']))
    manifest={'at_utc':now,'status':'PASS_SCOPED_COMPLETE_FINANCIAL_DATA_QA_PENDING_CONTROLLER','files':files,'file_count':len(files),'committed_production_files':production,'production_file_count':len(production),'source_original_body_reads_thisgeneration':26,'source_RG0_reads':0,'core_changes':0,'previous7parts_preserved':True,'old_manifest_not_overwritten':True,'self_excluded':True,'controller_signoff':None}
    atomic_json(HERE/'delivery_manifest.json',manifest)
    assert all(Path(x['path']).stat().st_size==x['bytes'] and digest(x['path'])==x['sha256'] for x in files+production)
    print(json.dumps({'status':'PASS_MANIFEST','files':len(files),'production_files':len(production),'manifest_sha256':digest(HERE/'delivery_manifest.json')}))
if __name__=='__main__':main()

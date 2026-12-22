from run_batch import *
from generation_reader import GenerationReader
from collections import Counter
import platform

def main():
    r=read_json(HERE/'run_result.json');v=read_json(HERE/'validation.json');assert v['tests']==29 and v['rows']==3088829;now=datetime.now(timezone.utc).isoformat()
    atomic_json(HERE/'execution_record.json',{'at_utc':now,'command':str(OLD.parents[3]/'.venv-qlib/bin/python')+' '+str(HERE/'run_batch.py'),'source_run_session':61640,'source_run_pid':read_json(HERE/'STARTED.json')['pid'],'source_run_exit_code':0,'production_restart_count':0,'validation_command':str(HERE/'verify_batch.py'),'validation_session':19911,'validation_exit_code':0,'source_original_RG_count':23,'source_RG0_reads':0,'source_RG_replays':0,'original_norm_values_rebuilt_or_copied':0,'cache_peak_bytes':r['source_session']['cache_peak_charged_bytes'],'ru_maxrss_bytes_macos':r['ru_maxrss_bytes_macos'],'qc_memory_limit_bytes':1073741824,'qc_spill_limit_bytes':4294967296,'model_calls':0,'factor_returns_statistics':0,'stage5_signoff':None})
    atomic_json(HERE/'environment.json',{'python':sys.version,'executable':sys.executable,'pyarrow':pa.__version__,'platform':platform.platform(),'new_dependencies_installed':False})
    atomic_json(HERE/'CURRENT.json',{'quality_registry':str(HERE/'active_quality_registry.json'),'reader':str(PREP/'generation_reader.py'),'entry':str(HERE/'README.md'),'status':'EXECUTOR_PASS_PENDING_CONTROLLER','not_official_project_status':True})
    atomic_json(HERE/'issues.json',{'status':'SCOPED_BATCH_COMPLETE_PENDING_CONTROLLER','open':[{'id':'HOLDINGS_REMAINDER','status':'WAIT_SCOPE','remaining_rows':81793857,'last_authorized_RG':16},{'id':'HOLDINGS_FULL_QC_CAPACITY','status':'UNVERIFIED','detail':'1GiB/4GiB tested for currentprefix,not84mfull'},{'id':'PIT_AND_ENTITY_PURPOSE','status':'RETAINED_LIMITATIONS','detail':'quarterend not publication; actual clocksNULL; entity/ME and derivative units not promoted'},{'id':'INDEPENDENT_ACCEPTANCE','status':'PENDING_CONTROLLER','detail':'newdata and activequality reader selfchecksPASS, root acceptance pending'}],'stage5_overall_signoff':None})
    tablemeta=[];objects={};active={}
    for t in TABLES:
        tr=V3/'production/tables'/t;state=read_json(tr/'state.json')
        for n in ['spec.json','state.json','catalog.json']:tablemeta.append(binding(tr/n))
        for p in state['committed_parts']:
            for k in ['facts','quality','errors','keys','qc']:b=binding(tr/p[k]['path']);objects[b['path']]=b
        for k in ['global_key_flags','global_key_qc']:b=binding(tr/state[k]['path']);objects[b['path']]=b
    gr=read_json(HERE/'active_quality_registry.json')
    for t,e in gr['tables'].items():
        for p in e['parts']:
            for k in ['facts','quality','errors','qc','row_masks']:
                if p[k]:b=p[k];assert digest(b['path'])==b['sha256'];active[b['path']]=b
    files=[binding(p) for p in sorted(HERE.rglob('*')) if p.is_file() and '__pycache__' not in p.parts and p.name!='delivery_manifest.json']
    manifest={'at_utc':now,'version':'G6-zero-safe-batch1.1','files':files,'file_count':len(files),'current_three_table_metadata':tablemeta,'current_committed_objects':list(objects.values()),'current_committed_object_count':len(objects),'active_quality_references':list(active.values()),'active_quality_reference_count':len(active),'old_raw_quality_not_claimed_current_QC':True,'source_RG0_replayed':False,'controller_signoff':None,'self_excluded':True};atomic_json(HERE/'delivery_manifest.json',manifest)
    assert all(digest(x['path'])==x['sha256'] and Path(x['path']).stat().st_size==x['bytes'] for x in files+tablemeta+list(objects.values())+list(active.values()))
    print(json.dumps({'status':'PASS_FROZEN_BATCH_PENDING_CONTROLLER','files':len(files),'committed_objects':len(objects),'active_quality_references':len(active),'manifest_sha256':digest(HERE/'delivery_manifest.json')}))
if __name__=='__main__':main()

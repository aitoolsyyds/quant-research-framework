import sys
sys.dont_write_bytecode=True
from pathlib import Path
from datetime import datetime,timezone
from dataclasses import asdict
from collections import Counter
import json,hashlib,importlib.util,time,resource,os
import pandas as pd
H=Path(__file__).resolve().parent;C=json.loads((H/'MomRev_input_contract_v1.json').read_text());sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def pin(p):return {'path':str(p),'bytes':p.stat().st_size,'sha256':sha(p)}
def put(n,v):(H/n).write_text(json.dumps(v,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def mod(n,p):s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m

def main():
    assert not(H/'old_vectors_started.json').exists(),'NO_BLIND_REPLAY'
    for n,b in json.loads((H/'OLD_VECTOR_READY.json').read_text())['files'].items():assert sha(H/n)==b['sha256']
    for n in ['source','population_report','decision_eligible','parent_reader','parent_interface','parent_config','parent_acceptance']:
        b=C[n];assert sha(b['path'])==b['sha256'],n
    start=time.monotonic();put('old_vectors_started.json',{'pid':os.getpid(),'command':[sys.executable,str(H/'read_old_momrev_vectors.py')],'at_utc':datetime.now(timezone.utc)});log=open(H/'old_vectors.log','x',buffering=1)
    def say(v):s=json.dumps(v,default=str);print(s,flush=True);log.write(s+'\n')
    R=H.parents[2];e=R/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1';sys.path.insert(0,str(e));rd=mod('momRev_target_stage5',e/'reader.py').Stage5Reader();assert rd.guard_identity()==C['stage5_identity'];g=rd.read_for_use(C['source_id'],'ret',purpose='stage6_numeric_validation',**C['stage5_identity'],binding={'fields':['stocks.closeadj','stocks.date']},stage5_approval=C['stage5_approval']);assert g.allowed;put('MomRev_runtime_guard_v1.json',{'before_old_raw_input_read':True,'actual':asdict(g)})
    reader=mod('frozen_accepted_fullfeatures',C['parent_reader']['path']);frame=reader.read_period(C['period'],source_ids=C['parent_source_ids'],columns=C['parent_columns'])
    assert len(frame)==5180 and frame.permaticker.nunique()==2590 and not frame.label_join_performed.any()and frame.eligible.all()
    assert not frame.duplicated(['permaticker','source_id']).any()
    score=pd.Timestamp(C['target_clock']);assert frame.signal_available_at.le(score).all();valid=frame.raw_value.notna();assert frame.loc[valid,'latest_input_available_at'].notna().all()and frame.loc[valid,'latest_input_available_at'].le(score).all()
    pop=pd.read_parquet(C['decision_eligible']['path']);target=set(pop.permaticker.astype(int));old=set(frame.permaticker.astype(int));report=json.loads(Path(C['population_report']['path']).read_text());assert old==target-set(report['new_decision_only_ids'])|set(report['canonical_only_ids'])
    result=pop.copy()
    for sid,name in [('OSAP:2026.10:Mom6m','Mom6m'),('OSAP:2026.10:LRreversal','Mom36m')]:
        source=frame.loc[frame.source_id.eq(sid)].copy();source=source.rename(columns={k:name+'_'+k for k in source.columns if k not in ['permaticker','security_id']});source=source.drop(columns=['security_id']);result=result.merge(source,how='left',on='permaticker',validate='one_to_one')
    assert len(result)==2590
    result['input_provenance_state']=['WAIT_NEW_ELIGIBLE_CLASS_RAW_INPUT'if int(pid)in report['new_decision_only_ids']else'EXISTING_ACCEPTED_PROJECT_VECTORS'for pid in result.permaticker]
    result.to_parquet(H/'MomRev_complete_target_pool_partial_vectors.parquet',index=False)
    put('old_vectors_input_manifest.json',{'status':'PARTIAL_INPUT_TWO_NEW_CLASSES_REQUIRED_QCUT_NOT_RUN','actual_exit':0,'pid':os.getpid(),'parent_partition':C['parent_partition'],'read_columns':C['parent_columns'],'actual_projected_rows':len(frame),'complete_target_population_rows':len(result),'existing_target_vector_rows':len(result)-2,'unresolved_class_IDs':report['new_decision_only_ids'],'old_only_removed_IDs':report['canonical_only_ids'],'raw_marginal_valid_counts_existing_only':{n:int(result[n+'_raw_value'].notna().sum())for n in ['Mom6m','Mom36m']},'output':pin(H/'MomRev_complete_target_pool_partial_vectors.parquet'),'original_quote_source_body_reads':0,'factor_score_and_oriented_columns_read':[],'qcut_runs':0,'RSS_Darwin_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'elapsed_seconds':time.monotonic()-start,'controller_signoff':None});say({'stage':'PARTIAL_FULL_POP_INPUT','rows':len(result),'missing_vector_IDs':report['new_decision_only_ids'],'old_removed':report['canonical_only_ids'],'qcut_runs':0});log.close()
if __name__=='__main__':main()

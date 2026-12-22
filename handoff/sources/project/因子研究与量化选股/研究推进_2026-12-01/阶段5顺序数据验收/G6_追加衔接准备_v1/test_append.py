from common_next import *
from generations import freeze_seed,register_generation,prove_prefix,compose_generations
from generation_reader import GenerationReader
from g6_store import append_scope
from source import ByteSource
from datetime import datetime,timezone
from collections import Counter
import importlib.util,copy
import pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc

# Only the old fixturewriter creates legacy falseflags; no real source open.
l=importlib.util.spec_from_file_location('legacy_fixture_writer',V3/'table_store.py');old=importlib.util.module_from_spec(l);l.loader.exec_module(old)

def main():
    work=HERE/'fixtures'/uuid.uuid4().hex;work.mkdir(parents=True);tests=[]
    def ok(n,v):assert v,n;tests.append({'check':n,'pass':True})
    t='holdings';spec=copy.deepcopy(read_json(V3/'production/tables'/t/'spec.json'));raw=pa.table({'ticker':['NA','B','C','D','E','F'],'investorid':['000001']*6,'securitytype':['SHR']*6,'date':['2020-03-31']*6,'value':['0','0','1.2','1.23','2.0','0E-18'],'units':['0','0','1.2','1.2','2.0','0E-18']});src=work/'artificial_source.parquet';pq.write_table(raw,src,row_group_size=2);st=src.stat();spec.update(source_path=str(src),source_file_id=digest(src),source_rows=6,source_row_groups=3,row_group_counts=[2,2,2],source_bytes=st.st_size,source_mtime_ns=st.st_mtime_ns,authorized_groups=[0]);root=work/'production'
    s0=ByteSource(batch_rows=2);initial=old.append_scope(root,spec,s0,{});p=initial['committed_parts'][0];prefix=work/'legacy_quality';prefix.mkdir();q=pq.read_table(root/p['quality']['path']);qc=read_json(root/p['qc']['path'])
    for name in ['value','units']:
        col='context__'+name+'__SOURCE_REPORTING_RESOLUTION_MISMATCH_RETAINED';q=q.set_column(q.schema.get_field_index(col),col,pa.array([0,0],pa.uint8()));qc[name]['SOURCE_REPORTING_RESOLUTION_MISMATCH_RETAINED']=0
    pq.write_table(q,prefix/'quality.parquet');e=pq.read_table(root/p['errors']['path']);e=e.filter(pc.not_equal(e['code'],2007));pq.write_table(e,prefix/'errors.parquet');atomic_json(prefix/'qc.json',qc);f=pq.read_table(root/p['facts']['path'],columns=['parquet_physical_ordinal','row_issue_mask']);f=f.set_column(f.schema.get_field_index('row_issue_mask'),'row_issue_mask',pc.bit_wise_and(f['row_issue_mask'],0xFFFFFFFF^8192));pq.write_table(f,prefix/'row_masks.parquet')
    release={'status':'COMMITTED_QUALITY_REVISION_PENDING_CONTROLLER','tables':{t:{'parent_state':binding(root/'state.json'),'parent_spec':binding(root/'spec.json'),'parts':[{'parent_part_id':p['part_id'],'facts':binding(root/p['facts']['path']),'quality':binding(prefix/'quality.parquet'),'errors':binding(prefix/'errors.parquet'),'qc':binding(prefix/'qc.json'),'row_masks':binding(prefix/'row_masks.parquet')}]}}};atomic_json(work/'legacy_release.json',release);oldreleasehash=digest(work/'legacy_release.json');seed=freeze_seed(work/'legacy_release.json',t,work/'seed1');oldpart=copy.deepcopy(initial['committed_parts'])
    def auth(g,groups):return {'status':'CONTROLLER_APPROVED_RUN_SCOPE','generation':g,'data_contract_sha256':fixed_contract_hash(spec),'source_file_id':spec['source_file_id'],'allowed_source_groups':groups,'approval_evidence':'ARTIFICIAL_FIXTURE_ONLY_NO_REAL_RUN_AUTHORIZATION'}
    a1=auth('FIXTURE-G1',[1]);s1=ByteSource(batch_rows=2);state=append_scope(root,spec,s1,{},run_scope=a1)
    ok('newRG1_only_no_RG0_reread',dict(s1.reads)=={(t,1):1})
    ok('legacy_part_exact_prefix_preserved',state['committed_parts'][:1]==oldpart)
    from reader import CorrectedReader
    try:CorrectedReader(work/'legacy_release.json')
    except (AssertionError,RuntimeError):ok('old_quality_release_not_misclaimed_new_state',True)
    else:raise AssertionError('oldrelease accepted changedstate')
    g1=register_generation(seed,root,work/'gen1',a1,REPAIR/'g6_domain_clean.py');r=GenerationReader(g1)
    try:r.materialize_facts(t,['row_issue_mask'],max_rows=4,max_bytes=10000);raise AssertionError('partial admitted')
    except RuntimeError:ok('newgeneration_partial_default_rejected',True)
    b=r.materialize_facts(t,['parquet_physical_ordinal','value','row_issue_mask'],purpose='committed_partial_data_qa',max_rows=4,max_bytes=100000)
    ok('legacy_corrected_prefix_new_true_violation_composed',b['parquet_physical_ordinal'].to_pylist()==[0,1,2,3] and pc.not_equal(pc.bit_wise_and(b['row_issue_mask'],8192),0).to_pylist()==[False,False,False,True])
    ok('quality_errors_QC_prefix_merge',r.qc(t)['value']['SOURCE_REPORTING_RESOLUTION_MISMATCH_RETAINED']==1 and sum(len(x) for x in r.iter_sidecar(t,'errors',['code'],max_total_rows=100,max_total_bytes=10000))==1 and sum(len(x) for x in r.iter_sidecar(t,'quality',['parquet_physical_ordinal'],max_total_rows=4,max_total_bytes=10000))==4)
    before=digest(root/'state.json');fresh=ByteSource();append_scope(root,spec,fresh,{},run_scope=a1);ok('same_completed_generation_retry_zero_source_reads',not fresh.reads and digest(root/'state.json')==before)
    bad=copy.deepcopy(state);bad['committed_parts'][0]['part_id']='TAMPER'
    try:prove_prefix(read_json(seed),bad);raise AssertionError('badprefix accepted')
    except RuntimeError:ok('prefix_identity_drift_rejected',True)
    seed2=freeze_seed(g1,t,work/'seed2');a2=auth('FIXTURE-G2',[2]);s2=ByteSource(batch_rows=2);complete=append_scope(root,spec,s2,{},run_scope=a2)
    try:GenerationReader(g1)
    except (AssertionError,RuntimeError):ok('previous_generation_not_rebound_silently',True)
    else:raise AssertionError('stalegen accepted')
    g2=register_generation(seed2,root,work/'gen2',a2,REPAIR/'g6_domain_clean.py');r2=GenerationReader(g2);b2=r2.materialize_facts(t,['value','row_issue_mask'],max_rows=6,max_bytes=100000)
    ok('complete_gate_now_valid_all6rows',complete['status']=='COMPLETE' and len(b2)==6)
    ok('nonzero_true_violation_survives_next_generation',pc.not_equal(pc.bit_wise_and(b2['row_issue_mask'],8192),0).to_pylist()==[False,False,False,True,False,False] and r2.qc(t)['value']['SOURCE_REPORTING_RESOLUTION_MISMATCH_RETAINED']==1)
    ok('prefix_overlay_reused_no_quality_rebuild_no_values_copy',read_json(g2)['facts_copied']==0 and read_json(g2)['quality_rebuilt']==0 and read_json(g2)['tables'][t]['parts'][0]['quality']['path']==str((prefix/'quality.parquet').resolve()) and read_json(g2)['tables'][t]['legacy_overlay_part_ids']==[p['part_id']])
    ok('source_streams_exact_each_artificial_RG_once',dict(s0.reads)=={(t,0):1} and dict(s1.reads)=={(t,1):1} and dict(s2.reads)=={(t,2):1})
    ok('oldrelease_and_legacy_parts_kept_unchanged',digest(work/'legacy_release.json')==oldreleasehash and all(digest(root/x[k]['path'])==x[k]['sha256'] for x in oldpart for k in ['facts','quality','errors','keys','qc']))
    joined=compose_generations([g2],work/'joined.json','FIXTURE-G6-REGISTRY');jr=GenerationReader(joined);ok('metadata_only_multi_table_registry_route',len(jr.materialize_facts(t,['value'],max_rows=6,max_bytes=100000))==6)
    try:compose_generations([g2,g2],work/'badjoined.json','BAD');raise AssertionError('duplicate table collapsed')
    except ValueError:ok('composed_registry_rejects_silent_latestwins',True)
    atomic_json(HERE/'mechanism_checks.json',{'status':'PASS_ARTIFICIAL_APPEND_QUALITY_GENERATIONS','tests':len(tests),'checks':tests,'fixture_root':str(work),'real_original_RG_reads':0,'real_state_writes':0,'real_quality_release_writes':0,'production_builds':0});print('PASS',len(tests))
if __name__=='__main__':main()

from pathlib import Path
from datetime import date
from decimal import Decimal
import json,uuid,copy
import pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc
from legacy import HERE,atomic_json,digest,read_json
from source import ByteSource,BudgetError,RawCacheMiss
from bounded_store import initialize,append_scope,iter_facts,materialize_facts,resolve_raw,whitelist,fixed_contract_hash
from bounded_kernel import domain_mask,validate_rules

def main():
    folder=HERE/'test_artifacts'/uuid.uuid4().hex;folder.mkdir(parents=True);checks=[]
    def ok(name,value):assert value,name;checks.append({'check':name,'pass':True})
    decimal=pa.array([Decimal('-1'),Decimal('1.5'),Decimal('2'),Decimal('200')],type=pa.decimal256(76,18));mask,errors=domain_mask(decimal,[{'check':'integral'},{'check':'nonnegative'},{'check':'range','min':'0','max':'100'}]);ok('declarative_integral_negative_range_real_masks',mask.to_pylist()==[10,1,0,8])
    dm,_=domain_mask(pa.array(['known','NEW','']),[{'check':'allowed_codes','values':['known']}]);ok('unknown_codes_mask_preserves_input',dm.to_pylist()==[0,4,4])
    try:validate_rules({'fields':[{'domain_checks':[{'check':'guess'}]}]});raise AssertionError('unsupported check silently accepted')
    except ValueError:ok('unsupported_domain_rule_explicitly_rejected',True)
    source=folder/'source.parquet';raw=pa.table({'ticker':['A','B','A','C','D','E','F','G'],'dimension':['ARQ','MRQ','ARQ','ARQ','ARQ','ARQ','ARY','ARY'],'date':['2020-02-01']*8,'reportperiod':['2019-12-31','2020-02-01','2019-12-31','2019-12-31','2019-12-31','2019-12-31','2019-12-31','2019-12-31'],'fiscalperiod':['2019-Q4']*6+['2019-FY']*2,'value':['-1','1.5','2','200','0','1e-24','1.000000000000000000000','1e60']});pq.write_table(raw,source,row_group_size=4);st=source.stat()
    fields=[{'name':n,'kind':'decimal' if n=='value' else 'date' if n in ('date','reportperiod') else 'text','domain_checks':[{'check':'integral'},{'check':'nonnegative'},{'check':'range','min':'0','max':'100'}] if n=='value' else []} for n in raw.column_names]
    spec={'table':'fundamentals','source_path':str(source),'source_file_id':digest(source),'source_bytes':st.st_size,'source_mtime_ns':st.st_mtime_ns,'source_rows':8,'source_row_groups':2,'row_group_counts':[4,4],'fields':fields,'candidate_keys':['ticker','dimension','date','reportperiod'],'source_snapshot_id':'ARTIFICIAL','authorized_groups':[0,1]}
    cache=ByteSource(max_cache_bytes=128,max_batch_bytes=4096,max_rg_encoded_bytes=100000,batch_rows=2)
    for _,_,batch in cache.iter_group(spec,0,allowed_groups={0}):ok('byte_cache_charge_under128_each_step',cache.bytes<=128)
    ok('oversized_cache_items_not_retained',cache.uncached_oversized>0 and cache.bytes==0)
    try:next(cache.iter_group(spec,1,allowed_groups={0}));raise AssertionError('unauthorized group')
    except PermissionError:ok('source_RG_scope_guard_before_read',True)
    root=folder/'retry';initialize(root,spec);s1=ByteSource(batch_rows=2,max_batch_bytes=4096,max_rg_encoded_bytes=100000,max_cache_bytes=4096)
    try:append_scope(root,spec,s1,{'A':1},target_part_bytes=1,max_part_bytes=4096,fault='after_first_commit')
    except RuntimeError as e:ok('injected_checkpoint_stop','INJECTED' in str(e))
    try:list(iter_facts(root,'fundamentals',['ticker'],max_total_rows=100,max_total_bytes=100000));raise AssertionError('partial default admitted')
    except RuntimeError:ok('partial_reader_default_rejected',True)
    orphan=root/'attempts'/'FAILED_ATTEMPT';orphan.mkdir(parents=True);pq.write_table(pa.table({'ticker':['BAD']}),orphan/'facts.parquet')
    s2=ByteSource(batch_rows=2,max_batch_bytes=4096,max_rg_encoded_bytes=100000,max_cache_bytes=4096);state=append_scope(root,spec,s2,{'A':1},target_part_bytes=1,max_part_bytes=4096)
    out=materialize_facts(root,'fundamentals',['ticker','value','row_issue_mask'],max_rows=8,max_bytes=10000,max_batch_rows=2);ok('checkpoint_no_duplicate_or_failed_attempt_glob',len(out)==8 and 'BAD' not in out['ticker'].to_pylist())
    ok('global_external_QC_marks_crosspart_all_duplicate_conflicts',(out['row_issue_mask'][0].as_py()&32)!=0 and (out['row_issue_mask'][2].as_py()&32)!=0)
    ok('no_sign_or_precision_change',out['value'].to_pylist()==[Decimal('-1'),Decimal('1.5'),Decimal(2),Decimal(200),Decimal(0),None,Decimal(1),None])
    try:materialize_facts(root,'fundamentals',['ticker'],max_rows=3,max_bytes=10000,max_batch_rows=2);raise AssertionError('row cap')
    except BudgetError:ok('explicit_materialization_row_cap',True)
    try:materialize_facts(root,'fundamentals',['value'],max_rows=8,max_bytes=1,max_batch_rows=2);raise AssertionError('byte cap')
    except BudgetError:ok('explicit_materialization_byte_cap',True)
    try:list(iter_facts(root,'fundamentals',['ticker']));raise AssertionError('implicit budgets')
    except ValueError:ok('missing_explicit_budgets_rejected',True)
    try:list(iter_facts(root,'fundamentals',['ticker'],as_of='2020-01-01T00:00:00Z',max_total_rows=8,max_total_bytes=10000));raise AssertionError('unknown time')
    except RuntimeError:ok('unknown_time_mapping_not_guessed',True)
    partial=copy.deepcopy(spec);partial['authorized_groups']=[0];pr=folder/'partial';ps=ByteSource(batch_rows=2,max_batch_bytes=4096,max_rg_encoded_bytes=100000,max_cache_bytes=4096);pstate=append_scope(pr,partial,ps,{'A':1},target_part_bytes=4096,max_part_bytes=8192)
    ok('authorized_RG_scope_complete_not_whole_table_complete',pstate['status']=='PARTIAL' and pstate['committed_rows']==4 and pstate['authorized_scope_complete'])
    qa=materialize_facts(pr,'fundamentals',['ticker'],purpose='committed_partial_data_qa',max_rows=4,max_bytes=10000);ok('explicit_partial_QA_reader',len(qa)==4)
    rawresult=resolve_raw(pr,[0,1],['ticker','value'],source_session=ps);ok('cache_raw_pointer_exact',rawresult['value'].to_pylist()==['-1','1.5'])
    before=dict(ps.reads);append_scope(pr,partial,ps,{'A':1});ok('completed_scope_resume_zero_source_reads',dict(ps.reads)==before)
    q=read_json(pr/'state.json');quality=pq.read_table(pr/q['committed_parts'][0]['quality']['path']);ok('domain_checks_written_not_pending',quality['domain__value'].to_pylist()==[10,1,0,8])
    oldspec=digest(pr/'spec.json');oldparts=copy.deepcopy(q['committed_parts'])
    authorization={'status':'CONTROLLER_APPROVED_RUN_SCOPE','generation':'ARTIFICIAL-G2','data_contract_sha256':fixed_contract_hash(partial),'source_file_id':partial['source_file_id'],'allowed_source_groups':[1],'approval_evidence':'artificial boundary fixture;not production authorization'}
    nextsession=ByteSource(batch_rows=2,max_batch_bytes=4096,max_rg_encoded_bytes=100000,max_cache_bytes=4096)
    completed=append_scope(pr,partial,nextsession,{'A':1},run_scope=authorization,target_part_bytes=4096,max_part_bytes=8192,qc_memory_limit_bytes=128*1024**2,qc_spill_limit_bytes=64*1024**2)
    ok('new_generation_continues_without_reopening_RG0',completed['status']=='COMPLETE' and completed['committed_rows']==8 and len(nextsession.reads)==1 and dict(nextsession.reads)=={('fundamentals',1):1})
    ok('old_contract_and_parts_unchanged_on_scope_extension',digest(pr/'spec.json')==oldspec and completed['committed_parts'][:len(oldparts)]==oldparts and all(digest(pr/x[k]['path'])==x[k]['sha256'] for x in oldparts for k in ['facts','quality','errors','keys','qc']))
    previous=dict(nextsession.reads);append_scope(pr,partial,nextsession,{'A':1},run_scope=authorization);ok('same_scope_generation_idempotent_no_source_reads',nextsession.reads==previous)
    bad=copy.deepcopy(authorization);bad.update(generation='ARTIFICIAL-BAD',allowed_source_groups=[0])
    try:append_scope(pr,partial,nextsession,{},run_scope=bad);raise AssertionError('oldRG allowed')
    except PermissionError:ok('new_generation_rejects_completed_RG',True)
    import key_qc
    try:key_qc.connect(folder/'bad_budget',memory_limit_bytes=0);raise AssertionError('unboundedQC')
    except ValueError:ok('QC_requires_finite_positive_resource_budgets',True)
    try:key_qc.connect(folder/'bad_disk',spill_limit_bytes=10**30);raise AssertionError('diskcheck')
    except RuntimeError:ok('QC_actual_disk_capacity_guard',True)
    sparse=folder/'sparse';sparse.mkdir();n=8001
    sparse_raw=pa.table({'ticker':['EDGE']+['MIDDLE']*(n-2)+['EDGE'],'dimension':['ARQ']*n,'date':['2020-02-01']*n,'reportperiod':['2019-12-31']*n,'fiscalperiod':['2019-Q4']*n,'value':['1']*n})
    sparsefile=sparse/'source.parquet';pq.write_table(sparse_raw,sparsefile,row_group_size=n);ss=sparsefile.stat();sp=copy.deepcopy(spec);sp.update(source_path=str(sparsefile),source_file_id=digest(sparsefile),source_bytes=ss.st_size,source_mtime_ns=ss.st_mtime_ns,source_rows=n,source_row_groups=1,row_group_counts=[n],authorized_groups=[0])
    sstate=append_scope(sparse/'production',sp,ByteSource(batch_rows=n),{})
    sparseout=list(iter_facts(sparse/'production','fundamentals',['ticker','parquet_physical_ordinal','row_issue_mask'],filters=[('ticker','=','EDGE')],max_batch_rows=n,max_total_rows=2,max_total_bytes=10000))
    ok('sparse_exact_ordinal_flags_no_wide_range_materialization',len(sparseout)==1 and sparseout[0]['parquet_physical_ordinal'].to_pylist()==[0,n-1] and sparseout[0].schema.metadata[b'key_flag_rows_materialized']==b'2' and pq.read_metadata(sparse/'production'/sstate['global_key_flags']['path']).num_rows==n)
    report={'status':'PASS_ARTIFICIAL_BOUNDED_MECHANISMS','checks':checks,'tests':len(checks),'no_production_source_scans':True,'output_root':str(folder)};atomic_json(HERE/'mechanism_checks.json',report);print(json.dumps(report,ensure_ascii=False))
if __name__=='__main__':main()

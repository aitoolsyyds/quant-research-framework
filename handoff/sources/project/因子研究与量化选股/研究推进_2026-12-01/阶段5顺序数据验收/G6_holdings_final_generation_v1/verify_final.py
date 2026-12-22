from run_final import *
from generation_reader import GenerationReader
from reader import CorrectedReader
from collections import Counter
from legacy import CODES
import numpy as np

def main():
    result=read_json(HERE/'run_result.json');reader=GenerationReader(HERE/'active_quality_registry.json');t='holdings';entry=reader.entry(t);tr=Path(entry['table_root']);spec=read_json(tr/'spec.json');state=read_json(tr/'state.json');n=83882817;checks=[]
    def ok(name,v):assert v,name;checks.append({'check':name,'pass':True})
    ok('holdings_COMPLETE_all_source_rows',state['status']=='COMPLETE' and state['committed_rows']==n and spec['source_rows']==n)
    old=read_json(HERE/'seeds/holdings/seed.json');ok('all_old8parts_exact_prefix',state['committed_parts'][:len(old['base_receipts'])]==old['base_receipts'])
    cursor=0;groups={};bindings=[]
    for p in state['committed_parts']:
        for k in ['facts','quality','errors','keys','qc']:
            b=binding(tr/p[k]['path']);assert b['sha256']==p[k]['sha256'];bindings.append(b)
        for span in p['source_ranges']:
            assert span['ordinal_start']==cursor and span['offset']==groups.get(span['rg'],0);groups[span['rg']]=groups.get(span['rg'],0)+span['rows'];cursor+=span['rows']
    ok('all683_RG_and_contiguous_state_ranges',cursor==n and groups==dict(enumerate(spec['row_group_counts'])))
    keyqc=read_json(tr/state['global_key_qc']['path']);ok('full_crosspart_keyQC_and_finite_approved_budgets',keyqc['committed_rows']==n and keyqc['unique_source_ordinals']==n and keyqc['full_source_global_key_acceptance'] and keyqc['all_parts_included']==len(state['committed_parts']) and keyqc['memory_limit_bytes']==4294967296 and keyqc['spill_limit_bytes']==68719476736)
    ends=np.cumsum(spec['row_group_counts'],dtype=np.int64);prefix=np.concatenate((np.array([0],np.int64),ends[:-1]));rows=0;row8192=0;rowmasked=Counter();peakbatch=0
    cols=['parquet_physical_ordinal','source_row_group','source_row_offset','row_issue_mask','native_security_id','native_key_state','published_at','available_at','assumed_available_at']
    event('validation_fact_projection_start',rows=n)
    for b in reader.iter_facts(t,cols,max_batch_rows=8192,max_batch_bytes=16*1024**2,max_total_rows=n,max_total_bytes=256*1024**3):
        ordinal=b['parquet_physical_ordinal'].to_numpy();expected=np.arange(rows,rows+len(b),dtype=np.int64);assert np.array_equal(ordinal,expected);rg=np.searchsorted(ends,ordinal,side='right');assert np.array_equal(b['source_row_group'].to_numpy(),rg);assert np.array_equal(b['source_row_offset'].to_numpy(),ordinal-prefix[rg]);rows+=len(b);peakbatch=max(peakbatch,b.get_total_buffer_size())
        assert all(b[c].null_count==len(b) for c in ['published_at','available_at','assumed_available_at']);assert b['native_security_id'].null_count==len(b)
        row8192+=pc.sum(pc.cast(pc.not_equal(pc.bit_wise_and(b['row_issue_mask'],8192),0),pa.int64())).as_py();rowmasked.update({str(x['values']):x['counts'] for x in pc.value_counts(b['row_issue_mask']).to_pylist()})
        if rows%10485760<8192:event('validation_fact_progress',rows=rows)
    ok('all_actual_fact_ordinals_RG_offsets_active_reader',rows==n);ok('all_unknown_actual_clocks_and_unbridged_security_retained',True)
    qc=reader.qc(t);ok('active_fieldQC_all6fields_all_rows',set(qc)=={f['name'] for f in spec['fields']} and all(x['rows']==n for x in qc.values()))
    names=[f['name'] for f in spec['fields']];grain=['value','units'];qcols=['parquet_physical_ordinal']+names+['domain__'+name for name in names]+['context__date__NOT_CALENDAR_QUARTER_END','context__investorid__INVESTOR_ID_EXPECTED_SIX_CHARS_SOURCE_RETAINED']+['context__'+f+'__SOURCE_REPORTING_RESOLUTION_MISMATCH_RETAINED' for f in grain];qrows=0;parse={f:Counter() for f in names};domains=Counter();contexts=Counter();anygrain=0
    event('validation_quality_start',rows=n)
    for b in reader.iter_sidecar(t,'quality',qcols,max_batch_rows=8192,max_batch_bytes=16*1024**2,max_total_rows=n,max_total_bytes=256*1024**3):
        assert np.array_equal(b['parquet_physical_ordinal'].to_numpy(),np.arange(qrows,qrows+len(b),dtype=np.int64));qrows+=len(b)
        for f in names:
            parse[f].update({int(x['values']):x['counts'] for x in pc.value_counts(b[f]).to_pylist()});domains[f]+=pc.sum(pc.cast(pc.not_equal(b['domain__'+f],0),pa.int64())).as_py()
        masks=[]
        for f in grain:
            c='context__'+f+'__SOURCE_REPORTING_RESOLUTION_MISMATCH_RETAINED';contexts[f]+=pc.sum(b[c]).as_py();masks.append(pc.not_equal(b[c],0))
        anygrain+=pc.sum(pc.cast(pc.or_(*masks),pa.int64())).as_py();contexts['quarter']+=pc.sum(b['context__date__NOT_CALENDAR_QUARTER_END']).as_py();contexts['investorformat']+=pc.sum(b['context__investorid__INVESTOR_ID_EXPECTED_SIX_CHARS_SOURCE_RETAINED']).as_py()
        if qrows%10485760<8192:event('validation_quality_progress',rows=qrows)
    for f in names:
        for label,code in CODES.items():assert qc[f].get(label,0)==parse[f].get(code,0),(f,label,qc[f].get(label),parse[f].get(code))
        assert qc[f]['domain_violation_rows']==domains[f]
    ok('full_parse_and_domain_quality_match_active_QC',qrows==n)
    ok('full_context_QC_and_row8192_consistent',all(contexts[f]==qc[f]['SOURCE_REPORTING_RESOLUTION_MISMATCH_RETAINED'] for f in grain) and contexts['quarter']==qc['date']['NOT_CALENDAR_QUARTER_END'] and contexts['investorformat']==qc['investorid']['INVESTOR_ID_EXPECTED_SIX_CHARS_SOURCE_RETAINED'] and anygrain==row8192)
    errors=Counter()
    for b in reader.iter_sidecar(t,'errors',['code'],max_batch_rows=8192,max_total_rows=n*32,max_total_bytes=256*1024**3):errors.update({str(x['values']):x['counts'] for x in pc.value_counts(b['code']).to_pylist()})
    ok('errors2007_equals_actual_grain_context',errors.get('2007',0)==contexts['value']+contexts['units'])
    before=digest(tr/'state.json');fresh=ByteSource();auth=read_json(M/'G6_holdings_剩余全表零安全运行授权_v1.json');append_scope(tr,spec,fresh,{},run_scope=auth);ok('completed_scope_retry_zero_source_reads',not fresh.reads and digest(tr/'state.json')==before)
    try:GenerationReader(STAGE/'G6_zero_safe_batch1_v1/active_quality_registry.json')
    except (AssertionError,RuntimeError):ok('old_registry_not_falsely_rebound_current_holdings',True)
    else:raise AssertionError('oldregistry stillclaimsnewstate')
    # Summary metadata only: no summary facts/quality source or value reread.
    previous=read_json(STAGE/'G6_zero_safe_batch1_v1/active_quality_registry.json');current=read_json(HERE/'active_quality_registry.json')
    ok('two_complete_summary_generations_reused_unchanged',all(current['tables'][s]==previous['tables'][s] for s in ['holdings_ticker','holdings_investor']))
    inputs=read_json(HERE/'input_manifest.json');ok('all_prefix_part_release_spec_and_code_hashes_unchanged',all(digest(x['path'])==x['sha256'] for x in inputs['parent_part_bindings']+inputs['code']+[inputs['quality_release']]))
    atomic_json(HERE/'active_field_QC.json',qc)
    atomic_json(HERE/'validation.json',{'status':'PASS_EXECUTOR_FULL_HOLDINGS_NORMALIZATION_PENDING_CONTROLLER','tests':len(checks),'checks':checks,'rows':rows,'quality_rows':qrows,'actual_fact_ordinal_values_verified':rows,'actual_RG_offset_values_verified':rows,'source_field_quality_cells':n*6,'parse_counts':{f:dict(c) for f,c in parse.items()},'domain_counts':dict(domains),'context_counts':dict(contexts),'row8192_count':row8192,'row_issue_mask_counts':dict(rowmasked),'errors':dict(errors),'key_QC':keyqc,'max_projected_batch_bytes':peakbatch,'committed_bindings':bindings,'source_oldRG0_16_reads':0,'summary_value_source_reads':0,'original_source_reads_validation':0,'old_canonical_values_copied_rebuilt':0,'summary_metadata_only_reuse':True,'controller_signoff':None,'stage5_signoff':None});event('validation_complete',tests=len(checks),rows=rows)
if __name__=='__main__':main()

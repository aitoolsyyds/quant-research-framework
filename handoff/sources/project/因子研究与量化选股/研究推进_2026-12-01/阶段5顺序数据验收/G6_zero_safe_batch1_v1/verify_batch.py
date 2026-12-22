from run_batch import *
from generation_reader import GenerationReader
from reader import CorrectedReader
from collections import Counter
import numpy as np

def main():
    result=read_json(HERE/'run_result.json');reader=GenerationReader(HERE/'active_quality_registry.json');checks=[];reports={};allbindings=[]
    def ok(n,v):assert v,n;checks.append({'check':n,'pass':True})
    try:CorrectedReader(REPAIR/'release.json')
    except (AssertionError,RuntimeError):ok('old_quality_release_keeps_old_state_binding',True)
    else:raise AssertionError('oldrelease falselyclaimed current')
    for t in TABLES:
        e=reader.entry(t);tr=Path(e['table_root']);spec=read_json(tr/'spec.json');state=read_json(tr/'state.json');n=state['committed_rows'];cursor=0;groups={};sourceqc={}
        for p in state['committed_parts']:
            for k in ['facts','quality','errors','keys','qc']:
                b=binding(tr/p[k]['path']);assert b['sha256']==p[k]['sha256'];allbindings.append(b)
            for span in p['source_ranges']:
                assert span['ordinal_start']==cursor and span['offset']==groups.get(span['rg'],0);groups[span['rg']]=groups.get(span['rg'],0)+span['rows'];cursor+=span['rows']
        expected_groups=range(17) if t=='holdings' else range(spec['source_row_groups']);ok(t+'_all_committed_prefix_ordinals_and_RG_rows',cursor==n and groups=={g:spec['row_group_counts'][g] for g in expected_groups})
        kq=read_json(tr/state['global_key_qc']['path']);ok(t+'_key_QC_all_parts_and_actual_prefix',kq['committed_rows']==n and kq['unique_source_ordinals']==n and kq['all_parts_included']==len(state['committed_parts']) and kq['memory_limit_bytes']==1073741824 and kq['spill_limit_bytes']==4294967296)
        if t=='holdings':
            try:list(reader.iter_facts(t,['ticker'],max_total_rows=n,max_total_bytes=4*1024**3));raise AssertionError('PARTIAL admitted')
            except RuntimeError:ok(t+'_PARTIAL_default_rejected',True)
        else:ok(t+'_COMPLETE_expected',state['status']=='COMPLETE' and n==spec['source_rows'] and kq['full_source_global_key_acceptance'])
        purpose='committed_partial_data_qa' if t=='holdings' else 'complete_facts';rows=0;bit8192=0;context=Counter();grainfields=[f for f in spec['fields'] if 'reports1decimal' in f.get('precision_contract','') and f.get('scale_power10',0)>1]
        amount='value' if t=='holdings' else 'totalvalue';selection=['parquet_physical_ordinal','row_issue_mask','native_security_id','native_key_state',amount,'published_at','available_at','assumed_available_at']
        for b in reader.iter_facts(t,selection,purpose=purpose,max_batch_rows=2048,max_batch_bytes=16*1024**2,max_total_rows=n,max_total_bytes=4*1024**3):
            assert np.array_equal(b['parquet_physical_ordinal'].to_numpy(),np.arange(rows,rows+len(b)));rows+=len(b);assert all(b[c].null_count==len(b) for c in ['published_at','available_at','assumed_available_at']);bit8192+=pc.sum(pc.cast(pc.not_equal(pc.bit_wise_and(b['row_issue_mask'],8192),0),pa.int64())).as_py()
            if t=='holdings_investor':assert not pc.any(pc.not_equal(pc.bit_wise_and(b['row_issue_mask'],4),0)).as_py()
        ok(t+'_active_reader_full_scope_contiguous_units_identity_clocks',rows==n)
        qc=reader.qc(t);ok(t+'_active_QC_each_sourcefield_all_rows',set(qc)=={f['name'] for f in spec['fields']} and all(x['rows']==n for x in qc.values()))
        qcols=['parquet_physical_ordinal']+['context__'+f['name']+'__SOURCE_REPORTING_RESOLUTION_MISMATCH_RETAINED' for f in grainfields];qrows=0;any_rows=0
        for b in reader.iter_sidecar(t,'quality',qcols,max_batch_rows=2048,max_total_rows=n,max_total_bytes=2*1024**3):
            assert b['parquet_physical_ordinal'].to_pylist()==list(range(qrows,qrows+len(b)));qrows+=len(b);anybad=np.zeros(len(b),dtype=bool)
            for f in grainfields:
                col='context__'+f['name']+'__SOURCE_REPORTING_RESOLUTION_MISMATCH_RETAINED';context[f['name']]+=pc.sum(b[col]).as_py();anybad|=pc.not_equal(b[col],0).to_numpy(zero_copy_only=False)
            any_rows+=int(anybad.sum())
        ok(t+'_active_quality_QC_and_8192_consistent',qrows==n and any_rows==bit8192 and all(context[f['name']]==qc[f['name']]['SOURCE_REPORTING_RESOLUTION_MISMATCH_RETAINED'] for f in grainfields))
        errors=Counter()
        for b in reader.iter_sidecar(t,'errors',['code'],max_total_rows=max(1,n*64),max_total_bytes=2*1024**3):errors.update({str(x['values']):x['counts'] for x in pc.value_counts(b['code']).to_pylist()})
        ok(t+'_active_errors2007_match_context',errors.get('2007',0)==sum(context.values()))
        # No full-value reconstruction: legacy canonical references stay identical.
        seed=read_json(HERE/'seeds'/t/'seed.json');ok(t+'_old_corrected_prefix_quality_referenced_once',e['legacy_overlay_part_ids']==[p['part_id'] for p in seed['parts']] and len(e['parts'])==len(state['committed_parts']) and e['parts'][:len(seed['parts'])]==seed['parts'])
        before=digest(tr/'state.json');fresh=ByteSource();a=read_json(M/f'G6_{t}_后续首批零安全运行授权_v1.json');append_scope(tr,spec,fresh,{},run_scope=a);ok(t+'_same_scope_retry_zero_RG_reads_state_unchanged',not fresh.reads and digest(tr/'state.json')==before)
        atomic_json(HERE/'active_field_QC'/f'{t}.json',qc);reports[t]={'status':state['status'],'rows':rows,'parts':len(e['parts']),'new_groups':a['allowed_source_groups'],'grain_context_counts':dict(context),'row8192_count':bit8192,'error_code_counts':dict(errors),'key_QC':kq,'remaining_source_rows':spec['source_rows']-n}
    inputs=read_json(HERE/'input_manifest.json');ok('all_original_prefix_objects_and_frozen_code_unchanged',all(digest(x['path'])==x['sha256'] for x in inputs['parent_part_bindings']+inputs['code']+[inputs['quality_release']]))
    atomic_json(HERE/'validation.json',{'status':'PASS_EXECUTOR_ACTIVE_QUALITY_BATCH_PENDING_CONTROLLER','tests':len(checks),'checks':checks,'tables':reports,'rows':sum(x['rows'] for x in reports.values()),'committed_objects':allbindings,'original_source_reads_validation':0,'values_rebuilt_or_copied':0,'raw_old_quality_aggregate_used_as_active':False,'controller_signoff':None,'stage5_overall_signoff':None});print('PASS',len(checks))
if __name__=='__main__':main()

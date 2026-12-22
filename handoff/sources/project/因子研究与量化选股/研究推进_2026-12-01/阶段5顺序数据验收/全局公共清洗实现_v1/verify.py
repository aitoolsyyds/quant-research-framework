"""Actual G1 validation uses the already-read raw RG cache; no second source read."""
from pathlib import Path
from decimal import Decimal
from datetime import date
import json
import numpy as np,pyarrow as pa,pyarrow.compute as pc,pyarrow.parquet as pq
from storage import read_facts,resolve_raw,committed_parts,get_spec,read_json,atomic_json,run_table
from schema_config import ROOT,G1
from kernel import CODES

def verify_g1(store,session):
    rows={};allqc={};checks=[];numeric_checks=0;rawcells=0;literal_examples=[]
    def record(name,condition):assert condition,name;checks.append({'check':name,'pass':True})
    for t in G1:
        spec,state,paths=committed_parts(store,t);facts=read_facts(store,t);source=session.get(spec,0);n=len(source)
        record(t+'_row_count_and_exact_physical_coverage',len(facts)==spec['source_rows'] and facts['parquet_physical_ordinal'].to_pylist()==list(range(n)) and set(facts['source_row_group'].to_pylist())=={0} and facts['source_row_offset'].to_pylist()==list(range(n)))
        replay=read_facts(store,t,fields=['parquet_physical_ordinal'],include_raw=True,session=session)
        for f in spec['fields']:
            name=f['name'];record(t+'.'+name+'_all_raw_pointer_cells_equal_source',replay['raw__'+name].equals(source[name]));rawcells+=n
            if f['kind']=='decimal':
                values=facts[name];indices=set(np.linspace(0,n-1,min(n,40),dtype=int).tolist())
                for mask in [pc.equal(values,0),pc.less(values,0),pc.greater(values,0)]:indices.update(np.flatnonzero(pc.fill_null(mask,False).to_numpy(zero_copy_only=False))[:12].tolist())
                for i in sorted(indices):
                    raw=source[name][i].as_py();actual=values[i].as_py()
                    if raw is None or raw=='':assert actual is None
                    else:
                        d=Decimal(raw)
                        if d.is_finite() and actual is not None:assert actual==d,(t,name,i,raw,actual)
                    numeric_checks+=1
                record(t+'.'+name+'_identity_units_no_generic_scale',f['scale_power10']==0 and f['source_unit']==f['normalized_unit'])
            if f['kind']=='text':
                idx=np.flatnonzero(pc.fill_null(pc.equal(source[name],'NA'),False).to_numpy(zero_copy_only=False))
                if len(idx):
                    record(t+'.'+name+'_NA_literal_retained',all(facts[name][int(i)].as_py()=='NA' for i in idx));literal_examples.append({'table':t,'field':name,'ordinal':int(idx[0]),'raw':'NA','typed':facts[name][int(idx[0])].as_py(),'count':len(idx)})
        record(t+'_actual_and_assumed_time_all_null_separate',all(facts[f].null_count==n for f in ['published_at','available_at','assumed_available_at','csv_logical_ordinal']))
        qcs={}
        for p in state['committed_parts']:
            q=read_json(Path(store)/p['qc']['path'])
            for field,v in q.items():
                accumulator=qcs.setdefault(field,{})
                for code,count in v.items():accumulator[code]=accumulator.get(code,0)+count
        for f in spec['fields']:
            q=qcs[f['name']];record(t+'.'+f['name']+'_disjoint_status_counts_cover_all_rows',sum(q[v] for v in CODES.values())==n)
        allqc[t]=qcs
        key=read_json(Path(store)/state['global_key_qc']['path']);record(t+'_global_candidate_key_projection_all_parts',key['source_rows']==n and key['surrogate_unique_and_full'])
        issuecount=sum(pq.ParquetFile(Path(store)/p['issues']['path']).metadata.num_rows for p in state['committed_parts'])
        rows[t]={'source_rows':n,'committed_rows':len(facts),'source_fields':len(spec['fields']),'committed_parts':len(paths),'sparse_field_issue_records':issuecount,'key_QC':key,'native_key_state_counts':dict(zip(pc.value_counts(facts['native_key_state']).field('values').to_pylist(),pc.value_counts(facts['native_key_state']).field('counts').to_pylist()))}
        if t=='sp500':record('sp500_no_snapshot_candidate_promoted_to_exact_historical',facts['native_security_id'].null_count==n and all(v in ['CONDITIONAL_SNAPSHOT_LABEL_UNVERIFIED_HISTORICAL','UNRESOLVED'] for v in pc.unique(facts['native_key_state']).to_pylist()))
    catalog=read_json(Path(store)/'catalog.json');record('four_complete_ten_not_built_catalog_partial',catalog['status']=='PARTIAL' and sum(v['status']=='COMPLETE' for v in catalog['tables'].values())==4 and sum(v['status']=='NOT_BUILT' for v in catalog['tables'].values())==10)
    try:read_facts(store,'fundamentals');raise AssertionError('unbuilt read admitted')
    except RuntimeError:record('unbuilt_large_table_read_rejected_without_source_read',True)
    narrow=read_facts(store,'metrics',fields=['ticker','date','price'],filters=[('ticker','=','AAPL'),('date','>=',date(2026,1,1))]);record('actual_metrics_column_security_date_filter',narrow.column_names==['ticker','date','price'] and len(narrow)>0 and set(narrow['ticker'].to_pylist())=={'AAPL'})
    unknown=read_facts(store,'metrics',fields=['ticker'],as_of='2026-11-30T23:00:00Z');record('unknown_actual_availability_empty_not_silent_time_join',len(unknown)==0 and b'NO_VERIFIED' in unknown.schema.metadata[b'query_status'])
    record('G1_original_source_RG_read_once_including_raw_replay',len(session.read_counts)==4 and all(v==1 for v in session.read_counts.values()))
    report={'status':'PASS_G1_TYPED_FACTS_AND_CURRENT_SCOPED_QA_NOT_STAGE5_OVERALL','source_rows':sum(v['source_rows'] for v in rows.values()),'fields':sum(v['source_fields'] for v in rows.values()),'tables':rows,'all_source_raw_cells_checked_via_cache_and_rawresolver':rawcells,'independent_Decimal_sample_checks':numeric_checks,'numeric_sampling_not_claimed_independent_Decimal_everycell':True,'NA_real_source_examples':literal_examples,'actual_projection_example':narrow.to_pylist(),'projection_query_plan':json.loads(narrow.schema.metadata[b'query_plan']),'actual_checks':checks,'real_source_RG_reads':{str(k):v for k,v in session.read_counts.items()},'no_factor_returns_or_effects_computed':True,'G1_vendor_provided_return_metrics_only_typed_not_recomputed':True,'other10tables':'NOT_BUILT','stage5_overall_signoff':None};atomic_json(ROOT/'field_QC.json',allqc);atomic_json(ROOT/'actual_checks.json',checks);atomic_json(ROOT/'actual_validation.json',report)
    print(json.dumps({'event':'real_validation_complete','rows':report['source_rows'],'fields':report['fields'],'raw_cells':rawcells,'decimal_samples':numeric_checks,'checks':len(checks)},ensure_ascii=False),flush=True)

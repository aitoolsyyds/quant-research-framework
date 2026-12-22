"""Only fundamentals sourceRG0; real output remains resumable production data."""
from pathlib import Path
from decimal import Decimal
from datetime import datetime,timezone
from collections import Counter
import resource,sys,time,json
import numpy as np,pyarrow as pa,pyarrow.compute as pc,pyarrow.parquet as pq
from legacy import HERE,atomic_json,read_json,digest,VERSION,duckdb
from domain import fundamental_spec,native_lookup,D
from source import ByteSource
from bounded_store import append_scope,iter_facts,materialize_facts,resolve_raw

def event(name,**kw):
    row={'at_utc':datetime.now(timezone.utc).isoformat(),'event':name,**kw}
    with (HERE/'operations.jsonl').open('a') as f:f.write(json.dumps(row,ensure_ascii=False)+'\n');f.flush()
    print(json.dumps(row,ensure_ascii=False),flush=True)

def main():
    spec=fundamental_spec();root=HERE/'production';source=ByteSource(max_cache_bytes=256*1024**2,max_batch_bytes=16*1024**2,max_rg_encoded_bytes=192*1024**2,batch_rows=2048);lookup=native_lookup();witnesses=[];metrics={'source_batches':0,'rows_seen':0,'original_raw_cells_checked':0,'Decimal_sample_checks':0,'max_normalized_batch_bytes':0,'max_quality_batch_bytes':0};qcrows=[]
    atomic_json(HERE/'preflight.json',{'version':VERSION,'explicit_source_scope':[0],'source_file_bytes':spec['source_bytes'],'source_digest_inherited':spec['source_file_id'],'no_new_source_hash':True,'whole_source_rows':spec['source_rows'],'source_RG0_rows':spec['row_group_counts'][0],'fields':112,'numeric_fields':105,'cache_budget':source.max_cache_bytes,'input_batch_budget':source.max_batch_bytes,'source_RG_decode_estimate_budget':source.max_rg_encoded_bytes,'target_part_bytes':64*1024**2,'DuckDB':duckdb.__version__,'source_rule':'originalrawRG0only;allotherRGsforbidden','domain_config':str(D),'source_snapshot_lookup':'acceptedG1tickersfundamentalscurrentnativekeys only;nothistoricalissuerME'})
    if (root/'state.json').exists() and read_json(root/'state.json').get('authorized_scope_complete'):
        event('already_complete_authorized_scope_do_not_rescan');return
    initial_code={n:digest(HERE/n) for n in ['source.py','bounded_kernel.py','bounded_store.py','key_qc.py','domain.py','run_pilot.py']};atomic_json(HERE/'code_at_pilot_start.json',initial_code)
    start=time.time();event('pilot_start',RG=0,rows=spec['row_group_counts'][0])
    def check(raw,facts,quality,s,rg,offset,ordinal,session):
        metrics['source_batches']+=1;metrics['rows_seen']+=len(raw);metrics['max_normalized_batch_bytes']=max(metrics['max_normalized_batch_bytes'],facts.nbytes);metrics['max_quality_batch_bytes']=max(metrics['max_quality_batch_bytes'],quality.nbytes)
        # Every current batch can be resolved without any source IO; full raw arrays
        # compared through this cache locator, not a duplicate physical raw dataset.
        sample_ord=[ordinal,ordinal+len(raw)-1];back=resolve_raw(root,sample_ord,[f['name'] for f in s['fields']],source_session=session)
        for i,f in enumerate(s['fields']):assert back[f['name']].to_pylist()==[raw[f['name']][0].as_py(),raw[f['name']][-1].as_py()]
        metrics['original_raw_cells_checked']+=2*len(s['fields'])
        rows=set([0,len(raw)//2,len(raw)-1])
        for f in s['fields']:
            name=f['name']
            if f['kind']=='decimal':
                for i in rows:
                    token=raw[name][i].as_py();value=facts[name][i].as_py();code=quality[name][i].as_py()
                    if token is None or token=='':assert value is None
                    elif code==0:assert value==Decimal(token),(name,token,value)
                    metrics['Decimal_sample_checks']+=1
        ar=pc.starts_with(raw['dimension'],'AR');mr=pc.starts_with(raw['dimension'],'MR');public=facts['public_date'];assert pc.all(pc.fill_null(pc.equal(pc.filter(public,ar),pc.filter(facts['date'],ar)),True)).as_py();assert pc.filter(public,mr).null_count==pc.sum(pc.cast(mr,pa.int64())).as_py()
        witnesses.append({'RG':rg,'source_offset':offset,'rows':len(raw),'first_ordinal':ordinal,'last_ordinal':ordinal+len(raw)-1,'raw_endpoint_cells_checked':224,'independent_Decimal_samples':len(rows)*105,'dimensions':pc.unique(raw['dimension']).to_pylist(),'published_at':None,'available_at':None,'sample_value':facts['assets'][0].as_py()})
        if metrics['source_batches']%10==0:event('pilot_progress',batches=metrics['source_batches'],rows=metrics['rows_seen'],cache_bytes=session.bytes,ru_maxrss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
    state=append_scope(root,spec,source,lookup,target_part_bytes=64*1024**2,max_part_bytes=80*1024**2,max_groups_per_part=8,witness=check)
    assert state['status']=='PARTIAL' and state['committed_rows']==spec['row_group_counts'][0] and source.reads[('fundamentals',0)]==1 and len(source.reads)==1
    total=0
    for table in iter_facts(root,'fundamentals',['parquet_physical_ordinal','ticker','dimension','assets','published_at','available_at','assumed_available_at'],purpose='committed_partial_data_qa',max_batch_rows=2048,max_batch_bytes=1024**2,max_total_rows=state['committed_rows'],max_total_bytes=64*1024**2):
        assert all(table[c].null_count==len(table) for c in ['published_at','available_at','assumed_available_at']);total+=len(table)
    assert total==state['committed_rows']
    try:list(iter_facts(root,'fundamentals',['ticker'],max_total_rows=1000,max_total_bytes=1000000));raise AssertionError('partialdefaultreleased')
    except RuntimeError:pass
    # Reusing the completed authorized scope must open zero source RGs.
    fresh=ByteSource();append_scope(root,spec,fresh,lookup);assert not fresh.reads
    qcs={}
    for p in state['committed_parts']:
        q=read_json(root/p['qc']['path'])
        for f,counts in q.items():qcs.setdefault(f,Counter()).update(counts)
    atomic_json(HERE/'field_QC.json',{f:dict(v) for f,v in qcs.items()});atomic_json(HERE/'actual_batch_witnesses.json',witnesses)
    report={'status':'PASS_FIRST_RG_PILOT_SCOPED_ONLY_PENDING_CONTROLLER','rows':state['committed_rows'],'fields':112,'numeric_fields':105,'remaining_source_rows':spec['source_rows']-state['committed_rows'],'remaining_source_RG':spec['source_row_groups']-1,'production_parts':len(state['committed_parts']),'metrics':metrics,'source_bytes_and_cache':source.stats(),'ru_maxrss':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'ru_maxrss_unit':'bytes on macOS;actualprocesspeak,not OSenforcedlimit','wall_seconds':time.time()-start,'timing_not_benchmark':True,'complete_table_read_rejected':True,'explicit_partial_QA_streamed_rows':total,'completed_scope_resume_source_reads':0,'global_keys':read_json(root/state['global_key_qc']['path']),'actual_times':'published/available/assumedNULL;AR public_date issourcefilingdayonly;MR storednotbackfilled','all_source_rows_in_authorized_RG_retained':True,'new_factor_returns_statistics_models':0,'full_table_complete':False,'stage5_overall_signoff':None};atomic_json(HERE/'pilot_validation.json',report);event('pilot_complete',rows=state['committed_rows'],parts=len(state['committed_parts']),source_RG_streams=1,cache_peak=source.peak_bytes)
if __name__=='__main__':main()

"""Completed-generation validation reads only cleaned parts/small metadata."""
from pathlib import Path
import sys,json,resource
from collections import Counter
from datetime import datetime,timezone
import numpy as np
HERE=Path(__file__).resolve().parent
CORE=HERE.parent.parent/'全局公共清洗有界扩展_v2';sys.path.insert(0,str(CORE))
import pyarrow as pa,pyarrow.compute as pc,pyarrow.parquet as pq
from legacy import atomic_json,read_json,digest,G1
from bounded_store import checked,fixed_contract_hash,append_scope
from source import ByteSource
from public_api import PublicReader
ROOT=CORE/'production'

def main():
    result=read_json(HERE/'run_result.json');assert result['status']=='PASS_PRODUCTION_BUILD_PENDING_INDEPENDENT_ACCEPTANCE'
    spec=read_json(ROOT/'spec.json');state=read_json(ROOT/'state.json');cat=read_json(ROOT/'catalog.json');previous=read_json(HERE/'previous_generation.json');checks=[]
    def ok(name,v):
        assert v,name;checks.append({'check':name,'pass':True})
    ok('complete_fundamentals_state_not_global_alltables',state['status']=='COMPLETE' and cat['tables']['fundamentals']['status']=='COMPLETE' and cat['status']=='PARTIAL')
    initial=next(v for v in previous['backups'] if v['original']==str(ROOT/'state.json'));old=read_json(initial['backup']['path'])
    ok('old7_receipts_identical',old['committed_parts']==state['committed_parts'][:7])
    ok('old35_dataobjects_identical',all(digest(v['path'])==v['sha256'] for v in previous['oldpart_bindings']))
    ok('all_accepted_core_and_fixed_spec_unchanged',all(digest(v['path'])==v['sha256'] for v in previous['old_code_bindings']))
    cursor=0;pergroup=Counter();fields={};partbindings=[]
    for part in state['committed_parts']:
        for name in ['facts','quality','errors','keys','qc']:
            p=checked(ROOT,part[name],deep=True);partbindings.append({'path':str(p),'sha256':part[name]['sha256'],'bytes':part[name]['bytes']})
        for span in part['source_ranges']:
            assert span['ordinal_start']==cursor and span['ordinal_start']==sum(spec['row_group_counts'][:span['rg']])+span['offset']
            assert span['offset']==pergroup[span['rg']];pergroup[span['rg']]+=span['rows'];cursor+=span['rows']
        for f,counts in read_json(ROOT/part['qc']['path']).items():fields.setdefault(f,Counter()).update(counts)
    ok('full_source_contiguous_ordinal_coverage_all27RG',cursor==3240442 and dict(pergroup)==dict(enumerate(spec['row_group_counts'])))
    ok('all112_fieldQC_rows_preserved',set(fields)==set(f['name'] for f in spec['fields']) and all(v['rows']==3240442 for v in fields.values()))
    assert all(digest(v['path'])==v['sha256'] for v in previous['old_code_bindings'])
    atomic_json(HERE/'field_QC_full.json',{f:dict(v) for f,v in fields.items()})
    atomic_json(HERE/'source_coverage_full.json',{'rows':cursor,'source_fields':112,'source_cells':cursor*112,'source_RG_count':27,'per_RG_rows':dict(pergroup),'source_ordinal_min':0,'source_ordinal_max':cursor-1,'new_actual_RG_streams':result['source_original_RG_reads'],'RG0_reused_without_stream':True,'old7parts_unchanged':True,'committed_part_count':len(state['committed_parts'])})
    keyqc=read_json(ROOT/state['global_key_qc']['path']);ok('full_table_external_keyQC',keyqc['full_source_global_key_acceptance'] and keyqc['committed_rows']==3240442 and keyqc['unique_source_ordinals']==3240442 and keyqc['all_parts_included']==len(state['committed_parts']))
    ok('approved_finiteQC_budgets_used',keyqc['memory_limit_bytes']==536870912 and keyqc['spill_limit_bytes']==2147483648)
    reader=PublicReader(ROOT);rows=0;nulltime=True;peakbatch=0;dims=Counter();valuecounts={'zero':0,'negative':0,'null':0};date_min=date_max=None
    for b in reader.iter_facts('fundamentals',['parquet_physical_ordinal','ticker','dimension','date','public_date','assets','row_issue_mask','published_at','available_at','assumed_available_at'],max_batch_rows=2048,max_batch_bytes=2*1024**2,max_total_rows=3240442,max_total_bytes=2*1024**3):
        n=len(b);assert np.array_equal(b['parquet_physical_ordinal'].combine_chunks().to_numpy(),np.arange(rows,rows+n,dtype=np.int64));rows+=n;peakbatch=max(peakbatch,b.get_total_buffer_size())
        nulltime=nulltime and all(b[c].null_count==n for c in ['published_at','available_at','assumed_available_at'])
        dims.update({str(v['values']):v['counts'] for v in pc.value_counts(b['dimension']).to_pylist()})
        valuecounts['null']+=b['assets'].null_count
        for k,mask in [('zero',pc.equal(b['assets'],0)),('negative',pc.less(b['assets'],0))]:valuecounts[k]+=pc.sum(pc.cast(pc.fill_null(mask,False),pa.int64())).as_py()
        if n:
            d=pc.min_max(b['date']).as_py();date_min=min(date_min,d['min']) if date_min and d['min'] else d['min'] or date_min;date_max=max(date_max,d['max']) if date_max and d['max'] else d['max'] or date_max
    ok('public_default_complete_reader_full_contiguous_rows',rows==3240442)
    ok('real_unknown_clocks_remain_NULL',nulltime)
    try:list(reader.iter_facts('fundamentals',['ticker'],as_of='2026-01-01T00:00:00Z',max_total_rows=1,max_total_bytes=1000));raise AssertionError('unknownrealclockaccepted')
    except RuntimeError:ok('unsupported_actual_asof_remains_blocked',True)
    # 303 source-field ownership registry: metadata only, no other source scans.
    stage=CORE.parent;coverage=read_json(stage/'B_全局清洗底座/field_coverage_303.json');adopted=read_json(CORE/'adopted_configs_117.json')['tables'];g1states={}
    for t in ['descriptions','tickers','metrics','sp500']:
        p=Path(cat['tables'][t]['external_G1_state']);g1states[t]=str(p)
    registry=[];seen=set();counts=Counter()
    for v in coverage:
        t=v['table'];f=v['source_field'];key=(t,f);assert key not in seen;seen.add(key);counts[t]+=1
        if t=='fundamentals':assert f in fields;status='COMPLETE_CURRENT_GENERATION';route=str(CORE/'public_api.py');semantic='spec.json fixed112 contract;raw currencies/dimensions unchanged'
        elif t in adopted:assert f in {x['name'] for x in adopted[t]['fields']};status='CONFIG_ONLY_NOT_BUILT';route=None;semantic='signed per-table117 config;productionnotbuilt'
        elif t=='stocks':status='REGISTERED_EXTERNAL_ACCEPTED_G2';route=str(CORE/'public_api.py');semantic='legacy typed source semantics;no rescale or recopy'
        else:assert t in g1states;status='ACCEPTED_EXTERNAL_FROZEN_G1';route=str(G1/'storage.py');semantic='frozenG1source contract;v2 dispatch separateacceptancescope'
        registry.append({'source_table':t,'source_field':f,'field_id':v.get('field_id',t+'.'+f),'current_status':status,'effective_reader':route,'unit':v['official_unit'],'semantic_contract':semantic,'family':cat['tables'][t].get('family'),'not_a_new_factor':True})
    ok('all303_fields_unique14table_ownership_preserved',len(registry)==303 and len(counts)==14 and counts['fundamentals']==112)
    ok('other8tables_still_NOT_BUILT',all(cat['tables'][t]['status']=='NOT_BUILT' for t in adopted))
    before=digest(ROOT/'state.json');fresh=ByteSource();returned=append_scope(ROOT,spec,fresh,{},run_scope=read_json(HERE/'preflight.json')['authority']);ok('completed_generation_replay_zero_source_reads_state_unchanged',not fresh.reads and returned['committed_rows']==3240442 and digest(ROOT/'state.json')==before)
    atomic_json(HERE/'public_field_registry_303.json',{'rows':registry,'counts_by_table':dict(counts),'source_rows_read':0,'new_conversion_or_join':False,'catalog_overall_status':cat['status']})
    atomic_json(HERE/'validation.json',{'at_utc':datetime.now(timezone.utc).isoformat(),'status':'PASS_EXECUTOR_COMPLETE_DATA_QA_PENDING_CONTROLLER','checks':checks,'full_reader_rows':rows,'max_projected_batch_buffer_bytes':peakbatch,'reader_dimensions':dict(dims),'assets_value_counts_preserved':valuecounts,'source_date_min':date_min,'source_date_max':date_max,'ru_maxrss':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'source_original_body_reads_in_validation':0,'production_file_bindings':partbindings,'current_state':{'path':str(ROOT/'state.json'),'sha256':digest(ROOT/'state.json')},'current_catalog':{'path':str(ROOT/'catalog.json'),'sha256':digest(ROOT/'catalog.json')},'global_key_qc':keyqc,'controller_signoff':None,'stage5_overall_signoff':None})
    print(json.dumps({'status':'PASS','checks':len(checks),'rows':rows,'parts':len(state['committed_parts']),'source_body_reads':0}))
if __name__=='__main__':main()

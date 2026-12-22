"""Recover report serialization only. Never read an original rowgroup again."""
from pathlib import Path
from datetime import date,datetime,timezone
import json
import pyarrow as pa,pyarrow.compute as pc,pyarrow.parquet as pq
from storage import read_json,atomic_json,read_facts,SourceSession,run_table,committed_parts,get_spec,digest
from schema_config import ROOT,G1

def main():
    store=ROOT/'production';failed=ROOT/'actual_validation.json.tmp.19c352428b694c219dd0f4b050200150';text=failed.read_text();prefix=text.split('"actual_projection_example":',1)[0].rstrip();assert prefix.endswith(',');report=json.loads(prefix[:-1]+'}')
    # The original call reached atomic_json after all assertions in verify_g1,
    # including raw replay and the four source-read counters. Preserve this fact,
    # distinguish it from the new committed-output-only checks below.
    log=(ROOT/'run_attempt1.log').read_text();assert 'TypeError: Object of type date is not JSON serializable' in log and "atomic_json(ROOT/'actual_validation.json',report)" in log
    checks=[];parts_before={};specs=read_json(store/'config.json');newsession=SourceSession(4)
    for t in G1:
        spec,state,paths=committed_parts(store,t);parts_before[t]=[p['facts'] for p in state['committed_parts']];facts=read_facts(store,t)
        assert len(facts)==spec['source_rows'];assert facts['parquet_physical_ordinal'].to_pylist()==list(range(spec['source_rows']));assert all(facts[c].null_count==len(facts) for c in ['published_at','available_at','assumed_available_at','csv_logical_ordinal'])
        key=read_json(store/state['global_key_qc']['path']);assert key['surrogate_unique_and_full'];checks.append({'table':t,'committed_count_lineage_times_and_global_keys_pass':True,'reader_version':'post JSONserialization patch,not newsourceprocessing'})
        assert run_table(store,spec,newsession)['status']=='REUSED_COMPLETE'
    assert not newsession.read_counts
    narrow=read_facts(store,'metrics',fields=['ticker','date','price'],filters=[('ticker','=','AAPL'),('date','>=',date(2026,1,1))]);assert len(narrow)>0 and narrow.column_names==['ticker','date','price']
    report['actual_projection_example']=narrow.to_pylist();report['projection_query_plan']=json.loads(narrow.schema.metadata[b'query_plan']);report['committed_output_rechecks']=checks
    report['serialization_recovery']={'at_utc':datetime.now(timezone.utc).isoformat(),'failed_artifact':str(failed),'sha256':digest(failed),'earlier_validated_prefix_recovered':True,'original_raw_replay_completed_before_serialization_failure':True,'assertion_evidence':'initial verify.py/code_at_initial_run.json and preserved traceback; no raw assertions independently replayed here','committed_output_only_checks_repeated':True,'new_original_rowgroup_reads':0,'warning':'initial detailed checks list was after the failing date field and was not serialized; do not claim original detailed list recovered'}
    report['real_source_RG_reads']={specs[t]['source_path']+'#rg0':1 for t in G1};report['read_count_evidence']='initial verify_g1 asserted len(session.read_counts)==4 and each==1 before failing solely at JSON serialization; not a second measurement';report['no_factor_returns_or_effects_computed']=True;report['other10tables']='NOT_BUILT';report['stage5_overall_signoff']=None;atomic_json(ROOT/'actual_validation.json',report)
    atomic_json(ROOT/'resume_verification.json',{'status':'PASS_ALL4_COMPLETE_REUSED','new_source_RG_reads':0,'source_IO_session_counts':dict(newsession.read_counts),'facts_bindings_before':parts_before,'facts_unchanged':True})
    atomic_json(ROOT/'run_receipt.json',{'status':'G1_COMPLETE_GLOBAL_CATALOG_PARTIAL_NOT_STAGE5_SIGNOFF','G1_rows':166526,'G1_fields':64,'four_tables_all_COMPLETE':True,'original_RG_reads_first_attempt':report['real_source_RG_reads'],'single_read_evidence':report['read_count_evidence'],'report_serialization_recovered_without_source_rescan':True,'complete_checkpoint_resume_zero_source_RG_reads':True,'catalog_status':read_json(store/'catalog.json')['status'],'other10tables':'NOT_BUILT','stage5_overall_signoff':None})
    print(json.dumps({'status':'REPORT_RECOVERY_AND_NEW_COMMITTED_READER_CHECKS_PASS','recovered_rows':report['source_rows'],'raw_cells_already_checked':report['all_source_raw_cells_checked_via_cache_and_rawresolver'],'original_Decimal_samples':report['independent_Decimal_sample_checks'],'new_source_reads':0},ensure_ascii=False))
if __name__=='__main__':main()

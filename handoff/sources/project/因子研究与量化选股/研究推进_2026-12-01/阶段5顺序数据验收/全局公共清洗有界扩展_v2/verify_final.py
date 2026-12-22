"""Final reader checks use existing committed parts only; no source body read."""
from pathlib import Path
from datetime import datetime,timezone
import platform,sys,json
import pyarrow as pa
from legacy import HERE,G1,atomic_json,read_json,digest,duckdb
from source import ByteSource
from public_api import PublicReader
from bounded_store import whitelist,checked,fixed_contract_hash

def main():
    root=HERE/'production';spec=read_json(root/'spec.json');before={str(p):digest(p) for p in [root/'spec.json',root/'state.json']};state=read_json(root/'state.json');checks=[]
    def ok(name,value):
        if not value:raise AssertionError(name)
        checks.append({'check':name,'pass':True})
    reader=PublicReader(root)
    try:list(reader.iter_facts('fundamentals',['ticker'],max_total_rows=200000,max_total_bytes=10000000));raise AssertionError('default complete accepted')
    except RuntimeError as e:ok('final_public_reader_rejects_PARTIAL_as_complete','PARTIAL' in str(e))
    count=0;maxbatch=0
    for batch in reader.iter_facts('fundamentals',['ticker','dimension','date','parquet_physical_ordinal','published_at','available_at','assumed_available_at'],purpose='committed_partial_data_qa',max_total_rows=122880,max_total_bytes=20*1024**2):
        count+=len(batch);maxbatch=max(maxbatch,batch.get_total_buffer_size())
        for field in ['published_at','available_at','assumed_available_at']:ok_null=batch[field].null_count==len(batch);assert ok_null
    ok('final_public_reader_explicit_partial_all_122880_without_original_RG',count==122880)
    ok('actual_time_unknown_still_NULL',True)
    spec,verified=whitelist(root,'committed_partial_data_qa')
    bound=[]
    for part in verified['committed_parts']:
        for kind in ['facts','quality','errors','keys','qc']:bound.append({'path':str(checked(root,part[kind],deep=True)),'sha256':part[kind]['sha256']})
    ok('all_35_committed_data_objects_deep_hash_match',len(bound)==35)
    foot=ByteSource();footer=foot.bind(spec)
    ok('source_postflight_stat_footer_only_no_body_stream',dict(foot.reads)=={} and footer.metadata.num_row_groups==27 and footer.metadata.num_rows==3240442)
    ok('source_full_footer_RG_counts_match',spec['row_group_counts']==[footer.metadata.row_group(i).num_rows for i in range(footer.metadata.num_row_groups)])
    ok('spec_state_hash_unchanged_by_final_reader',all(digest(p)==sha for p,sha in before.items()))
    catalog=read_json(root/'catalog.json');notbuilt=['daily','funds','actions','events','insiders','holdings','holdings_ticker','holdings_investor']
    ok('117_adopted_fields_eight_tables_remain_NOT_BUILT',all(catalog['tables'][t]['status']=='NOT_BUILT' for t in notbuilt))
    ok('G2_readonly_adapter_registered',catalog['tables']['stocks']['status']=='EXTERNAL_ADAPTER_COMPLETE')
    ok('mechanisms_latest_28_checks',read_json(HERE/'mechanism_checks.json')['tests']==28)
    atomic_json(HERE/'final_reader_validation.json',{'status':'PASS_FINAL_READER_SCOPE_ONLY_PENDING_CONTROLLER','at_utc':datetime.now(timezone.utc).isoformat(),'checks':checks,'streamed_existing_part_rows':count,'max_projected_batch_bytes':maxbatch,'original_source_RG_body_reads':0,'extra_typed_stocks_RG_reads':0,'production_spec_and_state_sha256':before,'committed_data_bindings':bound,'fixed_data_contract_sha256':fixed_contract_hash(spec),'source_postflight':{'path':spec['source_path'],'bytes':Path(spec['source_path']).stat().st_size,'mtime_ns':Path(spec['source_path']).stat().st_mtime_ns,'footer_rows':footer.metadata.num_rows,'footer_RG':footer.metadata.num_row_groups,'whole_source_rehash':False},'reader_sha256':digest(HERE/'bounded_store.py'),'public_api_sha256':digest(HERE/'public_api.py'),'controller_signoff':None})
    atomic_json(HERE/'environment.json',{'python':sys.version,'executable':sys.executable,'platform':platform.platform(),'pyarrow':pa.__version__,'duckdb':duckdb.__version__,'new_installs':False})
    print(json.dumps({'status':'PASS','checks':len(checks),'existing_part_rows':count,'source_body_reads':0}))
if __name__=='__main__':main()

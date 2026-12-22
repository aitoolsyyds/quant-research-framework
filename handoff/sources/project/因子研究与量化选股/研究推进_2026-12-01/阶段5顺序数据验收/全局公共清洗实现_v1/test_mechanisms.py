"""Artificial failure/precision tests; never scan a production source table."""
from pathlib import Path
from decimal import Decimal
import json,copy,datetime,uuid
import pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc
from kernel import convert,clean_batch
from storage import initialize,run_table,read_facts,resolve_raw,SourceSession,read_json,atomic_json,digest,committed_parts
ROOT=Path(__file__).resolve().parent

def main():
    records=[]
    def record(name,passed):assert passed,name;records.append({'name':name,'pass':True})
    v,s,q=convert(pa.array(['0','-2','1e-24','1.000000000000000000000','1.000000000000000000001','NaN','NA',None,'','1e70']),{'kind':'decimal'})
    record('exact_decimal_no_silent_round_or_trailing_zero_rejection',v.to_pylist()==[Decimal(0),Decimal(-2),None,Decimal(1),None,None,None,None,None,None] and s.to_pylist()==[0,0,6,0,6,5,4,1,2,11])
    record('exception_only_python_decimal',q['exceptional_decimal_calls']==3)
    v,s,q=convert(pa.array(['1e-24']),{'kind':'decimal','scale_power10':6,'conversion_confirmed':True});record('shift_before_precision_tiny_times_million',v[0].as_py()==Decimal('1e-18'))
    v,s,q=convert(pa.array(['1e60']),{'kind':'decimal','scale_power10':-6,'conversion_confirmed':True});record('shift_before_range_huge_divide_million',v[0].as_py()==Decimal('1e54'))
    raw=['1.25','-2','0'];v,s,q=convert(pa.array(raw),{'kind':'decimal','scale_power10':6,'conversion_confirmed':True});record('field_specific_exact_million_scale',v.to_pylist()==[Decimal('1250000'),Decimal('-2000000'),Decimal(0)])
    v,s,q=convert(pa.array(['10.50','-2','0']),{'kind':'decimal','scale_power10':-2,'conversion_confirmed':True});record('explicit_exact_percent_conversion_optional_only',v.to_pylist()==[Decimal('.105'),Decimal('-.02'),Decimal(0)])
    v,s,q=convert(pa.array(['Y','N','','NA','y']),{'kind':'bool'});record('YN_not_truthiness_or_casefold',v.to_pylist()==[True,False,None,None,None] and s.to_pylist()==[0,0,2,8,8])
    v,s,q=convert(pa.array(['2020-02-29','2020-02-30','2020-2-01','20201301','',None]),{'kind':'date'});record('date_strict_roundtrip_not_normalized_invalid_day',s.to_pylist()==[0,7,7,7,2,1])
    v,s,q=convert(pa.array(['NA','NULL','None','N/A','a B','']),{'kind':'text'});record('literal_na_and_case_text_preserved',v.to_pylist()==['NA','NULL','None','N/A','a B',None])
    v,s,q=convert(pa.array(['NA','N/A','']),{'kind':'text','not_applicable':True});record('only_field_specific_not_applicable',v.to_pylist()==['NA',None,None] and s.to_pylist()==[0,3,2])
    v,s,q=convert(pa.array(['12','１２','0','1.0','1e3','9223372036854775808']),{'kind':'native_id'});record('native_ascii_exact_range',v.to_pylist()==[12,None,None,None,None,None])
    sf=pa.table({'ticker':['OLD','NA']});facts,_,_=clean_batch(sf,[{'name':'ticker','kind':'text'}],0,0,{'OLD':123},'sp500');record('sp500_snapshot_candidate_not_exact_historical',facts['native_security_id'].null_count==2 and facts['candidate_native_security_id'].to_pylist()==[123,None] and facts['native_key_state'][0].as_py()=='CONDITIONAL_SNAPSHOT_LABEL_UNVERIFIED_HISTORICAL')
    testroot=ROOT/'mechanism_test_data'/uuid.uuid4().hex;testroot.mkdir(parents=True);source=testroot/'source.parquet'
    if not source.exists():pq.write_table(pa.table({'key':['K','NA','K','Z'],'value':['1','0','2','-3']}),source,row_group_size=2)
    st=source.stat();spec={'table':'fixture','source_path':str(source),'source_file_id':digest(source),'source_rows':4,'source_row_groups':2,'source_bytes':st.st_size,'source_mtime_ns':st.st_mtime_ns,'fields':[{'name':'key','kind':'text'},{'name':'value','kind':'decimal'}],'candidate_keys':['key'],'source_snapshot_id':'ARTIFICIAL_ONLY','version':'test-v1','authorized':True,'unit_version':'test','purpose':'fixture'}
    root=testroot/'resume';initialize(root,{'fixture':spec});session=SourceSession(2)
    statepath=root/'tables/fixture/state.json'
    if not statepath.exists():
        try:run_table(root,spec,session,fault='after_first_commit')
        except RuntimeError as e:record('checkpoint_injected_after_atomic_commit','injected' in str(e))
        try:read_facts(root,'fixture');raise AssertionError('partial table admitted')
        except RuntimeError:record('partial_reader_rejected',True)
        # An actual valid-looking parquet not in whitelist must never be globbed.
        orphan=root/'tables/fixture/attempts/UNCOMMITTED';orphan.mkdir(parents=True,exist_ok=True);pq.write_table(pa.table({'key':['BAD'],'value':['999']}),orphan/'facts.parquet')
        _,state,paths=committed_parts(root,'fixture',False);record('orphan_excluded_from_partial_QC_whitelist',len(paths)==1 and state['committed_parts'][0]['rows']==2)
    run_table(root,spec,session);facts=read_facts(root,'fixture');record('resume_preserves_all_rows_and_orphan_exclusion',len(facts)==4 and 'BAD' not in facts['key'].to_pylist())
    flags=facts['row_issue_mask'].to_pylist();record('global_duplicates_conflicts_mark_all_cross_part_members',flags[0]&16 and flags[2]&16 and flags[0]&32 and flags[2]&32)
    raw=resolve_raw(root,'fixture',[3,0,3],session=session);record('raw_resolution_order_multiplicity_and_values',raw['value'].to_pylist()==['-3','1','-3'])
    filtered=read_facts(root,'fixture',fields=['key'],filters=[('value','<',Decimal(0))]);record('single_table_projection_and_filter',filtered.column_names==['key'] and filtered['key'].to_pylist()==['Z'])
    record('NA_literal_in_actual_committed_fixture',facts['key'][1].as_py()=='NA')
    record('actual_and_assumed_time_separate_null',facts['available_at'].null_count==4 and facts['assumed_available_at'].null_count==4)
    empty=read_facts(root,'fixture',as_of='2020-01-01T00:00:00Z');record('unsupported_historical_time_not_silent_join',len(empty)==0 and b'NO_VERIFIED' in empty.schema.metadata[b'query_status'])
    try:read_facts(root,'fixture',as_of='2020-01-01');raise AssertionError('naive asof')
    except ValueError:record('naive_asof_rejected',True)
    try:read_facts(root,'fixture',as_of='2020-01-01T00:00:00Z',availability_policy='model:guess');raise AssertionError('unknown model')
    except ValueError:record('unknown_model_rejected',True)
    try:read_facts(root,'fixture',fields=['unknown_column']);raise AssertionError('unknown fields')
    except ValueError:record('unknown_projection_rejected',True)
    record('reusing_complete_table_does_not_read_source',run_table(root,spec,SourceSession())['new_source_rowgroup_reads']==0)
    # Failure before whitelist commit leaves no committed part; resuming ignores failed attempt.
    root2=testroot/'before_commit';initialize(root2,{'fixture':spec});s2=SourceSession(2)
    if not (root2/'tables/fixture/state.json').exists():
        try:run_table(root2,spec,s2,fault='before_commit')
        except RuntimeError:record('before_commit_failure_recorded',True)
        _,state,paths=committed_parts(root2,'fixture',False);record('failed_attempt_not_committed',not paths and not state['committed_parts'])
    run_table(root2,spec,s2);record('before_commit_resume_no_duplicate_attempt_rows',len(read_facts(root2,'fixture'))==4)
    collision_source=testroot/'collision_source.parquet';pq.write_table(pa.table({'key':['1','1.0'],'value':['a','b']}),collision_source,row_group_size=1);cs=copy.deepcopy(spec);st=collision_source.stat();cs.update(source_path=str(collision_source),source_file_id=digest(collision_source),source_rows=2,source_bytes=st.st_size,source_mtime_ns=st.st_mtime_ns,fields=[{'name':'key','kind':'decimal'},{'name':'value','kind':'text'}]);cr=testroot/'collision';initialize(cr,{'fixture':cs});run_table(cr,cs,SourceSession(2));cf=read_facts(cr,'fixture');record('typed_key_collision_cross_part_raw_lexemes_preserved',all(int(f)&64 for f in cf['row_issue_mask'].to_pylist()))
    artifact=testroot/'typed_artifact.json';atomic_json(artifact,{'date':datetime.date(2020,2,29),'decimal':Decimal('1.000000000000000000001')});ar=read_json(artifact);record('JSON_report_date_decimal_exact_serializer',ar=={'date':'2020-02-29','decimal':'1.000000000000000000001'})
    catalog=read_json(root/'catalog.json');catalog['tables']['fixture']['status']='VERIFYING';atomic_json(root/'catalog.json',catalog);record('recover_final_state_committed_catalog_update_interruption',run_table(root,spec,SourceSession())['status']=='REUSED_COMPLETE' and len(read_facts(root,'fixture'))==4)
    initroot=testroot/'init_interruption';initialize(initroot,{'fixture':spec});(initroot/'catalog.json').rename(initroot/'catalog.interrupted.json');initialize(initroot,{'fixture':spec});record('recover_config_before_catalog_initialization_interruption',read_json(initroot/'catalog.json')['tables']['fixture']['status']=='NOT_BUILT')
    try:read_facts(root,'fixture',fields=[]);raise AssertionError('emptyprojection broadened')
    except ValueError:record('empty_projection_rejected_not_wide_scan',True)
    try:read_facts(root,'fixture',filters=[('value','>',1.1)]);raise AssertionError('floatdecimalpredicate')
    except ValueError:record('float_decimal_predicate_rejected',True)
    yearout,yearstatus,_=convert(pa.array(['0000-01-01','0001-01-01','9999-12-31','1900-02-29','2000-02-29']),{'kind':'date'});record('Gregorian_year_and_century_boundaries',yearstatus.to_pylist()==[7,0,0,7,0])
    product=read_facts(root,'fixture',fields=['key','source_product_key'],session=session);record('logical_original_product_key_resolves_in_source_namespace',product['source_product_key'].to_pylist()==[{'key':'K'},{'key':'NA'},{'key':'K'},{'key':'Z'}])
    result={'status':'PASS_ARTIFICIAL_MECHANISMS_NOT_RESEARCH','tests':len(records),'checks':records};atomic_json(ROOT/'mechanism_checks.json',result);print(json.dumps(result,ensure_ascii=False))
if __name__=='__main__':main()

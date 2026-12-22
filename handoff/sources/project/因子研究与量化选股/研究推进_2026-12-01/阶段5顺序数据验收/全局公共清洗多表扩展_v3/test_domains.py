from common import *
from configs import specs
from domain_clean import clean
from table_store import append_scope
from source import ByteSource
from bounded_store import iter_facts,materialize_facts
import pyarrow as pa,pyarrow.parquet as pq
from decimal import Decimal
import uuid,copy

def artificial(spec,rows):
    out={}
    for f in spec['fields']:
        default='2020-03-31' if f['kind']=='date' else '1' if f['kind']=='decimal' else '0' if f['kind']=='bool' else 'NA'
        out[f['name']]=[r.get(f['name'],default) for r in rows]
    return pa.table(out)

def main():
    ss=specs();tests=[]
    def ok(name,value):assert value,name;tests.append({'check':name,'pass':True})
    for t,s in ss.items():
        f,q,e,qc,k=clean(artificial(s,[{}]),s,0,0,0,{})
        ok(t+'_all_source_fields_preserved_and_real_native_unknown',set(x['name'] for x in s['fields']).issubset(f.column_names) and f['native_security_id'].null_count==1)
        ok(t+'_no_fake_clock',f['public_date'].null_count==1)
    s=ss['daily'];f,*_=clean(artificial(s,[{'ticker':'NA','ev':'1.25','marketcap':'1e-24','pe':'-1.25'}]),s,0,0,0,{'stocks':{'NA':123},'funds':{'NA':999}})
    ok('daily_exacttwoMillionScale_no_ratio_scale_literalNA_contextstocks',f['ticker'][0].as_py()=='NA' and f['ev'][0].as_py()==Decimal(1250000) and f['marketcap'][0].as_py()==Decimal('1e-18') and f['pe'][0].as_py()==Decimal('-1.25') and f['native_security_id'][0].as_py()==123)
    s=ss['funds'];f,*_=clean(artificial(s,[{'ticker':'NA','close':'1.25','closeadj':'2.5','closeunadj':'3'}]),s,0,0,0,{'stocks':{'NA':123},'funds':{'NA':999}})
    ok('funds_exact_pricebases_no_secondary_adjustment_and_distinct_context',f['close'][0].as_py()==Decimal('1.25') and f['closeadj'][0].as_py()==Decimal('2.5') and f['closeunadj'][0].as_py()==3 and f['native_security_id'][0].as_py()==999 and f['ordinary_pool_membership'].null_count==1)
    s=ss['actions'];f,q,*_=clean(artificial(s,[{'action':'spinoff','value':'1.25','contraticker':'N/A'},{'action':'acquisitionof','value':'2'},{'action':'UNKNOWN','value':'0'}]),s,0,0,0,{})
    ok('actions_exact_role_units_no_cash_or_million_conflation',f['value'].to_pylist()==[Decimal('1.25'),Decimal(2),Decimal(0)] and f['action_value_source_unit'].to_pylist()==['ratio','USD millions',None] and f['contraticker'][0].as_py()=='N/A')
    s=ss['events'];f,q,*_=clean(artificial(s,[{'eventcodes':'11,12'},{'eventcodes':'11'},{'eventcodes':'NA'}]),s,0,0,0,{})
    ok('events_multicode_raw_preserved_no_guessed_split_or_scalar_false_reject',f['eventcodes'].to_pylist()==['11,12','11','NA'] and q['eventcodes'].to_pylist()==[0,0,0] and q['domain__eventcodes'].to_pylist()==[0,0,0] and f['event_code_state'].to_pylist()==['MULTICODE_GRAMMAR_OR_CODE_UNVERIFIED','SINGLE_DOCUMENTED_CODE','MULTICODE_GRAMMAR_OR_CODE_UNVERIFIED'])
    s=ss['insiders'];f,q,*_=clean(artificial(s,[{'rownum':'-1','transactionvalue':'1.25'},{'rownum':'1.5'},{'rownum':'0'}]),s,0,0,0,{})
    ok('rownum_integral_nonnegative_flags_not_native_id',f['rownum'].to_pylist()==[Decimal(-1),None,Decimal(0)] and q['domain__rownum'][0].as_py()==2 and q['rownum'][1].as_py()==6)
    ok('insider_transactionvalue_reported_no_million_conversion',f['transactionvalue'][0].as_py()==Decimal('1.25') and q['context__transactionvalue__SOURCE_UNIT_CONFLICT_NO_ECONOMIC_CONVERSION'][0].as_py()==1)
    s=ss['holdings'];f,q,*_=clean(artificial(s,[{'investorid':'000001','securitytype':'PUT','value':'1.2','units':'1.2'},{'investorid':'NA','securitytype':'CLL','value':'-1.23','units':'1.25','date':'2020-04-01'}]),s,0,0,0,{})
    ok('investor_zeros_securitytype_preserved_no_options_multiplier',f['investorid'].to_pylist()==['000001','NA'] and f['units'].to_pylist()==[Decimal(1200),Decimal(1250)] and f['value'][0].as_py()==1200000 and f['position_unit_type'].to_pylist()==['PUT','CLL'])
    ok('holdings_quarter_id_nonnegative_resolution_quality_executed',q['context__date__NOT_CALENDAR_QUARTER_END'].to_pylist()==[0,1] and q['context__investorid__INVESTOR_ID_EXPECTED_SIX_CHARS_SOURCE_RETAINED'].to_pylist()==[0,1] and q['domain__value'][1].as_py()==2 and q['context__value__SOURCE_REPORTING_RESOLUTION_MISMATCH_RETAINED'][1].as_py()==1)
    for t,count in [('holdings_ticker','shrholders'),('holdings_investor','shrholdings')]:
        s=ss[t];f,q,*_=clean(artificial(s,[{count:'1.5'},{count:'-1'},{count:'9223372036854775808'}]),s,0,0,0,{})
        ok(t+'_count_fraction_negative_range_preserved_flagged',f[count].to_pylist()==[Decimal('1.5'),Decimal(-1),Decimal('9223372036854775808')] and q['domain__'+count].to_pylist()==[1,10,8])
    s=ss['holdings_investor'];f,*_=clean(artificial(s,[{'investorid':'000001'}]),s,0,0,0,{})
    ok('investor_entity_native_NOT_APPLICABLE_no_false_security_identity_error',f['investorid'][0].as_py()=='000001' and f['native_key_state'][0].as_py()=='NOT_APPLICABLE_INVESTOR_ENTITY' and f['row_issue_mask'][0].as_py()&4==0)
    # Artificial only: existing cache/append/QC/partial whitelist behavior with new executor.
    folder=HERE/'fixtures'/uuid.uuid4().hex;folder.mkdir(parents=True);s=copy.deepcopy(ss['daily']);raw=artificial(s,[{'ticker':'NA','ev':'1'},{'ticker':'B','ev':'0'},{'ticker':'NA','ev':'2'},{'ticker':'C','ev':'3'}]);src=folder/'raw.parquet';pq.write_table(raw,src,row_group_size=2);st=src.stat();s.update(source_path=str(src),source_file_id=digest(src),source_rows=4,source_row_groups=2,source_bytes=st.st_size,source_mtime_ns=st.st_mtime_ns,row_group_counts=[2,2]);root=folder/'production';session=ByteSource(batch_rows=1)
    try:append_scope(root,s,session,{},target_part_bytes=1,max_part_bytes=10000,fault='after_first_commit');raise AssertionError('fault missing')
    except RuntimeError as ex:ok('artificial_aftercommit_failure_recorded','INJECTED' in str(ex))
    orphan=root/'attempts'/'FAILED';orphan.mkdir();pq.write_table(pa.table({'ticker':['BAD']}),orphan/'facts.parquet')
    state=append_scope(root,s,ByteSource(batch_rows=1),{},target_part_bytes=1,max_part_bytes=10000)
    try:list(iter_facts(root,'daily',['ticker'],max_total_rows=100,max_total_bytes=10000));raise AssertionError('partial admitted')
    except RuntimeError:ok('newtable_PARTIAL_default_rejected',True)
    partial=materialize_facts(root,'daily',['ticker'],purpose='committed_partial_data_qa',max_rows=2,max_bytes=10000);ok('failureattempt_excluded_retained_checkpoint_rows',partial['ticker'].to_pylist()==['NA','B'])
    from bounded_store import fixed_contract_hash
    auth={'status':'CONTROLLER_APPROVED_RUN_SCOPE','generation':'ARTIFICIAL_ONLY','data_contract_sha256':fixed_contract_hash(s),'source_file_id':s['source_file_id'],'allowed_source_groups':[1]}
    state=append_scope(root,s,ByteSource(batch_rows=1),{},run_scope=auth,target_part_bytes=1,max_part_bytes=10000)
    whole=materialize_facts(root,'daily',['ticker','row_issue_mask'],max_rows=4,max_bytes=10000)
    ok('newtable_crosspart_keyQC_all_conflicting_members_kept',len(whole)==4 and whole['row_issue_mask'][0].as_py()&32 and whole['row_issue_mask'][2].as_py()&32)
    atomic_json(HERE/'mechanism_checks.json',{'status':'PASS_ARTIFICIAL_DOMAINS_AND_REUSE','tests':len(tests),'checks':tests,'original_source_body_reads':0,'fixture_root':str(folder)});print('PASS',len(tests))
if __name__=='__main__':main()

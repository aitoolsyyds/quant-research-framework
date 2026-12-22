"""Artificial-onlyG4specandsharedkernelchecks;nooriginaltablebodyreads."""
import copy,json,sys,datetime
from decimal import Decimal
from pathlib import Path
import pyarrow as pa
from generate_config import OUT,SHARED,configuration,load,put,sha
# No localconverter:everyvalue goes throughA'sunchangedkernel.convert.
def main():
 bound=json.loads((OUT/'input_bindings.json').read_text())['files'];assert all(sha(p)==x['sha256']for p,x in bound.items())
 kernel=load('approved_G4_kernel_fixture',SHARED/'kernel.py');specs=configuration();saved=json.loads((OUT/'table_config.json').read_text());assert specs==saved
 checks=[];witness=[]
 def check(name,passed):assert bool(passed),name;checks.append({'name':name,'status':'PASS'})
 check('exact_two_tables_twenty_fields',set(specs)=={'daily','funds'}and sum(len(s['fields'])for s in specs.values())==20)
 for table,spec in specs.items():
  check('sourceorder_'+table,[f['name']for f in spec['fields']]==json.loads((OUT/'source_footers.json').read_text())[table]['fields'])
  check('no_build_auth_'+table,spec['authorized']is False)
  check('candidatekeys_'+table,spec['candidate_keys']==['ticker','date']and spec['duplicate_policy']['preserve_all_source_rows'])
  check('actual_and_assumed_null_'+table,all(spec[k]is None for k in ['published_at','available_at','assumed_available_at','availability_model_id','csv_logical_ordinal']))
  for f in spec['fields']:
   kind=f['kind'];key=table+'.'+f['name']
   if kind=='text':
    raw=['NA','NULL','N/A',' foo ','None','',None];expected=['NA','NULL','N/A',' foo ','None',None,None];status=[0,0,0,0,0,2,1]
   elif kind=='date':
    raw=['2024-02-29','2023-02-29','2024-2-01','2035-01-01','2024-01-01T00:00:00Z','',None,'NA'];expected=[datetime.date(2024,2,29),None,None,datetime.date(2035,1,1),None,None,None,None];status=[0,7,7,0,7,2,1,7]
   elif f['scale_power10']==6:
    raw=['1.25','-2','-0','1e-24','1.0000000000000000000000001','1e60','NaN','NA','',None];expected=[Decimal('1250000'),Decimal('-2000000'),Decimal(0),Decimal('1e-18'),None,None,None,None,None,None];status=[0,0,0,0,6,11,5,4,2,1]
   else:
    raw=['0','-2','-0','12.5','1.000000000000000000000','1.000000000000000000001','1e-24','1e58','inf','NA','',None];expected=[Decimal(0),Decimal(-2),Decimal(0),Decimal('12.5'),Decimal(1),None,None,None,None,None,None,None];status=[0,0,0,0,0,6,6,11,5,4,2,1]
   values,codes,qc=kernel.convert(pa.array(raw,type=pa.string()),f)
   check('kernel_values_'+key,values.to_pylist()==expected);check('kernel_codes_'+key,codes.to_pylist()==status);check('kernel_count_reconcile_'+key,sum(qc[n]for n in kernel.CODES.values())==len(raw))
   check('raw_unchanged_'+key,pa.array(raw,type=pa.string()).to_pylist()==raw)
   if kind=='decimal':check('physical_decimal76_'+key,values.type==pa.decimal256(76,18))
   witness.append({'field':key,'artificial_source':raw,'actual_values':[None if x is None else str(x)for x in values.to_pylist()],'actual_codes':codes.to_pylist(),'qc':qc})
 daily={f['name']:f for f in specs['daily']['fields']};funds={f['name']:f for f in specs['funds']['fields']}
 check('only_two_scaled_fields',{k for k,v in daily.items()if v['scale_power10']}=={'ev','marketcap'}and all(f['scale_power10']==0 for f in funds.values()))
 check('ratio_not_USD_or_million',all(daily[k]['normalized_unit']=='ratio'and daily[k]['currency_basis']=='dimensionless_not_USD'and daily[k]['scale_power10']==0 for k in ['evebit','evebitda','pb','pe','ps']))
 check('daily_vendor_snapshot_not_exact_ME',daily['marketcap']['economic_scope']=='VENDOR_REPORTED_SNAPSHOT_NOT_CERTIFIED_CLASS_OR_COMPANY_ME')
 check('funds_three_close_bases_distinct',len({funds[k]['adjustment_basis']for k in ['close','closeadj','closeunadj']})==3)
 check('funds_no_ordinary_pool',specs['funds']['entity_rule']['ordinary_stock_pool_allowed']is False and specs['funds']['native_rule']['lookup_metadata_table_context']=='funds')
 check('volume_no_unproven_share_scale',funds['volume']['normalized_unit']==funds['volume']['source_unit']=='numeric'and funds['volume']['scale_power10']==0)
 check('legacy_double_million_swap_forbidden',specs['daily']['legacy_consumer_rule']['do_not_redirect_old_daily_million_consumers_to_normalized_USD_column'])
 # Actualkernel behaviorisstorageparsing,notpriceeligibilityenforcement.
 values,codes,_=kernel.convert(pa.array(['-2','0','12.5']),funds['volume']);check('volume_zero_fractional_andnegative_storage_not_rounded_or_dropped',values.to_pylist()==[Decimal(-2),Decimal(0),Decimal('12.5')]and codes.to_pylist()==[0,0,0])
 check('volume_nonnegative_is_explicit_use_rule',funds['volume']['purpose_rules']['nonnegative_required_for_volume_use']and funds['volume']['purpose_rules']['rules_declarative_not_enforced_by_convert'])
 values,codes,_=kernel.convert(pa.array(['-2','0','1']),funds['close']);check('price_use_restriction_not_silent_datadeletion',values.to_pylist()==[Decimal(-2),Decimal(0),Decimal(1)]and codes.to_pylist()==[0,0,0]and funds['close']['purpose_rules']['positive_required_for_price_use'])
 values,codes,_=kernel.convert(pa.array(['641563','641563.5','True','６４１５６３','0','9223372036854775808','']),{'kind':'native_id'});check('aux_native_ID_exact_not_guess',values.to_pylist()==[641563,None,None,None,None,None,None]and codes.to_pylist()==[0,9,9,9,9,11,2])
 unconfirmed=copy.deepcopy(funds['close']);unconfirmed.update(scale_power10=6,conversion_confirmed=False);v,c,q=kernel.convert(pa.array(['1.25']),unconfirmed);check('aux_unconfirmed_conversion_keeps_source_number_andflags',v[0].as_py()==Decimal('1.25')and c[0].as_py()==12)
 # Localfixturebatch testsnativebranchboundary,ordinalnamespace andmultiplicity;neverproductionfile.
 for table,spec in specs.items():
  source={f['name']:pa.array(['DEMO','DEMO','NA']if f['kind']=='text'else['2024-01-02','2024-01-02','2024-01-03']if f['kind']=='date'else['1','1','-2'])for f in spec['fields']};frame=pa.table(source)
  facts,issues,qc=kernel.clean_batch(frame,spec['fields'],3,1000,native_lookup={'DEMO':123},table=table)
  check('fixture_no_drop_or_dedup_'+table,len(facts)==3 and facts['parquet_physical_ordinal'].to_pylist()==[1000,1001,1002]and facts['source_row_group'].to_pylist()==[3,3,3])
  check('current_kernel_doesnot_falsely_claim_G4_native_'+table,facts['native_security_id'].null_count==3 and facts['native_key_state'].to_pylist()==['OUT_OF_SCOPE']*3)
  check('configuration_G4_native_integration_gap_declared_'+table,'doesnotimplement' in spec['native_rule']['runtime_support'])
 check('all_bound_inputs_unchanged',all(sha(p)==x['sha256']and Path(p).stat().st_mtime_ns==x['mtime_ns']for p,x in bound.items()))
 put('artificial_fixture_witnesses.json',{'artificial_only':True,'no_original_rows':True,'fields':witness,'auxiliary_ID_and_unconfirmed_unit_tests_not_newphysicalfields':True})
 put('validation.json',{'status':'PASS_G4_FIELD_CONFIG_AND_SHARED_KERNEL_FIXTURES','tables':2,'fields':20,'checks':checks,'check_count':len(checks),'original_body_or_RG_reads':0,'kernel_path':str(SHARED/'kernel.py'),'kernel_sha256':sha(SHARED/'kernel.py'),'schema_config_sha256':sha(SHARED/'schema_config.py'),'shared_kernel_modified':False,'production_build_started':False,'native_entity_connect_and_price_use_QC':'DECLARATIVE_CONFIG_ONLY_A_ADOPTION_REQUIRED;convertisnotcompletepurposegate'})
 print({'status':'PASS_G4_FIELD_CONFIG_AND_SHARED_KERNEL_FIXTURES','checks':len(checks),'fields':20,'raw_RG_reads':0})
if __name__=='__main__':main()

from common_final import *
from reader import Stage5Reader

def main():
 r=Stage5Reader();ident=r.guard_identity();tests=[]
 def ok(n,v):assert v,n;tests.append({'check':n,'pass':True})
 def check(sid,role,binding,code,**extras):
  kw={'purpose':'stage6_numeric_validation',**ident,'binding':binding,'stage5_approval':None};kw.update(extras);d=r.check_use(sid,role,**kw);ok(code+'_'+sid.split(':')[-1],not d.allowed and d.code==code)
 price={'field':'stocks.closeunadj','endpoint_matches_contract':True,'available_by_signal':True,'purpose_field_quality_ready':True,'price_reader_version':'missing-prices-overlay-v1','availability_basis':'approved_assumed_clock'};sid='OSAP:2026.10:Price';role='prc_nominal_endpoint'
 ok('exact_guard_registry_hash_version_bound',ident=={'registry_sha256':'cae2a69813cb315e29838a335873832489f6001018b473bf2fabd9e863028a77','registry_version':VERSION})
 check(sid,role,price,'STAGE5_SIGNOFF_REQUIRED')
 check(sid,role,{**price,'field':'stocks.close'},'NOMINAL_PRICE_REQUIRED')
 check(sid,'prc',price,'UNKNOWN_ROLE')
 check(sid,role,{**price,'endpoint_matches_contract':False},'AUTHOR_ENDPOINT_REQUIRED')
 check(sid,role,{**price,'available_by_signal':False},'EXISTING_PRICE_PURPOSE_GATE')
 check(sid,role,{**price,'availability_basis':'measured_publication'},'PRICE_CLOCK_SCOPE')
 check(sid,role,price,'REQUEST_REGISTRY_MISMATCH',registry_sha256='oldhash')
 check(sid,role,price,'REQUEST_REGISTRY_MISMATCH',registry_version='oldversion')
 check(sid,role,price,'PURPOSE_NOT_AUTHORIZED',purpose='stage8_effects')
 rows={x['source_id']:x for x in read_json(HERE/'effective_data_use_registry_candidate.json')}
 for n in ['TrendFactor','DolVol','Illiquidity']:
  x=rows['OSAP:2026.10:'+n];pr=x['price_role_patch'];check(x['source_id'],pr['role_bindings'][0]['role'],{'fields':pr['price_fields']},'HELD_SOURCE_ROLE')
 x=rows['OSAP:2026.10:betaRR'];check(x['source_id'],x['price_role_patch']['role_bindings'][0]['role'],{'field':'daily.marketcap','money_version':'common-daily-USD-v3','unit':'USD','additional_scale_power10':0},'MARKET_INDEX_NOT_SINGLE_STOCK_ME')
 x=rows['OSAP:2026.10:EarningsStreak'];check(x['source_id'],x['price_role_patch']['role_bindings'][0]['role'],{'field':'stocks.closeunadj'},'IBES_PRICE_NOT_CRSP')
 x=rows['OSAP:2026.10:High52'];high={**price,'field':'stocks.close','apply_cfacpr':True};check(x['source_id'],x['price_role_patch']['role_bindings'][0]['role'],high,'DOUBLE_ADJUSTMENT_FORBIDDEN')
 high['apply_cfacpr']=False;check(x['source_id'],x['price_role_patch']['role_bindings'][0]['role'],high,'STAGE5_SIGNOFF_REQUIRED')
 for b,code in [({'money_version':'unknown','unit':'USD','additional_scale_power10':0},'MONEY_VERSION_REQUIRED'),({'money_version':'common-daily-USD-v3','unit':'USD','additional_scale_power10':6},'MONEY_UNIT_VERSION_MISMATCH'),({'money_version':'common-daily-USD-v3','unit':'USD','additional_scale_power10':0,'consumer_version':'legacy-raw-daily-million-v1'},'UNADOPTED_MONEY_BRIDGE')]:
  try:r.validate_money_handoff(b)
  except ValueError as e:ok('money_'+code,getattr(e,'code',None)==code)
  else:raise AssertionError('money accepted')
 good=r.validate_money_handoff({'money_version':'common-daily-USD-v3','unit':'USD','additional_scale_power10':0});ok('USDscale0_only_unit_check_not_semantic_allowlist',good['additional_scale_to_USD']==0 and good['unit_check_only_not_semantic_allowlist'])
 try:r.read_for_use(sid,role,purpose='stage6_numeric_validation',**ident,binding=price,stage5_approval=None)
 except ValueError as e:ok('unified_consumption_entry_raises_before_any_data',getattr(e,'code',None)=='STAGE5_SIGNOFF_REQUIRED')
 else:raise AssertionError('stage6 input opened')
 base=read_json(HERE/'interface_checks.json');atomic_json(HERE/'guard_integration_checks.json',{'status':'PASS_EXPLICIT_PINNED_COMPONENT_INTEGRATION','tests':len(tests),'checks':tests,'source_or_cleaned_data_rows_read':0,'factor_values_or_effects':0,'guard_binding':binding_fn(),'unaffected_foundation_interface_checks_reused':base,'no_actual_stage5_approval_created':True,'stage6_opened':False})
 print('PASS',len(tests))
def binding_fn():return binding(HERE/'guard_binding.json')
if __name__=='__main__':main()

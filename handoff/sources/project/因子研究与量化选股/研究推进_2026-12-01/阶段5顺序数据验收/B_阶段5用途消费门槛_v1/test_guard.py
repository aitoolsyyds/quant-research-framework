"""Artificial request/receipt metadata; zero data-body reads or factor values."""
from pathlib import Path
import json,hashlib,tempfile,sys,platform
from copy import deepcopy
import use_guard as ug
H=Path(__file__).resolve().parent
checks=[]
def check(name,value):
 checks.append({'name':name,'passed':bool(value),'input_kind':'ARTIFICIAL_REQUEST_OR_METADATA_ONLY'})
 if not value:raise AssertionError(name)
def reject(name,fn,code):
 try:fn()
 except ug.GateError as e:check(name,e.code==code)
 else:check(name,False)
def ref(p):return {'path':str(p),'sha256':hashlib.sha256(p.read_bytes()).hexdigest()}
def put(p,x):p.write_text(json.dumps(x,ensure_ascii=False));return ref(p)
def main():
 g=ug.UseGuard();identity=g.identity();bindings=json.loads((H/'release_bindings.json').read_text())
 rows=json.loads(Path(bindings['inputs']['registry']['path']).read_text())
 check('readonly_facts_not_blocked_by_held_factor',g.facts_readonly().allowed and not g.facts_readonly().details['stage6_authorized'])
 basic={'field':'stocks.closeadj'}
 def call(id='OSAP:2026.10:Mom12m',role='ret',binding=None,approval=None,**kw):
  args=dict(purpose=ug.NUMERIC_PURPOSE,**identity,binding=basic if binding is None else binding,stage5_approval=approval);args.update(kw)
  return g.check(id,role,**args)
 check('before_stage5_signoff_denied',call().code=='STAGE5_SIGNOFF_REQUIRED')
 check('old_request_registry_hash_denied',call(registry_sha256='0'*64).code=='REQUEST_REGISTRY_MISMATCH')
 check('wrong_request_registry_version_denied',call(registry_version='old-registry').code=='REQUEST_REGISTRY_MISMATCH')
 check('unknown_source_denied',call('NO_SUCH_SOURCE').code=='UNKNOWN_SOURCE_ID')
 check('unknown_role_denied',call(role='unregistered').code=='UNKNOWN_ROLE')
 check('wrong_field_role_denied',call(binding={'field':'daily.marketcap'}).code=='FIELD_NOT_BOUND_TO_ROLE')
 check('explicit_fields_required',call(binding={}).code=='EXPLICIT_FIELDS_REQUIRED')
 check('ambiguous_fields_denied',call(binding={'field':'stocks.closeadj','fields':['stocks.closeadj']}).code=='AMBIGUOUS_FIELDS')
 for n in ['betaCC','betaCR','betaRC','betaRR','betaNet']:
  b={'field':'daily.marketcap','money_version':'common-daily-USD-v3','unit':'USD','additional_scale_power10':0}
  check(n+'_role_precedes_valid_money_units',call('OSAP:2026.10:'+n,'MarketCapitalization',b).code=='MARKET_INDEX_NOT_SINGLE_STOCK_ME')
 check('IBESprice_not_CRSP',call('OSAP:2026.10:EarningsStreak','source IBES_EPS_Adj.price',{'field':'stocks.closeunadj'}).code=='IBES_PRICE_NOT_CRSP')
 for n in ['TrendFactor','DolVol','Illiquidity']:
  check(n+'_remains_held',not call('OSAP:2026.10:'+n,'prc',{'field':'stocks.close'}).allowed)
 for ver,unit,power in [('legacy-raw-daily-million-v1','USD millions',6),('common-daily-USD-v3','USD',0),('existing-size-panels-USD','USD',0)]:
  b=dict(money_version=ver,unit=unit,additional_scale_power10=power);check(ver+'_correct_units',g.validate_money_binding(b)['additional_scale_to_USD']==power)
 for name,b in [
 ('global_USD_not_millions',dict(money_version='common-daily-USD-v3',unit='USD millions',additional_scale_power10=0)),
 ('global_double1e6_rejected',dict(money_version='common-daily-USD-v3',unit='USD',additional_scale_power10=6)),
 ('legacy_input_USD_rejected',dict(money_version='legacy-raw-daily-million-v1',unit='USD',additional_scale_power10=6)),
 ('bool_power_rejected',dict(money_version='common-daily-USD-v3',unit='USD',additional_scale_power10=False))]:
  reject(name,lambda b=b:g.validate_money_binding(b),'MONEY_UNIT_VERSION_MISMATCH')
 reject('unknown_money_version_rejected',lambda:g.validate_money_binding({}),'MONEY_VERSION_REQUIRED')
 reject('unit_API_invalid_metadata_rejected',lambda:g.validate_money_binding([]),'INVALID_BINDING')
 reject('global_to_legacy_no_implicit_bridge',lambda:g.validate_money_binding(dict(money_version='common-daily-USD-v3',consumer_version='legacy-raw-daily-million-v1',unit='USD',additional_scale_power10=0)),'UNADOPTED_MONEY_BRIDGE')
 # Successful approval fixtures are temporary and deleted; not production approvals.
 with tempfile.TemporaryDirectory(prefix='guard_metadata_fixture_',dir=H) as td:
  tmp=Path(td)
  approval_doc={'schema_version':'stage5-use-acceptance.1','status':ug.APPROVAL_STATUS,'stage':5,**identity,'allowed_purposes':[ug.NUMERIC_PURPOSE],'source_scope':'all_ready_proposals'}
  approval=put(tmp/'synthetic_approval.json',approval_doc)
  check('after_bound_signoff_numeric_only',call(approval=approval).allowed)
  check('returned_author_window_preserved',call(approval=approval).details['source_window_notes']==next(x for x in rows if x['source_id']=='OSAP:2026.10:Mom12m')['stage6_required_validation_conditions']['source_window_notes'])
  for purpose in ['IC','effect','backtest','factor_compute','stage8_effects','facts_readonly']:
   check(purpose+'_not_numeric_authorization',call(approval=approval,purpose=purpose).code=='PURPOSE_NOT_AUTHORIZED')
  p={'field':'stocks.closeunadj','endpoint_matches_contract':True,'available_by_signal':True,'purpose_field_quality_ready':True,'price_reader_version':'missing-prices-overlay-v1','availability_basis':'approved_assumed_clock'}
  check('Price_nominal_existing_assumed_clock_accepted',call('OSAP:2026.10:Price','prc_nominal_endpoint',p,approval).allowed)
  check('no_new_global_actual_timestamp_requirement','actual_published_at' not in p)
  for name,patch,code in [
   ('Price_splitadj_rejected',{'field':'stocks.close'},'NOMINAL_PRICE_REQUIRED'),
   ('Price_cashadjusted_rejected',{'field':'stocks.closeadj'},'NOMINAL_PRICE_REQUIRED'),
   ('Price_unknown_endpoint_rejected',{'endpoint_matches_contract':False},'AUTHOR_ENDPOINT_REQUIRED'),
   ('Price_unavailable_endpoint_rejected',{'available_by_signal':False},'EXISTING_PRICE_PURPOSE_GATE'),
   ('Price_field_quality_rejected',{'purpose_field_quality_ready':False},'EXISTING_PRICE_PURPOSE_GATE'),
   ('Price_wrong_reader_rejected',{'price_reader_version':'old-default-close'},'PRICE_READER_VERSION'),
   ('Price_false_actual_publication_claim_rejected',{'availability_basis':'measured_delivery'},'PRICE_CLOCK_SCOPE')]:
   check(name,call('OSAP:2026.10:Price','prc_nominal_endpoint',p|patch,approval).code==code)
  check('Price_old_prc_alias_rejected',call('OSAP:2026.10:Price','prc',p,approval).code=='UNKNOWN_ROLE')
  hp=(p|{'field':'stocks.close','apply_cfacpr':False});hp.pop('endpoint_matches_contract')
  role='P = abs(prc)/cfacpr source subexpression'
  check('High52_adjusted_P_candidate_accepted',call('OSAP:2026.10:High52',role,hp,approval).allowed)
  check('High52_second_cfacpr_rejected',call('OSAP:2026.10:High52',role,hp|{'apply_cfacpr':True},approval).code=='DOUBLE_ADJUSTMENT_FORBIDDEN')
  check('High52_zero_not_false_rejected',call('OSAP:2026.10:High52',role,hp|{'apply_cfacpr':0},approval).code=='DOUBLE_ADJUSTMENT_FORBIDDEN')
  check('High52_nominal_not_adjusted_P',call('OSAP:2026.10:High52',role,hp|{'field':'stocks.closeunadj'},approval).code=='ADJUSTED_P_REQUIRED')
  for name,patch,expected in [
   ('receipt_other_registry',{'registry_sha256':'1'*64},'APPROVAL_REGISTRY_MISMATCH'),
   ('receipt_wrong_stage',{'stage':6},'INVALID_STAGE5_APPROVAL'),
   ('receipt_bool_stage',{'stage':True},'INVALID_STAGE5_APPROVAL'),
   ('receipt_no_stage5_acceptance',{'status':'DATA_CLEANING_PASS_ONLY'},'INVALID_STAGE5_APPROVAL'),
   ('receipt_effects_expansion',{'allowed_purposes':[ug.NUMERIC_PURPOSE,'backtest']},'APPROVAL_PURPOSE_MISMATCH'),
   ('receipt_other_source_scope',{'source_scope':['OSAP:2026.10:Price']},'APPROVAL_SOURCE_SCOPE')]:
   ap=put(tmp/(name+'.json'),approval_doc|patch);check(name,call(approval=ap).code==expected)
  check('bad_receipt_hash_denied',call(approval=approval|{'sha256':'0'*64}).code=='ARTIFACT_HASH_MISMATCH')
  check('unbound_bool_approval_denied',call(approval=True).code=='APPROVAL_BINDING_REQUIRED')
  # Exhaust all1153 candidate rows with artificial role metadata, never data values.
  scan={'ready_before_denied':0,'ready_after_numeric_allowed':0,'nonready_still_denied':0}
  for row in rows:
   sid=row['source_id'];status=row['numerical_validation_data_readiness_proposal']['status']
   if status==ug.READY:
    if sid.endswith(':Price'):rr='prc_nominal_endpoint';bb=p
    elif sid.endswith(':High52'):rr=role;bb=hp
    else:
     inp=next(x for x in row['stage6_required_validation_conditions']['explicit_input_bindings'] if x.get('input') and x.get('actual_fields'));rr=inp['input'];bb={'field':inp['actual_fields'][0]}
    d=call(sid,rr,bb);assert d.code=='STAGE5_SIGNOFF_REQUIRED',(sid,d)
    scan['ready_before_denied']+=1
    d=call(sid,rr,bb,approval);assert d.allowed,(sid,d);scan['ready_after_numeric_allowed']+=1
   else:
    assert not call(sid,'prc',{'field':'stocks.close'},approval).allowed
    scan['nonready_still_denied']+=1
  check('all533_before_signoff_denied',scan['ready_before_denied']==533)
  check('all533_selected_input_roles_after_fixture_signoff_allowed',scan['ready_after_numeric_allowed']==533)
  check('all620_held_reference_denied_even_with_signoff',scan['nonready_still_denied']==620)
  reject('require_method_enforces_denial',lambda:g.require('OSAP:2026.10:Mom12m','ret',purpose=ug.NUMERIC_PURPOSE,**identity,binding=basic),'STAGE5_SIGNOFF_REQUIRED')
  check('require_method_returns_scoped_decision',g.require('OSAP:2026.10:Mom12m','ret',purpose=ug.NUMERIC_PURPOSE,**identity,binding=basic,stage5_approval=approval).allowed)
  # Wrong disk version and old registry rejected at load; no candidate files modified.
  old=Path(rows[0]['candidate_lineage']['base_registry'])
  altered=deepcopy(bindings);altered['inputs']['registry']['path']=str(old)
  put(tmp/'stale_binding.json',altered)
  reject('old_registry_path_hash_rejected',lambda:ug.UseGuard(tmp/'stale_binding.json'),'ARTIFACT_HASH_MISMATCH')
  altered=deepcopy(bindings);data=Path(bindings['inputs']['registry']['path']).read_bytes().replace(ug.REGISTRY_VERSION.encode(),b'stage5-unified14-use-candidate.9')
  f=tmp/'wrong_version_registry.json';f.write_bytes(data);altered['inputs']['registry']=ref(f)
  put(tmp/'wrong_version_binding.json',altered)
  reject('wrong_registry_disk_version_rejected',lambda:ug.UseGuard(tmp/'wrong_version_binding.json'),'WRONG_REGISTRY_VERSION')
  altered=deepcopy(bindings);money=json.loads(Path(bindings['inputs']['money']['path']).read_text())
  mf=tmp/'money.json';put(mf,money);altered['inputs']['money']=ref(mf);put(tmp/'drift_binding.json',altered)
  g2=ug.UseGuard(tmp/'drift_binding.json');mf.write_text(json.dumps(money)+' ')
  check('metadata_drift_after_load_denied',g2.check('OSAP:2026.10:Mom12m','ret',purpose=ug.NUMERIC_PURPOSE,**identity,binding=basic).code=='ARTIFACT_DRIFT')
 result={'status':'PASS_METADATA_GUARD_FIXTURES','checks':checks,'check_count':len(checks),'candidate_exhaustive_requests':scan,'fixture_approved_receipts':'temporary only, deleted; not actual controller signoff','actual_stage5_signoff_issued':False,'paid_data_body_reads':0,'factor_values':0}
 (H/'test_results.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
 (H/'environment.json').write_text(json.dumps(dict(python=sys.version,executable=sys.executable,platform=platform.platform(),dependencies='stdlib only',command='PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python '+str(Path(__file__).resolve()),exit_code=0),ensure_ascii=False,indent=2)+'\n')
 print(json.dumps({'status':result['status'],'checks':len(checks),'scan':scan}))
if __name__=='__main__':main()

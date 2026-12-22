"""Artificial input-contract fixtures only; not production adapters or factor calculations."""
from pathlib import Path
from decimal import Decimal
from datetime import datetime
import json,hashlib
H=Path(__file__).resolve().parent
checks=[]
def check(name,ok):
 checks.append(dict(name=name,passed=bool(ok),input_origin='ARTIFICIAL_METADATA_OR_UNIT_FIXTURE'))
 if not ok:raise AssertionError(name)
def expect_reject(name,fn):
 try:fn()
 except (ValueError,TypeError):check(name,True)
 else:check(name,False)
def money_fixture(version,unit,value):
 routes={'legacy-raw-daily-million-v1':('USD millions',6),'common-daily-USD-v3':('USD',0),'existing-size-panels-USD':('USD',0)}
 if version not in routes or unit!=routes[version][0]:raise ValueError('unversioned or incompatible units')
 if not isinstance(value,Decimal) or not value.is_finite():raise TypeError('exact finite artificial value required')
 return value.scaleb(routes[version][1])
def price_role_fixture(role,field):
 allowed={'nominal_level':{'closeunadj'},'source_adjusted_P_candidate':{'close'}}
 if field not in allowed[role]:raise ValueError('price basis/role mismatch')
 return field
def clock_fixture(endpoint,signal,available,assumption_model=None):
 if signal.tzinfo is None:raise ValueError('aware signal required')
 if available is None:return False
 if available.tzinfo is None:raise ValueError('aware availability required')
 if assumption_model is None:return False # These fixtures have no measured actual publication.
 if assumption_model!='EXPLICIT_APPROVED_B5_FIRST_NEXT_SESSION_CLOSE':raise ValueError('unregistered assumption')
 return available<=signal and endpoint<=available
def main():
 o=json.loads((H/'price_use_binding_overlay_draft.json').read_text());rows=o['entries'];ready=json.loads((H/'five_ready_review.json').read_text())
 check('exact23unique_ids',len(rows)==len({r['source_id'] for r in rows})==23)
 check('exact5priority_ids',len(ready)==5 and {r['source_id'].split(':')[-1] for r in ready}=={'Price','High52','TrendFactor','DolVol','Illiquidity'})
 check('all_draft_not_effective',not any(r['effective'] for r in rows) and o['status']=='DRAFT_NOT_EFFECTIVE')
 check('no_stage6_numerics_claim',all(r['stage6_numeric_validation']=='NOT_RUN_NOT_AUTHORIZED' for r in rows))
 check('existing_D_C_holds_retained',all(r['preserve_existing_D_C_holds'] for r in rows))
 p=next(r for r in rows if r['source_id'].endswith(':Price'));check('Price_explicit_nominal_only',p['proposed_price_fields']==['stocks.closeunadj'])
 t=next(r for r in rows if r['source_id'].endswith(':TrendFactor'));check('Trend_two_price_roles_and_estimation_hold',set(t['proposed_price_fields'])=={'stocks.close','stocks.closeunadj'} and t['disposition'].startswith('HELD_'))
 check('High52_not_double_cfac',next(r for r in rows if r['source_id'].endswith(':High52'))['proposed_price_fields']==['stocks.close'])
 check('GrAdExp_no_active_prc_requirement',not next(r for r in rows if r['source_id'].endswith(':GrAdExp'))['proposed_price_fields'])
 check('EarningsStreak_not_CRSP_denom',not next(r for r in rows if r['source_id'].endswith(':EarningsStreak'))['proposed_price_fields'])
 for n in ['betaCC','betaCR','betaRC','betaRR','betaNet']:
  r=next(r for r in rows if r['source_id'].endswith(':'+n));check(n+'_market_index_not_single_cap','not stock daily.marketcap' in r['required_conditions'])
 check('old_raw_million_to_USD_once',money_fixture('legacy-raw-daily-million-v1','USD millions',Decimal('1.25'))==Decimal('1250000'))
 check('global_USD_additional_scale0',money_fixture('common-daily-USD-v3','USD',Decimal('1250000'))==Decimal('1250000'))
 check('existing_output_USD_additional_scale0',money_fixture('existing-size-panels-USD','USD',Decimal('1250000'))==Decimal('1250000'))
 expect_reject('global_USD_cannot_be_legacy_millions',lambda:money_fixture('legacy-raw-daily-million-v1','USD',Decimal('1250000')))
 expect_reject('raw_million_cannot_be_global_USD',lambda:money_fixture('common-daily-USD-v3','USD millions',Decimal('1.25')))
 expect_reject('unknown_version_fail_closed',lambda:money_fixture('daily.marketcap','USD',Decimal('1')))
 expect_reject('nonfinite_not_silently_zero',lambda:money_fixture('common-daily-USD-v3','USD',Decimal('NaN')))
 expect_reject('float_not_exact_fixture',lambda:money_fixture('common-daily-USD-v3','USD',1.25))
 check('negative_EV_preserved_unit_only',money_fixture('common-daily-USD-v3','USD',Decimal('-5'))==Decimal('-5'))
 check('zero_preserved_unit_only',money_fixture('legacy-raw-daily-million-v1','USD millions',Decimal('0'))==Decimal('0'))
 check('nominal_explicit_unadj',price_role_fixture('nominal_level','closeunadj')=='closeunadj')
 expect_reject('splitadj_cannot_be_nominal',lambda:price_role_fixture('nominal_level','close'))
 expect_reject('distributionadj_cannot_be_nominal',lambda:price_role_fixture('nominal_level','closeadj'))
 # Generic dimensional-algebra fixtures. No real rows and no indicator recipes run.
 check('same_day_price_volume_reciprocity',Decimal('100')*Decimal('100')==Decimal('50')*Decimal('200'))
 check('raw_price_adjusted_volume_is_wrong',Decimal('100')*Decimal('200')!=Decimal('100')*Decimal('100'))
 check('monthly_adjusted_sum_not_raw_month_volume',Decimal('50')*(Decimal('200')+Decimal('200'))!=Decimal('50')*(Decimal('100')+Decimal('200')))
 check('generic_ratio_common_positive_scale_cancels',Decimal('25')/Decimal('50')==Decimal('100')/Decimal('200'))
 check('nominal_threshold_does_not_cancel', (Decimal('6')>=Decimal('5')) != (Decimal('3')>=Decimal('5')))
 endpoint=datetime.fromisoformat('2020-01-31T21:00:00+00:00');canonical=datetime.fromisoformat('2020-01-31T21:00:01+00:00');modeled=datetime.fromisoformat('2020-02-03T21:00:00+00:00')
 model='EXPLICIT_APPROVED_B5_FIRST_NEXT_SESSION_CLOSE'
 check('endpoint_not_available_at_canonical',not clock_fixture(endpoint,canonical,modeled,model))
 check('at_modeled_clock_allowed_only_declared_model',clock_fixture(endpoint,modeled,modeled,model))
 check('actual_NULL_not_automatic_available',not clock_fixture(endpoint,modeled,None))
 check('assumption_not_actual_release',not clock_fixture(endpoint,modeled,modeled,None))
 expect_reject('unknown_time_model_reject',lambda:clock_fixture(endpoint,modeled,modeled,'guessed-nextday'))
 expect_reject('naive_signal_reject',lambda:clock_fixture(endpoint,datetime(2020,2,3),modeled,model))
 before=json.loads((H/'input_bindings_before.json').read_text());after=json.loads((H/'input_bindings_after.json').read_text())
 check('metadata_pre_post_identical',before==after)
 check('all_inputs_still_hash_bound',all(hashlib.sha256(Path(b['path']).read_bytes()).hexdigest()==b['sha256'] for b in before))
 check('no_data_body_or_RG_reads',json.loads((H/'summary.json').read_text())['source_data_body_reads']==0)
 out=dict(status='PASS_ARTIFICIAL_INPUT_CONTRACT_CHECKS',checks=checks,count=len(checks),real_price_or_financial_rows_used=0,new_factor_values=0,production_adapter_adoption=False)
 (H/'contract_checks.json').write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n')
 print(json.dumps(dict(status=out['status'],checks=len(checks))))
if __name__=='__main__':main()

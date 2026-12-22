"""No paid source rows. Fixed-author scalar oracles + approved native reader in injected-fixture mode."""
import sys,json,hashlib,importlib.util
from pathlib import Path
from fractions import Fraction
from datetime import date,datetime,timezone
import pandas as pd
from oracles import *
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent
BOARD=P.parents[2]
STAGE5=BOARD/'研究推进_2026-12-01/阶段5顺序数据验收'
checks=[];examples=[]
def ck(name,ok,detail=None):
    checks.append({'name':name,'pass':bool(ok),'detail':detail})
    if not ok:raise AssertionError(name)
def case(name,source,a,b,expected,status,count=13):
    actual=osap_growth(a,b)if source==OSAP_ID else jkp_growth(a,b,count)
    ck(name,actual==(expected,status),{'expected_fraction':str(expected),'actual_fraction':str(actual[0]),'status':actual[1]})
    examples.append({'name':name,'source_id':source,'artificial_only':True,'current':a,'lag12':b,'grid_count':count if source==JKP_ID else None,'raw_fraction':str(expected)if expected is not None else None,'raw_decimal':decimal_text(expected),'status':status})
for source in (OSAP_ID,JKP_ID):
    case(source+'_normal',source,'120','100',Fraction(1,5),'value')
    case(source+'_zero_current',source,'0','100',Fraction(-1),'value')
    case(source+'_missing_current',source,None,'100',None,'missing_current')
    case(source+'_missing_lag',source,'120',None,None,'missing_lag12')
    case(source+'_negative_current_primitive',source,'-20','100',Fraction(-6,5),'value')
    case(source+'_exact_repeating',source,'4','3',Fraction(1,3),'value')
case('OSAP_zero_lag',OSAP_ID,'120','0',None,'zero_lag12')
case('JKP_zero_lag',JKP_ID,'120','0',None,'nonpositive_lag12')
case('OSAP_negative_lag_original_branch',OSAP_ID,'120','-100',Fraction(-11,5),'value')
case('JKP_negative_lag_original_branch',JKP_ID,'120','-100',None,'nonpositive_lag12')
case('JKP_grid_count12',JKP_ID,'120','100',None,'count_not_above12',12)
case('JKP_grid_count13_not_13_reports',JKP_ID,'120','100',Fraction(1,5),'value',13)
# Monthly lag uses exact t-12, not the previous observed row or the last two FY reports.
rows=[{'entity':'E1','currency':'USD','month':'2020-03-01','value':'100'}, {'entity':'E1','currency':'USD','month':'2021-02-01','value':'110'}, {'entity':'E1','currency':'USD','month':'2021-03-01','value':'120'}]
for source in (OSAP_ID,JKP_ID):
    ck(source+'_calendar12_not_previous_row',monthly_pair(rows,source,'2021-03-31',entity='E1',currency='USD',count=13)[0]==Fraction(1,5))
    ck(source+'_unrelated_missing_intermediate_month_not_globalinvalid',monthly_pair([rows[0],rows[2]],source,'2021-03-01',entity='E1',currency='USD',count=13)[0]==Fraction(1,5))
    ck(source+'_missing_t12_not_fill_previous',monthly_pair(rows[1:],source,'2021-03-01',entity='E1',currency='USD',count=13)[0]is None)
for mismatch in ('entity','currency'):
    bad=[dict(r)for r in rows];bad[0][mismatch]='E2'if mismatch=='entity'else'EUR'
    try:monthly_pair(bad,OSAP_ID,'2021-03-01',entity='E1',currency='USD')
    except ValueError:ck('reject_'+mismatch,True)
    else:ck('reject_'+mismatch,False)
# JKP upstream at_x: zero survives; negative at is null then only ordered accounting fallback applies.
ck('JKP_at_zero_does_not_fallback',jkp_assets_helper(at='0',seq='80',dltt='20')==(Fraction(0),'at_direct'))
ck('JKP_negative_at_null_then_fallback',jkp_assets_helper(at='-5',seq='80',dltt='20')==(Fraction(100),'seq_x_plus_dltt_plus_optional'))
ck('JKP_missing_at_fallback_optional0',jkp_assets_helper(seq='80',dltt='20')==(Fraction(100),'seq_x_plus_dltt_plus_optional'))
ck('JKP_missing_required_debt_no_all0',jkp_assets_helper(seq='80')[0]is None)
ck('JKP_ceq_pstk_branch',jkp_assets_helper(ceq='70',pstk_x='10',dltt='20')[0]==100)
ck('JKP_fallback_can_be_negative_no_post_positivefilter',jkp_assets_helper(seq='-80',dltt='20')[0]==-60)
for name,a,q,expected in [
 ('newquarter',{'datadate':'2020-03-31','value':Fraction(1,5)},{'datadate':'2020-06-30','value':Fraction(3,10)},Fraction(3,10)),
 ('equaldate_annual',{'datadate':'2020-03-31','value':Fraction(1,5)},{'datadate':'2020-03-31','value':Fraction(3,10)},Fraction(1,5)),
 ('quarterNULL_not_vintagefallback',{'datadate':'2020-03-31','value':Fraction(1,5)},{'datadate':'2020-06-30','value':None},Fraction(1,5)),
 ('annualNULL_quarter',{'datadate':'2020-03-31','value':None},{'datadate':'2019-12-31','value':Fraction(1,10)},Fraction(1,10))]:
    ck('JKP_merge_'+name,combine_jkp(a,q)[0]==expected)
# Reuse approved interface/reader, inject EVERY metadata/calendar/data argument to prevent defaults opening real sources.
path=STAGE5/'D_财报持仓/reader_increment_v1/reader.py'
loader=importlib.util.spec_from_file_location('D6_fixture_financial_reader',path);module=importlib.util.module_from_spec(loader);loader.loader.exec_module(module)
master=pd.DataFrame([{'ticker':'SYN','security_id':'SHARADAR:1','currency':'USD'}])
days=pd.bdate_range('2018-01-01','2023-12-31') # Artificialweekdays, not claimed realexchangecalendar.
sessions=pd.DataFrame({'session_date':days.strftime('%Y-%m-%d'),'close_at':(days.tz_localize('UTC')+pd.Timedelta(hours=21)).strftime('%Y-%m-%dT%H:%M:%SZ')})
empty_notices=pd.DataFrame(columns=['permaticker','filing_date'])
def fact(end,fy,filing,assets,dimension='ARY'):
    return dict(ticker='SYN',dimension=dimension,date=filing,reportperiod=end,fiscalperiod=fy,lastupdated=filing,assets=assets)
def consume(frame,clock,**overrides):
    reader=module.NativeFinancialReader(source_frame=pd.DataFrame(frame),master=master,sessions=sessions,notices=empty_notices,overlay={},index=pd.DataFrame(),source_path=P/'ARTIFICIAL_NOT_READ.parquet')
    request=dict(request_id='fixture',security_id='SHARADAR:1',dimension='ARY',decision_at=clock,fields=['assets'],history_count=1,expected_ticker='SYN',expected_currency='USD')
    request.update(overrides)
    result=reader.read([request])['results'][0]
    ck('fixture_plan_no_source_'+str(len(checks)),reader.query_plan([request])['fixture_only'] is True)
    return result
base=[fact('2019-09-30','2019-FY','2020-01-29','100'),fact('2020-09-30','2020-FY','2021-01-29','120')]
before=consume(base,'2021-01-29T22:00:00Z');at=consume(base,'2021-02-01T21:00:00Z');later=consume(base,'2021-02-02T21:00:00Z')
ck('AR_before_nextsession_close_keeps_prior_FY',before['records'][0]['reportperiod']=='2019-09-30')
ck('AR_exact_available_boundary_new_FY',at['records'][0]['reportperiod']=='2020-09-30'and at['records'][0]['value']=='120')
ck('daily_carry_no_new_report',at['records'][0]['source_ref']==later['records'][0]['source_ref']and at['records'][0]['value']==later['records'][0]['value'])
updated=base+[fact('2020-09-30','2020-FY','2021-02-02','132')]
pre_revision=consume(updated,'2021-02-02T21:00:00Z');post_revision=consume(updated,'2021-02-03T21:00:00Z')
ck('future_revision_no_early_use',pre_revision['records'][0]['value']=='120')
ck('revision_after_available_replaces',post_revision['records'][0]['value']=='132')
badlatest=base+[fact('2020-09-30','2020-FY','2021-02-02','')]
bad=consume(badlatest,'2021-02-03T21:00:00Z')
ck('latest_missing_doesnot_fallback',bad['records'][0]['value']is None and bad['records'][0]['status']=='missing_source')
conflict=base+[fact('2020-09-30','2020-FY','2021-02-02','132'),fact('2020-09-30','2020-FY','2021-02-02','133')]
c=consume(conflict,'2021-02-03T21:00:00Z');c_future=consume(conflict,'2021-02-02T21:00:00Z')
ck('latest_public_conflict_no_fallback',c['records'][0]['status']=='ambiguous_latest_vintage'and c['records'][0]['value']is None)
ck('unpublished_conflict_not_block_old',c_future['records'][0]['value']=='120')
neg=consume([fact('2020-09-30','2020-FY','2021-01-29','-100')],'2021-02-01T21:00:00Z')
ck('native_negative_assets_isolate_separate_from_original_formula',neg['records'][0]['status']=='negative_stock_or_share_quantity'and neg['records'][0]['value']is None)
zero=consume([fact('2020-09-30','2020-FY','2021-01-29','0')],'2021-02-01T21:00:00Z')
ck('native_zero_not_imputed_missing',zero['records'][0]['value']=='0')
for name,override in [('cross_currency',{'expected_currency':'EUR'}),('cross_native',{'security_id':'SHARADAR:2'}),('MR',{'dimension':'MRY'}),('naive_time',{'decision_at':'2021-02-01T21:00:00'})]:
    r=consume(base,'2021-02-01T21:00:00Z',**override);ck('reader_reject_'+name,r['status']=='ISOLATED_REQUEST')
fy=consume(base,'2021-02-01T21:00:00Z',history_count=2)
ck('noncalendar_FY_history_accepted',fy['history_status']=='valid_requested_fiscal_history' and fy['status']=='READY_NATIVE_HISTORY')
# Fiscal-end transition shows why native consecutive-FY guard is not the source monthly-lag formula.
transition=[fact('2019-09-30','2019-FY','2020-01-29','100'),fact('2020-12-31','2020-FY','2021-03-01','120')]
tr=consume(transition,'2021-07-01T21:00:00Z',history_count=2)
ck('native_FY_transition_length_isolated_not_author_formula',tr['history_status']=='period_length_change')
osap_transition=[{'entity':'E1','currency':'USD','month':'2020-07-01','value':'100'},{'entity':'E1','currency':'USD','month':'2021-07-01','value':'120'}]
ck('OSAP_carried_monthly_endpoints_transition_can_compute',monthly_pair(osap_transition,OSAP_ID,'2021-07-01',entity='E1',currency='USD')[0]==Fraction(1,5))
jkp_transition=[{'entity':'E1','currency':'USD','month':'2019-09-30','value':'100'},{'entity':'E1','currency':'USD','month':'2020-12-31','value':'120'}]
ck('JKP_missing_exact_prior_fiscal_grid_month_not_twoFY_ratio',monthly_pair(jkp_transition,JKP_ID,'2020-12-31',entity='E1',currency='USD',count=16)[0] is None)
# Already-selected same-month inputs reused on successive day clocks do not constitute new financial news.
ck('daily_reuse_same_pair_same_oracle',osap_growth(at['records'][0]['value'],'100')==osap_growth(later['records'][0]['value'],'100'))
# Model dates are explicit author MONTH dates, never exact actual disclosure timestamps.
osap_start=(pd.Period('2020-09','M')+6).to_timestamp().date()
jkp_start=(pd.Period('2020-09','M')+4).to_timestamp('M').date()
ck('OSAP_noncalendar_FY_modelMarch_first',osap_start==date(2021,3,1))
ck('JKP_noncalendar_FY_modelJanuary_end',jkp_start==date(2021,1,31))
ck('OSAP_twelve_carry_months_end_plus17',((pd.Period('2020-09','M')+17).to_timestamp()).date()==date(2022,2,1))
ck('JKP_expiry_plus18_not_4plus18',((pd.Period('2020-09','M')+18).to_timestamp('M')).date()==date(2022,3,31))
ck('JKP_prior_output_stops_before_next_start',((pd.Period('2021-01','M')-1).to_timestamp('M')).date()==date(2020,12,31))
ck('native_AR_ready_is_not_OSAP_model_active',pd.Timestamp('2021-02-02')<pd.Timestamp(osap_start))

ck('JKP_fx_endpoints_not_blind_cancel',jkp_growth('132','110',13)[0]==Fraction(1,5))
# Every recorded reader call used injectedframes; save actualfixtureevidence, no paidrows.
result={'status':'PASS_ARTIFICIAL_AUTHOR_ORACLES_AND_NATIVE_GUARDS_PENDING_CONTROLLER','checks':checks,'check_count':len(checks),'manual_arithmetic_examples':examples,'reader_fixture_examples':{'before':before,'at_boundary':at,'after_revision':post_revision,'latest_bad':bad,'latest_conflict':c,'negative_isolated':neg,'noncalendar_history':fy},'model_dates':{'OSAP_six_month_start':str(osap_start),'JKP_four_month_end':str(jkp_start),'actual_publication_claim':False},'real_paid_financial_body_RG_reads':0,'real_factors_IC_returns_backtests':0,'calendar':'ARTIFICIAL_WEEKDAYS_NOT_EXCHANGE_CERTIFICATION','python':sys.executable,'python_version':sys.version,'pandas_version':pd.__version__,'reader_version':module.VERSION,'native_interface_version':module.kernel.VERSION,'finished_at_utc':datetime.now(timezone.utc).isoformat()}
(P/'artificial_results.json').write_text(json.dumps(result,ensure_ascii=False,indent=2,default=str)+'\n')
print(json.dumps({k:result[k]for k in ['status','check_count','real_paid_financial_body_RG_reads','reader_version','native_interface_version']}))

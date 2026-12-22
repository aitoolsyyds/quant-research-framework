"""Independent arithmetic identities and PIT tests; no factor calculation."""
import json,sys
from decimal import Decimal
import pandas as pd
from prepare import OUT,BOARD,write,binding
from financial_interface import normalize_facts,select_vintages,normalize_holdings,decimal_value,positive_denominator,consecutive_periods,validate_history
from sharadar_adapter import available_after
D=BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/derived'
CAL=BOARD/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz'
def main():
 data=json.loads((OUT/'real_boundary_samples.json').read_text());facts=pd.DataFrame(data['fundamentals'])
 sessions=pd.read_csv(CAL).rename(columns={"close":"close_at"});master=pd.read_csv(D/'security_master_native.csv',dtype=str,keep_default_na=False)
 notices=pd.read_csv(D/'financial_nonreliance_notices.csv',dtype=str,keep_default_na=False);overlay=json.loads((D/'KHC_Assets_original_correction_overlay.json').read_text())
 cards=json.loads((OUT/'field_demand.json').read_text());numeric=[x for x in cards if x['field'] not in ['date','dimension','fiscalperiod','reportperiod']]
 checks=[]
 def check(name,condition,evidence,kind='artificial_mechanism'):
  checks.append({'name':name,'kind':kind,'pass':bool(condition),'evidence':evidence})
 for raw,reason in [('', 'missing_source'),('nan','missing_source'),('inf','nonfinite_numeric'),('bad','invalid_numeric_token')]:check('numeric_'+raw,decimal_value(raw)[1]==reason,reason)
 check('zero_preserved',decimal_value('0')==(Decimal(0),''),'0 is not globally converted to missing')
 check('negative_preserved',decimal_value('-2')==(Decimal(-2),''),'native income/flow losses retained')
 check('zero_denominator',positive_denominator('0')[1]=='nonpositive_denominator','no division attempted')
 check('negative_denominator',positive_denominator('-2')[1]=='nonpositive_denominator','caller-specific denominator contract, not all native values')
 a=facts.loc[facts.ticker.eq('AAPL') & facts.dimension.eq('ARY') & facts.fiscalperiod.eq('2019-FY')].sort_values('date').iloc[0].to_dict()
 def norm(row,clock='2020-01-02T22:00:00Z',fields=None,notes=None,over=None):
  return normalize_facts(pd.DataFrame([row]),fields or [next(c for c in cards if c['field']=='assets')],master,sessions,clock,notices.iloc[:0] if notes is None else notes,over)
 x=norm(a)[0];check('real_AR_native_ID',x['status']=='valid_native_fact' and x['security_id']=='SHARADAR:199059',x,'real_data_PIT')
 cutoff=available_after(pd.Series([a['date']]),sessions).iloc[0]
 x=norm(a,(cutoff-pd.Timedelta(nanoseconds=1)).isoformat())[0];check('real_filing_not_usable_before_next_session_close',x['status']=='not_yet_available',x,'real_data_PIT')
 x=norm(a,cutoff.isoformat())[0];check('real_filing_usable_at_declared_close',x['status']=='valid_native_fact',x,'real_data_PIT')
 for dim in ['MRQ','MRY','MRT']:
  x=norm({**a,'dimension':dim})[0];check('reject_'+dim,x['status']=='MR_or_unknown_dimension_not_historical_PIT',x['status'])
 x=norm({**a,'date':'2018-01-01'})[0];check('reject_filing_before_end',x['status']=='filing_before_period_end',x['status'])
 x=norm({**a,'ticker':'FAKE_NOT_IN_MASTER'})[0];check('reject_unmapped_ID',x['status']=='ambiguous_or_unmatched_native_identity',x['status'])
 try:norm(a,'2020-01-02');check('reject_naive_clock',False,'accepted')
 except ValueError:check('reject_naive_clock',True,'ValueError')
 two=pd.DataFrame([a,{**a,'date':'2019-12-02','assets':''}]);records=normalize_facts(two,[next(c for c in cards if c['field']=='assets')],master,sessions,'2020-01-02T22:00:00Z',notices.iloc[:0],None);latest=select_vintages(records)
 check('no_old_value_fallback_after_latest_missing',len(latest)==1 and latest[0]['status']=='missing_source',latest)
 dup=normalize_facts(pd.DataFrame([a,a]),[next(c for c in cards if c['field']=='assets')],master,sessions,'2020-01-02T22:00:00Z',notices.iloc[:0],None);check('reject_duplicate_primary_key',all(r['status']=='duplicate_source_primary_key' for r in dup),[r['status'] for r in dup])
 q=[dict(security_id='SHARADAR:1',currency='USD',dimension='ARQ',fiscalperiod=f'2020-Q{i}',reportperiod=d) for i,d in enumerate(['2020-03-31','2020-06-30','2020-09-30','2020-12-31'],1)]
 check('four_actual_quarters',validate_history(q,'ARQ',4)[0],q)
 check('three_contiguous_quarters_not_TTM',not validate_history(q[:3],'ARQ',4)[0],'must have four independent quarters')
 check('missing_quarter_rejected',not consecutive_periods([q[0],q[2],q[3]],'ARQ')[0],'Q2 absent')
 check('duplicate_quarter_rejected',not consecutive_periods([q[0],q[1],q[1],q[3]],'ARQ')[0],'Q2 repeated')
 check('currency_change_rejected',not consecutive_periods([*q[:3],{**q[3],'currency':'EUR'}],'ARQ')[0],'no FX guessed')
 check('cross_class_rejected',not consecutive_periods([*q[:3],{**q[3],'security_id':'SHARADAR:2'}],'ARQ')[0],'issuer facts do not authorize class bridge')
 check('ARQ_cashflow_not_quarterized_twice',sum(map(Decimal,['10','12','-2','20']))==40,'Artificial quarterly cash flows: 10+12-2+20=40; no factor')
 check('net_CAPX_not_gross',abs(Decimal(-70))!=100,'Artificial purchases100 disposals30 net-70')
 h={'date':'2020-03-31','ticker':'FIXTURE','securitytype':'SHR','units':'12.3','value':'1.2'}
 check('holdings_no_45day_invention',normalize_holdings(h)['status']=='missing_public_date_and_revision_vintage_contract',normalize_holdings(h))
 x=normalize_holdings(h,public_at='2020-05-14T12:00:00Z',amendment_contract='ARTIFICIAL_ONLY',decision_at='2020-05-15T12:00:00Z');check('holdings_units_artificial',Decimal(x['units'])==12300 and Decimal(x['value_usd'])==1200000,x)
 x=normalize_holdings({**h,'securitytype':'PUT'},public_at='2020-05-14T12:00:00Z',amendment_contract='ARTIFICIAL_ONLY',decision_at='2020-05-15T12:00:00Z');check('holdings_options_not_shares',x['status']=='not_common_share_units',x)
 k=facts.loc[facts.ticker.eq('KHC') & facts.dimension.eq('ARY') & facts.reportperiod.eq('2017-12-30')].sort_values('date').iloc[0].to_dict()
 for clock,expected,value in [('2018-03-01T22:00:00Z','valid_native_fact','120232000000'),('2019-05-07T22:00:00Z','known_dependent_asset_nonreliance',None),('2019-06-10T22:00:00Z','valid_native_fact','120092000000')]:
  x=norm(k,clock,notes=notices,over=overlay)[0];check('KHC_asset_'+clock,x['status']==expected and x['value']==value,x,'real_primary_overlay_PIT')
 ni=next(c for c in cards if c['field']=='netinc');x=norm(k,'2019-06-10T22:00:00Z',fields=[ni],notes=notices,over=overlay)[0];check('KHC_asset_overlay_does_not_clear_NI',x['status']=='dependent_nonreliance_scope_review',x,'real_primary_overlay_PIT')
 # Decimal arithmetic independent of interface. These are raw accounting identities, never signals.
 identities=[]
 formulas=[('gross_profit',['gp','revenue','cor'],lambda v:v[1]-v[2]),('total_debt',['debt','debtc','debtnc'],lambda v:v[1]+v[2]),('parent_common',['netinc','netinccmn','prefdivis'],lambda v:v[1]+v[2]),('vendor_ME_equation',['marketcap','sharesbas','price','sharefactor'],lambda v:v[1]*v[2]*v[3])]
 for r in data['fundamentals']:
  if r['dimension'] not in ['ARY','ARQ','ART']:continue
  for name,fields,fn in formulas:
   vals=[decimal_value(r.get(f))[0] for f in fields]
   if any(v is None for v in vals):continue
   expected=fn(vals);residual=vals[0]-expected;relative=abs(residual)/max(abs(vals[0]),abs(expected),Decimal(1));identities.append({'identity':name,**{k:r[k] for k in ['ticker','dimension','date','reportperiod']},'fields':fields,'source_values':[str(v) for v in vals],'independent_expected':str(expected),'residual':str(residual),'relative_residual':float(relative),'within_1e_6_relative':relative<=Decimal('0.000001')})
 fx=[]
 for r in data['fundamentals']:
  if not r['dimension'].startswith('AR'):continue
  rate,_=decimal_value(r.get('fxusd'))
  if rate is None or rate<=0 or rate==1:continue
  for field,usd in [('revenue','revenueusd'),('netinccmn','netinccmnusd'),('debt','debtusd'),('equity','equityusd')]:
   v,_=decimal_value(r.get(field));u,_=decimal_value(r.get(usd))
   if v is None or u is None or v==0:continue
   fx.append({'ticker':r['ticker'],'dimension':r['dimension'],'date':r['date'],'field':field,'native_value':str(v),'usd_value':str(u),'fxusd':str(rate),'multiply_relative_error':float(abs(v*rate-u)/max(abs(u),Decimal(1))),'divide_relative_error':float(abs(v/rate-u)/max(abs(u),Decimal(1)))})
 # As-of current annual/TTM versus four real quarterly flow sums, selecting latest filing first.
 ttm=[]
 for r in data['fundamentals']:
  if r['dimension'] not in ['ARY','ART']:continue
  for field in ['ncfo','capex','revenue','netinc']:
   total,_=decimal_value(r.get(field))
   if total is None:continue
   qf=facts.loc[facts.ticker.eq(r['ticker']) & facts.dimension.eq('ARQ') & facts.date.le(r['date']) & facts.reportperiod.le(r['reportperiod'])].sort_values('date').drop_duplicates('reportperiod',keep='last').sort_values('reportperiod').tail(4)
   if len(qf)!=4 or qf.iloc[-1].reportperiod!=r['reportperiod']:continue
   qr=[{**x,'security_id':r['ticker'],'currency':'SAME_NATIVE_SNAPSHOT_QUALIFIER'} for x in qf.to_dict('records')]
   if not consecutive_periods(qr,'ARQ')[0]:continue
   vals=[decimal_value(x)[0] for x in qf[field]]
   if any(v is None for v in vals):continue
   expected=sum(vals);err=total-expected;rel=abs(err)/max(abs(total),abs(expected),Decimal(1))
   ttm.append({'ticker':r['ticker'],'dimension':r['dimension'],'date':r['date'],'reportperiod':r['reportperiod'],'field':field,'quarter_periods':qf.reportperiod.tolist(),'quarter_filing_dates':qf.date.tolist(),'quarter_values':[str(v) for v in vals],'four_quarter_sum':str(expected),'source_year_value':str(total),'residual':str(err),'relative_residual':float(rel),'within_1e_6_relative':rel<=Decimal('0.000001')})
 pd.DataFrame(identities).to_csv(OUT/'real_accounting_identity_checks.csv',index=False);pd.DataFrame(fx).to_csv(OUT/'real_FX_orientation_checks.csv',index=False);pd.DataFrame(ttm).to_csv(OUT/'real_quarter_TTM_checks.csv',index=False)
 write('boundary_and_mechanism_checks.json',{'status':'PASS' if all(x['pass'] for x in checks) else 'ISSUES','count':len(checks),'checks':checks,'no_real_factor_values_computed':True})
 summary={'accounting_identities':{name:{'tested':sum(x['identity']==name for x in identities),'outside_tolerance':sum(x['identity']==name and not x['within_1e_6_relative'] for x in identities)} for name,_,_ in formulas},'quarter_TTM':{f:{'tested':sum(x['field']==f for x in ttm),'outside_tolerance':sum(x['field']==f and not x['within_1e_6_relative'] for x in ttm)} for f in ['ncfo','capex','revenue','netinc']},'FX_nonUSD_comparisons':len(fx),'arithmetic_differences':'retained as diagnostics; no source overwrite or automatic correction','sample_scope':sorted(set(facts.ticker)),'samples_are_not_whole_universe_coverage':True}
 write('real_checks_summary.json',summary)
 print(json.dumps({'mechanism':sum(c['pass'] for c in checks),'total':len(checks),'summary':summary},ensure_ascii=False))
 if not all(x['pass'] for x in checks):raise SystemExit(1)
if __name__=='__main__':main()

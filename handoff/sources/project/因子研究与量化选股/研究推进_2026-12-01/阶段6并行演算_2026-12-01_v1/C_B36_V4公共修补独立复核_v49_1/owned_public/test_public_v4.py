from pathlib import Path
from datetime import date,datetime,timedelta,timezone
from fractions import Fraction as F
import copy,json,os,hashlib,sys
import bridge as b
H=Path(__file__).resolve().parent
checks=[]
def ck(name,ok):
 assert ok,name;checks.append(name)
fields=sorted({f for s in b.SPECS.values()for f in(s.get('source_entry')or{}).get('numeric_fields',['assets'])})
cards={f:dict(normalized_unit='currency',consumer_scale_power10=0,currency_basis='NATIVE_REPORTING_CURRENCY_NOT_ROW_CERTIFIED')for f in fields}
meta=dict(origin='ARTIFICIAL',field_contracts=cards,accounting={'ARY':'ANNUAL_FLOW_AND_PERIOD_END_BALANCE','ARQ':'DISCRETE_QUARTER_FLOW_AND_PERIOD_END_BALANCE'})
sid='ARTIFICIAL:B36';meta['identities']={sid:dict(currency='USD',entity_scope='NATIVE_REPORTED_ENTITY_NO_CROSS_CLASS_BRIDGE')};raw=[];selected=[];sessions=[];d=date(2013,1,1)
while d<=date(2024,12,31):sessions.append((d,datetime(d.year,d.month,d.day,21,tzinfo=timezone.utc).isoformat()));d+=timedelta(days=1)
for dim,rp,tag in[('ARY','2017-12-31','2017-FY'),('ARY','2018-12-31','2018-FY'),('ARY','2019-12-31','2019-FY'),('ARQ','2019-09-30','2019-Q3'),('ARQ','2019-12-31','2019-Q4'),('ARQ','2020-03-31','2020-Q1'),('ARQ','2020-06-30','2020-Q2')]:
 i=len(raw);raw.append(dict(dimension=dim,reportperiod=rp,fiscalperiod=tag));day=date.fromisoformat(rp)+timedelta(days=50);at=day+timedelta(days=1)
 for f in fields:
  v={'assets':'100','cashneq':'10','ebitda':'20','revenue':'200','cor':'100','opex':'30','intexp':'2'}.get(f,'1');null=f=='rnd';selected.append(dict(dimension=dim,reportperiod=rp,field=f,filing_date=day.isoformat(),assumed_available_at=at.isoformat()+'T21:00:00+00:00',value=None if null else v,status='missing_source'if null else'valid_native_fact',source_quality_state='SOURCE_NULL'if null else'VALID',parquet_physical_ordinal=i,source_row_group=0,source_row_offset=i,prepared_locator={'part_id':'ARTIFICIAL_PART'}))
def ctx(data=selected):return b.SelectedFiscalContext(sid,raw,data,fields,sessions,'ARTIFICIAL')
for source,expected in[('JKP153:cash_at',F(1,10)),('JKP153:op_at',F(4,5))]:
 r=b.calculate(b.request(source,sid,'ARTIFICIAL'),ctx(),meta);ck(source+'_literal',r['state']=='FINITE'and F(r['raw_exact'])==expected);ck(source+'_origin',r['origin']=='ARTIFICIAL')
bad=copy.deepcopy(selected)
for a in bad:
 if a['dimension']=='ARQ'and a['reportperiod']=='2020-06-30'and a['field']=='cashneq':a.update(value=None,status='HELD_DOMAIN_QUALITY')
r=b.calculate(b.request('JKP153:cash_at',sid,'ARTIFICIAL'),ctx(bad),meta);ck('latest_bad_not_old_good',r['state']=='HELD'and r['raw_exact']is None)
unknown=copy.deepcopy(selected)
for a in unknown:
 if a['dimension']=='ARQ'and a['reportperiod']=='2020-03-31':a.update(value=None,status='HELD_CACHE_GAP',source_quality_state='HELD')
r=b.calculate(b.request('JKP153:op_at',sid,'ARTIFICIAL'),ctx(unknown),meta);ck('strict4Q_missing_one_not_partial_TTM',r['state']=='HELD'and r['raw_exact']is None)
unknown=copy.deepcopy(selected)
for a in unknown:
 if a['field']=='rnd':a.update(value=None,status='HELD_UNKNOWN',source_quality_state='HELD')
r=b.calculate(b.request('JKP153:op_at',sid,'ARTIFICIAL'),ctx(unknown),meta);ck('unknown_RD_not_sourceNULL_zero',r['state']=='HELD')
wrong=copy.deepcopy(meta);wrong['field_contracts']['ebitda']['consumer_scale_power10']=6
r=b.calculate(b.request('JKP153:cash_at',sid,'ARTIFICIAL'),ctx(),wrong);ck('irrelevant_unit_field_not_poison',r['state']=='FINITE')
try:b.calculate(b.request('JKP153:op_at',sid,'ARTIFICIAL'),ctx(),wrong)
except ValueError:checks.append('required_unit_rejected')
else:raise AssertionError('unit')
unclocked=copy.deepcopy(selected)
for a in unclocked:
 if a['field']=='rnd':a['assumed_available_at']=None
ck('unclocked_sourceNULL_held_not_zero',b.input_quality(next(a for a in unclocked if a['field']=='rnd'))=='HELD_UNKNOWN')
for change in[{'project_version':'old'},{'purpose':'backtest'},{'period_id':'202013'},{'signal_at':'2020-12-31T21:00:00+00:00'},{'origin':'REAL'}]:
 q=b.request('JKP153:cash_at',sid,'ARTIFICIAL');q.update(change)
 try:b.preflight(q,meta)
 except ValueError:checks.append('rejected_'+next(iter(change)))
 else:raise AssertionError(change)
gap=copy.deepcopy(selected)
for a in gap:
 if a['field']=='ebitda':a.pop('source_quality_state')
r=b.calculate(b.request('JKP153:cash_at',sid,'ARTIFICIAL'),ctx(gap),meta);ck('missing_unused_quality_local_only',r['state']=='FINITE')
r=b.calculate(b.request('JKP153:op_at',sid,'ARTIFICIAL'),ctx(gap),meta);ck('missing_required_quality_held',r['state']=='HELD')
wrong=copy.deepcopy(meta);wrong['identities'][sid]['currency']=''
try:b.preflight(b.request('JKP153:cash_at',sid,'ARTIFICIAL'),wrong)
except ValueError:checks.append('unknown_currency_rejected')
else:raise AssertionError('currency')
wrong=copy.deepcopy(meta);wrong['field_contracts']['cashneq']['consumer_scale_power10']=6
r=b.calculate(b.request('OSAP:2026.10:GPlag',sid,'ARTIFICIAL'),ctx(),wrong);ck('GPlag_role_subset_not_group_union',r['state']=='FINITE'and F(r['raw_exact'])==1)
ck('GPlag_approved_effective_fields',set(b.effective_fields(b.SPECS['OSAP:2026.10:GPlag']))=={'assets','cor','revenue'})
gap=copy.deepcopy(selected)
for a in gap:
 if a['field']=='cashneq':a.pop('source_quality_state')
for source,expected in [('OSAP:2026.10:GPlag',F(1)),('OSAP:2026.10:OPLeverage',F(101,100))]:
 r=b.calculate(b.request(source,sid,'ARTIFICIAL'),ctx(gap),meta);ck(source+'_unused_quality_does_not_poison',r['state']=='FINITE'and F(r['raw_exact'])==expected)
bad=copy.deepcopy(selected)
for a in bad:
 if a['field']=='cor':a.update(value=None,status='HELD_UNKNOWN',source_quality_state='HELD')
for source in ['OSAP:2026.10:GPlag','OSAP:2026.10:OPLeverage']:
 r=b.calculate(b.request(source,sid,'ARTIFICIAL'),ctx(bad),meta);ck(source+'_required_cor_unknown_held',r['state']=='HELD')
mixed=copy.deepcopy(selected)
for a in mixed:
 if a['dimension']=='ARQ'and a['reportperiod']=='2020-06-30'and a['field']=='assets':a.update(filing_date='2020-10-15',assumed_available_at='2020-10-16T21:00:00+00:00')
cc=ctx(mixed);spec=b.SPECS['OSAP:2026.10:GPlag_q'];mod,op=b.BASE.components(spec);g=cc._osap_grids(spec,mod,cc.asof(sid,b.SIGNAL),sid,b.BASE.target_month('202012'));sep=b.BASE.target_month('202009');dec=b.BASE.target_month('202012')
ck('fieldwise_ARQ_revenue_original_carry',g['ARQ'][sep]['revenue'].value==F(200))
ck('fieldwise_ARQ_asset_later_carry_not_borrowed',g['ARQ'][sep]['assets'].status=='CACHE_GAP' and g['ARQ'][dec]['assets'].value==F(100))
ck('fieldwise_ARQ_no_global_shift_revenue',g['ARQ'][dec]['revenue'].status=='CACHE_GAP')
qq=mod.QuarterPanel(g['ARQ'],g.get('ARY',{}),dec,'GPlag_q')
try:qq.read('revenue')
except Exception as exc:ck('sparse_required_carry_is_local_HELD',hasattr(exc,'code'))
else:raise AssertionError('unknown field must not become0 or prior value')
ck('field_filing_dates_retained',cc.selected['ARQ','2020-06-30']['field_cells']['assets']['filing_date']=='2020-10-15')
ck('exact162_sources',len(b.SPECS)==162);ck('declared_raw_kind_NULL',r['raw_kind']=='rational_exact')
result=dict(status='PASS_PUBLIC_BEFORE_REAL_INPUT',PID=os.getpid(),actual_exit=0,checks=checks,count=len(checks),payload_opens=0,formula_scope='new ARTIFICIAL boundary cases only; same pinned D31/D32 operators',public_metadata_bytes=sum(x['bytes']for x in b.PUBLIC_READS),public_pins=b.PUBLIC_READS)
p=b.N/'B_阶段6统一调用_v18/output_handling.py';sp=__import__('importlib.util',fromlist=['x']).spec_from_file_location('_B36_public_sink',p);mm=__import__('importlib.util',fromlist=['x']).module_from_spec(sp);sp.loader.exec_module(mm);mm.OutputRoot(H,64*1024**2).write_json('public_tests_v4.json',result);print('PASS_PUBLIC',len(checks),'PID',os.getpid(),'meta',result['public_metadata_bytes'])

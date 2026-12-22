"""Generated public fixtures for remaining existing native family entry points."""
from pathlib import Path
from datetime import date,datetime,timedelta,timezone
from decimal import Decimal
from copy import deepcopy
import sys,math
from support import BASE,module,catalog
from public_smoke import T,SIGNAL,clock,close,grid,weekdays

def reference_fixture():
 ids=catalog()['real_scope_bindings']['REFERENCE5']['output_ids'];days=weekdays(date(2018,1,2),date(2021,1,4));price=grid([int(x[9:])for x in ids])
 def parsed(freq):
  keys=[d.strftime('%Y%m%d')for d in days]if freq=='daily'else sorted({d.strftime('%Y%m')for d in days})
  return dict(source_family='FF3',frequency=freq,columns=['Mkt-RF','SMB','HML','RF'],member='SYNTHETIC_PUBLIC.csv',rows={k:dict(values={'Mkt-RF':Decimal('.01'),'SMB':Decimal('.02'),'HML':Decimal('.03'),'RF':Decimal('.001')},raw={'Mkt-RF':'1','SMB':'2','HML':'3','RF':'0.1'},source_line=i+5)for i,k in enumerate(keys)})
 payload=dict(data_origin=T,price=price,daily=parsed('daily'),monthly=parsed('monthly'),sessions=[(d,close(d))for d in days])
 def build(p):
  m=module('_D46_PUBLIC_RF',BASE/'C_REAL参考日期RF五项接入_v46/bridge.py');r=m.Runtime().prepare(deepcopy(p['price']),deepcopy(p['daily']),deepcopy(p['monthly']),p['sessions'],test_only=True);return dict(module=m,runtime=r,_d46_prepared_payload=p)
 return ids,payload,build,catalog()['sets']['sets']['REFERENCE5']

def financial_fixture():
 sid='ARTIFICIAL:D46_FINANCE';fields=['assets','cashneq','ebitda','rnd'];raw=[];selected=[]
 for dim,rp,tag in [('ARY','2017-12-31','2017-FY'),('ARY','2018-12-31','2018-FY'),('ARY','2019-12-31','2019-FY'),('ARQ','2019-09-30','2019-Q3'),('ARQ','2019-12-31','2019-Q4'),('ARQ','2020-03-31','2020-Q1'),('ARQ','2020-06-30','2020-Q2')]:
  i=len(raw);raw.append(dict(dimension=dim,reportperiod=rp,fiscalperiod=tag));day=date.fromisoformat(rp)+timedelta(days=50)
  for f in fields:
   null=f=='rnd';selected.append(dict(dimension=dim,reportperiod=rp,field=f,filing_date=str(day),assumed_available_at=str(day+timedelta(days=1))+'T21:00:00+00:00',value=None if null else{'assets':'100','cashneq':'10','ebitda':'20'}[f],status='missing_source'if null else'valid_native_fact',source_quality_state='SOURCE_NULL'if null else'VALID',parquet_physical_ordinal=i,source_row_group=0,source_row_offset=i,prepared_locator={'part_id':'SYNTHETIC_D46'}))
 sessions=[];d=date(2013,1,1)
 while d<=date(2024,12,31):sessions.append((d,close(d).isoformat()));d+=timedelta(days=1)
 meta=dict(origin='ARTIFICIAL',field_contracts={f:dict(normalized_unit='currency',consumer_scale_power10=0,currency_basis='NATIVE_REPORTING_CURRENCY_NOT_ROW_CERTIFIED')for f in fields},accounting={'ARY':'ANNUAL_FLOW_AND_PERIOD_END_BALANCE','ARQ':'DISCRETE_QUARTER_FLOW_AND_PERIOD_END_BALANCE'},identities={sid:dict(currency='USD',entity_scope='NATIVE_REPORTED_ENTITY_NO_CROSS_CLASS_BRIDGE')})
 payload=dict(data_origin=T,raw=raw,selected=selected,fields=fields,sessions=sessions,meta=meta)
 def build(p):
  m=module('_D46_PUBLIC_FIN',BASE/'B_REAL财报162共享接入_v36/bridge.py');ctx=m.SelectedFiscalContext(sid,deepcopy(p['raw']),deepcopy(p['selected']),p['fields'],p['sessions'],'ARTIFICIAL');return dict(module=m,contexts={sid:ctx},meta=p['meta'],_d46_prepared_payload=p)
 return [sid],payload,build,['JKP153:cash_at','JKP153:op_at']

def dynamic_fixture():
 ids=['SHARADAR:'+str(990200+j)for j in range(5)];days=weekdays(date(2019,1,1),date(2020,12,31))[-253:];cal=[];daily=[]
 for t,d in enumerate(days):
  ready=days[t+1]if t<252 else date(2021,1,4);cal.append(dict(period_id=str(d),close_at=close(d).isoformat(),input_ready_at=close(ready).isoformat()))
  for j,p in enumerate(ids):
   c=float(100+t*(j+1)/20+(t%17)**2/100);o=c+.1*j
   if t==252:o=c*[1,1,2,3,4][j]
   daily.append(dict(p=p,t=t,values=dict(open=o,close=c,high=max(c,o)+1,low=min(c,o)-1,volume=float(1000+3*t+17*j+(t%11)**2))))
 months=[];monthly=[]
 for t in range(38):
  n=2017*12+10+t;y,mo=divmod(n,12);last=date(y+int(mo==11),1 if mo==11 else mo+2,1)-timedelta(days=1);ready=last+timedelta(days=1)
  while ready.weekday()>4:ready+=timedelta(days=1)
  at=SIGNAL if t==37 else close(ready).isoformat();months.append(dict(period_id=f'{y:04d}{mo+1:02d}',close_at=close(last).isoformat(),input_ready_at=at))
  for j,p in enumerate(ids):monthly.append(dict(p=p,t=t,values=dict(price_index=float(100+t*(j+1)+(t%7)**2),monthly_volume=float(1000+j*100+t))))
 payload=dict(data_origin=T,ids=ids,cal=cal,monthly_cal=months,daily=daily,monthly=monthly)
 def build(p):
  rm=module('_D46_PUBLIC_CS_RUNTIME',BASE/'C_REAL动态截面34接入_v47/runtime.py');sys.modules['runtime']=rm;m=module('_D46_PUBLIC_CS_NATIVE',BASE/'C_REAL动态截面34接入_v47/native033_overlay.py');rt=m.NativeRuntime();contexts={}
  for freq,cal,records in [('daily',p['cal'],p['daily']),('monthly',p['monthly_cal'],p['monthly'])]:
   pools=[dict(members=ids[:],expected_members=ids[:],unknown_candidates=[],known_at=SIGNAL if freq=='monthly'and i==len(cal)-1 else c['close_at'],bound=True,source_binding='SYNTHETIC_COMPLETE_DECLARED5')for i,c in enumerate(cal)];s=dict(period_id=cal[-1]['period_id'],asof_index=len(cal)-1,signal_available_at=SIGNAL,output_ids=ids[:],eligibility_known_at=pools[-1]['known_at']);ctx=rm.RealContext(ids[:],deepcopy(cal),pools,s,freq,test_only=True);lookup={(r['p'],r['t']):r for r in records}
   ctx.leaf_provider=lambda native,t,f,lookup=lookup,cal=cal:(lookup[native,t]['values'][f],'VALID',cal[t]['input_ready_at'],('SYNTHETIC',native,t,f));ctx.count_provider=lambda native,t,cal=cal:(100,100,cal[t]['input_ready_at'],('SYNTHETIC_COUNT',native,t));contexts[freq]=ctx
  return dict(module=m,runtime=rt,contexts=contexts,_d46_prepared_payload=p)
 return ids,payload,build,['FORMULAIC101:033','FORMULAIC101:029','OSAP:2026.10:MomVol']

def history_fixture():
 ids=['SHARADAR:'+str(990300+j)for j in range(1,7)];facts=[]
 for j,sid in enumerate(ids,1):
  for year in range(2008,2021):
   i=year-2008;vals=dict(revenue=100,rnd=100*(2**(i+j)-1),revenueusd=2**((1 if j%2 else 2)*i*(i+1)//2))
   for f,v in vals.items():facts.append(dict(security_id=sid,reportperiod=f'{year}-06-30',fiscalperiod=f'{year}-FY',field=f,value=str(v),status='valid_native_fact',assumed_available_at=f'{year}-08-03T20:00:00+00:00',filing_date=f'{year}-08-01',quality_enum=0,quality_domain=0,source_ref=dict(cache_source_part_index=1,parquet_physical_ordinal=j*10000+year,source_column=f),value_currency_basis='USD',currency_snapshot='USD'))
 payload=dict(data_origin=T,facts=facts,ids=ids)
 def build(p):
  m=module('_D46_PUBLIC_HISTORY',BASE/'D_REAL历史均秩研发恢复_v43/real_context.py')
  class Index:
   def select(self,sid,at):return [r for r in p['facts']if r['security_id']==sid and datetime.fromisoformat(r['assumed_available_at'])<=datetime.fromisoformat(at)]
  snaps={}
  for year in range(2013,2021):
   mm=year*12+11;at=f'{year+1}-01-04T21:00:00+00:00';snaps[mm]=dict(period_id=str(year)+'12',model_at=at,asof_at=at,pool=dict(members=ids[:],complete=True,known_at=at))
  cov={s:dict(state='CONFIRMED_NATIVE_NONEMPTY_FULL_PROJECTION',evidence='SYNTHETIC_FULL_FINITE_FIXTURE_NOT_REAL_SOURCE_CERTIFICATE')for s in ids};proof=dict(origin='REAL',input_kind='D22_1_ACCEPTED_PREPARED_ARY',fields=['revenue','revenueusd','rnd'],coverage_evidence=['SYNTHETIC_EXPLICIT_REFERENCE6'])
  return dict(module=m,context=m.RealFinancialContext(Index(),snaps,cov,proof),notices=[],notice_clock=None,_d46_prepared_payload=p)
 return ids,payload,build,['OSAP:2026.10:MeanRankRevGrowth','OSAP:2026.10:RDAbility']

def beta_fixture():
 # Build new public reference factors from complete declared synthetic20class*4bar populations.
 m=module('_D46_PUBLIC_BETA',BASE/'D_市场共享投影与消费runner_v26/beta_v2_preparation_v1/native_policy.py');tail={};clocks={};refs={};hist={s:[]for s in ['SHARADAR:990401','SHARADAR:990402']}
 for i in range(120):
  n=2011*12+i;y,mo=divmod(n,12);month=f'{y:04d}-{mo+1:02d}';ready=date(y+int(mo==11),1 if mo==11 else mo+2,1)
  while ready.weekday()>4:ready+=timedelta(days=1)
  at=clock if i==119 else close(ready);clocks[month]=at;rows=[]
  for j in range(80):rows.append(dict(price_index_return=-.001*(1+j*(1+(i%9)/10)),return_status=0,field_issue_mask=0,assumed_available_at=at,v16_bucket=j%20,v16_file_ordinal=j))
  refs[month]=rows;tail[month]=m.tail_stream(rows,at,accepted_v16_rules=True);x=float(tail[month]['value'])
  for j,s in enumerate(hist):hist[s].append(dict(month=month,monthly_price_index_return_last_observed=(2+j)*x+.01,monthly_return_status=0,endpoint_field_issue_mask=0,assumed_available_at=at,v16_bucket=j,v16_file_ordinal=i))
 payload=dict(data_origin=T,reference_rows=refs,tail=tail,clocks=clocks,histories=hist)
 def build(p):return dict(module=m,tail_by_month=p['tail'],month_clocks=p['clocks'],target_histories=p['histories'],reference_proof=dict(origin=T,source_manifest='SYNTHETIC_NEW_COMPLETE20CLASS_120MONTH_REFERENCE',full_namespace_census=True,known_excluded_counts_retained=True,unknown_states_retained=True,native_classes=20,months=120),_d46_prepared_payload=p)
 return list(hist),payload,build,['OSAP:2026.10:BetaTailRisk']

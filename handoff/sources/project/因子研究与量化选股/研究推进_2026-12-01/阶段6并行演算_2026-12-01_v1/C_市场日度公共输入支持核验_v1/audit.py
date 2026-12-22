"""Public-only bounded support audit. Never reads security observations."""
from pathlib import Path
import csv, datetime as dt, gzip, hashlib, importlib.util, json, platform, sys, time
from collections import Counter
from decimal import Decimal
from public_support import read_public_archive, role_lookup, parse_number
HERE=Path(__file__).resolve().parent
B=HERE.parents[2]
P=B/'研究推进_2026-12-01'
PAR=HERE.parent
CTL=B/'中控/新中控接手_2026-12-01'
REF=B/'研究数据/纳斯达克免费数据获取_2026-11-30/raw/references'
RF=P/'阶段5顺序数据验收/A_用途合同/rf_support'
INC=RF.parent/'rf_disposition_increment_v1'
AUX=B/'资料整理/全量因子指标目录_2026-12-01/literature/sources/jkp/src/jkp/data/aux_functions.py'
def save(name,x):
 (HERE/name).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def bind(p):
 return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def load_module(p,name):
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m

def main():
 started=dt.datetime.now(dt.timezone.utc);t=time.monotonic()
 paths={'FF3_DAILY':REF/'F-F_Research_Data_Factors_daily_CSV.zip','FF5_DAILY':REF/'F-F_Research_Data_5_Factors_2x3_daily_CSV.zip','FF3_MONTHLY':REF/'F-F_Research_Data_Factors_CSV.zip'}
 calendar=B/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz'
 deps=list(paths.values())+[Path(str(p)+'.meta.json') for p in paths.values()]+[calendar,AUX,AUX.parent/'config.py',RF/'rf_reader.py',RF/'input_manifest.json',RF/'interface_contract.json',RF/'rf_french_daily.csv',RF/'rf_french_monthly.csv',RF/'rf_jkp_ff_monthly_div21_daily_proxy.csv',INC/'time_gate.py',INC/'effective_RF_purpose_contract.json',PAR/'A_多字段48技术组件_v7/remaining66_dependency_register.json',B/'资料整理/全量因子指标目录_2026-12-01/literature/sources/french_5f.html']
 deps += [CTL/n for n in ['A5_RF增量中控验收_v1.json','A5_RF时间接口中控验收_v1.json','D5_RF有限回顾用途中控裁定_v1.json']]
 before=[bind(p) for p in deps]
 approved={x['path']:x for x in json.loads((RF/'input_manifest.json').read_text())}
 for p in paths.values():assert bind(p)==approved[str(p)]
 data={k:read_public_archive(p,'monthly' if k.endswith('MONTHLY') else 'daily') for k,p in paths.items()}
 inventories=[]
 for k,d in data.items():
  rows=d['rows']; item=dict(id=k,source=bind(paths[k]),member=d['member'],columns=d['columns'],rows=len(rows),first=min(rows),last=max(rows),duplicate_keys=0,frequency='monthly' if k.endswith('MONTHLY') else 'daily',source_version='202609_CRSP_snapshot',actual_historical_publication=None,columns_QA={})
  for col in d['columns']:
   vals=[r['values'][col] for r in rows.values() if r['values'][col] is not None]
   item['columns_QA'][col]=dict(quality_counts=dict(Counter(r['quality'][col] for r in rows.values())),min_fraction=min(vals),max_fraction=max(vals),zero_count=sum(v==0 for v in vals),negative_count=sum(v<0 for v in vals))
  inventories.append(item)
 save('public_inventory.json',inventories)
 with gzip.open(calendar,'rt') as f: sessions=[r for r in csv.DictReader(f) if '1997-12-31'<=r['session_date']<='2026-12-31']
 with (RF/'rf_jkp_ff_monthly_div21_daily_proxy.csv').open() as f:
  existing_proxy_dates={r['session_date'] for r in csv.DictReader(f)}
 mask=[]
 for s in sessions:
  day=s['session_date']; key=day.replace('-',''); row=dict(session_date=day,reference_close_utc=s['close'],actual_published_available_at='',actual_vendor_available_at='')
  for name in ['FF3_DAILY','FF5_DAILY']:
   for col in data[name]['columns']:
    rec=data[name]['rows'].get(key);row[name+'_'+col+'_valid']=bool(rec and rec['values'][col] is not None)
  m=data['FF3_MONTHLY']['rows'].get(key[:6]);row['MONTHLY_RF_VALID']=bool(m and m['values']['RF'] is not None)
  row['EXISTING_APPROVED_RF_PROXY_FILE_valid']=day in existing_proxy_dates
  mask.append(row)
 with (HERE/'daily_role_mask.csv').open('w',newline='') as f:
  w=csv.DictWriter(f,fieldnames=list(mask[0]));w.writeheader();w.writerows(mask)
 years={}
 for year in sorted({r['session_date'][:4] for r in mask}):
  rr=[r for r in mask if r['session_date'].startswith(year)]
  years[year]=dict(expected_sessions=len(rr),valid_counts={k:sum(r[k] for r in rr) for k in rr[0] if k.endswith('_valid') or k=='MONTHLY_RF_VALID'})
 save('calendar_coverage.json',dict(scope=['1997-12-31','2026-12-31'],calendar=bind(calendar),reference_alias='XNAS alias XNYS; approved engineering calendar, not new venue proof',years=years,missing_market_dates=[r['session_date'] for r in mask if not r['FF3_DAILY_Mkt-RF_valid']],market_date_mask_independent_of_RF=True))
 # Exact Decimal cross-check against approved existing RF conversions, no ret_exc computed.
 comparisons={}
 for file,source,key,col,output_col in [('rf_french_daily.csv','FF3_DAILY','period','RF','rf_decimal'),('rf_french_monthly.csv','FF3_MONTHLY','period','RF','rf_decimal')]:
  count=0
  with (RF/file).open() as f:
   for r in csv.DictReader(f):
    assert Decimal(r[output_col])==data[source]['rows'][r[key]]['values'][col];count+=1
  comparisons[file]=dict(compared=count,differences=0)
 with (RF/'rf_jkp_ff_monthly_div21_daily_proxy.csv').open() as f:
  count=0
  for r in csv.DictReader(f):
   assert Decimal(r['rf_daily_decimal'])==data['FF3_MONTHLY']['rows'][r['source_month']]['values']['RF']/21;count+=1
 comparisons['rf_jkp_ff_monthly_div21_daily_proxy.csv']=dict(compared=count,differences=0)
 overlap=set(data['FF3_DAILY']['rows'])&set(data['FF5_DAILY']['rows'])
 cross={c:sum(data['FF3_DAILY']['rows'][k]['values'][c]!=data['FF5_DAILY']['rows'][k]['values'][c] for k in overlap) for c in ['Mkt-RF','RF','SMB','HML']}
 save('RF_and_market_crosschecks.json',dict(existing_RF_conversion=comparisons,FF3_FF5_overlap=len(overlap),FF3_FF5_different_values=cross,no_alias_from_equal_dates=True))
 tests=[]
 def check(name,ok):assert ok,name;tests.append(dict(name=name,status='PASS'))
 check('zero_negative_and_exact_percent',parse_number('0')[0]==0 and parse_number('-0.03')[0]==Decimal('-.0003') and parse_number('1.23')[0]==Decimal('.0123'))
 check('sentinel_not_zero',all(parse_number(s)[0] is None for s in ['', '-99.99','-999','NaN','bad']))
 check('RF_present_market_absent_fixture', role_lookup({'frequency':'daily','rows':{'20201231':{'values':{'RF':Decimal('0'),'Mkt-RF':None},'source_line':1}}},'2020-12-31','FRENCH_MARKET_EXCESS',purpose='retrospective_covariate_qc',use='DATE_VALIDITY_MASK')['status']=='MISSING_PUBLIC_ROLE')
 for role,purpose in [('mktrf','retrospective_covariate_qc'),('mkt_vw_exc','retrospective_covariate_qc'),('FRENCH_MARKET_EXCESS','historical_known_input')]:
  try:role_lookup(data['FF3_DAILY'],'2020-12-31',role,purpose=purpose,use='NUMERIC_COVARIATE_QA')
  except ValueError:check('reject_'+role+'_'+purpose,True)
  else:raise AssertionError('Unsupported role/purpose accepted')
 check('2020_all253_each_factor_present',years['2020']['expected_sessions']==253 and all(v==253 for v in years['2020']['valid_counts'].values()))
 check('mask_no_numeric_values',role_lookup(data['FF3_DAILY'],'2020-12-31','FRENCH_MARKET_EXCESS',purpose='retrospective_covariate_qc',use='DATE_VALIDITY_MASK')['values'] is None)
 try:role_lookup(data['FF3_MONTHLY'],'2020-12-31','FRENCH_RF_DAILY',purpose='retrospective_covariate_qc',use='NUMERIC_COVARIATE_QA')
 except ValueError:check('monthly_not_daily_RF',True)
 else:raise AssertionError('Frequency mixing')
 reader=load_module(RF/'rf_reader.py','existing_public_rf')
 rr=reader.RFReader('JKP_FF_MONTHLY_DIV21_FALLBACK_VINTAGE_202609')
 check('reuse_existing_RF_readonly',rr.get('2020-12-31',purpose='retrospective_covariate_qc')['status']=='OK_COVARIATE_ONLY')
 try:rr.get('2020-12-31',purpose='historical_known_input')
 except reader.RFAvailabilityError:check('existing_RF_unknown_time_rejected',True)
 else:raise AssertionError('Time guard failed')
 save('tests.json',dict(status='PASS_DATA_QA_ONLY',checks=tests,fixture_paid_rows=0))
 after=[bind(p) for p in deps];assert before==after
 save('input_bindings.json',dict(before=before,after_equal=True,small_files_hashed_only=True))
 save('run_result.json',dict(status='PASS_PUBLIC_VALUES_AND_MASK_ONLY_PARTIAL_AUTHOR_SUPPORT',started_at_utc=started,finished_at_utc=dt.datetime.now(dt.timezone.utc),seconds=time.monotonic()-t,python=sys.executable,python_version=platform.python_version(),public_ZIP_source_bytes=sum(p.stat().st_size for p in paths.values()),public_ZIPs_read=3,paid_source_reads=0,security_observations=0,factor_values=0,effect_outputs=0,source_before_after_unchanged=True))
 print(json.dumps(dict(status='PASS_PUBLIC_DATA_QA',series=[(r['id'],r['rows'],r['first'],r['last']) for r in inventories],calendar_sessions=len(mask),tests=len(tests),crosschecks=comparisons),ensure_ascii=False),flush=True)
if __name__=='__main__':main()

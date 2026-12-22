"""Eight ARQ/mixed native project variants. No source fact/quality scanning."""
import calendar,hashlib,json,os,resource,sys
from dataclasses import asdict
from datetime import date,datetime,timezone
from decimal import Decimal,localcontext
from fractions import Fraction
from pathlib import Path
sys.dont_write_bytecode=True
import pandas as pd
import pyarrow as pa,pyarrow.parquet as pq
pa.set_cpu_count(2);pa.set_io_thread_count(2)
from operators_v9_2 import calculate
from quarter_panel_v9_1 import QuarterPanel,Cell,Issue,month,quarter_start
P=Path(__file__).resolve().parent;RUN=P.parents[1];BOARD=RUN.parent;C=json.loads((P/'batch_contract_v9_2.json').read_text());sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def write(n,x):(P/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def log(**x):print(json.dumps({'at_utc':datetime.now(timezone.utc).isoformat(),**x},ensure_ascii=False),flush=True)
def model_day(m):y,mo=divmod(m,12);return date(y,mo+1,1).isoformat()
def text(value):
 if value is None:return None
 with localcontext()as ctx:ctx.prec=60;return str(Decimal(value.numerator)/Decimal(value.denominator))
if(P/'raw_values.json').exists():raise FileExistsError('no silent rerun')
for pin in json.loads((P/'runtime_bindings.json').read_text())['files']:assert sha(pin['path'])==pin['sha256']
for key in['input_cache','source_refs','quality_cache','quality_acceptance','operator','panel','quarterly_preparer','annual_preparer']:assert sha(C[key]['path'])==C[key]['sha256']
assert json.loads((P/'manual_checks_v9_2.json').read_text())['status']=='PASS'
cache=pq.read_table(C['input_cache']['path']).to_pandas();cache=cache.loc[cache.dimension.isin(['ARY','ARQ'])].copy();assert len(cache)==60
quality={r['parquet_physical_ordinal']:r for r in pq.read_table(C['quality_cache']['path']).to_pylist()};refs={int(r['parquet_physical_ordinal']):r for r in json.loads(Path(C['source_refs']['path']).read_text())};fields=sorted({f for s in C['sources']for f in s['numeric_fields']});assert len(fields)==6
for field in['date','reportperiod','lastupdated']:cache[field]=cache[field].map(lambda v:pd.Timestamp(v).date().isoformat()if pd.notna(v)else'')
for field in fields:cache[field]=cache[field].map(lambda v:str(v)if v is not None and pd.notna(v)else'')
prior=P.parent/'D_财报真实适配_v2/real_run_v1';sys.path.insert(0,str(prior));from native_cache import NativeCache
sys.path.insert(0,str(RUN/'阶段5顺序数据验收/A_阶段5统一入口收尾_v1'));from reader import Stage5Reader
sys.path.insert(0,str(RUN/'阶段6计算正确性验收/C_计算接口复用审查_v1'));from interface_sketch import FeatureRow
meta=BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/derived';master=pd.read_csv(meta/'security_master_native.csv',dtype=str,keep_default_na=False);sessions=pd.read_csv(BOARD/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz').rename(columns={'close':'close_at'});notices=pd.read_csv(meta/'financial_nonreliance_notices.csv',dtype=str,keep_default_na=False);overlay=json.loads((meta/'KHC_Assets_original_correction_overlay.json').read_text());index=pd.read_csv(RUN/'阶段5顺序数据验收/D_财报持仓/financial_ticker_coverage.csv',dtype=str,keep_default_na=False)
native=NativeCache(cache,master,sessions,notices,overlay,index,refs);reader=Stage5Reader();identity=reader.guard_identity();approval=BOARD/'中控/新中控接手_2026-12-01/阶段5总体中控验收_v1.json';approval_pin={'path':str(approval),'sha256':sha(approval)};guards=[]
for s in C['sources']:
 for role in s['role_bindings']:
  if role['actual_fields']:
   result=reader.read_for_use(s['source_id'],role['input'],purpose='stage6_numeric_validation',**identity,binding={'fields':role['actual_fields']},stage5_approval=approval_pin);assert result.allowed;guards.append({'source_id':s['source_id'],'role':role['input'],'fields':role['actual_fields'],'code':result.code})
write('actual_guard_evidence.json',{'status':'PASS_REGISTERED_SOURCE_ROLES','identity':identity,'decisions':guards,'not_author_rdq_or_signal_master_cohort_equivalence':True})
clock=datetime.fromisoformat(C['decision_at']);target=month('2020-12-01');packets={};facts=[];pairs=[];grid_evidence=[]
for identifier in C['fixed_native_ids']:
 security='SHARADAR:'+str(identifier);m=master.loc[master.security_id.eq(security)];assert len(m)==1 and m.currency.iloc[0]=='USD';ticker=m.ticker.iloc[0];local=cache.loc[cache.ticker.eq(ticker)];queries=[{'request_id':dim+':'+end,'security_id':security,'dimension':dim,'decision_at':clock.isoformat(),'fields':fields,'history_count':1,'expected_reportperiod':end,'expected_currency':'USD'}for dim,end in sorted(set(zip(local.dimension,local.reportperiod)))];results=native.read(queries)['results'];bydim={}
 for dim in['ARY','ARQ']:
  grid={}
  for end in sorted(set(local.loc[local.dimension.eq(dim),'reportperiod'])):
   result=next(r for r in results if r['request_id']==dim+':'+end);records={r['field']:r for r in result['records']};filings=[r['filing_date']for r in records.values()if r.get('filing_date')];filing=max(filings)if filings else local.loc[local.reportperiod.eq(end),'date'].max();start=month(end)+6 if dim=='ARY'else quarter_start(end,filing)
   if start is None:grid_evidence.append({'security_id':security,'dimension':dim,'reportperiod':end,'filing_date_proxy':filing,'status':'EXCLUDED_PROJECT_PROXY_FILE_DELAY_GT6_NOT_KNOWN_RDQ'});continue
   at=native.model_clock(model_day(start));cells={}
   for field in fields:
    rec=records.get(field)
    if rec is None:cells[field]=Cell(None,'MISSING_NATIVE_ASOF_FACT',());continue
    ordinal=rec['source_ref']['parquet_physical_ordinal'];q=quality[ordinal];code,domain=q[field],q['domain__'+field]
    for control in['ticker','dimension','date','reportperiod','fiscalperiod']:assert q[control]==0 and q['domain__'+control]==0
    pairs.append({'ordinal':ordinal,'field':field,'enum':code,'domain_bits':domain,'dimension':dim,'native_status':rec['status']})
    if code>=4:state='REJECTED_FIELD_QUALITY_'+str(code)
    elif domain:state='REJECTED_FIELD_DOMAIN_'+str(domain)
    elif rec['status']=='missing_source'and code in(1,2,3):state='SOURCE_MISSING'
    elif rec['status']!='valid_native_fact':state='REJECTED_NATIVE_'+rec['status']
    else:state='VALID'
    ref={'security_id':security,'currency_snapshot':'USD','dimension':dim,'field':field,'reportperiod':end,'filing_date':rec['filing_date'],'native_assumed_available_at':rec['available_at'],'model_anchor_next_session_close':at,'project_proxy_start_month':start,'quality_enum':code,'domain_bits':domain,'native_status':rec['status'],'qualifiers':rec['qualifiers'],'source_ref':rec['source_ref'],'native_unit':rec['unit'],'entity_scope':rec['entity_scope']};facts.append(ref);cells[field]=Cell(Fraction(Decimal(rec['value']))if state=='VALID'else None,state,(ref,))
   carry=12 if dim=='ARY'else 3
   for public in range(start,start+carry):grid[public]=cells
   grid_evidence.append({'security_id':security,'dimension':dim,'reportperiod':end,'filing_date_proxy':filing,'model_start':start,'carry':carry,'model_available_at':at,'status':'MODELLED_NATIVE_PROJECT_NOT_RDQ_EQUIVALENT'})
  bydim[dim]=grid
 packets[security]=bydim
write('field_purpose_evidence.json',{'status':'PER_FIELD_ENUM_DOMAIN_NATIVE_STATUS_CHECKED','quality_pairs':pairs,'native_facts':facts,'ARY_ARQ_rows_consumed':60,'ART_rows_consumed':0,'numeric_fields':fields,'historical_currency_unproven':True});write('model_grid_evidence.json',grid_evidence)
outputs=[];evidence=[];log(status='START_OSAP_Q8_PROJECT',PID=os.getpid(),rows=24,source_fact_reads=0,source_quality_reads=0)
for source in C['sources']:
 for identifier in C['fixed_native_ids']:
  security='SHARADAR:'+str(identifier);ctx=QuarterPanel(packets[security]['ARQ'],packets[security]['ARY'],target,source['name']);value=None;state='VALID_PROJECT_VARIANT';reasons=[]
  try:value=calculate(source['name'],ctx)
  except Issue as exc:
   reasons=[exc.code];state='HELD_SOURCE_BRANCH'if exc.code.startswith('HELD')else'REJECTED_FIELD_INPUT'if exc.code.startswith('REJECTED')else'SOURCE_DEFINED_NULL'if exc.code.startswith('SOURCE')else'MISSING_CACHE_MODEL_DEPENDENCY'
  used=list({json.dumps(r,sort_keys=True,default=str):r for r in ctx.used}.values());times=[datetime.fromisoformat(r[k])for r in used for k in['native_assumed_available_at','model_anchor_next_session_close']if r.get(k)];effective=max(times)if times else None
  if value is not None and effective and effective>clock:value=None;state='REJECTED_FUTURE_INPUT';reasons.append('COMBINED_NATIVE_MODEL_AFTER_DECISION')
  ev={'source_id':source['source_id'],'security_id':security,'input_cells':used,'source_branches':ctx.branches,'effective_available_at':effective.isoformat()if effective else None,'exact_rational':str(value)if value is not None else None,'rdq_observed':False,'author_equivalence':False};evhash=hashlib.sha256(json.dumps(ev,sort_keys=True,default=str).encode()).hexdigest();evidence.append(ev)
  out=FeatureRow(source['source_id'],source['project_definition_version'],source['source_version'],C['version'],'NATIVE_PROJECT_VARIANT',sha(P/'batch_contract_v9_2.json'),C['input_cache']['sha256'],source['name'],security,C['period'],'YYYYMM',clock.isoformat(),effective.isoformat()if effective else None,'PROJECT_MAX_REPORT_LAG3_FILING_PROXY_AND_NATIVE_AR_ASSUMED_NOT_RDQ','OSAP_QUARTER_NATIVE_FILE_PROXY_CARRY3_AND_ANNUAL6_CARRY12_PROJECT_V9',Decimal(text(value))if value is not None else None,'decimal','nativeissuer reportingcurrency snapshotUSD qualified; noFX; ARQsinglequarter notART',state,tuple(reasons+ctx.branches),'osapq8:'+evhash,None);outputs.append(asdict(out));log(status='PROJECT_KEY_COMPLETE',source_id=source['source_id'],security_id=security,value_status=state)
assert len(outputs)==24 and len({(r['source_id'],r['security_id'],r['period_id'])for r in outputs})==24
write('raw_values.json',outputs);write('calculation_evidence.json',evidence);peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;peak=peak if sys.platform=='darwin'else peak*1024;assert peak<=C['resources']['RSS_bytes'];write('run_receipt.json',{'status':'COMPLETE_PROJECT8_24KEYS_WAIT_ORACLE','PID':os.getpid(),'source_IDs':8,'rows':24,'status_counts':{k:int(v)for k,v in pd.Series([r['value_status']for r in outputs]).value_counts().items()},'peak_RSS_bytes':peak,'Arrow_threads':2,'source_fact_reads':0,'source_quality_reads':0,'ART_rows_consumed':0,'original_rdq_clock_equivalence':False,'no_effects_or_scores':True});log(status='COMPLETE_PROJECT8_24KEYS',peak_RSS_bytes=peak)

"""15 registered annual project formulas on accepted cache; no fact/quality rescan."""
import hashlib,json,os,resource,sys
from dataclasses import asdict
from datetime import date,datetime,timezone
from decimal import Decimal,localcontext
from fractions import Fraction
from pathlib import Path
sys.dont_write_bytecode=True
import pandas as pd
import pyarrow as pa,pyarrow.parquet as pq
pa.set_cpu_count(2);pa.set_io_thread_count(2)
from operators import calculate
from source_panel import Panel,Cell,Issue as InputState
from context import month
P=Path(__file__).resolve().parent;RUN=P.parents[1];BOARD=RUN.parent
PRIOR=P.parent/'D_财报真实适配_v2/real_run_v1';sys.path.insert(0,str(PRIOR));from native_cache import NativeCache
sys.path.insert(0,str(RUN/'阶段6计算正确性验收/C_计算接口复用审查_v1'));from interface_sketch import FeatureRow
sys.path.insert(0,str(RUN/'阶段5顺序数据验收/A_阶段5统一入口收尾_v1'));from reader import Stage5Reader
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def write(n,x):(P/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def log(**x):print(json.dumps({'at_utc':datetime.now(timezone.utc).isoformat(),**x},ensure_ascii=False),flush=True)
contract=json.loads((P/'batch_contract.json').read_text());assert sha(contract['operator']['path'])==contract['operator']['sha256'] and sha(contract['panel']['path'])==contract['panel']['sha256'];assert sha(contract['quality_cache']['path'])==contract['quality_cache']['sha256'];assert sha(contract['input_cache']['path'])==contract['input_cache']['sha256']
for bound in json.loads((P/'runtime_bindings.json').read_text())['files']:assert sha(bound['path'])==bound['sha256']
if(P/'raw_values.json').exists():raise FileExistsError('no silent v4 formula rerun')
manual=json.loads((P/'manual_checks.json').read_text());assert manual['status']=='PASS'
cache=pq.read_table(contract['input_cache']['path']).to_pandas();cache=cache.loc[cache.dimension.eq('ARY')].copy();assert len(cache)==12
fields=sorted({f for source in contract['sources']for f in source['numeric_fields']});controls=['ticker','dimension','date','reportperiod','fiscalperiod'];quality={int(r['parquet_physical_ordinal']):r for r in pq.read_table(contract['quality_cache']['path']).to_pylist()};assert set(cache.parquet_physical_ordinal)<=set(quality)
quality_pairs=[]
for row in cache.to_dict('records'):
 q=quality[row['parquet_physical_ordinal']]
 for field in fields+controls:
  value=row[field];code=q[field];domain=q['domain__'+field]
  if code==0:assert value is not None and pd.notna(value)
  if field in fields and code in (1,2,3):assert value is None or pd.isna(value)
  quality_pairs.append({'ordinal':row['parquet_physical_ordinal'],'field':field,'enum':code,'domain_bits':domain,'nonnull':value is not None and pd.notna(value)})
for field in ['date','reportperiod','lastupdated']:cache[field]=cache[field].map(lambda v:pd.Timestamp(v).date().isoformat()if pd.notna(v)else'')
for field in fields:cache[field]=cache[field].map(lambda v:str(v)if v is not None and pd.notna(v)else'')
refs={int(r['parquet_physical_ordinal']):r for r in json.loads(Path(contract['source_refs']['path']).read_text())}
meta=BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/derived';master=pd.read_csv(meta/'security_master_native.csv',dtype=str,keep_default_na=False);sessions=pd.read_csv(BOARD/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz').rename(columns={'close':'close_at'});notices=pd.read_csv(meta/'financial_nonreliance_notices.csv',dtype=str,keep_default_na=False);overlay=json.loads((meta/'KHC_Assets_original_correction_overlay.json').read_text());index=pd.read_csv(RUN/'阶段5顺序数据验收/D_财报持仓/financial_ticker_coverage.csv',dtype=str,keep_default_na=False)
native=NativeCache(cache,master,sessions,notices,overlay,index,refs);reader=Stage5Reader();identity=reader.guard_identity();approval=BOARD/'中控/新中控接手_2026-12-01/阶段5总体中控验收_v1.json';approval_pin={'path':str(approval),'sha256':sha(approval)};guards=[]
for s in contract['sources']:
 for role in s['role_bindings']:
  if not role['actual_fields']:continue
  d=reader.read_for_use(s['source_id'],role['input'],purpose='stage6_numeric_validation',**identity,binding={'fields':role['actual_fields']},stage5_approval=approval_pin);assert d.allowed;guards.append({'source_id':s['source_id'],'role':role['input'],'fields':role['actual_fields'],'code':d.code})
write('actual_guard_evidence.json',{'status':'PASS_ALL_DECLARED_ROLE_GUARDS','identity':identity,'decisions':guards,'no_fake_AT_NATIVE_ROLE':True})
clock=datetime.fromisoformat(contract['decision_at']);target=month('2020-12-01');normalized={};grids={};native_checks=[]
for identifier in contract['fixed_native_ids']:
 security='SHARADAR:'+str(identifier);m=master.loc[master.security_id.eq(security)];assert len(m)==1;ticker=m.ticker.iloc[0];currency=m.currency.iloc[0];local=cache.loc[cache.ticker.eq(ticker)];periods=sorted(set(local.reportperiod));queries=[{'request_id':end,'security_id':security,'dimension':'ARY','decision_at':clock.isoformat(),'fields':fields,'history_count':1,'expected_reportperiod':end,'expected_currency':currency}for end in periods];responses=native.read(queries);byperiod={}
 for response in responses['results']:
  end=response['request_id'];records={r['field']:r for r in response['records']};cells={}
  anchor=month(end)+6;y,mo=divmod(anchor,12);model_at=native.model_clock(date(y,mo+1,1).isoformat())
  for field in fields:
   rec=records.get(field)
   if rec is None:
    cells[field]=Cell(None,'SOURCE_NOT_AVAILABLE',());continue
   ref=rec['source_ref'];ordinal=ref['parquet_physical_ordinal'];q=quality[ordinal];code,domain=q[field],q['domain__'+field];status=rec['status'];value=None
   if code>=4:state='REJECTED_FIELD_QUALITY_'+str(code)
   elif domain:state='REJECTED_FIELD_DOMAIN_'+str(domain)
   elif status=='missing_source' and code in (1,2,3):state='SOURCE_MISSING'
   elif status!='valid_native_fact':state='REJECTED_NATIVE_'+status
   else:state='VALID';value=Fraction(Decimal(rec['value']))
   provenance={'security_id':security,'currency_snapshot':currency,'field':field,'reportperiod':end,'filing_date':rec['filing_date'],'native_assumed_available_at':rec['available_at'],'model_anchor_next_session_close':model_at,'quality_enum':code,'domain_bits':domain,'native_status':status,'qualifiers':rec['qualifiers'],'source_ref':ref,'age_months_at_target':target-month(end),'entity_scope':rec['entity_scope'],'native_unit':rec['unit']}
   if rec.get('available_at'):assert datetime.fromisoformat(rec['available_at'])<=clock
   native_checks.append(provenance);cells[field]=Cell(value,state,(provenance,))
  byperiod[end]=cells
 grid={}
 for end in periods:
  for public in range(month(end)+6,month(end)+18):grid[public]=byperiod[end]
 normalized[security]=byperiod;grids[security]=grid
write('native_field_purpose_evidence.json',{'status':'PER_FIELD_NATIVE_QUALITY_NONRELIANCE_CHECKED','quality_pairs':quality_pairs,'selected_native_cells':native_checks,'nonreliance_notice_counts':{str(i):len(notices.loc[notices.permaticker.astype(str).eq(str(i))])for i in contract['fixed_native_ids']},'not_other96_ARQ_ART_field_approval':True})
log(status='START_OSAP5_REAL_FORMULAS',PID=os.getpid(),sources=5,keys=15,fact_source_reads=0)
outputs=[];evidence=[]
for source in contract['sources']:
 name=source['name']
 for identifier in contract['fixed_native_ids']:
  security='SHARADAR:'+str(identifier);ctx=Panel(grids[security],target,name);value=None;status='VALID_PROJECT_FINITE_BRANCH';reasons=[]
  try:value=calculate(name,ctx)
  except InputState as exc:
   reasons=[exc.code];status='HELD_SOURCE_BRANCH'if exc.code.startswith('HELD')else'REJECTED_FIELD_INPUT'if exc.code.startswith('REJECTED')else'SOURCE_DEFINED_NULL'if exc.code.startswith('SOURCE')else'MISSING_CACHE_DEPENDENCY'
  used={json.dumps(r,sort_keys=True,default=str):r for r in ctx.used};used=list(used.values());native_clocks=[datetime.fromisoformat(r['native_assumed_available_at'])for r in used if r.get('native_assumed_available_at')];model_clocks=[datetime.fromisoformat(r['model_anchor_next_session_close'])for r in used if r.get('model_anchor_next_session_close')];effective=max(native_clocks+model_clocks)if native_clocks or model_clocks else None
  if value is not None and effective and effective>clock:value=None;status='REJECTED_FUTURE_INPUT';reasons=['MAX_NATIVE_MODEL_AFTER_DECISION']
  with localcontext()as c:c.prec=60;display=Decimal(value.numerator)/Decimal(value.denominator)if value is not None else None
  ev={'source_id':source['source_id'],'security_id':security,'name':name,'input_cells':used,'source_transform_branches':ctx.branches,'reason_codes':reasons,'exact_rational':str(value)if value is not None else None,'effective_available_at':effective.isoformat()if effective else None,'unit_clock_equivalence_limits':[contract['unit_scope'],contract['literal_0_001'],contract['nonfinite_profile']]};evhash=hashlib.sha256(json.dumps(ev,sort_keys=True,default=str).encode()).hexdigest();evidence.append(ev)
  out=FeatureRow(source['source_id'],source['project_definition_version'],source['source_version'],contract['version'],'NATIVE_PROJECT_VARIANT',sha(P/'batch_contract.json'),contract['input_cache']['sha256'],name,security,contract['period'],'YYYYMM',clock.isoformat(),effective.isoformat()if effective else None,'MAX_SOURCE_MODEL_AND_APPROVED_NATIVE_AR_ASSUMED','SOURCE_CALENDAR_MODEL_ANCHOR_STRICT_NEXT_XNAS_SESSION_CLOSE_PROJECT_V2',int(display)if display is not None and name=='SurpriseRD'else display,'integer'if name=='SurpriseRD'else'decimal','reportedannualamount ratios/noFX/noannualization'if name!='SurpriseRD'else'sourceconditionalindicator',status,tuple(reasons+ctx.branches),'osap5:'+evhash,None);outputs.append(asdict(out));log(status='RAW_KEY_COMPLETE',source_id=source['source_id'],security_id=security,value_status=status,value=str(out.raw_value))
assert len(outputs)==15 and len({(r['source_id'],r['security_id'],r['period_id'])for r in outputs})==15
write('raw_values.json',outputs);write('calculation_evidence.json',evidence)
peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;peak=peak if sys.platform=='darwin'else peak*1024;assert peak<=contract['resources']['maximum_RSS_bytes'];write('formula_run_receipt.json',{'status':'COMPLETE_15_KEYS_WAIT_INDEPENDENT_CHECK','PID':os.getpid(),'source_IDs':5,'output_rows':15,'status_counts':pd.Series([r['value_status']for r in outputs]).value_counts().to_dict(),'peak_RSS_bytes':peak,'source_fact_reads':0,'quality_source_rereads':0,'ARQ_ART_rows_consumed':0,'contract_sha256':sha(P/'batch_contract.json'),'CPU_threads':pa.cpu_count(),'IO_threads':pa.io_thread_count(),'no_scores_labels_IC':True});log(status='COMPLETE_15_KEYS_WAIT_INDEPENDENT_CHECK',peak_RSS_bytes=peak)

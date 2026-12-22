"""Exactly one nine-column typed pass, then selected-cache numeric checks only."""
import sys,os,io,json,hashlib,resource,calendar,importlib.util
from pathlib import Path
from datetime import datetime,timezone,date
from decimal import Decimal,localcontext
import pandas as pd
import pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc
sys.dont_write_bytecode=True
pa.set_cpu_count(2);pa.set_io_thread_count(2)
P=Path(__file__).resolve().parent;D=P.parent;RUN=D.parents[1];BOARD=RUN.parent
AUTH=BOARD/'中控/新中控接手_2026-12-01/财报首批真实输入一次投影预算授权_v2.json'
STAGE=RUN/'阶段5顺序数据验收';PROD=STAGE/'全局公共清洗有界扩展_v2/production'
sys.path.insert(0,str(P));import real_adapter as A
from native_cache import NativeCache
sys.path.insert(0,str(STAGE/'A_阶段5统一入口收尾_v1'));from reader import Stage5Reader

def sha(path):return hashlib.sha256(Path(path).read_bytes()).hexdigest()
def write(name,x):(P/name).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def log(**x):print(json.dumps({'at_utc':datetime.now(timezone.utc).isoformat(),**x},ensure_ascii=False),flush=True)
auth=json.loads(AUTH.read_text());assert sha(D/'bounded_read_plan.json')==auth['plan_sha256']
plan=json.loads((D/'bounded_read_plan.json').read_text());state=json.loads((PROD/'state.json').read_text());assert sha(PROD/'state.json')==plan['state']['sha256'] and sha(PROD/'spec.json')==plan['spec']['sha256']
assert (P/'selected_facts.parquet').is_file(),'selected cache missing; no source reread permitted'
clock='2021-01-04T21:00:00+00:00';ids=auth['selected_ids'];ids_text=['SHARADAR:'+str(i)for i in ids];tickers=[x['ticker']for x in plan['selected_metadata']];cols=auth['fields']
actual=Stage5Reader();identity=actual.guard_identity();approval=A.json.loads((D/'interface_binding.json').read_text())['stage5_approval'];approved={'path':approval['path'],'sha256':approval['sha256']};guard=[]
for sid,role in [(A.K.OSAP_ID,'at'),(A.K.JKP_ID,'AT')]:
 d=actual.read_for_use(sid,role,purpose='stage6_numeric_validation',**identity,binding={'fields':list(A.FIELDS)},stage5_approval=approved);assert d.allowed;guard.append({'source_id':sid,'role':role,'code':d.code})
# Existing frozen whitelist/stat gates, no writer and no source-body API call.
import bounded_store
spec,whitelisted=bounded_store.whitelist(PROD,'complete_facts');assert whitelisted==state

receipt=json.loads((P/'read_receipt.json').read_text());assert receipt['status']=='COMPLETE_ONCE_TYPED_UNION'
assert sha(P/'selected_facts.parquet')==receipt['selected_parquet']['sha256']
selected=pq.read_table(P/'selected_facts.parquet');counters=receipt['counters'];refs={int(x['parquet_physical_ordinal']):x for x in json.loads((P/'source_refs.json').read_text())}
log(status='RESUME_COMPUTE_CACHE_ONLY',pid=os.getpid(),source_body_reads_this_process=0,selected_rows=len(selected))

frame=selected.to_pandas()
for col in ['date','reportperiod','lastupdated']:frame[col]=frame[col].map(lambda x:pd.Timestamp(x).date().isoformat()if pd.notna(x)else'')
frame['assets']=frame.assets.map(lambda x:str(x)if x is not None else'')
metadata=BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/derived'
master=pd.read_csv(metadata/'security_master_native.csv',dtype=str,keep_default_na=False)
sessions=pd.read_csv(BOARD/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz').rename(columns={'close':'close_at'})
notices=pd.read_csv(metadata/'financial_nonreliance_notices.csv',dtype=str,keep_default_na=False);overlay=json.loads((metadata/'KHC_Assets_original_correction_overlay.json').read_text());index=pd.read_csv(STAGE/'D_财报持仓/financial_ticker_coverage.csv',dtype=str,keep_default_na=False)
cache=NativeCache(frame,master,sessions,notices,overlay,index,refs)
outputs=[];evidences=[];requests=[]
for native in ids_text:
 meta=master.loc[master.security_id.eq(native)];assert len(meta)==1;currency=meta.currency.iloc[0];ticker=meta.ticker.iloc[0]
 for sid in [A.K.OSAP_ID,A.K.JKP_ID]:
  dims=['ARY']if sid==A.K.OSAP_ID else['ARY','ARQ'];local=frame.loc[frame.ticker.eq(ticker)&frame.dimension.isin(dims)]
  catalog={dim:sorted(set(local.loc[local.dimension.eq(dim),'reportperiod']))for dim in dims};clocks={}
  for periods in catalog.values():
   for end in periods:
    month=A.report_month(end)+(6 if sid==A.K.OSAP_ID else 4);y,mo=month//12,month%12+1;anchor=date(y,mo,1 if sid==A.K.OSAP_ID else calendar.monthrange(y,mo)[1]);clocks[A.label(month)]=cache.model_clock(anchor.isoformat())
  p={'mode':'REAL_BOUNDED_TYPED_CACHE','reportperiod_catalog':catalog,'expected_currency':currency,'model_clocks':clocks,'model_clock_id':'SOURCE_CALENDAR_MODEL_ANCHOR_STRICT_NEXT_XNAS_SESSION_CLOSE_PROJECT_V2','author_clock_policy':'MAX_DECLARED_MODEL_AND_NATIVE','native_vintage_policy':'CURRENT_DECISION_ASOF_BOTH_ENDPOINTS','helper_mode':'NATIVE_ASSETS_DIRECT_ONLY_NO_FX','universe':'HISTORICAL_NASDAQ_COMMON_FIXED_FIRST3_202012'}
  b=json.loads((D/'interface_binding.json').read_text());role=A.C.RoleBinding('at'if sid==A.K.OSAP_ID else'AT',A.FIELDS,spec['source_snapshot_id'],b['asset_unit_contract']['sha256'],'approved_assumed_clock','D5_FINANCIAL_NEXT_SESSION_CLOSE_1_1')
  req=A.C.CalculationRequest(sid,A.SOURCES[sid],A.PROJECTS[sid],'native_assets_monthgrid',A.VERSION,json.dumps(p,sort_keys=True),'a'*64,identity['registry_sha256'],identity['registry_version'],approval['path'],approval['sha256'],(role,),'financial_reports','monthly','YYYYMM','202012',clock,A.C.Window(12,'calendar_months',0,2 if sid==A.K.OSAP_ID else 13,'NO_IMPUTATION_EXACT_LAG_MONTH'),(native,),('asset_growth',),'b'*64,1,(128*1024**2,256*1024))
  from dataclasses import replace,asdict
  req=replace(req,input_manifest_hash=A.artificial_manifest_hash(cache,req),cohort_manifest_hash=sha(RUN/'阶段6计算正确性验收/B_RSI首批真实输入预检_v1/real_input_contract_candidate.json'))
  calc=A.FinancialAdapter(cache);row=list(calc.calculate(req,reader=actual))[0];ev=calc.evidence[row.evidence_ref.split(':',1)[1]]
  outputs.append(asdict(row));requests.append(asdict(req));evidences.append(ev);log(status='RAW_CALCULATED_NO_EFFECT',source_id=sid,security_id=native,value=str(row.raw_value),value_status=row.value_status)
write('requests.json',requests);write('raw_values.json',outputs);write('calculation_evidence.json',evidences)
write('progress.json',{'status':'RAW_VALUES_COMPLETE_PENDING_INDEPENDENT_ORACLE','pid':os.getpid(),**counters,'raw_rows':len(outputs),'scores_labels_IC':0})
log(status='RAW_VALUES_COMPLETE_PENDING_INDEPENDENT_ORACLE',rows=len(outputs))

peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
peak=peak if sys.platform=="darwin"else peak*1024
assert peak<=auth["worker_rss_cap"],"cache compute RSS cap"
write("cache_compute_runtime.json",{"status":"PASS_CACHE_ONLY_RESOURCE_CAP","pid":os.getpid(),"peak_RSS_bytes":peak,"Arrow_CPU_threads":pa.cpu_count(),"Arrow_IO_threads":pa.io_thread_count(),"source_body_reads":0,"selected_cache_rows":len(selected)})

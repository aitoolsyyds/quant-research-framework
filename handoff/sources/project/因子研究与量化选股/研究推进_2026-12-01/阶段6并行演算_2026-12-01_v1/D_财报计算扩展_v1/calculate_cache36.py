"""One new source horizon36; source bytes reused only from accepted60row cache."""
import sys,json,hashlib,resource,calendar
from pathlib import Path
from datetime import date,datetime,timezone
from decimal import Decimal,localcontext
from fractions import Fraction
sys.dont_write_bytecode=True
import pandas as pd
import pyarrow as pa,pyarrow.parquet as pq
pa.set_cpu_count(2);pa.set_io_thread_count(2)
P=Path(__file__).resolve().parent;RUN=P.parents[1];BOARD=RUN.parent;PRIOR=P.parent/'D_财报真实适配_v2/real_run_v1'
sys.path.insert(0,str(PRIOR));from native_cache import NativeCache
sys.path.insert(0,str(RUN/'阶段6计算正确性验收/C_计算接口复用审查_v1'));from interface_sketch import FeatureRow
sys.path.insert(0,str(RUN/'阶段5顺序数据验收/A_阶段5统一入口收尾_v1'));from reader import Stage5Reader
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def write(n,x):(P/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def log(**x):print(json.dumps({'at_utc':datetime.now(timezone.utc).isoformat(),**x},ensure_ascii=False),flush=True)
contract=json.loads((P/'next_cache_contract.json').read_text());assert sha(P/'next_cache_contract.json')=='fce9d5e7f5801baa68ba6202c5f344636c6434b9c1ac487bc20c004121872ebf'
for k in ['data_cache','cache_source_refs','prior_acceptance']:
 b=contract[k];assert sha(b['path'])==b['sha256']and Path(b['path']).stat().st_size==b['bytes']
if(P/'next_raw_values.json').exists():raise FileExistsError('newsource runmustnotbereplayed')
def growth(a,b,n):
 if n<=36:return None,'count_not_above36'
 if b is None:return None,'missing_lag36'
 if b<=0:return None,'nonpositive_lag36'
 if a is None:return None,'missing_current'
 return a/b-1,'value'
# Independent manual constants, before consuming actual cache values.
fixtures=[(Fraction(120),Fraction(100),36,None),(Fraction(120),Fraction(100),37,Fraction(1,5)),(Fraction(0),Fraction(100),37,Fraction(-1)),(Fraction(-20),Fraction(100),37,Fraction(-6,5)),(None,Fraction(100),37,None),(Fraction(120),Fraction(0),37,None),(Fraction(120),Fraction(-10),37,None)]
assert all(growth(a,b,n)[0]==expected for a,b,n,expected in fixtures)
write('horizon36_manual_checks.json',{'status':'PASS','checks':len(fixtures),'cases':[{'a':str(a),'b':str(b),'count':n,'expected':str(expected),'actual':str(growth(a,b,n)[0])}for a,b,n,expected in fixtures],'actual_source_rows_read':0})
actual=Stage5Reader();identity=actual.guard_identity();approve=json.loads((RUN/'阶段5顺序数据验收/A_阶段5统一入口收尾_v1/guard_binding.json').read_text());approval_path=BOARD/'中控/新中控接手_2026-12-01/阶段5总体中控验收_v1.json';fields=contract['fields']
guard=actual.read_for_use(contract['source_id'],'AT',purpose='stage6_numeric_validation',**identity,binding={'fields':fields},stage5_approval={'path':str(approval_path),'sha256':sha(approval_path)});assert guard.allowed
log(status='START_NEW_SOURCE_CACHE_ONLY',source_id=contract['source_id'],pid=__import__('os').getpid(),guard=guard.code,original_source_reads=0)
table=pq.read_table(contract['data_cache']['path']);assert len(table)==60
frame=table.to_pandas()
for f in ['date','reportperiod','lastupdated']:frame[f]=frame[f].map(lambda x:pd.Timestamp(x).date().isoformat()if pd.notna(x)else'')
frame['assets']=frame.assets.map(lambda x:str(x)if x is not None else'')
meta=BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/derived';master=pd.read_csv(meta/'security_master_native.csv',dtype=str,keep_default_na=False);sessions=pd.read_csv(BOARD/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz').rename(columns={'close':'close_at'});notices=pd.read_csv(meta/'financial_nonreliance_notices.csv',dtype=str,keep_default_na=False);overlay=json.loads((meta/'KHC_Assets_original_correction_overlay.json').read_text());index=pd.read_csv(RUN/'阶段5顺序数据验收/D_财报持仓/financial_ticker_coverage.csv',dtype=str,keep_default_na=False);refs={int(x['parquet_physical_ordinal']):x for x in json.loads(Path(contract['cache_source_refs']['path']).read_text())}
cache=NativeCache(frame,master,sessions,notices,overlay,index,refs)
def month(day):d=date.fromisoformat(day);return d.year*12+d.month-1
clock=datetime.fromisoformat(contract['decision_at']);target=month('2020-12-01');outputs=[];evidence=[]
for native in contract['fixed_ids']:
 security='SHARADAR:'+str(native);m=master.loc[master.security_id.eq(security)];assert len(m)==1;ticker=m.ticker.iloc[0];currency=m.currency.iloc[0];local=frame.loc[frame.ticker.eq(ticker)];catalog={dim:sorted(set(local.loc[local.dimension.eq(dim),'reportperiod']))for dim in ['ARY','ARQ']}
 queries=[{'request_id':dim+':'+end,'security_id':security,'dimension':dim,'decision_at':clock.isoformat(),'fields':['assets'],'history_count':1,'expected_reportperiod':end,'expected_currency':currency}for dim,periods in catalog.items()for end in periods]
 response=cache.read(queries);responses={r['request_id']:r for r in response['results']};branches={};used=[];models=[]
 for dim,periods in catalog.items():
  candidates=[end for end in periods if month(end)+4<=target<=month(end)+18]
  if not candidates:branches[dim]={'value':None,'datadate':None,'reason':'no_active_model_period'};continue
  end=max(candidates);rm=month(end);current=responses[dim+':'+end]['records'];cur=current[0]if len(current)==1 else None;count=rm-min(month(t)for t in periods)+1
  lagend=next((t for t in periods if month(t)==rm-36),None);lagrows=responses[dim+':'+lagend]['records']if lagend else[];lag=lagrows[0]if len(lagrows)==1 else None
  for r in [cur,lag]:
   if r:used.append(r)
  at=month(end)+4;y,mo=divmod(at,12);anchor=date(y,mo+1,calendar.monthrange(y,mo+1)[1]);models.append(datetime.fromisoformat(cache.model_clock(anchor.isoformat())))
  a=Fraction(Decimal(cur['value']))if cur and cur['status']=='valid_native_fact'else None;b=Fraction(Decimal(lag['value']))if lag and lag['status']=='valid_native_fact'else None;value,reason=growth(a,b,count)
  branches[dim]={'value':value,'datadate':end,'count':count,'current_report':end,'lag_report':lagend,'current_source':cur,'lag_source':lag,'reason':reason}
 a,q=branches['ARY'],branches['ARQ'];av,qv=a['value'],q['value'];takeq=av is None or(qv is not None and q['datadate']is not None and a['datadate']is not None and q['datadate']>a['datadate']);value=qv if takeq else av
 native_clocks=[datetime.fromisoformat(r['available_at'])for r in used if r.get('available_at')];latest=max(native_clocks)if native_clocks else None;effective=max(native_clocks+models)if native_clocks or models else None
 if effective and effective>clock:value=None;reason='model_or_native_not_available'
 else:reason='direct_horizon36_value'if value is not None else'no_valid_exact36_calendar_endpoint'
 with localcontext()as c:c.prec=60;display=Decimal(value.numerator)/Decimal(value.denominator)if value is not None else None
 input_hash=hashlib.sha256(json.dumps({'contract_sha':sha(P/'next_cache_contract.json'),'cache_sha':contract['data_cache']['sha256'],'source_id':contract['source_id'],'native':security},sort_keys=True).encode()).hexdigest()
 ev={'security_id':security,'source_id':contract['source_id'],'ticker':ticker,'currency_snapshot':currency,'branches':branches,'selected_branch':'ARQ'if takeq else'ARY','selected_facts':used,'effective_available_at':effective.isoformat()if effective else None,'source_original_equivalence':False};evhash=hashlib.sha256(json.dumps(ev,sort_keys=True,default=str).encode()).hexdigest();evidence.append(ev)
 out=FeatureRow(contract['source_id'],contract['project_definition_version'],contract['source_version'],'D.cache-only-growth36.1','NATIVE_PROJECT_VARIANT',sha(P/'next_cache_contract.json'),input_hash,'asset_growth36',security,'202012','YYYYMM',clock.isoformat(),latest.isoformat()if latest else None,'MAX_EXPLICIT_SOURCE_MODEL_DATE_NEXTSESSION_AND_NATIVE_AR','SOURCE_CALENDAR_MODEL_ANCHOR_STRICT_NEXT_XNAS_SESSION_CLOSE_PROJECT_V2',display,'decimal','dimensionless/nativecurrency-snapshot-qualified;noFX','VALID_PROJECT_DIRECT_VALUE'if display is not None else'MISSING_OR_UNSUPPORTED_DIRECT_BRANCH',(reason,'AT_X_FALLBACK_FX_ORIGINAL_PREPARATION_NOT_PROVED'),'growth36:'+evhash,None)
 from dataclasses import asdict
 outputs.append(asdict(out));log(status='NEW_SOURCE_RAW_ROW',native=security,value=str(display),value_status=out.value_status)
peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;peak=peak if sys.platform=='darwin'else peak*1024;assert peak<=contract['resource_budget']['maximum_RSS_bytes'];assert len(outputs)==3
write('next_raw_values.json',outputs);write('next_calculation_evidence.json',evidence);write('cache_run_receipt.json',{'status':'COMPLETE_CACHE_ONLY_THREE_NEW_SOURCE_ROWS','guard':{'source_id':contract['source_id'],'role':'AT','code':guard.code,'identity':identity},'contract_sha256':sha(P/'next_cache_contract.json'),'cache_rows':60,'original_source_body_reads':0,'new_field_reads':0,'output_rows':3,'finite_rows':sum(r['raw_value']is not None for r in outputs),'null_rows':sum(r['raw_value']is None for r in outputs),'peak_RSS_bytes':peak,'Arrow_CPU_threads':pa.cpu_count(),'Arrow_IO_threads':pa.io_thread_count(),'no_factor_effects_or_labels':True})
log(status='COMPLETE_CACHE_ONLY_WAIT_INDEPENDENT',rows=3,peak_RSS_bytes=peak)

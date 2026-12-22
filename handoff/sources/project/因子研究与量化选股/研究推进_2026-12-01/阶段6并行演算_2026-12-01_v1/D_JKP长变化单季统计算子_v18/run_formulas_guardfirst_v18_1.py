"""28 JKP native balance project variants on accepted cached rows only."""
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
from operators import calculate,InputIssue
from stat_context import PurposeContext,merge,strict_four_quarters
P=Path(__file__).resolve().parent;RUN=P.parents[1];BOARD=RUN.parent;C=json.loads((P/'batch_contract.json').read_text());sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def write(n,x):(P/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def log(**x):print(json.dumps({'at_utc':datetime.now(timezone.utc).isoformat(),**x},ensure_ascii=False),flush=True)
def month(d):d=date.fromisoformat(str(d));return d.year*12+d.month-1
def model_day(m):y,mo=divmod(m,12);return date(y,mo+1,calendar.monthrange(y,mo+1)[1]).isoformat()
def exact(value):return str(value)if isinstance(value,Fraction)else None
def text(value):
 if value is None:return None
 if isinstance(value,Decimal):
  with localcontext()as ctx:ctx.prec=60;return str(+value)
 with localcontext()as ctx:ctx.prec=60;return str(Decimal(value.numerator)/Decimal(value.denominator))
sys.path.insert(0,str(RUN/'阶段5顺序数据验收/A_阶段5统一入口收尾_v1'));from reader import Stage5Reader
if '--guard-fixture-bad-field' in sys.argv:
 if '--guard-only' not in sys.argv:raise ValueError('artificialguardfixtureonlyallowedwithguard-only')
 C['sources'][0]['role_bindings'][0]['actual_fields']=['fundamentals.__ARTIFICIAL_UNBOUND_FIELD__']
reader=Stage5Reader();identity=reader.guard_identity();approval=BOARD/'中控/新中控接手_2026-12-01/阶段5总体中控验收_v1.json';approval_pin={'path':str(approval),'sha256':sha(approval)};guards=[]
for s in C['sources']:
 for role in s['role_bindings']:
  if role['actual_fields']:
   decision=reader.read_for_use(s['source_id'],role['input'],purpose='stage6_numeric_validation',**identity,binding={'fields':role['actual_fields']},stage5_approval=approval_pin)
   if not decision.allowed:raise PermissionError('ACTUAL_STAGE5_GUARD_DENIED:'+str(decision.code))
   guards.append({'source_id':s['source_id'],'role':role['input'],'fields':role['actual_fields'],'code':decision.code})
guard_evidence={'status':'PASS_REAL_REGISTERED_ROLES_BEFORE_BODY_READ','identity':identity,'decisions':guards,'not_original_helper_equivalence':True}
if '--guard-only' in sys.argv:
 print(json.dumps(guard_evidence,ensure_ascii=False),flush=True);raise SystemExit(0)
if(P/'raw_values.json').exists():raise FileExistsError('no silent rerun')
write('actual_guard_first_evidence_v18_1.json',guard_evidence)
for pin in json.loads((P/'runtime_bindings.json').read_text())['files']:assert sha(pin['path'])==pin['sha256']
for key in['input_cache','source_refs','quality_cache','quality_acceptance','quality_manifest','operator','public_source']:assert sha(C[key]['path'])==C[key]['sha256']
assert json.loads((P/'manual_checks.json').read_text())['status']=='PASS'
cache=pq.read_table(C['input_cache']['path']).to_pandas();source_count=len(cache);cache=cache.loc[cache.dimension.isin(['ARY','ARQ'])].copy();assert len(cache)==60
quality={r['parquet_physical_ordinal']:r for r in pq.read_table(C['quality_cache']['path']).to_pylist()};refs={int(r['parquet_physical_ordinal']):r for r in json.loads(Path(C['source_refs']['path']).read_text())};fields=sorted({f for s in C['sources']for f in s['numeric_fields']});assert fields==C['numeric_union']
for field in ['date','reportperiod','lastupdated']:cache[field]=cache[field].map(lambda v:pd.Timestamp(v).date().isoformat()if pd.notna(v)else'')
for field in fields:cache[field]=cache[field].map(lambda v:str(v)if v is not None and pd.notna(v)else'')
prior=P.parent/'D_财报真实适配_v2/real_run_v1';sys.path.insert(0,str(prior));from native_cache import NativeCache
sys.path.insert(0,str(RUN/'阶段5顺序数据验收/A_阶段5统一入口收尾_v1'));from reader import Stage5Reader
sys.path.insert(0,str(RUN/'阶段6计算正确性验收/C_计算接口复用审查_v1'));from interface_sketch import FeatureRow
meta=BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/derived';master=pd.read_csv(meta/'security_master_native.csv',dtype=str,keep_default_na=False);sessions=pd.read_csv(BOARD/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz').rename(columns={'close':'close_at'});notices=pd.read_csv(meta/'financial_nonreliance_notices.csv',dtype=str,keep_default_na=False);overlay=json.loads((meta/'KHC_Assets_original_correction_overlay.json').read_text());index=pd.read_csv(RUN/'阶段5顺序数据验收/D_财报持仓/financial_ticker_coverage.csv',dtype=str,keep_default_na=False)
native=NativeCache(cache,master,sessions,notices,overlay,index,refs);clock=datetime.fromisoformat(C['decision_at']);target=month('2020-12-01');by_security={};native_facts=[];quality_pairs=[];flow_audits=[]
for identifier in C['fixed_native_ids']:
 security='SHARADAR:'+str(identifier);m=master.loc[master.security_id.eq(security)];assert len(m)==1;currency=m.currency.iloc[0];ticker=m.ticker.iloc[0];local=cache.loc[cache.ticker.eq(ticker)];request=[{'request_id':dim+':'+end,'security_id':security,'dimension':dim,'decision_at':clock.isoformat(),'fields':fields,'history_count':1,'expected_reportperiod':end,'expected_currency':currency}for dim,end in sorted(set(zip(local.dimension,local.reportperiod)))];response=native.read(request);branches={}
 for dim in['ARY','ARQ']:
  catalog=sorted(set(local.loc[local.dimension.eq(dim),'reportperiod']));records={};periods={}
  for end in catalog:
   mm=month(end);assert mm not in periods;periods[mm]=end;result=next(r for r in response['results']if r['request_id']==dim+':'+end);leaves={}
   for field in fields:
    rec=next((r for r in result['records']if r['field']==field),None)
    if rec is None:leaves[field]={'value':None,'state':'CACHE_NATIVE_FACT_NOT_AVAILABLE','refs':()};continue
    ordinal=rec['source_ref']['parquet_physical_ordinal'];q=quality[ordinal];code,domain=q[field],q['domain__'+field]
    for control in ['ticker','dimension','date','reportperiod','fiscalperiod']:assert q[control]==0 and q['domain__'+control]==0
    quality_pairs.append({'ordinal':ordinal,'field':field,'enum':code,'domain_bits':domain,'dimension':dim,'native_status':rec['status']})
    if code>=4:state='REJECTED_FIELD_QUALITY_'+str(code)
    elif domain:state='REJECTED_FIELD_DOMAIN_'+str(domain)
    elif rec['status']=='missing_source'and code in(1,2,3):state='SOURCE_MISSING'
    elif rec['status']!='valid_native_fact':state='REJECTED_NATIVE_'+rec['status']
    else:state='VALID'
    ref={'security_id':security,'currency_snapshot':currency,'dimension':dim,'reportperiod':end,'filing_date':rec['filing_date'],'native_assumed_available_at':rec['available_at'],'quality_enum':code,'domain_bits':domain,'native_status':rec['status'],'qualifiers':rec['qualifiers'],'source_ref':rec['source_ref'],'native_unit':rec['unit'],'entity_scope':rec['entity_scope']};native_facts.append(ref);leaves[field]={'value':Fraction(Decimal(rec['value']))if state=='VALID'else None,'state':state,'refs':(ref,)}
   records[mm]=leaves
  
  raw_records=records
  if dim=='ARQ':
   labels={mm:local.loc[local.dimension.eq(dim)&local.reportperiod.eq(end),'fiscalperiod'].iloc[0]for mm,end in periods.items()};records,flow_audit=strict_four_quarters(records,labels);flow_audits.extend(dict(a,security_id=security)for a in flow_audit)
  branches[dim]={'periods':periods,'records':records,'raw_records':raw_records}
 by_security[security]=branches
write('four_quarter_evidence.json',flow_audits)
write('field_purpose_evidence.json',{'status':'PER_FIELD_ENUM_DOMAIN_NATIVE_STATUS_CHECKED','quality_pairs':quality_pairs,'native_facts':native_facts,'rows_from_accepted_cache':source_count,'ARY_ARQ_rows_consumed':len(cache),'ART_rows_consumed':0,'field_count':len(fields),'no_blanket_rowmask_drop':True})
outputs=[];evidence=[];branch_values=[]
log(status='START_REAL_PROJECT4',PID=os.getpid(),merged_keys=12,branch_keys=24,source_fact_reads=0,source_quality_reads=0)
for source in C['sources']:
 for identifier in C['fixed_native_ids']:
  security='SHARADAR:'+str(identifier);branch={};all_used=[];model_at=[]
  for dim in['ARY','ARQ']:
   b=by_security[security][dim];active=[mm for mm in b['periods']if mm+4<=target<=mm+18];value=None;used=[];branches=[];report=None;reason=None;state='VALID_PROJECT_DIRECT_BRANCH';count=None;at=None
   if not active:state='MISSING_CACHE_DEPENDENCY';reason='NO_ACTIVE_CACHED_REPORT_FOR_AUTHOR_4_18_WINDOW'
   else:
    mm=max(active);report=b['periods'][mm];count=mm-min(b['periods'])+1;at=native.model_clock(model_day(mm+4));model_at.append(datetime.fromisoformat(at));ctx=PurposeContext(b['raw_records']if source['single_quarter']else b['records'],mm,dim)
    try:value=calculate(source['name'],ctx,count)
    except InputIssue as exc:
     reason=exc.code;state='HELD_HELPER_BRANCH'if reason.startswith('HELD_')else'REJECTED_INPUT'if reason.startswith('REJECTED_')else'MISSING_CACHE_DEPENDENCY'if reason.startswith(('CACHE_','UNBOUND_'))else'SOURCE_DEFINED_NULL'
    used=ctx.used;branches=ctx.branches
   branch[dim]={'dimension':dim,'value':value,'reportperiod':report,'state':state,'reason':reason,'calendar_count':count,'model_available_at':at,'input_cells':used,'helper_branches':branches,'window_statistics':ctx.statistics if active else{},'logical_join_nulls':ctx.logical_nulls if active else[]}
   all_used.extend(used);branch_values.append({'source_id':source['source_id'],'security_id':security,'dimension':dim,'period_id':C['period'],'value':text(value),'exact_rational':exact(value),'decimal_value_fullprecision':str(value)if isinstance(value,Decimal)else None,'reportperiod':report,'state':state,'reason':reason,'calendar_count':count,'model_available_at':at})
  chosen,merge_reason=merge(branch['ARY'],branch['ARQ']);value=chosen['value'];state='VALID_PROJECT_VARIANT'if value is not None else chosen['state'];reasons=[merge_reason]+[dim+':'+str(branch[dim]['reason'])for dim in['ARY','ARQ']if branch[dim]['reason']];all_used=list({json.dumps(r,sort_keys=True,default=str):r for r in all_used}.values());native_times=[datetime.fromisoformat(r['native_assumed_available_at'])for r in all_used if r.get('native_assumed_available_at')];effective=max(native_times+model_at)if native_times or model_at else None
  if value is not None and effective and effective>clock:value=None;state='REJECTED_FUTURE_INPUT';reasons.append('COMBINED_INPUT_MODEL_AFTER_DECISION')
  ev={'source_id':source['source_id'],'security_id':security,'branches':branch,'merged_dimension':chosen['dimension'],'merge_reason':merge_reason,'input_cells':all_used,'effective_available_at':effective.isoformat()if effective else None,'exact_rational':exact(value),'decimal_value_fullprecision':str(value)if isinstance(value,Decimal)else None,'author_equivalence':False};evhash=hashlib.sha256(json.dumps(ev,sort_keys=True,default=str).encode()).hexdigest();evidence.append(ev)
  row=FeatureRow(source['source_id'],source['project_definition_version'],source['source_version'],C['version'],'NATIVE_PROJECT_VARIANT',sha(P/'batch_contract.json'),C['input_cache']['sha256'],source['name'],security,C['period'],'YYYYMM',clock.isoformat(),effective.isoformat()if effective else None,'MAX_BOTH_BRANCH_NATIVE_AND_AUTHOR_MODEL_ASSUMED','JKP_SOURCE_4_18_MONTH_MODEL_END_ANCHOR_STRICT_NEXT_XNAS_CLOSE_PROJECT_V18',Decimal(text(value))if value is not None else None,'decimal','dimensionless nativeissuer USDsnapshot; noFX; income flows strict4Q and report balances',state,tuple(reasons),'jkp-longquarter4:'+evhash,None);outputs.append(asdict(row));log(status='MERGED_KEY_COMPLETE',source_id=source['source_id'],security_id=security,value_status=state)
assert len(outputs)==12 and len(branch_values)==24 and len({(r['source_id'],r['security_id'],r['period_id'])for r in outputs})==12
write('raw_values.json',outputs);write('branch_values.json',branch_values);write('calculation_evidence.json',evidence)
peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;peak=peak if sys.platform=='darwin'else peak*1024;assert peak<=C['resources']['RSS_bytes'];write('run_receipt.json',{'status':'COMPLETE_4_PROJECT_FORMULAS_WAIT_ORACLE','PID':os.getpid(),'source_IDs':len(C['sources']),'merged_rows':12,'branch_rows':24,'status_counts':dict(pd.Series([r['value_status']for r in outputs]).value_counts()),'peak_RSS_bytes':peak,'Arrow_threads':2,'source_fact_reads':0,'source_quality_reads':0,'ART_rows_consumed':0,'no_effects_or_scores':True});log(status='COMPLETE_4_PROJECT_FORMULAS',peak_RSS_bytes=peak)

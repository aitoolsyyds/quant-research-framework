"""One controlled202012 correctness run. No originalsource, labels, scoring or effects."""
import os
for _k in ['OPENBLAS_NUM_THREADS','OMP_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS']:os.environ[_k]='2'
import argparse,bisect,collections,gc,hashlib,importlib.util,json,resource,sys,time
from dataclasses import asdict
from datetime import datetime,timezone
from decimal import Decimal as D,ROUND_HALF_EVEN,getcontext
from pathlib import Path
sys.dont_write_bytecode=True
import pandas as pd,numpy as np,pyarrow as pa,pyarrow.parquet as pq
from threadpoolctl import threadpool_limits,threadpool_info
pa.set_cpu_count(2);pa.set_io_thread_count(2)
from gate import require
from prepared_index import PreparedIndex,active_input
from predictors import numerical_context,wide,carrier,month,period,date_end,rank_cohort,weighted_rank,rd_cohort,refs,carried_notice_reason
P=Path(__file__).resolve().parent;BASE=P.parent;RUN=BASE.parent;BOARD=RUN.parent;C=json.loads((P/'run_contract.json').read_text());start=time.monotonic();CURRENT=None;READS={};CACHE_BYTES=0;PEAK=0
parser=argparse.ArgumentParser();parser.add_argument('--run-id',required=True);parser.add_argument('--guard-only',action='store_true');args=parser.parse_args()
# NO payload hash/decode before ALL actualqualifications/receipts/scope.
G=require(C);numerical_context();assert getcontext().prec==80 and getcontext().rounding==ROUND_HALF_EVEN
if args.run_id!=C['run_id']:raise ValueError('wrong runID')
if args.guard_only:print(json.dumps(G,ensure_ascii=False));raise SystemExit(0)
for x in json.loads((P/'code_manifest.json').read_text())['files']:assert hashlib.sha256(Path(x['path']).read_bytes()).hexdigest()==x['sha256']
OUT=P/'runs'/args.run_id
if OUT.exists():raise FileExistsError('preserve exactrun; no silentreplay')
OUT.mkdir(parents=True);(OUT/'cohorts').mkdir()
def write(n,x):
 f=OUT/n;t=f.with_suffix(f.suffix+'.tmp');t.write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n');t.replace(f)
def log(**x):print(json.dumps({'at_utc':datetime.now(timezone.utc).isoformat(),**x},ensure_ascii=False),flush=True)
def enforce():
 global PEAK
 rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;rss=rss if sys.platform=='darwin'else rss*1024;PEAK=max(PEAK,rss)
 assert rss<=C['budgets']['RSS_bytes'],'RSSbudget'
 assert time.monotonic()-start<=C['budgets']['total_seconds'],'runtimebudget'
 assert sum(f.stat().st_size for f in OUT.rglob('*')if f.is_file())<=C['budgets']['output_bytes'],'outputbudget'
write('preflight.json',G);write('started.json',{'PID':os.getpid(),'command':sys.argv,'Decimal_precision':getcontext().prec,'rounding':str(getcontext().rounding),'threadpools':threadpool_info(),'original_source_reads':0});log(status='ACTUAL_GATE_PASS_BEFORE_FIRST_PAYLOAD',PID=os.getpid(),run_id=args.run_id)
manifest=json.loads(Path(C['input_manifest']['path']).read_text());allow={str(Path(x['path']).resolve()):x for x in manifest['files']};V22=BASE/'D_收入研发共享输入_v22';original=pq.read_table

def verified_read(path,*a,**kw):
 global CACHE_BYTES
 path=Path(path).resolve();key=str(path)
 if not path.is_relative_to(V22)or key not in allow or path.suffix!='.parquet':raise ValueError('notaccepted localinputpayload')
 if key in READS:raise RuntimeError('input filewouldreopen: '+key)
 data=path.read_bytes();CACHE_BYTES+=len(data);assert CACHE_BYTES<=C['budgets']['cache_payload_read_bytes'];x=allow[key];assert len(data)==x['bytes']and hashlib.sha256(data).hexdigest()==x['sha256']
 READS[key]={'bytes':len(data),'sha256':x['sha256'],'diskopens':1};return original(pa.BufferReader(data),*a,**kw)
try:
 with threadpool_limits(limits=2):
  assert all(x['num_threads']<=2 for x in threadpool_info())and pa.cpu_count()==2 and pa.io_thread_count()==2
  write('runtime_threads.json',{'threadpools':threadpool_info(),'Arrow_cpu':pa.cpu_count(),'Arrow_io':pa.io_thread_count()})
  from unittest.mock import patch
  raw=collections.defaultdict(list);quality={};unresolved=[];prepare_start=time.monotonic()
  with patch.object(pq,'read_table',verified_read):
   for packet in active_input.iter_input_parts():
    q={r['parquet_physical_ordinal']:r for r in packet['quality'].to_pylist()}
    for r in packet['facts'].to_pylist():
     o=r['parquet_physical_ordinal'];quality[o]=q[o]
     if r['identity_resolution']!='DIRECT_UNIQUE_NATIVE_TICKER':unresolved.append({'ordinal':o,'ticker':r['ticker'],'reason':r['identity_resolution']});continue
     raw[r['resolved_security_id']].append(r)
    enforce()
   qualification=pq.read_table(V22/'qualification_reference.parquet',columns=['score_month','security_id','eligible','eligibility_unknown','venue_has_paired_history_events','eligibility_reason','eligibility_asof_utc'])
  pools={int(m):set()for m in C['qualification_months']};poolcounts={m:collections.Counter()for m in pools}
  for batch in qualification.to_batches(max_chunksize=4096):
   for r in batch.to_pylist():
    m=r['score_month'];poolcounts[m]['referencekeys']+=1;poolcounts[m]['unknown']+=bool(r['eligibility_unknown']);poolcounts[m]['eligible']+=bool(r['eligible']);poolcounts[m]['paired_eligible']+=bool(r['eligible']and r['venue_has_paired_history_events'])
    if r['eligible']:pools[m].add(r['security_id'])
  del qualification;gc.collect();assert len(READS)==356 and CACHE_BYTES==19739947
  meta=BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/derived';master=pd.read_csv(meta/'security_master_native.csv',dtype=str,keep_default_na=False,usecols=['ticker','security_id','currency']);sessions=pd.read_csv(BOARD/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz',usecols=['session_date','close']).rename(columns={'close':'close_at'});notices=pd.read_csv(meta/'financial_nonreliance_notices.csv',dtype=str,keep_default_na=False);cards={x['source_field']:x for x in G['units']}
  def progress(n,rows):enforce();log(status='PREPARING_COMPACT_NATIVE_INDEX',entities=n,rows=rows,RSS=PEAK)
  index=PreparedIndex(raw,quality,master,sessions,notices,cards,C['decision_at'],progress);nraw=sum(map(len,raw.values()));raw.clear();gc.collect();assert nraw==50820 and len(unresolved)==52
  assert time.monotonic()-prepare_start<=C['budgets']['prepare_seconds'];write('input_preparation.json',{'payload_reads':READS,'payload_bytes':CACHE_BYTES,'input_entities':len(index.data),'raw_rows':nraw,'unresolved':unresolved,'field_quality_slots':len(quality)*3,'pool_counts':poolcounts,'one_input_preparation':True,'original_source_reads':0,'RSS_bytes':PEAK,'prepare_seconds':time.monotonic()-prepare_start});log(status='SHARED_INPUT_PREPARED',entities=len(index.data),rows=nraw,bytes=CACHE_BYTES,RSS=PEAK)
  days=sessions.session_date.astype(str).tolist();closes=pd.to_datetime(sessions.close_at,utc=True).tolist()
  def clock(m):i=bisect.bisect_right(days,date_end(m));return closes[i].isoformat()
  def histories(m):
   at=clock(m);out={}
   for sid in index.data:
    records=index.select(sid,at);rows=wide(records);keep=[]
    for r in rows:
     try:ready=month(r['reportperiod'])+6<=m
     except (ValueError,TypeError):ready=True # preservedunknownkey causeslocalheld, neverglobalcrash oroldfallback
     if ready:keep.append(r)
    out[sid]=keep
   return out
  def snapshot(m):return {sid:carrier(rows,m)for sid,rows in histories(m).items()}
  # Onlytwo adjacent endpointmaps retained forMeanRank, not18fullpanels.
  rankmonths=[int(x)for x in C['rank_months']];ascending=sorted(rankmonths);earliest=month(str(ascending[0])[:4]+'-'+str(ascending[0])[4:]+'-01')-12
  previous=snapshot(earliest);rankparts={};cohort_refs={}
  for label in ascending:
   CURRENT='MeanRank:'+str(label);t0=time.monotonic();m=month(str(label)[:4]+'-'+str(label)[4:]+'-01');now=snapshot(m);part=rank_cohort(now,previous,pools[label]);rankparts[str(label)]=part;path='cohorts/MeanRank_'+str(label)+'.json';write(path,{'period_id':str(label),'clock':clock(m),'complete_pool':sorted(pools[label],key=lambda s:int(s.split(':')[1])),'counts':dict(collections.Counter(r['state']for r in part.values())),'rows':list(part.values())});previous=now;gc.collect();enforce();assert time.monotonic()-t0<=C['budgets']['per_cohort_seconds'];log(status='COMMITTED_COHORT',cohort=CURRENT,rows=len(part),RSS=PEAK);write('checkpoint.json',{'last_committed':CURRENT,'no_automatic_replay':True})
  previous.clear();gc.collect();RDparts={};RDambiguous={}
  for label in C['RD_months']:
   CURRENT='RD:'+label;t0=time.monotonic();m=month(label[:4]+'-'+label[4:]+'-01');hist=histories(m);cases=rd_cohort(hist,pools[int(label)],m)
   for r in cases:
    if r['reportperiod']is None:RDambiguous[r['security_id'],label]=r
    else:RDparts[r['security_id'],r['reportperiod'],label]=r
   write('cohorts/RD_'+label+'.json',{'period_id':label,'clock':clock(m),'complete_pool':sorted(pools[int(label)],key=lambda s:int(s.split(':')[1])),'input_annual_rows':len(cases),'counts':dict(collections.Counter(r['state']for r in cases)),'rows':cases});del hist;gc.collect();enforce();assert time.monotonic()-t0<=C['budgets']['per_cohort_seconds'];log(status='COMMITTED_COHORT',cohort=CURRENT,rows=len(cases),RSS=PEAK);write('checkpoint.json',{'last_committed':CURRENT,'no_automatic_replay':True})
  CURRENT='TARGET';m=month('2020-12-01');target=snapshot(m);output=[];evidence=[]
  sys.path.insert(0,str(RUN/'阶段6计算正确性验收/C_计算接口复用审查_v1'));from interface_sketch import FeatureRow
  paramhash=hashlib.sha256((P/'run_contract.json').read_bytes()).hexdigest();orderedranks=[rankparts[x]for x in C['rank_months']]
  for sid in sorted(pools[202012],key=lambda s:int(s.split(':')[1])):
   row,ss=target.get(sid,(None,'SOURCE_NULL_NO_ANNUAL_CARRIER_6_17'));v,state,reason=weighted_rank(orderedranks,sid,ss);rankinputs=[r[sid]for r in orderedranks if sid in r];used=[x for r in rankinputs for x in r['input_cells']]+refs(row,[]);evidence.append({'source_id':C['source_ids'][0],'security_id':sid,'history_rank_parts':[x for x in C['rank_months']],'target_carrier':None if row is None else {'reportperiod':row['reportperiod'],'fiscalperiod':row['fiscalperiod'],'state':ss,'control_source_refs':refs(row,['revenue']),'numeric_value_consumed':False},'exact_rational':str(v)if v is not None else None,'state':state,'reason':reason,'input_cells':used})
   with __import__('decimal').localcontext()as ctx:ctx.prec=80;ctx.rounding=ROUND_HALF_EVEN;value=str(D(v.numerator)/D(v.denominator))if v is not None else None
   clocks=[x['native_assumed_at']for x in used if x.get('native_assumed_at')]+[clock(month(k[:4]+'-'+k[4:]+'-01'))for k in C['rank_months']];effective=max(clocks,key=lambda x:pd.Timestamp(x))if clocks else None
   # Currentcarrier is a required control evenifRevenueisnotconsumed. Includeactualnative andmodelclock.
   if row is not None:
    controltimes=[x['assumed_available_at']for x in row['cells'].values()if x['assumed_available_at']];clocks+=controltimes+[clock(month(row['reportperiod'])+6)];effective=max(clocks,key=lambda x:pd.Timestamp(x))
   output.append(asdict(FeatureRow(C['source_ids'][0],C['project_versions'][0],C['source_version'],C['kernel_version'],'NATIVE_PROJECT_VARIANT',paramhash,C['input_manifest']['sha256'],'MeanRankRevGrowth',sid,'202012','YYYYMM',C['decision_at'],effective,'APPROVED_ASSUMED_AR_AND_AUTHOR_MODEL_MAX','OSAP_REPORT_PLUS6_CARRY12_STRICT_NEXT_SESSION',value,'decimal','weightedordinalrank',state,tuple([reason]if reason else[]),'target_evidence.json#'+sid+':MeanRankRevGrowth',None)))
   r=None;RDstate='SOURCE_NULL';RDreason=ss;val=None
   if row is not None and ss=='VALID_CARRIER':
    base=period(month(row['reportperiod'])+6);r=RDparts.get((sid,row['reportperiod'],base),RDambiguous.get((sid,base)))
    if r is None:RDreason='ANNUAL_ROW_NOT_USABLE_IN_ORIGINAL_MODEL_COHORT_NO_LATE_RECOHORT'
    else:val=r['value'];RDstate='FINITE'if val is not None else'HELD'if r['state'].startswith('HELD')else'SOURCE_NULL';RDreason=r['reason']
   elif ss.startswith('HELD'):RDstate='HELD'
   used=[]if r is None else r['current_input_cells']+[z for a in r.get('annual_inputs',[])for z in a['input_cells']];clocks=[x['native_assumed_at']for x in used if x.get('native_assumed_at')]
   if r is not None:clocks.append(clock(month(r['reportperiod'])+6)if r['reportperiod']else C['decision_at'])
   effective=max(clocks,key=lambda x:pd.Timestamp(x))if clocks else None
   notes=notices.loc[notices.permaticker.astype(str).eq(sid.split(':')[1])].to_dict('records')
   def notice_clock(d):
    i=bisect.bisect_right(days,d);return closes[i].isoformat()if i<len(closes)else None
   notice_reason=carried_notice_reason(used,notes,C['decision_at'],notice_clock)if val is not None else None
   if notice_reason:val=None;RDstate='HELD';RDreason=notice_reason
   evidence.append({'source_id':C['source_ids'][1],'security_id':sid,'annual_cohort':None if r is None else r['cohort'],'reportperiod':None if row is None else row['reportperiod'],'state':RDstate,'reason':RDreason,'input_cells':used})
   output.append(asdict(FeatureRow(C['source_ids'][1],C['project_versions'][1],C['source_version'],C['kernel_version'],'NATIVE_PROJECT_VARIANT',paramhash,C['input_manifest']['sha256'],'RDAbility',sid,'202012','YYYYMM',C['decision_at'],effective,'APPROVED_ASSUMED_AR_AND_AUTHOR_MODEL_MAX','OSAP_REPORT_PLUS6_CARRY12_STRICT_NEXT_SESSION',val,'decimal','log-sales-growth perlogRDintensity slope',RDstate,tuple([RDreason]if RDreason else[]),'target_evidence.json#'+sid+':RDAbility',None)))
  assert len(output)==2*len(pools[202012])<=C['budgets']['target_output_rows_max'];assert len({(r['source_id'],r['security_id'],r['period_id'])for r in output})==len(output)
  for r in output:
   if r['latest_input_available_at']:assert pd.Timestamp(r['latest_input_available_at'])<=pd.Timestamp(C['decision_at'])
  write('raw_values.json',output);write('target_evidence.json',evidence);enforce();write('result.json',{'status':'COMPLETE_TWO_NATIVE_COHORT_CASES_WAIT_INDEPENDENT_MATH_ACCEPTANCE','PID':os.getpid(),'target_members':len(pools[202012]),'rows':len(output),'counts':{sid:dict(collections.Counter(r['value_status']for r in output if r['source_id']==sid))for sid in C['source_ids']},'cohort_parts':17,'payload_files_once':len(READS),'payload_bytes':CACHE_BYTES,'original_source_reads':0,'RSS_bytes':PEAK,'elapsed_seconds':time.monotonic()-start,'scores_labels_effects':0,'snapshot_selection_calls':index.selection_calls});log(status='COMPLETE_WAIT_INDEPENDENT_MATH',rows=len(output),RSS=PEAK)
except BaseException as e:
 write('failure.json',{'status':'FAILED_RETAINED_NO_REPLAY','stage':CURRENT,'type':type(e).__name__,'message':str(e),'payload_files':len(READS),'payload_bytes':CACHE_BYTES,'RSS_bytes':PEAK,'elapsed_seconds':time.monotonic()-start});raise

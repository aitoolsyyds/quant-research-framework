"""Remaining independent input QA from C IPC checkpoints, zero Dpayload reopens."""
from pathlib import Path
import json,sys,hashlib,importlib.util,datetime as dt,bisect,csv,gzip,collections,os,resource,copy
from decimal import Decimal
import pyarrow as pa,pyarrow.ipc as ipc,pyarrow.parquet as pq
sys.dont_write_bytecode=True
OUT=Path(__file__).resolve().parent;H=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_V22修正输入独立QA_v1');D=H.parent/'D_收入研发共享输入_v22';B=H.parents[2];P=B/'研究推进_2026-12-01';CTL=B/'中控/新中控接手_2026-12-01';META=B/'研究数据/Sharadar研究适用性审查_2026-12-01/derived'
def load(p):return json.loads(p.read_text())
def pin(p):return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def save(n,x):(OUT/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def cp(p):return ipc.open_file(p).read_all()
def module(name,p):
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m

def main():
 assert load(H/'selected_pass_result.json')['payloads']==356
 authpath=CTL/'收入研发V22修正输入独立验收中控派工_v1.json';auth=load(authpath);contract=load(D/'input_contract.json')
 for key in ['D_READY','D_manifest','active_consumer','input_contract']:assert pin(Path(auth[key]['path']))==auth[key]
 sys.path.insert(0,str(D));gate=module('signed_input_gate',D/'signed_input_gate.py');g=gate.require(contract)
 save('finish_guard_before_old108.json',dict(decision=g,root_QA=pin(authpath),purpose='existing108 reference narrow projection and C checkpoints only'))
 with (META/'security_master_native.csv').open()as f:masterrows=[{k:r[k]for k in ['ticker','security_id','currency']}for r in csv.DictReader(f)]
 master=collections.defaultdict(list)
 for r in masterrows:master[r['ticker']].append(r)
 calendarpath=B/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz'
 with gzip.open(calendarpath,'rt')as f:schedule=list(csv.DictReader(f))
 days=[r['session_date']for r in schedule];closes=[dt.datetime.fromisoformat(r['close'])for r in schedule]
 def after(day):
  if day is None:return None
  ix=bisect.bisect_right(days,str(day)[:10]);return closes[ix]if ix<len(days)else None
 overlay=cp(H/'checkpoints/recovery_v1/identity_context_overlay.arrow').to_pylist();fix={r['parquet_physical_ordinal']:r for r in overlay};assert len(fix)==50872;del overlay
 # Old accepted108 raw reference, each only once; no assumption aboutrevenueusd.
 old=P/'阶段6并行演算_2026-12-01_v1/D_财报计算扩展_v1/shared33_cache_v1/selected33.parquet';oq=P/'阶段6并行演算_2026-12-01_v1/D_财报共享算子扩展_v4/quality_extension_v1/quality108.parquet'
 # Pins were part of approved older accepted interface; actual reference bytes bound here.
 oldbytes=old.read_bytes();qbytes=oq.read_bytes();oldpin=dict(path=str(old),bytes=len(oldbytes),sha256=hashlib.sha256(oldbytes).hexdigest());qpin=dict(path=str(oq),bytes=len(qbytes),sha256=hashlib.sha256(qbytes).hexdigest())
 oldrows=pq.read_table(pa.BufferReader(oldbytes),columns=['ticker','dimension','date','reportperiod','fiscalperiod','parquet_physical_ordinal','revenue','rnd']).to_pylist()
 oldquality=pq.read_table(pa.BufferReader(qbytes),columns=['parquet_physical_ordinal','revenue','rnd','domain__revenue','domain__rnd']).to_pylist()
 oldmap={r['parquet_physical_ordinal']:r for r in oldrows if r['dimension']=='ARY'};oldq={r['parquet_physical_ordinal']:r for r in oldquality};overlap=[];diffs=[];examples=collections.defaultdict(list);exampleq={};real=collections.Counter();identity=[];allseen=set();ticker_summary=collections.defaultdict(lambda:collections.Counter());first_extra=None
 pa.set_cpu_count(2);pa.set_io_thread_count(2)
 for f in sorted((H/'checkpoints/facts').glob('*.arrow')):
  facts=cp(f).to_pylist();quality={r['parquet_physical_ordinal']:r for r in cp(H/'checkpoints/quality'/f.name).to_pylist()}
  for r in facts:
   oid=r['parquet_physical_ordinal'];q=quality[oid];allseen.add(oid);x=fix[oid];assert r['identity_resolution']==x['identity_resolution_original'];r['identity_resolution']=x['identity_resolution_active'];matches=master[r['ticker']]
   expected='DIRECT_UNIQUE_NATIVE_TICKER'if len(matches)==1 and r['native_security_id']is not None and matches[0]['security_id']=='SHARADAR:'+str(r['native_security_id'])else x['identity_resolution_original']
   assert r['identity_resolution']==expected
   if expected=='DIRECT_UNIQUE_NATIVE_TICKER':assert r['resolved_security_id']==matches[0]['security_id']and r['currency_snapshot']==matches[0]['currency']
   identity.append((oid,expected));real['rows']+=1
   at=after(r['date']);raw_at=dt.datetime.fromisoformat(r['native_assumed_available_at'])if r['native_assumed_available_at']else None
   assert at==raw_at and r['public_date']==r['date'];real['clocked'if at else'unclocked']+=1
   real['filing_before_report']+=r['date']is not None and r['reportperiod']is not None and r['date']<r['reportperiod']
   for field in ['revenue','revenueusd','rnd']:
    assert isinstance(r[field],Decimal)or r[field]is None
    real[field+':negative']+=r[field]is not None and r[field]<0
   if oid in oldmap:
    a=oldmap[oid]
    for k in ['ticker','dimension','date','reportperiod','fiscalperiod','revenue','rnd']:
     if a[k]!=r[k]:diffs.append(dict(ordinal=oid,field=k,kind='old108_value'))
    for k in ['revenue','rnd','domain__revenue','domain__rnd']:
     if oldq[oid][k]!=q[k]:diffs.append(dict(ordinal=oid,field=k,kind='old108_QA'))
    overlap.append(oid)
   if r['resolved_security_id']in ['SHARADAR:107345','SHARADAR:108317','SHARADAR:108939','SHARADAR:196226']:
    examples[r['ticker']].append(r);exampleq[oid]=q
   ticker_summary[r['ticker']][str(r['reportperiod'])]+=1
   if not first_extra and expected=='DIRECT_UNIQUE_NATIVE_TICKER'and ticker_summary[r['ticker']][str(r['reportperiod'])]>1:first_extra=r['ticker']
 assert len(allseen)==50872 and len(overlap)==len(set(overlap));save('old108_and_identity_clock_check.json',dict(status='PASS'if not diffs else'ISSUES',old_fact_pin=oldpin,old_quality_pin=qpin,old_rows=len(oldrows),old_ARY_rows=len(oldmap),actual_ARY_overlap=len(overlap),overlap_ordinals=sorted(overlap),old_ARY_not_in_new=sorted(set(oldmap)-set(overlap)),old_ARQ_ART_not_compared=len(oldrows)-len(oldmap),compared_numeric_fields=['revenue','rnd'],revenueusd_old_reference_not_assumed=True,differences=diffs,actual_master_identity_rows=50872,raw_clock_counts=dict(real)))
 assert not diffs,diffs[:4]
 # actual asof consumer from C saved rows, not production numerical operators.
 import pandas as pd
 active=module('C22_effective_available',D/'active_input.py');masterdf=pd.DataFrame(masterrows);sessions=pd.DataFrame(schedule).rename(columns={'close':'close_at'})
 notices=pd.read_csv(META/'financial_nonreliance_notices.csv',dtype=str,keep_default_na=False)
 cards={r['source_field']:r for r in g['units']};clocks=['2016-01-04T21:00:00+00:00','2021-01-04T21:00:00+00:00'];asofs=[]
 def expected_selected(frame,qual,clock):
  clock=dt.datetime.fromisoformat(clock);grouped=collections.defaultdict(list);unclocked=set();dups=collections.Counter((r['ticker'],r['dimension'],r['date'],r['reportperiod'])for r in frame)
  for r in frame:
   at=after(r['date']);end=r['reportperiod'];q=qual[r['parquet_physical_ordinal']]
   if at is None:unclocked.add(end)
   for field in ['revenue','revenueusd','rnd']:
    state='valid_native_fact';v=r[field];reason=None
    if dups[(r['ticker'],r['dimension'],r['date'],r['reportperiod'])]>1:state='duplicate_source_primary_key'
    if r['date']is None or end is None:state='invalid_date_token'
    elif r['date']<end:state='filing_before_period_end'
    elif at is None:state='availability_outside_calendar'
    elif at>clock:state='not_yet_available'
    if state=='valid_native_fact'and v is None:state='missing_source'
    if state=='valid_native_fact':
     for n in notices.to_dict('records'):
      if n['permaticker']==r['resolved_security_id'].split(':')[-1]and after(n['filing_date'])is not None and after(n['filing_date'])<=clock and str(r['date'])<n['filing_date']:state='dependent_nonreliance_scope_review';break
    bad=[k for k in ['ticker','dimension','date','reportperiod','fiscalperiod']if q[k]!=0 or q['domain__'+k]!=0]
    if bad:state='rejected_control_quality_'+','.join(bad)
    elif q[field]>=4:state='rejected_field_quality_'+str(q[field])
    elif q['domain__'+field]:state='rejected_field_domain_'+str(q['domain__'+field])
    elif q[field]in [1,2,3]:state='missing_source'
    if at is not None and at<=clock:grouped[end,field].append((r['date'],r['parquet_physical_ordinal'],state,v if state=='valid_native_fact'else None))
  answer={}
  for key,rows in grouped.items():
   latest=max(r[0]for r in rows);win=[r for r in rows if r[0]==latest];answer[key]=('ambiguous_latest_vintage',None,None)if len(win)!=1 else(win[0][2],win[0][3],win[0][1])
  for end in unclocked:
   for field in ['revenue','revenueusd','rnd']:answer[end,field]=('unresolved_source_timing_no_old_fallback',None,answer.get((end,field),(None,None,None))[2])
  return answer
 for ticker,rr in examples.items():
  frame=pd.DataFrame(rr)
  for clock in clocks:
   out=active.available_history(frame,exampleq,masterdf,sessions,clock,notices,cards,['revenue','revenueusd','rnd']);own=expected_selected(rr,exampleq,clock)
   actual={(dt.date.fromisoformat(str(z['reportperiod'])[:10]),z['field']):z for z in out['selected']}
   assert set(actual)==set(own),(ticker,'keys')
   for key,z in actual.items():
    s,v,oid=own[key];assert z['status']==s,(ticker,key,z['status'],s);assert (Decimal(z['value'])if z['value']is not None else None)==v
    if oid is not None:assert z['source_ref']['parquet_physical_ordinal']==oid
    assert z['published_at']is None and z['actual_available_at']is None
   asofs.append(dict(ticker=ticker,clock=clock,rows=len(rr),selected=len(actual),states=dict(collections.Counter(z['status']for z in actual.values()))))
 save('real_asof_comparisons.json',dict(status='PASS_INDEPENDENT_RAW_INPUT_SELECTION_EXAMPLES',cases=asofs,no_factors_or_gamma=True,source_reads=0))
 # Explicit actual-consumer fixtures perturb only QA/timing, no source fact value changes.
 ticker=next(iter(examples));rr=examples[ticker];base=max(rr,key=lambda r:r['date']);df=pd.DataFrame([base]);qid=base['parquet_physical_ordinal'];qq={qid:dict(exampleq[qid])};qq[qid]['revenue']=4
 out=active.available_history(df,qq,masterdf,sessions,clocks[-1],pd.DataFrame(columns=notices.columns),cards,['revenue']);assert out['selected'][0]['status']=='rejected_field_quality_4'and out['selected'][0]['value']is None
 # Unknown date leaves an explicit unresolved key instead of falling back.
 unknown=dict(base,date=None);out=active.available_history(pd.DataFrame([base,unknown]),{qid:exampleq[qid]},masterdf,sessions,clocks[-1],pd.DataFrame(columns=notices.columns),cards,['revenue']);assert all(z['status']=='unresolved_source_timing_no_old_fallback'and z['value']is None for z in out['selected'])
 save('asof_negative_fixtures.json',dict(status='PASS',cases=['badquality latest remains NULL','unknown timing reportperiod blocks oldgood'],fixture_perturbations_not_source_observations=True,source_values_changed=False))
 rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;assert rss<=536870912
 save('finish_result.json',dict(status='PASS_REMAINING_INPUT_CHECKS_INITIAL_READ_RSS_ISSUE_RETAINED',PID=os.getpid(),asof_cases=len(asofs),old_ARY_overlap=len(overlap),differences=0,identity_clock_rows=50872,finish_RSS_bytes=rss,D_payload_reopens=0,old108_fact_decodes=1,old108_quality_decodes=1,formula_values=0,nonreliance_scope_limit='Generic known statement nonreliance held for scope review; no asset overlay applied to revenue/RND. Field-level clearance not inferred.',root_acceptance='PENDING'))
 print('PASS_REMAINING_QA',len(asofs),'asof examples, commonARY',len(overlap),'RSS',rss,flush=True)
if __name__=='__main__':main()

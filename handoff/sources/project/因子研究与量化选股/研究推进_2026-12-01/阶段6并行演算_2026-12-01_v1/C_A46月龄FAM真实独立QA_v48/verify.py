from pathlib import Path
import json,hashlib,io,os,time,resource,traceback,math
from collections import Counter
from datetime import datetime,date
import pyarrow as pa,pyarrow.parquet as pq
from oracle import answer,AGE,FAM,TOL_ABS,TOL_REL
H=Path(__file__).resolve().parent;scope=json.loads((H/'scope.json').read_text());out=H/'run1';out.mkdir(exist_ok=False);start=time.time();reads=[];used=Counter();differences=[];checks=Counter();ownfiles=[]
def put(n,x):
 b=(json.dumps(x,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n').encode();p=out/n;p.write_bytes(b);ownfiles.append(dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest()));return ownfiles[-1]
def check(n,b,detail=None):
 checks[n]+=1
 if not b:differences.append(dict(check=n,detail=detail))
def read(pin):
 path=Path(pin['path']);assert str(path) not in {r['path'] for r in reads};domain=pin['domain'];cap=scope['budgets']['comparison_and_public_metadata'] if domain=='comparison' else scope['budgets'][domain]
 assert used[domain]+pin['bytes']<=cap
 with path.open('rb') as f:b=f.read(pin['bytes']+1)
 sha=hashlib.sha256(b).hexdigest();used[domain]+=len(b);reads.append(dict(path=str(path),domain=domain,bytes=len(b),sha256=sha,opens=1));put('IO.json',dict(reads=reads,bytes=dict(used),source_original_daily_reads=0,old_factor_answers_reads=0,Beta_reads=0));assert len(b)==pin['bytes'] and sha==pin['sha256'];return b

def table(pin,columns=None):return pq.read_table(pa.BufferReader(read(pin)),columns=columns,use_threads=False)
def norm(x):
 if isinstance(x,dict):return {k:norm(v) for k,v in x.items()}
 if isinstance(x,list):return [norm(v) for v in x]
 if isinstance(x,(date,datetime)):return x.isoformat()
 return x
try:
 pa.set_cpu_count(2);pa.set_io_thread_count(2);print('START',os.getpid(),flush=True);put('started.json',dict(PID=os.getpid(),at=time.time(),stage='PUBLIC_PASSED_INPUT_ROLE_PRECHECK',scope_sha256=hashlib.sha256((H/'scope.json').read_bytes()).hexdigest()))
 ready=json.loads((H/'CODE_READY.json').read_text())
 for r in ready['code_pins']:assert hashlib.sha256(Path(r['path']).read_bytes()).hexdigest()==r['sha256']
 assert json.loads((H/'public_result.json').read_text())['status']=='PASS_PUBLIC_INDEPENDENT_ONLY'
 byname={Path(r['path']).name:r for r in scope['readset']};ctx=table(byname['age_fam_context_REAL.parquet']).to_pylist();qualification=json.loads(read(byname['qualification_context.json']));targets=qualification['members'];nativepool=table(byname['decision_202012_20210104_eligible.parquet'],['permaticker'])['permaticker'].to_pylist();check('target2590_unique_and_same_qualification',len(targets)==len(set(targets))==2590 and set(targets)==set(nativepool));check('qualification_source_pin',qualification['sha256']==byname['decision_202012_20210104_eligible.parquet']['sha256']);check('output_vs_reference_clock_declared',qualification['rank_reference_at']==scope['decision_at']==qualification['output_eligibility_at']);lookup={}
 for r in ctx:
  key=r['permaticker'],r['month'];check('context_key_unique',key not in lookup,key);lookup[key]=r;at=r['assumed_available_at'];check('context_month_clock_native',r['month']in [f'2020-{m:02}' for m in range(7,13)] and type(r['permaticker'])==int and at is not None and at.tzinfo is not None and at<=datetime.fromisoformat(scope['decision_at']),key)
  loc=r['v16_locator'];check('locator_native_bucket',loc['kind']=='REAL_MONTHLY_V16' and loc['bucket']==r['permaticker']%64 and r['endpoint_source_row_id']>=0,key)
 # Samples from accepted A16 monthly only. No originaldaily/current source reconstruction.
 source_cells=0;sample_context=0;source_rows=0
 for pin in scope['readset']:
  if pin['domain']!='source_sample':continue
  t=table(pin,pin['columns']);last={};counts=Counter();origins={}
  for i,r in enumerate(t.to_pylist()):
   source_rows+=1;p=r['permaticker'];counts[p]+=1;check('sample_observed_count_actual_rows',r['vendor_observed_month_count']==counts[p],(p,r['month']));check('sample_month_sorted_no_fill',p not in last or r['month']>last[p],p);last[p]=r['month'];origins.setdefault(p,r['vendor_history_origin']);check('sample_censor_consistent',r['vendor_history_origin']==origins[p] and r['vendor_left_censored']==(r['vendor_history_origin']==date(1997,12,31)),p)
   key=p,r['month']
   if key in lookup:
    c=lookup[key];sample_context+=1
    for f in pin['columns']:check('sample_raw_field_equal',c[f]==r[f],(key,f));source_cells+=1
    loc=c['v16_locator'];check('sample_physical_locator',loc['source_path']==pin['path'] and loc['source_sha256']==pin['sha256'] and loc['file_ordinal']==i,key)
  del t
 age,fam,rank=answer(ctx,targets,scope['month'],datetime.fromisoformat(scope['decision_at']));ans=put('independent_answers.json',dict(age=age,fam=fam,rank=rank,method='Independent scalar Fraction returns / hand source-profile quantile positions',tolerance=dict(abs=TOL_ABS,rel=TOL_REL)));put('ANSWERS_READY.json',dict(answer_pin=ans,producer_values_read=False,at=time.time()));print('ANSWERS_FROZEN',len(age),len(fam),'samples',sample_context,flush=True)
 # Producer output bodies are first opened here, strictly comparison-only.
 actual={}
 for name,expected,sid,unit,kind in [('age_REAL.json',age,'OSAP:2026.10:FirmAge','OBSERVED_MONTH_COUNT','integer'),('fam_REAL.json',fam,'OSAP:2026.10:FirmAgeMom','SIMPLE_PRICE_INDEX_MOMENTUM','float')]:
  rows=json.loads(read(byname[name]));actual[name]=rows;ap={r['permaticker']:r for r in rows};check('output_keys_complete',len(rows)==len(ap)==2590 and set(ap)==set(targets),name)
  for e in expected:
   r=ap[e['permaticker']];key=(sid,e['permaticker'])
   for f,v in e.items():
    if f=='exact_fraction':continue
    if f=='value' and v is not None:check('independent_finite_value',r[f] is not None and abs(r[f]-v)<=TOL_ABS+TOL_REL*abs(v),(key,r.get(f),v))
    else:check('independent_exact_state_clock_locator',r.get(f)==norm(v),(key,f,r.get(f),norm(v)))
   check('source_role_version_unit_origin',r['source_id']==sid and r['source_version']=='9f053398c4995651d822e90d81526d0644c6f3e5' and r['unit']==unit and r['raw_kind']==kind and r['origin']=='REAL',key)
   check('actual_publication_NULL_not_PIT',r['published_at'] is None and r['available_at'] is None,key)
   check('decision_clock',r['decision_at']==scope['decision_at'],key)
   check('qualification_ref_not_alias',r['qualification_locator']['sha256']==qualification['sha256'] and r['qualification_locator']['members']=='qualification_context.json',key)
 # Fixed3 diagnostics not substituted for the full reference pool.
 diag=json.loads(read(byname['age_fixed3_REAL.json']));expectdiag=answer([r for r in ctx if r['permaticker']in [107345,108317,108939]],[107345,108317,108939],scope['month'],datetime.fromisoformat(scope['decision_at']))[0]
 for e,r in zip(expectdiag,diag):
  for f,v in e.items():check('fixed3_age_diagnostic',r.get(f)==norm(v),(e['permaticker'],f))
 rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;check('RSS_cap',rss<=scope['budgets']['RSS'],rss);check('own_output_cap',sum(p.stat().st_size for p in out.rglob('*') if p.is_file())<scope['budgets']['output'])
 result=dict(status='PASS_INDEPENDENT_AGE_FAM_REAL_QA' if not differences else 'ISSUES',PID=os.getpid(),actualexit=0 if not differences else 2,elapsed=time.time()-start,RSS_peak=rss,keys=5180,source_count=2,diagnostic_keys=3,context_rows=len(ctx),source_samples=dict(parts=3,bytes=used['source_sample'],rows=source_rows,context_rows=sample_context,cells=source_cells),checks=dict(checks),differences=len(differences),states={n:dict(Counter(r['status'] for r in rows)) for n,rows in actual.items()},read_bytes=dict(used),unique_body_files=len(reads),producer_answer_generation_imports=0,original_source_daily_reads=0,old_factor_answers_reads=0,Beta_reads=0,effects=0,producer_history='A46 producerexit0 and mixedcapselfcheckexit1 remain distinct, not retroactivelyPASS',limitations='Complete5180 based on narrow prepared supply; originalmonthly samples3parts only, not full64; historical actualpublicationNULL and conditionalidentity/wealth limitations remain.')
 put('differences.json',differences);put('result.json',result);put('generation_manifest.json',dict(files=ownfiles.copy()));print('COMPLETE',json.dumps(result),flush=True)
 if differences:raise SystemExit(2)
except BaseException:
 if not (out/'result.json').exists():put('failure.json',dict(PID=os.getpid(),traceback=traceback.format_exc(),read_bytes=dict(used)));print(traceback.format_exc(),flush=True)
 raise

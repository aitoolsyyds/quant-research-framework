from pathlib import Path
from fractions import Fraction as F
from datetime import date,datetime
from collections import Counter,defaultdict
import json,io,hashlib,os,time,resource,csv,bisect,traceback
import pyarrow as pa,pyarrow.parquet as pq
H=Path(__file__).resolve().parent;N=H.parent;OLD=N/'C_B36财报162独立QA准备_v49/owned_public';scope=json.loads((H/'scope.json').read_text());out=H/'run1';out.mkdir(exist_ok=False);(out/'input_checkpoint').mkdir();start=time.time();ledger=[];used=Counter();checks=Counter();diff=[]
def dump(n,x):
 b=(json.dumps(x,ensure_ascii=False,separators=(',',':'),default=str,allow_nan=False)+'\n').encode();(out/n).write_bytes(b);return dict(path=str(out/n),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def ck(n,ok,detail=None):
 checks[n]+=1
 if not ok:diff.append(dict(check=n,detail=detail))
def read(pin):
 assert pin['path']not in{r['path']for r in ledger};domain=pin['domain'];cap=scope['caps']['input'if domain=='input'else'comparison_public'];assert used[domain]+pin['bytes']<=cap
 with Path(pin['path']).open('rb')as f:b=f.read(pin['bytes']+1)
 sha=hashlib.sha256(b).hexdigest();used[domain]+=len(b);ledger.append(dict(path=pin['path'],bytes=len(b),sha256=sha,domain=domain,opens=1));dump('IO.json',dict(reads=ledger,bytes=dict(used),original_G5_reads=0))
 assert len(b)==pin['bytes'] and sha==pin['sha256']
 if domain=='input':(out/'input_checkpoint'/Path(pin['path']).name).write_bytes(b)
 return b

def aware(s):return datetime.fromisoformat(s.replace('Z','+00:00'))
def mon(s):d=date.fromisoformat(str(s));return d.year*12+d.month-1
def quality(a):
 if a is None:return 'CACHE_GAP'
 at=a.get('assumed_available_at')
 if at is None or aware(at)>aware('2021-01-04T21:00:00+00:00'):return 'HELD'
 if a.get('source_quality_state')=='SOURCE_NULL'and a.get('value')is None:return 'SOURCE_NULL'
 if a.get('source_quality_state')=='VALID'and a.get('status')=='valid_native_fact'and a.get('value')is not None:return 'VALID'
 return 'HELD'
def num(a):return F(a['value'])if quality(a)=='VALID'else None
try:
 pa.set_cpu_count(2);pa.set_io_thread_count(2);print('START',os.getpid(),flush=True);dump('started.json',dict(PID=os.getpid(),scope_sha256=hashlib.sha256((H/'scope.json').read_bytes()).hexdigest(),real_producer_results_opened=False))
 specs={}
 for name in ['D_财报155上下文缺失与合并修复_v31__specs.json','D_有符号角色七项共享上下文_v32__specs.json']:specs.update(json.loads((OLD/name).read_text())['records'])
 pins=scope['readset'];inp=[r for r in pins if r['domain']=='input'];ctxpin=next(r for r in inp if Path(r['path']).name=='input_contexts.json');contexts=json.loads(read(ctxpin));facts={};rawcatalog=defaultdict(dict)
 for pin in inp:
  if pin.get('kind')!='facts':continue
  b=read(pin);t=pq.read_table(pa.BufferReader(b),columns=['native_security_id','ticker','dimension','reportperiod','fiscalperiod','parquet_physical_ordinal','revision_state','history_use_restriction','lastupdated'],use_threads=False)
  for r in t.to_pylist():
   oid=r['parquet_physical_ordinal'];ck('raw_catalog_ordinal_unique',oid not in facts,oid);facts[oid]=r;rawcatalog['SHARADAR:'+str(r['native_security_id'])][r['dimension'],str(r['reportperiod'])]=r
 master=list(csv.DictReader(io.StringIO(read(next(r for r in inp if Path(r['path']).name=='security_master_selected.csv')).decode())));sessions=list(csv.DictReader(io.StringIO(read(next(r for r in inp if Path(r['path']).name=='sessions.csv')).decode())));days=[date.fromisoformat(r['session_date'])for r in sessions];closes=[r['close']for r in sessions];ck('calendar_sorted',days==sorted(set(days)))
 selected={};selected_count=0;fieldclock_checks=0
 for c in contexts:
  sid=c['security_id'];ck('context_fixed_clock',c['decision_at']=='2021-01-04T21:00:00+00:00',sid)
  for a in c['facts']+c['unclocked_candidates']:
   key=(sid,a['dimension'],a['reportperiod'],a['field']);ck('selected_field_unique',key not in selected,key);selected[key]=a;selected_count+=1
   raw=facts[a['parquet_physical_ordinal']];ck('selected_native_dim_report',('SHARADAR:'+str(raw['native_security_id']),raw['dimension'],str(raw['reportperiod']))==key[:3],key)
   if a['assumed_available_at']is not None:
    idx=bisect.bisect_right(days,date.fromisoformat(a['filing_date']));ck('selected_field_strict_nextsession',idx<len(days)and aware(a['assumed_available_at'])==aware(closes[idx]),key);fieldclock_checks+=1
 # Independent representative answers, no producer branch selection used.
 targets=['SHARADAR:'+str(x)for x in [107345,108317,108939,199059,165518]];targetmonth=2020*12+11
 def pick(sid,dim,target,osap=False):
  options=[rp for d,rp in rawcatalog[sid]if d==dim and mon(rp)+(6 if osap else 4)<=target<=mon(rp)+(17 if osap else 18)]
  return max(options)if options else None
 def field(sid,dim,rp,f):return selected.get((sid,dim,rp,f))
 def operand(sid,dim,rp,f,flow=False,rd=False):
  if rp is None:return None
  rps=[rp]
  if flow and dim=='ARQ':
   i=mon(rp);wanted=[i-9,i-6,i-3,i];rps=[]
   for wantedmonth in wanted:
    match=[r for d,r in rawcatalog[sid]if d=='ARQ'and mon(r)==wantedmonth]
    if len(match)!=1:return None
    rps.append(match[0])
  vals=[]
  for r in rps:
   a=field(sid,dim,r,f);q=quality(a)
   if q=='SOURCE_NULL'and rd:vals.append(F(0))
   elif q=='VALID':vals.append(num(a))
   else:return None
  return sum(vals,F(0))
 expected={};rep_diagnostics=[]
 for sid in targets:
  for source in scope['representatives']:
   if source.startswith('OSAP:'):
    rp=pick(sid,'ARY',targetmonth,True);lr=pick(sid,'ARY',targetmonth-12,True);rev=operand(sid,'ARY',rp,'revenue');cor=operand(sid,'ARY',rp,'cor');den=operand(sid,'ARY',lr,'assets');v=None if any(x is None for x in [rev,cor,den])or den==0 else(rev-cor)/den
    if v is not None:expected[source,sid]=v
    rep_diagnostics.append(dict(source=source,sid=sid,current=rp,lag=lr,computed=v is not None));continue
   branches=[]
   for dim in ['ARY','ARQ']:
    rp=pick(sid,dim,targetmonth);at=operand(sid,dim,rp,'assets');v=None
    if source=='JKP153:cash_at':cash=operand(sid,dim,rp,'cashneq');v=None if cash is None or cash<0 or at is None or at<=0 else cash/at
    if source=='JKP153:op_at':e=operand(sid,dim,rp,'ebitda',True);rd=operand(sid,dim,rp,'rnd',True,True);v=None if e is None or rd is None or at is None or at<=0 else(e+rd)/at
    if source=='JKP153:opex_at':cor=operand(sid,dim,rp,'cor',True);opex=operand(sid,dim,rp,'opex',True);v=None if cor is None or opex is None or at is None or at<=0 else(cor+opex)/at
    if source=='JKP153:op_atl1':
     lag=next((r for d,r in rawcatalog[sid]if d==dim and rp is not None and mon(r)==mon(rp)-12),None);den=operand(sid,dim,lag,'assets');e=operand(sid,dim,rp,'ebitda',True);rd=operand(sid,dim,rp,'rnd',True,True);v=None if e is None or rd is None or den is None or den<=0 else(e+rd)/den
    branches.append((rp,v))
   finite=[(rp,v)for rp,v in branches if v is not None]
   # Only compare numerical representatives when both independently established branches finite,
   # or no alternate branch exists. Unknown potentially-preferred branch is not guessed.
   if len(finite)==2 or len(finite)==1 and all(rp is None or v is not None for rp,v in branches):expected[source,sid]=max(finite,key=lambda z:z[0])[1]
   rep_diagnostics.append(dict(source=source,sid=sid,branches=[(rp,None if v is None else str(v))for rp,v in branches],computed=(source,sid)in expected))
 answerpin=dump('independent_representatives.json',dict(answers=[dict(source=k[0],sid=k[1],exact=str(v))for k,v in expected.items()],diagnostics=rep_diagnostics,source_result_reads=0));dump('ANSWERS_READY.json',dict(answer_pin=answerpin,producer_output_opened=False));print('ANSWERS_READY',len(expected),flush=True)
 # Comparison-only producer read. No code/kernel is invoked for expected answers.
 comp=[r for r in pins if r['domain']=='comparison'];batches=[];deps={};sourceparts={};producer_result=None
 for pin in comp:
  obj=json.loads(read(pin));name=Path(pin['path']).name
  if name.startswith('native_batch_'):
   batches+=obj['rows']
   for rid,ref in obj['dependencies'].items():
    ck('dependency_hash',hashlib.sha256(json.dumps(ref,sort_keys=True,ensure_ascii=False,default=str,separators=(',',':')).encode()).hexdigest()==rid,rid)
    ck('dependency_same_id_samebody',rid not in deps or deps[rid]==ref,rid);deps[rid]=ref
  elif name=='dependencies.json':globaldeps=obj
  elif name=='result.json':producer_result=obj
  else:
   for r in obj:sourceparts[r['source_id'],r['security_id']]=r
 ck('global_dependencies_exact',deps==globaldeps);actual={(r['source_id'],r['security_id']):r for r in batches};ck('full810_unique_keys',len(batches)==len(actual)==810 and set(actual)=={(s,p)for s in specs for p in targets});ck('source_and_native_emission_identical',actual==sourceparts)
 semantic=defaultdict(list);statecounts=Counter();allrefcount=0
 for key,r in actual.items():
  source,sid=key;s=specs[source];ck('source_project_period_origin',r['source_version']==s['source_version']and r['project_version']==s['project_version']and r['period_id']=='202012'and r['origin']=='REAL'and r['native_security_id']==int(sid.split(':')[1]),key)
  ck('exact_bound_parameters',r['parameters']['accepted_spec_sha256']==hashlib.sha256(json.dumps(s,ensure_ascii=False,sort_keys=True).encode()).hexdigest(),key);ck('raw_type_NULL_state',r['raw_kind']=='rational_exact'and r['state']in ['FINITE','SOURCE_NULL','HELD']and(r['state']=='FINITE')==(r['raw_exact']is not None),key)
  if r['raw_exact']is not None:ck('exact_rational_components',F(r['raw_exact'])==F(int(r['raw_numerator']),int(r['raw_denominator'])),key)
  ck('actual_publication_NULL',all(r[f]is None for f in ['actual_published_at','actual_available_at','actual_historical_publication_at','actual_historical_available_at'])and r['score']is None,key);ck('no_currency_entity_substitution',r['currency_basis']=='CURRENT_MASTER_NATIVE_CURRENCY_NOT_HISTORICAL_ROW_CERTIFIED'and r['entity_scope']=='NATIVE_REPORTED_ENTITY_NO_CROSS_CLASS_BRIDGE'and r['author_dataset_equivalence']is False,key)
  clocks=[];gap=False;unknown=False;provider=False;badrequired=False;numericgap=False
  for rid in r['dependency_ids']:
   ref=deps[rid];allrefcount+=1;sr=ref['source_ref'];namespace=sr['namespace'];f=ref['field'];membership=str(ref.get('requested_field','')).startswith('ROW_MEMBERSHIP')
   for fieldclock in ['native_assumed_available_at','model_anchor_next_session_close']:
    if ref.get(fieldclock):clocks.append(aware(ref[fieldclock]))
   if namespace=='REAL_A45_SELECTED_FACT':
    a=selected.get((sid,ref['dimension'],ref['reportperiod'],f));ck('required_selected_field_ref',a is not None,(key,ref))
    if a:
     ck('required_source_ordinal_clock',a['parquet_physical_ordinal']==sr['parquet_physical_ordinal']and a['assumed_available_at']==ref['native_assumed_available_at']and a['prepared_locator']['part_id']==sr['prepared_part_id'],(key,f));provider|=quality(a)=='SOURCE_NULL';badrequired|=quality(a)not in ['VALID','SOURCE_NULL']and not membership
   elif namespace=='REAL_PREPARED_FIELD_CARRY_GAP':gap=True;numericgap|=not membership
   elif 'GAP'in namespace:unknown=True
   else:ck('known_dependency_namespace',False,(key,namespace))
  expectedclock=max(clocks).isoformat()if clocks else None;ck('complete_required_maxclock',r['latest_input_available_at']==expectedclock,key)
  if r['state']=='FINITE':ck('finite_clock_available',all(c<=aware(r['signal_available_at'])for c in clocks),key);ck('no_numeric_gap_or_bad_required_finite',not numericgap and not badrequired,key)
  if gap:semantic['adapter_modelcarry_gap_keys'].append(list(key))
  if unknown:semantic['unresolved_report_or_field_gap_keys'].append(list(key))
  if provider:semantic['provider_SOURCE_NULL_referenced_keys'].append(list(key))
  if r['state']=='SOURCE_NULL':semantic['formula_NULL_keys'].append(list(key));ck('SOURCE_NULL_not_CACHEGAPreason',not r['reason'].startswith(('CACHE_GAP','HELD_','REJECTED_')),key)
  if gap and r['state']=='FINITE':semantic['finite_with_membership_only_gap_keys'].append(list(key))
  if key in expected:ck('independent_representative_exact',r['state']=='FINITE'and F(r['raw_exact'])==expected[key],(key,r.get('raw_exact'),str(expected[key])))
  statecounts[r['state']]+=1
 # Limits checked at terminal; original producer failures never reclassified.
 ck('RSS_cap',resource.getrusage(resource.RUSAGE_SELF).ru_maxrss<=scope['caps']['RSS']);ck('output_cap',sum(p.stat().st_size for p in out.rglob('*')if p.is_file())<scope['caps']['output'])
 result=dict(status='PASS_FULL810_INTERFACE_AND_LIMITED_INDEPENDENT_NUMERIC'if not diff else'ISSUES',PID=os.getpid(),actualexit=0 if not diff else 2,seconds=time.time()-start,RSS_peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,keys=810,sources=162,states=dict(statecounts),checks=dict(checks),differences=len(diff),numeric_representatives=len(expected),representative_sources=scope['representatives'],numerical_scope='Exact independent representatives only; allother raw mathematics reused prior acceptedkernels, not recomputed162formulas',selected_fields=selected_count,catalog_rows=len(facts),field_clock_checks=fieldclock_checks,required_refs=allrefcount,semantic_counts={k:len(v)for k,v in semantic.items()},input_IO=dict(used),unique_files=len(ledger),original_G5_reads=0,old_factor_answers_asoracle=0,effects=0,producer_failures_preserved=True)
 dump('semantic_keys.json',dict(semantic));dump('differences.json',diff);dump('result.json',result);print('COMPLETE',json.dumps(result),flush=True)
 if diff:raise SystemExit(2)
except BaseException:
 dump('failure.json',dict(PID=os.getpid(),traceback=traceback.format_exc(),used=dict(used)));print(traceback.format_exc(),flush=True);raise

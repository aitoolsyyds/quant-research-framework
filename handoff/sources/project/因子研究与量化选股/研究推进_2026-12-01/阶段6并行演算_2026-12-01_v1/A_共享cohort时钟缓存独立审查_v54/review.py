from pathlib import Path
from types import SimpleNamespace as NS
from copy import deepcopy
from contextlib import redirect_stdout
import json,hashlib,difflib,os,resource,sys,traceback
H=Path(__file__).resolve().parent;P=H.parent;D=P/'D_统一REAL分批运行_v47/history_beta_recovery_review_v4';O=P/'D_REAL统一计算入口_v46/history_facade.py';reads=[];cache={}
def sha(b):return hashlib.sha256(b).hexdigest()
def read(p):
 p=Path(p)
 if p not in cache:
  b=p.read_bytes();cache[p]=b;reads.append(dict(path=str(p),bytes=len(b),sha256=sha(b)))
 return cache[p]
def save(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
mraw=read(D/'manifest.json');assert sha(mraw)=='6390e86822632b8d0f080dc5926f724a12f954fb1bcd1d490a20a37e9b07670f'
manifest=json.loads(mraw)
for pin in manifest['files']:
 b=read(pin['path']);assert(len(b),sha(b))==(pin['bytes'],pin['sha256'])
oldsrc=read(O).decode();newsrc=read(D/'history_facade_clock_proposal.py').decode()
actualdiff=''.join(difflib.unified_diff(oldsrc.splitlines(True),newsrc.splitlines(True),fromfile='frozen D46/history_facade.py',tofile='PROPOSED history_facade_clock_proposal.py'))
assert actualdiff==read(D/'minimal_clock.diff').decode();(H/'actual_minimal_clock.diff').write_text(actualdiff)
# Replay original frozen2691 synthetic-only checks with its sole output redirected to our directory.
original_write=Path.write_text
allowed=D/'artificial_clock_result.json'
def redirected(self,*a,**kw):
 if self==allowed:return original_write(H/'producer_checks_replayed.json',*a,**kw)
 raise AssertionError('NO_UPSTREAM_WRITE:'+str(self))
Path.write_text=redirected
try:
 with (H/'producer_checks.log').open('w') as f,redirect_stdout(f):
  exec(compile(read(D/'test_clock_equivalence.py'),str(D/'test_clock_equivalence.py'),'exec'),{'__file__':str(D/'test_clock_equivalence.py'),'__name__':'__A54_REPLAY__'})
finally:Path.write_text=original_write
old={'__file__':str(O)};new={'__file__':str(D/'history_facade_clock_proposal.py')};exec(compile(oldsrc,str(O),'exec'),old);exec(compile(newsrc,str(D/'history_facade_clock_proposal.py'),'exec'),new)
Z='2020-12-31T20:00:00Z';TIE='2020-12-31T15:00:00-05:00';EARLY='2019-01-01T20:00:00+00:00';FUTURE='2021-01-05T21:00:00+00:00';SIGNAL='2021-01-04T21:00:00+00:00';ids=['SHARADAR:990501','SHARADAR:990502'];SID='OSAP:2026.10:MeanRankRevGrowth';RD='OSAP:2026.10:RDAbility';cases=[]
def scenario(ns,sid,pool,shared,local,error=None):
 events=[]
 class C:
  origin='REAL'
  def pool(self,m):events.append('pool');return ids,error,list(pool)
  def ranks(self,m):events.append('ranks');return {},None,[],list(shared)
  def carrier(self,m,s):events.append('carrier:'+s);return ({'reportperiod':'2019-12-31'},'VALID_CARRIER'),[{'clock':x,'known_at':None,'locator':'ART:'+str(i)} for i,x in enumerate(local)]
  def rdcohort(self,b):events.append('rdcohort');return {s:dict(reportperiod='2019-12-31',value=0,state='FINITE',reason='ARTIFICIAL',current_input_cells=[],annual_inputs=[]) for s in ids},None,[],list(shared)
 def weighted(*a):events.append('weighted');return 0,'FINITE','ARTIFICIAL',{'reportperiod':'2019-12-31'},[{'clock':x,'known_at':None,'locator':'ART:'+str(i)} for i,x in enumerate(local)],'0'
 module=NS(shared=NS(month=lambda p:202012),k=NS(month=lambda p:202000,carried_notice_reason=lambda *a:None),weighted_result=weighted,SPECS={SID:('ARTIFICIAL',),RD:('ARTIFICIAL',)})
 try:
  output=ns['calculate'](sid,dict(module=module,context=C(),_d46_input_origin='REAL',notices=[]),ids,'202012',SIGNAL,'REAL');return dict(output=output,error=None,events=events)
 except Exception as e:return dict(output=None,error=dict(type=type(e).__name__,message=str(e)),events=events)
valid=[('empty',[],[],[]),('all_none',[None],[None],[None]),('pool_first_tie',[TIE],[Z],[Z]),('shared_first_tie',[],[TIE,Z],[Z]),('local_only',[],[],[TIE]),('future_local',[EARLY],[Z],[FUTURE]),('future_shared',[EARLY],[FUTURE],[Z]),('pool_error',[EARLY],['BAD_SKIPPED'],[], 'HELD_PUBLIC_POOL_UNKNOWN')]
for sid in [SID,RD]:
 for item in valid:
  name,pool,shared,local,*err=item;a=scenario(old,sid,pool,shared,local,*err);b=scenario(new,sid,pool,shared,local,*err);assert a==b,(sid,name,a,b);cases.append(dict(source=sid,case=name,equal=True,old=a,new=b))
# Invalid/mixed clocks: compare actual facade exception reason and timing, not only latest helper.
invalid=[('invalid_pool_and_shared',['BAD_POOL'],['BAD_SHARED'],[]),('invalid_pool_shared_naive',['BAD_POOL'],['2020-12-30T00:00:00',Z],[]),('invalid_local',[],[Z],['BAD_LOCAL']),('mixed_outer',['2020-12-31T00:00:00'],[Z],[])]
differences=[]
for sid in [SID,RD]:
 for name,pool,shared,local in invalid:
  a=scenario(old,sid,pool,shared,local);b=scenario(new,sid,pool,shared,local);entry=dict(source=sid,case=name,equal=a==b,old=a,new=b);cases.append(entry)
  if a!=b:differences.append(entry)
save('facade_case_results.json',dict(cases=cases,differences=differences,scope='Fresh artificial module/context; fixed literal zero return, no mathematical kernel and no REAL constructor/data'))
assert differences,'Expected invalid-priority counterexample should be exposed'
save('findings.json',dict(status='ISSUES_UNQUALIFIED_ERROR_EQUIVALENCE',issue='A54-CLOCK-CACHE-INVALID-ORDER-001',severity='local compatibility boundary, no evidence of current REAL result error',details='Pre-aggregating shared clocks parses them before pool clocks. Old facade parsed pool first in final latest. When both pool and shared have invalid or mixed clocks, exception priority/type changes. Current2691 tests only legal aware clocks and None, no illegal chronology.',examples=len(differences),minimal_fix='Either keep explicit supported domain of immutable cohorts + valid aware strings with a typed prevalidation contract adopted for actual consumer, or on unproven/invalid clock domain use original unaggregated order. Do not call generalized bad-clock equivalence passed; do not change values/tolerances/state.',valid_domain='For immutable shared lists and comparable valid aware strings, stable first-max is associative with this group ordering. None ignored, empty subgroup yields None, equal instant string tie retained. Arithmetic, state, notice code and per-target carrier calls are unchanged.',real_reads=0,math_calls=0))
replay=json.loads((H/'producer_checks_replayed.json').read_text());rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
save('result.json',dict(status='ISSUES',PID=os.getpid(),actual_test_exit=0,producer_checks_replayed=replay['checks'],independent_facade_cases=len(cases),valid_cases=16,invalid_domain_differences=len(differences),numeric_reads=0,math_calls=0,metadata_bytes=sum(r['bytes'] for r in reads),RSS_peak_bytes=rss,scope='Review not adoption; legal aware immutable domain passed, arbitrary illegal/error-order equivalence not passed'))
save('read_ledger.json',dict(reads=reads,numeric_body_reads=0,previous_interactive_public_excerpts='not syscall-byte-metered; no data body',producer_replay='frozen test reads public source/proposal text a few extra times; under32MiB, not numeric IO'))
print('A54',os.getpid(),'producer',replay['checks'],'independent',len(cases),'differences',len(differences),flush=True)

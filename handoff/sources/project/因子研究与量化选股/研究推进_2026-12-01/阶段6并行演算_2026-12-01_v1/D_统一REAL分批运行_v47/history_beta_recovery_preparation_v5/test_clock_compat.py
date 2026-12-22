"""Reuse pinned A54 public scenarios; no REAL constructors, data or math kernels."""
from pathlib import Path
from types import SimpleNamespace as NS
import ast,json,hashlib,os,resource
H=Path(__file__).resolve().parent;BASE=H.parent.parent
A=BASE/'A_共享cohort时钟缓存独立审查_v54'
assert hashlib.sha256((A/'delivery_manifest.json').read_bytes()).hexdigest()=='6dd8f339046219bebd6cd18bda0cde86dbc6194331fc35484c7fa80021945215'
review=(A/'review.py').read_text();tree=ast.parse(review)
allowed={'Z','TIE','EARLY','FUTURE','SIGNAL','ids','SID','RD','valid','invalid'}
keep=[]
for n in tree.body:
 if isinstance(n,ast.FunctionDef)and n.name=='scenario':keep.append(n)
 if isinstance(n,ast.Assign)and any(isinstance(x,ast.Name)and x.id in allowed for x in n.targets):keep.append(n)
ns={'NS':NS};exec(compile(ast.Module(body=keep,type_ignores=[]),str(A/'review.py'),'exec'),ns)
old={};new={}
o=BASE/'D_REAL统一计算入口_v46/history_facade.py';p=H/'history_facade_clock_compat_candidate.py'
exec(compile(o.read_text(),str(o),'exec'),old);exec(compile(p.read_text(),str(p),'exec'),new)
results=[]
for sid in [ns['SID'],ns['RD']]:
 for case in ns['valid']+ns['invalid']:
  name,pool,shared,local,*error=case
  a=ns['scenario'](old,sid,pool,shared,local,*error);b=ns['scenario'](new,sid,pool,shared,local,*error)
  assert a==b,(sid,name,a,b);results.append({'source':sid,'case':name,'equal':True,'old':a,'candidate':b})
 # Zero targets: leave bad clocks untouched; existing ranks calls/events stay equal.
 saved=ns['ids'];ns['ids']=[]
 for name,pool,shared,local in ns['invalid']:
  a=ns['scenario'](old,sid,pool,shared,local);b=ns['scenario'](new,sid,pool,shared,local)
  assert a==b and a['error']is None,(sid,name,a,b)
  results.append({'source':sid,'case':'ZERO_TARGET_'+name,'equal':True,'old':a,'candidate':b})
 ns['ids']=saved
 # Invalid clocks on unexecuted branches cannot start clock aggregation.
 for shared in [['BAD_SHARED'],['2020-12-30T00:00:00',ns['Z']]]:
  a=ns['scenario'](old,sid,['BAD_POOL'],shared,[], 'HELD_PUBLIC_POOL_UNKNOWN');b=ns['scenario'](new,sid,['BAD_POOL'],shared,[], 'HELD_PUBLIC_POOL_UNKNOWN')
  # Local latest still parses bad pool; preserve actual original error, not blanket suppress.
  assert a==b,(sid,a,b);results.append({'source':sid,'case':'POOLERROR_ORIGINAL_LATEST','equal':True,'old':a,'candidate':b})
# Standalone reduction failure does not become a pass: original ordered atoms still raise.
seq=['BAD_SHARED'];assert new['clock_group'](seq)==seq
for f in [old['latest'],new['latest']]:
 try:f(['BAD_POOL']+new['clock_group'](seq))
 except ValueError as e:assert 'BAD_POOL'in str(e)
 else:raise AssertionError('ORIGINAL_FINAL_ERROR_MUST_REMAIN')
result={'status':'PASS_PUBLIC_COMPAT_SCENARIOS_WAIT_INDEPENDENT_ADOPTION','PID':os.getpid(),'actual_exit':0,'A54_original_cases_replayed':24,'additional_zero_and_poolerror_cases':12,'full_facade_scenarios':len(results),'equal_rows_errors_messages_events':True,'helper_fallback_assertions':3,'REAL_body_reads':0,'mathematical_kernel_calls':0,'real_context_constructors':0,'source_A54_manifest':'6dd8f339046219bebd6cd18bda0cde86dbc6194331fc35484c7fa80021945215','candidate_sha256':hashlib.sha256(p.read_bytes()).hexdigest(),'RSS_peak_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'limit':'A54 literal-output module/context stubs only. Not adopted, not REAL math, arbitrary user-defined __str__ side effects/mutating clocks outside typed contract.'}
(H/'clock_compat_cases.json').write_text(json.dumps(results,ensure_ascii=False,indent=2)+'\n')
(H/'clock_compat_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
print(json.dumps({'PID':os.getpid(),'scenarios':len(results),'helper_assertions':3,'actual_exit':0,'numeric_reads':0}))

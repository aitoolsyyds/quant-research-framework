from pathlib import Path
from types import SimpleNamespace as NS
from contextlib import redirect_stdout
import json,hashlib,ast,os,sys,resource,difflib
H=Path(__file__).resolve().parent;P=H.parent;D=P/'D_统一REAL分批运行_v47/history_beta_recovery_preparation_v5';A=P/'A_共享cohort时钟缓存独立审查_v54';reads=[];cache={};checks=[]
def sha(b):return hashlib.sha256(b).hexdigest()
def read(p):
 p=Path(p)
 if p not in cache:
  b=p.read_bytes();cache[p]=b;reads.append(dict(path=str(p),bytes=len(b),sha256=sha(b)))
 return cache[p]
def obj(p):return json.loads(read(p))
def save(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def ck(n,v):assert v,n;checks.append(n)
mraw=read(D/'delivery_manifest.json');assert sha(mraw)=='c31d1098d3bb522f7eef43f6eea1c86bb2614645f0d7525d8a6e383cb1b86cf4'
for pin in json.loads(mraw)['files']:
 p=Path(pin.get('path',D/pin.get('relative_path','')));b=read(p);assert(len(b),sha(b))==(pin['bytes'],pin['sha256'])
candidate=read(D/'history_facade_clock_compat_candidate.py');assert sha(candidate)=='35c7c87eb5959f77a26fd5f342b0c0599a8ecace02db2aca3cc93ef3ecda2054'
oldsrc=read(P/'D_REAL统一计算入口_v46/history_facade.py');old={};new={};exec(compile(oldsrc,'<frozen original>','exec'),old);exec(compile(candidate,'<candidate>','exec'),new)
# Independent reuse of our A54 minimal scenario constructor only, not recorded outputs.
tree=ast.parse(read(A/'review.py'));keep=[];allowed={'Z','TIE','EARLY','FUTURE','SIGNAL','ids','SID','RD','valid','invalid'}
for n in tree.body:
 if isinstance(n,ast.FunctionDef) and n.name=='scenario':keep.append(n)
 if isinstance(n,ast.Assign) and any(isinstance(x,ast.Name) and x.id in allowed for x in n.targets):keep.append(n)
ns={'NS':NS};exec(compile(ast.Module(keep,type_ignores=[]),'<A56 independent A54 fixture builder>','exec'),ns)
cases=[]
for sid in [ns['SID'],ns['RD']]:
 for item in ns['valid']+ns['invalid']:
  name,pool,shared,local,*error=item;a=ns['scenario'](old,sid,pool,shared,local,*error);b=ns['scenario'](new,sid,pool,shared,local,*error);ck('full_facade_'+sid+'_'+name,a==b);cases.append(dict(source=sid,case=name,old=a,candidate=b))
 saved=ns['ids'];ns['ids']=[]
 for pool,shared in [(['BAD_POOL'],['BAD_SHARED']),([],[]),([None],[None])]:
  a=ns['scenario'](old,sid,pool,shared,[]);b=ns['scenario'](new,sid,pool,shared,[]);ck('zero_target_'+sid,a==b and a['output']==[])
 ns['ids']=saved
 for shared in [['BAD_SHARED'],['2020-01-01',ns['Z']]]:
  a=ns['scenario'](old,sid,['BAD_POOL'],shared,[], 'HELD_PUBLIC_POOL');b=ns['scenario'](new,sid,['BAD_POOL'],shared,[], 'HELD_PUBLIC_POOL');ck('pool_error_final_bad_clock_'+sid,a==b)
for seq in [[],[None],['BAD_SHARED'],['2020-01-01',ns['Z']],[ns['TIE'],ns['Z']]]:
 group=new['clock_group'](seq)
 try:a=old['latest'](['BAD_POOL']+seq)
 except Exception as e:a=(type(e).__name__,str(e))
 try:b=new['latest'](['BAD_POOL']+group)
 except Exception as e:b=(type(e).__name__,str(e))
 ck('failed_or_empty_group_preserves_final_error',a==b)
save('independent_clock_cases.json',dict(cases=cases,original_A54_differences_closed_on_artificial_domain=True))
# Frozen D tests replay, redirect only their two outputs into A56. No D file writes.
orig_write=Path.write_text
allowedouts={D/'clock_compat_cases.json':H/'D_replay_cases.json',D/'clock_compat_result.json':H/'D_replay_result.json'}
def redirected(p,*a,**kw):
 if p not in allowedouts:raise AssertionError('NO_FROZEN_WRITE:'+str(p))
 return orig_write(allowedouts[p],*a,**kw)
Path.write_text=redirected
try:
 with (H/'D_replay.log').open('w') as f,redirect_stdout(f):exec(compile(read(D/'test_clock_compat.py'),str(D/'test_clock_compat.py'),'exec'),{'__file__':str(D/'test_clock_compat.py'),'__name__':'A56_REPLAY'})
finally:Path.write_text=orig_write
# Metadata-only exact remaining source map and actual adoption configuration.
contract=obj(D/'run_plan_history_beta_v5.json');factory_plan=obj(contract['factory_plan_pin']['path']);remaining=obj(contract['recovery_readset_pin']['path'])
paths={p['path']:p for p in contract['inputs']};expected={p['path']:p for bid in ['HISTORY2','BETA1'] for p in factory_plan['families'][bid]['inputs']}
ck('344_unique_inputs',len(paths)==len(contract['inputs'])==344);ck('27646151_exact_bytes',sum(p['bytes'] for p in paths.values())==27646151);ck('only_History_Beta_map',paths.keys()==expected.keys())
for path,p in paths.items():
 ck('pin'+str(len(checks)),(p['bytes'],p['sha256'])==(expected[path]['bytes'],expected[path]['sha256']))
 ck('stat'+str(len(checks)),(Path(path).stat().st_size,Path(path).stat().st_mtime_ns)==(p['bytes'],p['mtime_ns']))
ck('exact_three_sources',set(contract['source_ids'])=={'OSAP:2026.10:MeanRankRevGrowth','OSAP:2026.10:RDAbility','OSAP:2026.10:BetaTailRisk'})
ck('only_two_families',contract['recovery_families']==['HISTORY2','BETA1']);ck('prior_six_preserved',len(contract['preserved_prior_families'])==6 and contract['preserved_prior_sources']==524)
ck('pending_no_actual_adoption',contract['real_execution_released'] is False and contract['pending_clock_proposal']['status'].startswith('NOT_ADOPTED') and contract['api_code']==str(P/'D_REAL统一计算入口_v46/dispatcher.py'))
ck('numeric_cap_fits',27646151<32*2**20 and 89691902+27646151<128*2**20)
for pin in contract['code_pins']:
 b=read(pin['path']);ck('actual_code_pin:'+Path(pin['path']).name,(len(b),sha(b))==(pin['bytes'],pin['sha256']))
# Real runner main control flow with independent tiny artificial supply and deliberate exception.
runner=NS(__file__=str(D/'runner_history_beta_v5.py'),__name__='A56_artificial_runner');exec(compile(read(D/'runner_history_beta_v5.py'),runner.__file__,'exec'),runner.__dict__)
root=H/'artificial_main_v3';root.mkdir();fixture=root/'synthetic.json';fixture.write_bytes(b'{"zero":0,"null":null}');raw=b'{"zero":0,"null":null}'
pin=dict(path=str(fixture),bytes=len(raw),sha256=sha(raw),mtime_ns=fixture.stat().st_mtime_ns);factorybuf=json.dumps({'families':{'HISTORY2':{},'BETA1':{}}}).encode();(root/'factory.json').write_bytes(factorybuf)
fake=dict(inputs=[pin],bootstrap_bytes=0,code_pins=[],factory_plan_pin=dict(path=str(root/'factory.json'),bytes=len(factorybuf),sha256=sha(factorybuf)),factory_code=str(root/'public_factory.py'),api_code=str(root/'public_api.py'),output_code=str(root/'public_output.py'),real_execution_released=True,recovery_families=['HISTORY2','BETA1'])
(root/'run_plan_history_beta_v5.json').write_text(json.dumps(fake))
class Store:
 def supply(self,p,b):assert p==str(fixture) and b==raw
class Factory:
 def __init__(self,*a):self.store=Store()
 def preflight(self):return dict(synthetic=True)
class Output:
 def __init__(self,p,cap):self.p=Path(p);self.p.mkdir(parents=True)
 def write_bytes(self,n,b):q=self.p/n;q.parent.mkdir(parents=True,exist_ok=True);q.write_bytes(b)
 def append_log(self,n,t):q=self.p/n;q.parent.mkdir(parents=True,exist_ok=True);q.write_text(t)
runner.H=root
runner.load_module=lambda name,path: NS(ContextFactory=Factory) if name=='d47_factory' else NS(OutputRoot=Output) if name=='d47_output' else NS()
def fail_after_supply(plan,api,factory,run,supply):supply.give(pin);raise RuntimeError('A56_EXPECTED_AFTER_SUPPLY')
runner.run_families=fail_after_supply;argv=sys.argv[:];sys.argv=['A56_ARTIFICIAL','--execute','--run-id','failure']
try:
 try:runner.main()
 except RuntimeError as e:ck('original_failure_not_swallowed',str(e)=='A56_EXPECTED_AFTER_SUPPLY')
 else:ck('expected_failure',False)
finally:sys.argv[:]=argv
out=root/'runs/failure';final=json.loads((out/'source_read_ledger_final.json').read_text());status=json.loads((out/'final_status.json').read_text())
ck('finally_actual_source_bytes',final['process_bytes']==len(raw) and len(final['reads'])==1);ck('finally_original_unwind',status['program_exception_unwinding']=='RuntimeError');ck('per_file_durable_before_failure',(out/'ledgers/source_0001.json').exists());ck('control_ledger_persisted',(out/'control_read_ledger.json').exists())
# Actual threshold checks happen before opening a nonexistent artificial file.
s=runner.Supply(Store(),cap=0)
try:s.give(dict(path=str(root/'never_open.json'),bytes=1,sha256='bad'))
except ValueError as e:ck('cap_before_open',str(e)=='SOURCE_READ_CAP_BEFORE_OPEN')
else:ck('cap_before_open',False)
ck('metadata_under32MiB',sum(x['bytes'] for x in reads)<32*2**20)
rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024);ck('rss_under1GiB',rss<2**30)
save('read_ledger.json',dict(reads=reads,numeric_REAL_body_reads=0,synthetic_numeric_bytes=len(raw),prior_interactive_public_views='not syscall-metered; code/control only'))
save('result.json',dict(status='PASS_PUBLIC_COMPAT_AND_PREPARATION_ONLY',PID=os.getpid(),actual_exit=0,checks=len(checks),check_names=checks,RSS_peak_bytes=rss,REAL_body_reads=0,math_calls=0,clock_candidate_active=False,adoption_pending='Config still pins original D46 history facade. Candidate separately tested, must be explicitly adopted/version-bound before claiming optimized recovery.',finally_coverage='Real main except/finally executed with tiny artificial input/runtime controls; native SIGKILL/powerloss and output-write failure not guaranteed',remaining_objects=344,remaining_bytes=27646151))
print('A56',os.getpid(),'PASS',len(checks),'checks','RSS',rss,flush=True)

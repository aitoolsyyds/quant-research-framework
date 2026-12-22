from pathlib import Path
from contextlib import contextmanager
from unittest.mock import patch
import importlib.util,sys,json,hashlib,os
sys.dont_write_bytecode=True
Q=Path(__file__).resolve().parent;A=Q.parent;B=A.parent/'B_阶段6统一调用_v20';G=B/'guard_overlay_v20_1'
def save(n,x):(Q/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
readyb=(G/'CODE_READY.json').read_bytes();assert hashlib.sha256(readyb).hexdigest()=='492eaec8c7517093a96bedcfea0ac2126e0864fc52217d29b676ab5675cb3fdf';ready=json.loads(readyb);active=json.loads((B/'ACTIVE_RELEASE.json').read_text());assert active['active_CODE_READY']['sha256']==hashlib.sha256(readyb).hexdigest();bindings=[]
for e in [*json.loads((G/'delivery_manifest.json').read_text())['files'],active['active_entry'],active['baseline_CODE_READY'],active['baseline_manifest']]:
 p=Path(e['path']);st=p.stat();b=p.read_bytes();assert len(b)==e['bytes']and hashlib.sha256(b).hexdigest()==e['sha256'];bindings.append(dict(**e,mtime_ns=st.st_mtime_ns))
private=set(json.loads((A/'producer_binding.json').read_text())['private_result_paths']);attempts=[]
def audit(event,args):
 if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):return
 p=Path(args[0]).resolve();mode=str(args[1]);flags=args[2]or 0;write=any(x in mode for x in ['w','a','x','+'])or bool(flags&(os.O_WRONLY|os.O_RDWR))
 if write and str(p).startswith('/Users/LOCAL_USER/Documents/项目/量化研究/')and not p.is_relative_to(Q):raise PermissionError('OUTSIDE_OVERLAY_QA_WRITE')
 if not write and(str(p)in private or(p.suffix in ['.parquet','.csv','.gz','.zip','.npz']and not p.is_relative_to(Q))):attempts.append(str(p));raise PermissionError('PRIVATE_NOT_AUTHORIZED')
sys.addaudithook(audit)
sp=importlib.util.spec_from_file_location('A35_actual_active_overlay',G/'active_api.py');m=importlib.util.module_from_spec(sp);sys.modules[sp.name]=m;sp.loader.exec_module(m)
r=m.Registry();plan=json.loads((B/'beta_payload_plan.json').read_text());sid=plan['source_id'];rec=r.data['records'][sid];rt=rec['routes'][0];call=r.call(sid,source_version=rec['source_version'],project_version=rt['project_version'],input_basis=rt['input_basis'],parameters=rt['parameters'],variant_key=rt.get('variant_key'));binding=dict(role='daily_ret',fields=['stocks.closeadj','stocks.date'],output_unit=plan['unit'])
# First real public negative path: no AUTH read or data read, actualactiveentry called.
try:m.consume_fixed([call],scope=m.SCOPE,execution=dict(authorization=dict(path=str(Q/'not_controller.json'),bytes=0,sha256='0'*64),output_root=str(Q/'never'),resume=False),beta_binding=binding)
except ValueError as e:assert str(e)=='EXACT_V20_CONTROLLER_ADOPTION'
else:raise AssertionError('fakeauthority')
# Positive helper uses actual frozen files, no simulated content.
base_ready=json.loads((B/'CODE_READY.json').read_text());actualmanifest=m.bound_manifest(base_ready,B/'code_manifest.json');assert actualmanifest['files']
rb,rtxt=Path.read_bytes,Path.read_text;originalbound=m.bound_manifest;results=[]
for kind in ['normal','wrong_sha','wrong_bytes','wrong_path','missing_guard_addendum']:
 events=[]
 authority=dict(status='ARTIFICIAL_CONTROL_PATH_FIXTURE_NOT_CONTROLLER_ADOPTION',CODE_READY=m.pin(B/'CODE_READY.json'),guard_addendum=m.pin(G/'CODE_READY.json'))
 if kind=='missing_guard_addendum':authority.pop('guard_addendum')
 virtual=json.dumps(authority).encode();ap=dict(path=str(m.AUTH.resolve()),bytes=len(virtual),sha256=hashlib.sha256(virtual).hexdigest())
 changed=json.loads(json.dumps(base_ready))
 if kind=='wrong_sha':changed['code_manifest']['sha256']='0'*64
 if kind=='wrong_bytes':changed['code_manifest']['bytes']+=1
 if kind=='wrong_path':changed['code_manifest']['path']=str(Q/'other_manifest.json')
 def readbytes(p,*a,**kw):
  if p.resolve()==m.AUTH.resolve():return virtual
  return rb(p,*a,**kw)
 def readtext(p,*a,**kw):
  if p.resolve()==m.AUTH.resolve():return virtual.decode()
  if p.resolve()==(B/'CODE_READY.json').resolve():return json.dumps(changed)
  return rtxt(p,*a,**kw)
 def tracedbound(*a,**kw):events.append('BOUND_MANIFEST_EXECUTED');return originalbound(*a,**kw)
 class FakeReader:
  def consume(self,*a,**kw):events.append('DUMMY_READER_REACHED_NO_REAL_CONSUMPTION');return {'ARTIFICIAL_TEST_ONLY':True}
 @contextmanager
 def dummyreader():
  events.append('DELEGATION_CONTEXT_ENTERED');yield FakeReader()
 execution=dict(authorization=ap,output_root=str(Q/'unused_output'),resume=False)
 with patch.object(Path,'read_bytes',readbytes),patch.object(Path,'read_text',readtext),patch.object(m,'bound_manifest',tracedbound),patch.object(m,'exact_internal_modules',dummyreader):
  try:res=m.consume_fixed([call],scope=m.SCOPE,execution=execution,beta_binding=binding);error=None
  except ValueError as e:error=str(e)
 if kind=='normal':assert events==['BOUND_MANIFEST_EXECUTED','DELEGATION_CONTEXT_ENTERED','DUMMY_READER_REACHED_NO_REAL_CONSUMPTION']and error is None
 elif kind=='missing_guard_addendum':assert error=='ACTIVE_OVERLAY_AND_BASE_READY_REQUIRED'and events==[]
 else:assert error=='CODE_READY_TO_CODE_MANIFEST_EXACT_PIN'and events==['BOUND_MANIFEST_EXECUTED']
 results.append(dict(case=kind,error=error,events=events,private_read_attempts=0))
assert not attempts
for e in bindings:
 p=Path(e['path']);s=p.stat();assert(s.st_size,s.st_mtime_ns)==(e['bytes'],e['mtime_ns'])
save('input_bindings.json',dict(overlay_ready_sha256=hashlib.sha256(readyb).hexdigest(),files=bindings,producer_drift=False,baseline_A35_manifest_unchanged=True));save('result.json',dict(status='PASS_TARGETED_OVERLAY_RUNTIME_LINK_PUBLIC_QA',PID=os.getpid(),exit=0,actual_negative_fakeauthority=True,actual_bound_manifest_positive=True,active_entry_runtime_cases=results,simulation_boundary='VirtualAUTHbytes anddummyinnerreader are explicit public control-path fixtures; no real receipt created/adopted or private consumer executed. Actual bound_manifest logic unchanged and run throughconsume_fixed.',private_attempts=attempts,REAL_reads=0,baseline1633checks_rerun=False,issue_observed=False));print('PASS overlay 5 active-entry controlpath cases +2 actual public boundary checks; private0')

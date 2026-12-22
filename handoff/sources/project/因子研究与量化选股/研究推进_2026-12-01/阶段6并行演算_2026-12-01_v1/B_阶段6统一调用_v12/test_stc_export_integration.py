from pathlib import Path
from fractions import Fraction as F
from unittest.mock import patch
from types import SimpleNamespace
import json,importlib.util,inspect,os,hashlib,sys
from api import H,Registry,calculate_batch,canonical
import stc_adapter as active
T=H/'tests/STC_public';T.mkdir(parents=True,exist_ok=True);checks=[]
class Box:
 bits=256
 def __init__(self,a,b):self.a,self.b=a,b
 def fractions(self):return self.a,self.b
 def record(self):return dict(lo=str(self.a),hi=str(self.b),bits=self.bits,origin='ARTIFICIAL')
def z(a,b):return dict(state='CERTIFIED',outputs=[Box(a,b)],first_branches=[],certificates=[])
S=1<<256;rad=((F(1,10**12)+F(1,10**10))*S).__floor__();counter=z(F(S-rad,S),F(S+rad,S))
oldpath=H.parent/'B_阶段6统一调用_v3/stc_adapter.py';sp=importlib.util.spec_from_file_location('_old_stc_diag',oldpath);old=importlib.util.module_from_spec(sp);sp.loader.exec_module(old)
assert old.endpoint(counter)[1]=='CERTIFIED_RATIONAL_TARGET';new=active.endpoint(counter);assert new[0]is None and new[1]=='HOLD_ENCLOSURE_FLOAT_EXPORT_BOUND'and new[2]['export_certificate']['endpoint_checks']==[False,True];checks.append('PRESERVED_MIDPOINT_COUNTEREXAMPLE_REJECTED_BY_ACTUAL_BOUND_A22_COMPONENT')
for a in [F(-100),F(-1),F(0),F(1),F(100)]:
 out=active.endpoint(z(a,a));assert out[0]==float(a)and out[1]=='CERTIFIED_RATIONAL_TARGET';checks.append('EXACT_POINT_'+str(a))
assert active.endpoint(dict(state='UNRESOLVED_RANGE',unresolved_range='ARTIFICIAL'))[:2]==(None,'HOLD_UNCERTIFIED_RANGE');checks.append('UNRESOLVED_RANGE_HELD')
bad=z(F(0),F(0));bad['outputs'][0].bits=512
try:active.endpoint(bad)
except ValueError:checks.append('WRONG_BITS_REJECTED')
else:raise AssertionError('WRONG_BITS')
wrapper,bindings=active.public_bindings();assert inspect.getsourcefile(wrapper.certify_interval)==bindings['core']['path'];checks.append('ACTUAL_FUNCTION_FILE_SHA_BINDING_A22_NOT_COPIED_FORMULA')
r=Registry();routes=r.routes('TALIB::STC');calls=[r.call('TALIB::STC',source_version=r.data['records']['TALIB::STC']['source_version'],project_version=t['project_version'],input_basis=t['input_basis'],parameters=t['parameters'],variant_key=t.get('variant_key'))for t in routes];commands=[]
def fake(command,**kw):
 commands.append(dict(command=command,request=json.loads(kw['input'])));return SimpleNamespace(returncode=0,stdout=json.dumps(dict(rows=[],receipt=dict(test_only='METADATA_DISPATCH_NOT_REAL_WORKER'))),stderr='')
with patch('api.subprocess.run',fake):calculate_batch(calls,registry=r)
assert len(commands)==1 and Path(commands[0]['command'][-1]).resolve()==(H/'worker.py').resolve();checks.append('FIXED_STC_METADATA_ROUTE_POINTS_TO_CURRENT_WORKER_NOT_FROZEN_V3')
# Verify actual Stage5 guards with public metadata. No source/price/interval body opens.
import worker
entry=worker.RUN/'阶段5顺序数据验收/A_阶段5统一入口收尾_v1/reader.py';sys.path.insert(0,str(entry.parent));rd=worker.module('_stc_public_stage5',entry).Stage5Reader()
for c,t in zip(calls,routes):worker.guards(dict(t,_sid=c['source_id']),rd)
assert worker.GUARDS;checks.append('ACTUAL_STC_STAGE5_ROLE_GUARD_ALLOW_BEFORE_ANY_PAID_BODY')
result=dict(status='PASS_PUBLIC_STC_COMPONENT_AND_METADATA_ROUTING_ONLY',PID=os.getpid(),checks=checks,actual_component_file=bindings['wrapper'],actual_core_file=bindings['core'],engineering_version=active.ENGINEERING_VERSION,guards=worker.GUARDS,metadata_dispatch=commands,real_interval_reads=0,price_reads=0,STC_recurrence_calls=0,old689_acceptance_reused=bindings['root_receipt'],full_real_fixed_worker_run=False)
(T/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');(T/'counterexample_proof.json').write_text(json.dumps(new[2],ensure_ascii=False,indent=2)+'\n');print('PASS',len(checks))

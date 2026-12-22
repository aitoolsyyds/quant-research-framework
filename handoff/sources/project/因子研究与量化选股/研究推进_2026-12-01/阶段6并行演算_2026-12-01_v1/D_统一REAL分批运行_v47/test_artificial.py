"""SYNTHETIC supply/commit tests, not factor mathematics or REAL runtime acceptance."""
import sys
sys.dont_write_bytecode=True
from pathlib import Path
import hashlib,json,gzip,os,time,resource
from fractions import Fraction
from decimal import Decimal
import runner as r
H=Path(__file__).resolve().parent
checks=[]
def check(name,ok):
 if not ok:raise AssertionError(name)
 checks.append(name)
def reject(name,fn,kind):
 try:fn()
 except kind:checks.append(name);return
 raise AssertionError(name)
factorymod=r.load_module('d47_test_store',r.N/'B_D46真实供给工厂_v39/context_factory.py')
outmod=r.load_module('d47_test_out',r.N/'B_阶段6统一调用_v18/output_handling.py')
root=H/'artificial_run2'
if root.exists():raise ValueError('ARTIFICIAL_ROOT_EXISTS')
root.mkdir()
shared=root/'synthetic_shared.json';shared.write_bytes(b'{"synthetic":true,"cell":0}')
pin={'path':str(shared),'bytes':shared.stat().st_size,'sha256':r.sha(shared.read_bytes())}
plan={'families':{b:{'source_ids':['SYNTHETIC:'+b],'inputs':[pin]}for b in r.ORDER}}
store=factorymod.SupplyStore(plan);supply=r.Supply(store)
class Factory:
 def __init__(self):self.store=store;self.live=[];self.releases=[];self.prepares=0
 def describe(self,b):return {'batch':b,'origin':'ARTIFICIAL_SYNTHETIC'}
 def prepare(self,b):self.live.append(b);self.prepares+=1;return self.store.value(pin)
 def release(self,b):
  self.live[:]=[x for x in self.live if x!=b];self.releases.append(b);self.store.decoded.clear()
f=Factory()
values=[Fraction(-7,3),Decimal('123456789.123456789012345678901234567890'),0,None,Fraction(2,7),Decimal('-0.000'),9,0.1]
class API:
 fail=None
 def scope(self,meta,origin):return {'contexts':meta}
 def request(self,sid,scope):return {'source_id':sid,'security_ids':['SYNTHETIC:1'],'components':['raw']}
 def calculate_real(self,requests,factory,scope):
  b=next(iter(scope['contexts']))
  if self.fail==b:raise RuntimeError('INJECTED_ARTIFICIAL_FAILURE')
  prepared=factory.prepare(b)
  assert prepared['synthetic'] is True
  value=values[list(r.ORDER).index(b)]
  rows=[{'source_id':requests[0]['source_id'],'security_id':'SYNTHETIC:1','component_id':'raw','raw_value':value,'state':'SOURCE_NULL'if value is None else 'FINITE','signal_available_at':'2021-01-04T21:00:00+00:00','latest_input_available_at':'2020-12-31T21:00:00+00:00','origin':'ARTIFICIAL_SYNTHETIC','locator':{'source':'synthetic'}}]
  return rows,{'synthetic':True,'expected_keys':1,'actual_keys':1}
api=API();run=r.Run(root/'success',outmod.OutputRoot,2*r.MiB)
r.run_families(plan,api,f,run,supply)
check('8 transport families committed',len(run.committed)==8)
check('shared source once',len(supply.ledger)==1 and supply.bytes==pin['bytes'])
check('each context released',len(f.releases)==8 and not f.live and not store.decoded)
for i,b in enumerate(r.ORDER):
 commit=json.loads((root/'success/commits'/f'{b}.json').read_text())
 p=root/'success'/commit['parts'][0]['path'];raw=p.read_bytes();check('part sha '+b,r.sha(raw)==commit['parts'][0]['sha256'])
 value=json.loads(gzip.decompress(raw))['raw_value']
 want=values[i]
 if type(want)is Fraction:check('exact fraction '+b,Fraction(value['numerator'],value['denominator'])==want)
 elif type(want)is Decimal:check('exact decimal '+b,Decimal(value['value']).as_tuple()==want.as_tuple())
 elif type(want)is float:check('float bits '+b,float.fromhex(value['value']).hex()==want.hex())
 else:check('int/null '+b,type(value)is type(want) and value==want)
reject('existing run preserved',lambda:r.Run(root/'success',outmod.OutputRoot,2*r.MiB),ValueError)
missing=factorymod.SupplyStore(plan)
reject('missing supply no fallback',lambda:missing.value(pin),KeyError)
reject('wrong SHA refused',lambda:missing.supply(str(shared),b'X'*pin['bytes']),ValueError)
# Known failure after two complete commits. No automatic replay; release still executes.
api.fail=r.ORDER[2];f2=Factory();run2=r.Run(root/'failure',outmod.OutputRoot,2*r.MiB)
try:r.run_families(plan,api,f2,run2,supply)
except RuntimeError as e:
 run2.write('failure.json',r.dumps({'synthetic':True,'error':str(e),'committed':run2.committed,'phase':run2.phase,'exit':1}))
check('failure retains exact 2 commits',run2.committed==list(r.ORDER[:2]))
check('failed no third commit',not(root/'failure/commits'/f'{r.ORDER[2]}.json').exists())
check('raw buffers reused across attempts',supply.bytes==pin['bytes'])
small=outmod.OutputRoot(root/'output_cap',5)
reject('prewrite output cap',lambda:small.write_bytes('too_big',b'123456'),ValueError)
check('cap no partial file',not(root/'output_cap/too_big').exists())
reject('path escape',lambda:small.write_bytes('../escape',b'x'),ValueError)
result={'status':'PASS_ARTIFICIAL_TRANSPORT_ONLY','checks':len(checks),'names':checks,'pid':os.getpid(),'actual_exit':0,'synthetic_source_bytes':supply.bytes,'real_body_reads':0,'factor_math_calls':0,'real_API_calls':0,'note':'Fake API tests orchestration only; B39 real SupplyStore and frozen OutputRoot used. Not mathematical/API REAL acceptance.'}
(H/'artificial_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
print(json.dumps({'checks':len(checks),'pid':os.getpid(),'status':result['status']}),flush=True)

from pathlib import Path
from types import SimpleNamespace as NS
from copy import deepcopy
from datetime import datetime
import json,sys,hashlib,ast,gzip,pickle,io,os,re,math
import numpy as np
import pandas as pd
H=Path(__file__).resolve().parent;P=H.parent;B=P/'B_D46真实供给工厂_v39';reads=[];calls=[];checks=[];errors=[];attempts=[]
def rd(p):
 b=Path(p).read_bytes();reads.append(dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest()));return b
def ck(ok,n):
 checks.append(n)
 if not ok:errors.append(n)
def loadcode(name,p):
 m=NS(__file__=str(p));exec(compile(rd(p),str(p),'exec'),m.__dict__);return m
plan=json.loads(rd(B/'active_factory_plan.json'));original={p['path'] for f in plan['families'].values() for p in f['inputs']}
def audit(event,args):
 if event=='open' and isinstance(args[0],(str,bytes)) and str(Path(os.fsdecode(args[0])).resolve()) in original:attempts.append(os.fsdecode(args[0]));raise AssertionError('NO_REAL_INPUT')
sys.addaudithook(audit)
k=loadcode('k',B/'context_factory.py');side=loadcode('side',P/'B_动态月度两项供给侧表_v38/sidecar_reader.py')
# Use actual pure RealContext constructor, avoiding Runtime.__init__ and all factor imports.
src=rd(P/'C_REAL动态截面34接入_v47/runtime.py').decode();tree=ast.parse(src);nodes=[n for n in tree.body if isinstance(n,(ast.FunctionDef,ast.ClassDef)) and n.name in ['aware','RealContext']]
env={'re':re,'datetime':datetime};exec(compile(ast.Module(nodes,type_ignores=[]),'<A51 actual pure RealContext>','exec'),env)
ids=['SHARADAR:990411','SHARADAR:990412'];at='2021-01-04T21:00:00+00:00';months=[f'{y}{m:02d}' for y in range(2017,2021) for m in range(1,13) if '201711'<=f'{y}{m:02d}'<='202012']
cal=[dict(period_id=m,close_at='2020-12-31T21:00:00+00:00',input_ready_at=at) for m in months]
sched=dict(period_id='202012',asof_index=37,signal_available_at=at,output_ids=ids)
common=dict(native_axis=ids,calendar=cal,pools=[{} for m in months],schedule=sched,source_refs=[],snapshots=[],security_index_pin={})
data={p['path']:[] for f in plan['families'].values() for p in f['inputs']};fake=deepcopy(plan)
for bid,fam in fake['families'].items():
 for pin in fam['inputs']:
  path=pin['path'];name=Path(path).name
  if name=='qualification_context.json':data[path]=dict(members=[990411,990412])
  elif name=='sessions.csv':data[path]=[dict(session_date='2021-01-04',close=at)]
  elif name=='security_master_selected.csv':data[path]=[dict(security_id='SHARADAR:'+str(i),currency='USD') for i in fam['scope']['ids']]
  elif name=='input_contexts.json':data[path]=[dict(security_id='SHARADAR:'+str(i),decision_at=at,facts=[{'literal':9}],unclocked_candidates=[]) for i in fam['scope']['ids']]
  if bid=='BETA1':
   if pin['role']=='ACCEPTED_REFERENCE_MONTH_INPUT_NOT_FINAL_BETA_OUTPUT':data[path]=dict(month=pin['month'],reference_assumed_at=at,status='ARTIFICIAL_CONTROL')
   elif path.endswith('.parquet'):data[path]=[dict(permaticker=990411,month='2020-12',return_value=None),dict(permaticker=990411,month='2020-11',return_value=0.0)]
dyn=fake['families']['DYNAMIC34'];dyn['header_binding']['output_ids_by_source']['OSAP:2026.10:MomRev']=ids;fake['dynamic_monthly_source_refs']=[]
for pin in dyn['inputs']:
 path=pin['path'];name=Path(path).name
 if pin.get('phase')=='daily' and path.endswith('.json'):data[path]=dict(native_axis=ids,calendar=cal,pools=[{} for m in months],schedule=sched,source_readset=[])
 elif path.endswith('.npz'):
  data[path]=dict(native_ids=np.array([990411,990412]),ordinals=np.arange(76).reshape(2,38),field_issue_mask=np.zeros((2,38),dtype=np.int64),bad_clock=np.zeros((2,38),dtype=bool),common_unit_ready=np.ones((2,38),dtype=bool),**{f:np.full((2,38),0.0 if f=='volume' else 13.5) for f in ['open','high','low','close','volume']})
 elif name=='monthly_common_context.json':data[path]=common
 elif name=='monthly_cells.parquet':data[path]=[dict(native_id=n,month_index=t,period_id=m,price_value=13.5,price_state='VALID',price_callback_clock=at,price_source_ordinal=t,volume_value=0.0,volume_state='VALID',volume_callback_clock=at,volume_record_present=True,volume_known=True,volume_locator_month=m,volume_status='VALID_STRICT_MONTH') for n in ids for t,m in enumerate(months)]
 elif name=='native_counts.parquet':data[path]=[dict(native_id=n,observed_count_lower=0,observed_count_upper=None,lower_callback_clock=at,lower_source_ordinal=None,upper_source_min_date=None) for n in ids]
state=dict(origin='REAL',formula_values=0,target=list(range(2590)),index=NS(sessions=pd.DataFrame(dict(session_date=['2020-12-31','2021-01-04'],close_at=['2020-12-31T21:00:00+00:00',at])),notices=pd.DataFrame(columns=['filing_date'])),snapshots={},coverage={})
for pin in fake['families']['HISTORY2']['inputs']:
 if pin['path'].endswith('.pkl.gz'):data[pin['path']]=gzip.compress(pickle.dumps(state))
class Store:
 def __init__(self):self.decoded={}
 def value(self,p):return data[p['path']]
class R:
 def context(self,records,*,test_only=False):calls.append(('context',test_only));return NS(records=records)
 def prepare(self,*args,test_only=False):calls.append(('prepare',len(args),test_only));self.arguments=args
 def parse(self,*args):calls.append(('parse',len(args)));return ('FF3_SYNTHETIC','MONTHRF_SYNTHETIC','CAL_SYNTHETIC')
def loader(name,path):
 calls.append(('load',name))
 if name=='_B39_DYNAMIC_RUNTIME':return NS(RealContext=env['RealContext'])
 if name=='_B39_B38_READER':return side
 if name=='_B39_D43_INPUT_DEFINITIONS':return NS(old=NS(load_index_module=lambda:calls.append(('register_exact_class_only',))))
 return NS(Runtime=R,Engine=R,NativeRuntime=R,SelectedFiscalContext=lambda *args:NS(args=args),RealFinancialContext=lambda *args:NS(args=args))
f=k.ContextFactory(fake,None,store=Store(),loader=loader)
for bid in fake['families']:
 o=f.prepare(bid);ck(f.prepare(bid)is o and f.prepare_counts[bid]==1,'actual_builder_shared_'+bid)
 if bid=='DYNAMIC34':
  ck(o['contexts']['daily'].leaf_provider(ids[0],0,'volume')[0]==0.0,'actual_daily_leaf_zero')
  ck(o['contexts']['monthly'].count_provider(ids[0],37)[:2]==(0,None),'actual_monthly_count37')
  try:o['contexts']['monthly'].count_provider(ids[0],36)
  except ValueError:ck(True,'actual_monthly_count36_reject')
  else:ck(False,'actual_monthly_count36_reject')
 if bid=='FISCAL162':ck(len(o['contexts'])==5 and all(v.args[-1]=='REAL' for v in o['contexts'].values()),'fiscal_all5_contexts_no_normalization')
 if bid=='BETA1':ck(len(o['tail_by_month'])==277 and all(rows[0]['month']=='2020-11' and rows[0]['return_value']==0.0 and rows[-1]['return_value']is None for rows in o['target_histories'].values()),'beta_277_sorted_no_null_compression')
 if bid=='HISTORY2':ck(o['notice_clock']('2020-12-31')==at,'history_strict_nextsession_notice')
 f.release(bid);ck(bid not in f.prepared,'release_'+bid)
ck(not attempts,'zero_real_body_attempts')
out=dict(status='PASS_ARTIFICIAL_BUILDER_CONTROLS' if not errors else 'ISSUES',PID=os.getpid(),checks=checks,failures=errors,calls=calls,prepare_counts=f.prepare_counts,numeric_body_reads=0,read_ledger=reads,scope='Actual eight _prepare branches, actual pure RealContext constructor + B38 MonthlySupply; other runtime classes/mathematics explicitly replaced by independent controls. Not REAL prepare nor numerical validation.')
(H/'builder_result.json').write_text(json.dumps(out,ensure_ascii=False,indent=2,default=str)+'\n');print('BUILDERS',os.getpid(),len(checks),errors,flush=True);sys.exit(bool(errors))

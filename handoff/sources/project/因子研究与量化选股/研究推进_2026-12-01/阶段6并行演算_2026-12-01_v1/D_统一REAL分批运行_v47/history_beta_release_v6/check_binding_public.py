"""Public literal-output protocol test. No REAL constructor/data/mathematical core."""
from pathlib import Path
from types import SimpleNamespace as NS
import importlib.util,sys,json,hashlib,os
H=Path(__file__).resolve().parent;config=json.loads((H/'run_plan_history_beta_v6.json').read_text())
source_paths={x['path']for x in config['inputs']};opens=[]
def guard(event,args):
 if event=='open'and isinstance(args[0],(str,bytes)):
  p=str(Path(args[0]).resolve())
  if p in source_paths:opens.append(p);raise AssertionError('NO_NUMERIC_BODY_BINDING_TEST')
sys.addaudithook(guard)
def load(n,p):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);sys.modules[n]=m;s.loader.exec_module(m);return m
sys.path.insert(0,str(Path(config['api_code']).parent));api=load('d47_v6_public_api',config['api_code']);beta=api.family_adapters.beta_facade;beta_function=beta.calculate
binding=load('d47_v6_public_binding',H/'runtime_binding.py');record=binding.bind(api,config['active_clock_candidate']);candidate=api.family_adapters.history_facade
assert candidate.__file__==config['active_clock_candidate']['path']and api.family_adapters.beta_facade is beta and beta.calculate is beta_function
ids=['SHARADAR:990501','SHARADAR:990502'];clock='2020-12-31T20:00:00+00:00';calls=[]
class C:
 origin='REAL' # A54-style protocol stub only, never passed to REAL constructor/REAL dispatcher origin.
 def pool(self,m):return ids,None,[clock]
 def ranks(self,m):return {},None,[],[clock]
 def carrier(self,m,s):return ({'reportperiod':'2019-12-31'},'VALID_CARRIER'),[]
 def rdcohort(self,m):return {s:dict(reportperiod='2019-12-31',value=0,state='FINITE',reason='SYNTHETIC_LITERAL',current_input_cells=[],annual_inputs=[])for s in ids},None,[],[clock]
original=candidate.calculate
def observed(*args,**kw):calls.append(args[0]);return original(*args,**kw)
candidate.calculate=observed
rows=[]
try:
 for sid in config['source_ids']:
  if not sid.endswith(('MeanRankRevGrowth','RDAbility')):continue
  rec=api.catalog()['records'][sid];entry=api.catalog()['batches']['HISTORY2']['component_entry']['path']
  module=NS(__file__=entry,shared=NS(month=lambda p:202012),k=NS(month=lambda p:202000,carried_notice_reason=lambda *a:None),weighted_result=lambda *a:(0,'FINITE','SYNTHETIC_LITERAL',{'reportperiod':'2019-12-31'},[], '0'),SPECS={sid:(rec['effective_project_version'],)})
  obj={'module':module,'context':C(),'_d46_input_origin':'ARTIFICIAL_SYNTHETIC','notices':[]}
  q={'source_id':sid,'security_ids':ids,'score_period':'202012','signal_available_at':'2021-01-04T21:00:00+00:00'}
  z=api.family_adapters.calculate('HISTORY2',q,obj,{'origin':'ARTIFICIAL_SYNTHETIC'})
  assert len(z)==2 and all(x['origin']=='ARTIFICIAL'and x['raw_value']==0 for x in z);rows.extend(z)
finally:candidate.calculate=original
assert len(calls)==2 and len(rows)==4 and not opens
assert api.calculate_real.__globals__['family_adapters']is api.family_adapters
assert api.family_adapters.history_facade is candidate and candidate.calculate is original
assert api.family_adapters.beta_facade is beta and beta.calculate is beta_function
record.update(status='PASS_PUBLIC_BINDING_ACTUAL_ORIGINAL_ADAPTER_HISTORY_CALLS',PID=os.getpid(),actual_exit=0,history_calls=calls,synthetic_rows=4,dispatcher_adapter_same_object=True,history_function_code_path=original.__code__.co_filename,beta_function_code_path=beta_function.__code__.co_filename,source_body_reads=len(opens),REAL_constructor_calls=0,REAL_math_calls=0,limits='Original dispatcher shared adapter and candidate functions actually called with A54-style literal protocol stubs. Not complete REAL dispatcher math or reference proof.')
(H/'public_binding_result.json').write_text(json.dumps(record,ensure_ascii=False,indent=2)+'\n')
print(json.dumps({'PID':os.getpid(),'actual_exit':0,'candidate_calls':2,'synthetic_rows':4,'source_body_reads':0,'beta_unchanged':True}))

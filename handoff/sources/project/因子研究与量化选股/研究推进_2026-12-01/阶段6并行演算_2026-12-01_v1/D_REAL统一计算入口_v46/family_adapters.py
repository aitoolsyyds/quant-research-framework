"""Eight explicit effective-entry calls, not a result-file loader."""
from pathlib import Path
from datetime import datetime
import inspect
import history_facade,beta_facade
from support import catalog,BASE

def state(batch,native,raw):
 finite={'PRICE265':{'FINITE'},'MONTH56':{'FINITE'},'REFERENCE5':{'FINITE','VALID'},'DYNAMIC34':{'VALID'},'FISCAL162':{'FINITE'},'HISTORY2':{'FINITE'},'AGEFAM2':{'FINITE_VENDOR_OBSERVED_MONTH_COUNT','FINITE_PROJECT_MOMENTUM'},'BETA1':{'FINITE_EXACT_ONE_REGRESSOR_WITH_INTERCEPT'}}
 if native in finite[batch]:return 'FINITE'if raw is not None else'HELD'
 if native in ['HELD','REJECTED']:return native
 if str(native).startswith(('HELD','UNCERTIFIED','REJECTED','HOLD')):return 'HELD'
 known={'SOURCE_NULL','NULL','NO_OBSERVED_TARGET_MONTH','NO_OBSERVED_TARGET_HISTORY','NATIVE_VENDOR_LEFT_BOUNDARY_EXCLUDED','NOT_YOUNGEST_QUINTILE_OR_NO_BIN','LAG_MISSING_FILTERED_OR_UNKNOWN_RETURN','EXCLUDED_AGE_LT12','EXCLUDED_ABS_NOMINAL_LT5','NATIVE_LT72_VALID_PAIRS','LT72_PAIRS','SOURCE_STYLE_LEFT_BOUNDARY_EXCLUDED'}
 return 'SOURCE_NULL'if native in known else'HELD'

def calculate(batch,q,o,manifest):
 module=o['module'];expected=Path(catalog()['batches'][batch]['component_entry']['path']).resolve();actual=Path(module.__file__).resolve()
 if batch=='BETA1':expected=BASE/'D_市场共享投影与消费runner_v26/beta_v2_preparation_v1/native_policy.py'
 if actual!=expected:raise ValueError('EXACT_EFFECTIVE_COMPONENT_MODULE')
 sid=q['source_id'];ids=q['security_ids'];public=manifest['origin']=='ARTIFICIAL_SYNTHETIC'
 if batch in ['PRICE265','MONTH56','REFERENCE5','DYNAMIC34']and Path(inspect.getfile(type(o['runtime']))).resolve()!=expected:raise ValueError('EXACT_RUNTIME_CLASS_NOT_QUERY_OR_FAKE_CALLABLE')
 if batch=='PRICE265':return o['runtime'].execute(sid,o['context'])
 if batch=='MONTH56':return [o['runtime'].calculate(sid,int(p.split(':')[1]))for p in ids]
 if batch=='REFERENCE5':return o['runtime'].calculate(sid)['rows']
 if batch=='AGEFAM2':
  if '_d46_result'in o:age,fam=o['_d46_result']
  else:
   age,fam=module.compute(o['rows'],o['targets'],o['month'],o['clock'],o['qualification_locator']);o['_d46_result']=(age,fam)
  rows=age if sid.endswith(':FirmAge')else fam
  out=[]
  for r in rows:
   row=dict(r,security_id='SHARADAR:'+str(r['permaticker']),project_version=r['version'],test_only=public,latest_input_available_at=r.get('assumed_available_at'))
   if row['latest_input_available_at']is None:row.update(value=None,status='HELD_MISSING_REQUIRED_AGEFAM_CLOCK')
   out.append(row)
  return out
 if batch=='DYNAMIC34':return o['runtime'].calculate(sid,o.get('contexts',{}).get('daily'if sid.startswith('FORMULAIC101:')else'monthly',o.get('context')))['rows']
 if batch=='FISCAL162':
  origin='ARTIFICIAL'if public else'REAL'
  return [module.calculate(module.request(sid,p,origin),o['contexts'][p],o['meta'])for p in ids]
 if batch=='HISTORY2':return history_facade.calculate(sid,o,ids,q['score_period'],q['signal_available_at'],manifest['origin'])
 if batch=='BETA1':return beta_facade.calculate(sid,o,ids,q['score_period'],q['signal_available_at'],manifest['origin'])
 raise ValueError('EXACT8_FAMILIES')

class InMemoryContextFactory:
 """Typed input payloads + reviewed pure builders; fingerprints come from actual supplied values."""
 def __init__(self,headers,builders,payloads):self.headers=headers;self.builders=builders;self.payloads=payloads;self.prepare_counts={}
 def describe(self,batch):return self.headers[batch]
 def fingerprint(self,batch):
  from support import digest
  return digest(self.payloads[batch])
 def prepared_fingerprint(self,batch,objects):
  from support import digest
  return digest(objects['_d46_prepared_payload'])
 def prepare(self,batch):
  self.prepare_counts[batch]=self.prepare_counts.get(batch,0)+1;payload=self.payloads[batch]
  if payload.get('data_origin')!=self.headers[batch]['origin']:raise ValueError('ACTUAL_TYPED_PAYLOAD_ORIGIN')
  objects=self.builders[batch](payload)
  if '_d46_prepared_payload'not in objects:raise ValueError('ACTUAL_PREPARED_LOGICAL_PAYLOAD_REQUIRED')
  objects['_d46_input_origin']=payload['data_origin'];return objects

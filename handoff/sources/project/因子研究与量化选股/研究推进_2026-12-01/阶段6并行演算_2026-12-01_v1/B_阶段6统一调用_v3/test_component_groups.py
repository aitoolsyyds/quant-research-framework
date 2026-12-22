"""Exact complete endpoint sets, no producer kernel used to obtain expected values."""
from pathlib import Path
from dataclasses import asdict
from decimal import Decimal,localcontext
from collections import Counter
import sys,json,hashlib,time,traceback,resource,os,datetime
from api import Registry,calculate_batch,canonical,checked
H=Path(__file__).resolve().parent

def expected_bulk(g,c,routes):
 data=json.loads(checked(g['expected_output']).read_text());out=[]
 for route in routes:
  selected=[e for e in data if e['source_id']==route['_sid']and e.get('execution_version','CANDLE_EXACT_FINITE_WINDOW_v1')==route['execution_version']]
  assert {e['native_security_id']for e in selected}==set(c['fixed_IDs'])and len(selected)==len(c['fixed_IDs'])
  for e in selected:
   value=e[route['primary_lane']];value=value['raw']if isinstance(value,dict)else value
   if value is None:values=[None]*len(route['outputs'])
   elif isinstance(value,list):values=value
   else:values=[value]
   assert len(values)==len(route['outputs'])
   state=e.get('value_status',e.get('status'))
   # Producer status mixed oracle-history diagnostics into endpoint input validity.
   # Those frozen diagnostics remain in root receipts, not recomputed or erased.
   if state.startswith(('SOURCE_','ENDPOINT_PASS_'))and value is not None:state='VALID'
   for component,v in zip(route['outputs'],values):
    if isinstance(v,str)and v.lower()in ['nan','inf','-inf']:v=None;state='HELD_NONFINITE_SOURCE_OUTPUT'
    out.append(dict(key=(route['_sid'],'SHARADAR:'+str(e['native_security_id']),c['endpoint'][:7].replace('-',''),route['route_id'],component),raw=v,state=state,clock=e.get('max_dependency_assumed_available'),diagnostic=e.get('value_status',e.get('status'))))
 return out

def expected_standard(g,c,routes):
 import pyarrow.parquet as pq
 finance=g['kind']in ['finance','osap_finance','asset_native'];byid={x['_sid']:x for x in routes};data=pq.read_table(checked(g['expected_output'])).to_pylist()if g['kind']in ['cross037','cross_formula']else json.loads((checked(g['expected_output'])if'expected_output'in g else Path(g['folder'])/('raw_values.json'if finance else'raw_results.json')).read_text());out=[]
 if 'alias_expected_output'in g:data+=json.loads(checked(g['alias_expected_output']).read_text())
 for e in data:
  if e['source_id']not in byid:continue
  rt=byid[e['source_id']];period=c.get('period',c.get('endpoint','2020-12-31')[:7].replace('-',''))
  out.append(dict(key=(e['source_id'],e['security_id']if finance else'SHARADAR:'+str(e['native_security_id']),str(e.get('period_id',period)).replace('-','')[:6],rt['route_id'],e['component_id']if finance else e['source_id']),raw=e['raw_value']if finance else e['raw'],state=e['value_status']if finance or g['kind']in ['cross037','cross_formula']else('VALID'if e['status']=='VALID_SHARED_PROJECT_ALIAS'else e['status']),clock=e['latest_input_available_at']if finance else e.get('max_dependency_assumed_available')))
 return out

def expected_C81(g,c,routes):
 import pyarrow.parquet as pq
 cache={};out=[]
 for rt in routes:
  v=rt['C81_variant'];b=v['numeric_output_artifact'];path=str(checked(b))
  if path not in cache:
   data=pq.read_table(path).to_pylist()if path.endswith('.parquet')else json.loads(Path(path).read_text());cache[path]=data['outputs']if isinstance(data,dict)else data
  selected=[x for x in cache[path]if x.get('source_id',rt['_sid'])==rt['_sid']and('variant_key'not in x or x['variant_key']==rt.get('variant_key'))]
  assert selected,'EMPTY_EXPECTED_CASE:'+rt['_sid']
  for e in selected:
   field=v['artifact_selector']['primary_value_field'];raw=e[field];state=e.get('value_status',e.get('validity'))
   if g['kind']=='rsqr':state='PROJECT_NUMERIC_FINITE'if raw is not None else'PROJECT_UNDEFINED'
   security=e.get('security_id','SHARADAR:'+str(e.get('native_security_id')));period=str(e.get('period_id','202012')).replace('-','')[:6]
   out.append(dict(key=(rt['_sid'],security,period,rt['route_id'],rt['_sid']),raw=raw,state=state,clock=e.get('signal_available_at')))
 return out

def expected_tail(g,c,routes):
 data=json.loads(checked(g['expected_output']).read_text());data=data['outputs']if isinstance(data,dict)else data;out=[]
 for rt in routes:
  for e in data:
   if e['source_id']!=rt['_sid']:continue
   style=g['tail_style'];component=e.get('component_id',rt['_sid']);value=e.get('raw_value',e.get('raw',e.get('native_raw')))
   if style=='prc':value=None if value is None else value[0]
   period=str(e.get('period_id','202012')).replace('-','')[:6];security=e.get('security_id','SHARADAR:'+str(e.get('native_security_id')))
   clock=e.get('latest_input_available_at',e.get('max_dependency_assumed_available',e.get('max_input_assumed_available')))
   if style in ['momrev','momvol']:clock=c['rank_reference_clock']
   out.append(dict(key=(rt['_sid'],security,period,rt['route_id'],component),raw=value,state=e.get('value_status',e.get('status')),clock=clock))
 return out

def expected_stc(g,c,routes):
 data=json.loads(checked(g['expected_output']).read_text());out=[]
 for rt in routes:
  selected=[x for x in data if x['execution_version']==rt['execution_version']];assert len(selected)==3
  for e in selected:out.append(dict(key=(rt['_sid'],'SHARADAR:'+str(e['native_security_id']),'202012',rt['route_id'],rt['_sid']),raw=e['raw'],state=e['state'],clock=e.get('max_dependency_assumed_available')))
 return out

def main():
 r=Registry();cap=json.loads((H/'capabilities.json').read_text())if(H/'capabilities.json').exists()else{};errors=[];allrows=[];allreceipts=[];results={};start=time.monotonic();selector=sys.argv[1:]
 for name,g in r.data['groups'].items():
  if selector and g['kind']not in selector and name not in selector:continue
  routes=[dict(rt,_sid=s)for s,record in r.data['records'].items()for rt in record['routes']if rt['group']==name];calls=[]
  for rt in routes:
   calls.append(r.call(rt['_sid'],source_version=r.data['records'][rt['_sid']]['source_version'],project_version=rt['project_version'],input_basis=rt['input_basis'],parameters=rt['parameters'],variant_key=rt.get('variant_key')))
  try:
   actual,receipts=calculate_batch(calls,registry=r);c=json.loads(checked(g['contract']).read_text());expect=expected_stc(g,c,routes)if g['kind']=='stc_certified'else expected_tail(g,c,routes)if g['kind']=='tail_market'else expected_bulk(g,c,routes)if g['kind']=='technical_bulk'else expected_C81(g,c,routes)if g['kind']in ['cross018','cross033','close_series','rsqr','qlib26','quick3']else expected_standard(g,c,routes)
   key=lambda x:(x.source_id,x.security_id,x.period_id,x.evidence_ref.removeprefix('unified:'),x.component_id)
   ak=[key(x)for x in actual];ek=[e['key']for e in expect];assert len(set(ak))==len(ak)and len(set(ek))==len(ek),'DUPLICATE_OUTPUT_KEY';assert set(ak)==set(ek),('KEYSET_DIFF',len(ak),len(ek),list(set(ak)-set(ek))[:2],list(set(ek)-set(ak))[:2]);bykey={e['key']:e for e in expect}
   for x in actual:
    e=bykey[key(x)];assert x.value_status==e['state'],(key(x),x.value_status,e['state']);assert(x.raw_value is None)==(e['raw']is None),(key(x),'NULL')
    if e['raw']is not None:
     with localcontext()as ctx:
      ctx.prec=100;a=Decimal(str(x.raw_value));b=Decimal(str(e['raw']));tol=max(Decimal(1),abs(b))*Decimal('1e-58')if g['kind']in ['finance','osap_finance','asset_native']else Decimal('1e-12')+Decimal('1e-10')*abs(b);assert abs(a-b)<=tol,(key(x),a,b)
    if e['clock']is not None:
     from datetime import datetime
     assert datetime.fromisoformat(x.latest_input_available_at)==datetime.fromisoformat(e['clock']),(key(x),'CLOCK')
    assert x.input_manifest_hash==g['input_manifest_binding']['sha256']
    if g['kind']=='asset_native':assert x.availability_basis=='LEGACY_NATIVE_MAX_WITH_SEPARATE_APPROVED_MODEL_GUARD'
   result=dict(status='PASS',source_ids=sorted({x.source_id for x in actual}),calls=len(calls),rows=len(actual),expected_rows=len(expect),exact_keyset_equal=True,keys_unique=True,raw_statuses=dict(Counter(x.value_status for x in actual)),input_manifest_sha256=g['input_manifest_binding']['sha256'],worker_sha256=hashlib.sha256((H/'worker.py').read_bytes()).hexdigest(),api_sha256=hashlib.sha256((H/'api.py').read_bytes()).hexdigest())
   cap[name]=result;results[name]=result;allrows.extend(asdict(x)for x in actual);allreceipts.extend(receipts)
  except Exception as e:
   result=dict(status='FAILED',error=repr(e),traceback=traceback.format_exc());cap[name]=result;results[name]=result;errors.append(dict(group=name,**result))
  print(name,result['status'],result.get('rows',result.get('error')),flush=True)
 suffix='_'.join(selector)if selector else __import__('os').environ.get('UNIFIED_TEST_TAG','all');folder=H/'tests'/suffix;folder.mkdir(parents=True,exist_ok=True)
 for name,value in [('outputs',allrows),('receipts',allreceipts),('results',dict(status='PASS'if not errors else'ISSUES',groups=results,errors=errors,seconds=time.monotonic()-start,actual_PID=os.getpid(),parent_peak_RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,executed_source_ids=len({x['source_id']for x in allrows}),output_rows=len(allrows)) )]:
  with (folder/(name+'.json')).open('w')as f:json.dump(value,f,ensure_ascii=False,indent=2,default=str);f.write('\n')
 (H/'capabilities.json').write_text(json.dumps(cap,ensure_ascii=False,indent=2)+'\n')
 if errors:raise SystemExit(2)
if __name__=='__main__':main()

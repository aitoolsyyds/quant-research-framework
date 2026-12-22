"""Actual worker refusals and allow order, with native file-open tripwire."""
from pathlib import Path
from copy import deepcopy
import hashlib,json,subprocess,time,os,resource,sys
sys.path.insert(0,'/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/B_阶段6统一调用_v3')
from api import Registry,PROJECT
H=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/B_阶段6统一调用_v3');F=Path(__file__).resolve().parent/'results';F.mkdir(parents=True,exist_ok=True)
r=Registry();results=[];start=time.monotonic()
def request_for(group):
 items=[]
 for sid,rec in r.data['records'].items():
  for rt in rec['routes']:
   if rt['group']==group:items.append(r.call(sid,source_version=rec['source_version'],project_version=rt['project_version'],input_basis=rt['input_basis'],parameters=rt['parameters'],variant_key=rt.get('variant_key')))
 return dict(registry=str(r.path),group=group,calls=items)
def run(label,request,allow=False):
 if len(sys.argv)>1 and not any(label.endswith(x)for x in sys.argv[1:]):return
 p=subprocess.run([str(PROJECT/'.venv-qlib/bin/python'),'-B',str(H/'tripwire_runner.py')],input=json.dumps(request),text=True,capture_output=True,cwd=PROJECT)
 assert p.returncode==0,(label,p.stderr[-3000:]);out=json.loads(p.stdout);(F/(label+'.json')).write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n')
 assert out['status']==('ALLOW'if allow else'REJECT'),(label,out.get('error'))
 if not allow:assert out['data_open_attempts']==0,(label,out['reads']);assert 'TRIPWIRE_DATA_BEFORE'not in str(out.get('error'))
 else:
  assert out['data_open_attempts']>0;assert all(x['guard_passed']for x in out['reads']);ph=[x['phase']for x in out['events']];assert ph.index('ALL_PURPOSE_ROLE_VERSION_DELTA_GUARDS_PASSED')<ph.index('DATA_CONTENT_HASH_START')<ph.index('ALL_DATA_HASHES_VERIFIED_BEFORE_DECODE')
 results.append(dict(label=label,status='PASS',data_open_attempts=out['data_open_attempts'],rows=len(out.get('actual',{}).get('rows',[])),error=out.get('error'),PID=out.get('actual',{}).get('receipt',{}).get('PID')))
base=request_for('Price_nominal')
for field,value in [('purpose','backtest'),('source_version','OLD'),('project_version','OLD'),('input_basis','OLD'),('parameters',{'bad':1})]:
 q=deepcopy(base);q['calls'][0][field]=value;run('reject_'+field,q)
for field in ['unit','clock','role','field']:
 q=deepcopy(base);q['calls'][0][field]='WRONG';run('reject_extra_'+field,q)
for rolechange in ['role','fields']:
 data=deepcopy(r.data);sid=base['calls'][0]['source_id'];route=next(v for v in data['records'][sid]['routes']if v['route_id']==base['calls'][0]['route_id']);binding=route['role_bindings'][0]
 if rolechange=='role':binding['input']='WRONG_ROLE'
 else:binding['actual_fields']=['stocks.close'];binding['binding']={'fields':['stocks.close']}
 f=F/('artificial_registry_wrong_'+rolechange+'.json');f.write_text(json.dumps(data,ensure_ascii=False));q=deepcopy(base);q['registry']=str(f);run('reject_actual_stage5_'+rolechange,q)
for group in ['D_经营七项角色修正实现_v20','prc','prc_high']:
 if group not in r.data['groups']:continue
 q=request_for(group);data=deepcopy(r.data);sid=q['calls'][0]['source_id'];route=next(v for v in data['records'][sid]['routes']if v['route_id']==q['calls'][0]['route_id']);route['role_bindings'][0]['actual_fields']=['stocks.WRONG']
 f=F/('artificial_registry_'+group+'.json');f.write_text(json.dumps(data,ensure_ascii=False));q['registry']=str(f);run('reject_delta_fields_'+group,q)
for group in ['Price_nominal','C81_037_separate','D_经营七项角色修正实现_v20','Volume_HL','prc','prc_high','jkp_ff']:
 run('allow_'+group,request_for(group),True)
result=dict(status='PASS',checks=results,actual_PID=os.getpid(),seconds=time.monotonic()-start,peak_RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,original_source_rows=0,tripwire='builtins.open + io.open actual Path.read_bytes/read_text opens and Python-native wrappers; manifest DATA includes parquet/npz/csv and explicit prepared-value JSON; Arrow C direct open follows hash, event proof retained; not a sandbox')
(F/('result_additional.json'if len(sys.argv)>1 else'result.json')).write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print('PASS',len(results))

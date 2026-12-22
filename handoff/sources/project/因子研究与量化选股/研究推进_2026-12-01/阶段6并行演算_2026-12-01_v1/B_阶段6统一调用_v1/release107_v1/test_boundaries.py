"""Metadata-only refusal and exact-key regression fixtures; no paid data reads."""
from pathlib import Path
from copy import deepcopy
import json,hashlib
from api import Registry,canonical
from test_groups import assert_exact_keys
H=Path(__file__).resolve().parent
r=Registry();checks=[]
def rejects(label,fn):
 try:fn()
 except (ValueError,NotImplementedError,AssertionError)as e:checks.append(dict(check=label,status='PASS',error=str(e)));return
 raise AssertionError('UNEXPECTED_ACCEPT:'+label)
sid=next(s for s,x in r.data['records'].items()if any(v['kind']=='finance'for v in x['routes']))
rec=r.data['records'][sid];route=next(v for v in rec['routes']if v['kind']=='finance');kw=dict(source_version=rec['source_version'],project_version=route['project_version'],input_basis=route['input_basis'],parameters=route['parameters'],variant_key=route.get('variant_key'))
assert r.resolve(sid,**kw)['route_id']==route['route_id'];checks.append(dict(check='exact_route_accept',status='PASS'))
rejects('unknown_source',lambda:r.call('UNKNOWN:ID',**kw))
for key,bad in [('source_version','OLD'),('project_version','OLD'),('input_basis','OLD'),('parameters',{'wrong':1}),('variant_key','wrong')]:
 badkw={**kw,key:bad};rejects('wrong_'+key,lambda d=badkw:r.call(sid,**d))
for purpose in ['score','backtest','IC','labels','effects']:rejects('purpose_'+purpose,lambda p=purpose:r.call(sid,**kw,purpose=p))
held=[s for s,x in r.data['records'].items()if not x['accepted_case']];assert len(held)==47
for s in held:rejects('held:'+s,lambda s=s:r.call(s,**kw))
meta=next((s,v)for s,x in r.data['records'].items()for v in x['routes']if v['kind']=='C81_metadata');s,v=meta
rejects('metadata_is_not_calculation',lambda:r.call(s,source_version=r.data['records'][s]['source_version'],project_version=v['project_version'],input_basis=v['input_basis'],parameters=v['parameters'],variant_key=v['variant_key']))
keys=[('S','N','202012','V','P'),('S','M','202012','V','P')];assert_exact_keys(keys,keys)
for name,bad in [('omission',keys[:1]),('duplicate',keys+[keys[0]]),('wrong_security',[keys[0],('S','Q','202012','V','P')]),('wrong_period',[keys[0],('S','M','202011','V','P')]),('wrong_variant',[keys[0],('S','M','202012','OTHER','P')]),('wrong_parameter',[keys[0],('S','M','202012','V','OTHER')])]:rejects('keyset_'+name,lambda b=bad:assert_exact_keys(keys,b))
allids=[v['route_id']for x in r.data['records'].values()for v in x['routes']];assert len(allids)==len(set(allids));checks.append(dict(check='global_route_ids_unique',status='PASS',routes=len(allids)))
# Explicit case routing, never latest-by-source dictionary overwrite.
x=r.data['records']['JKP153:dsale_dinv'];assert all(v['group']=='D_dsale_dinv真实有限分支_v16'for v in x['routes']);assert len(x['routes'])==1;checks.append(dict(check='dsale_v16_only_no_v14_NULL_substitution',status='PASS'))
result=dict(status='PASS',checks=checks,total=len(checks),held_rejections=len(held),paid_data_body_reads=0,factor_calculations=0,registry_sha256=hashlib.sha256((H/'registry.json').read_bytes()).hexdigest())
(H/'boundary_test_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(result['status'],result['total'])

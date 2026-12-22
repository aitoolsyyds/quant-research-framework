"""Register existing accepted A batches without copying formulas or raw values."""
from pathlib import Path
import json
BATCHES={
 'WAVETREND原生限定真实计算中控验收_v1.json':('A_多字段48技术组件_v7','v7'),
 'OHLCV递归40组件与6稳定数学项目版中控验收_v1.json':('A_OHLCV与递归组件_v3','v3'),
 '蜡烛53函数与Rickshaw项目版中控验收_v1.json':('A_蜡烛53与技术排程_v4','v4'),
 '复合37函数165真实案例中控验收_v1.json':('A_复合时序与Hilbert组件_v5','v5'),
 '技术12项63真实配置中控验收_v1.json':('A_剩余18与非close接口_v6','v6'),
 '技术多字段38原生限定案例中控验收_v1.json':('A_多字段48技术组件_v7','v7'),
 '技术多字段9项目版数值与系数口径中控验收_v1.json':('A_多字段48技术组件_v7','v7'),
}
def register(NUM,records,group,pin,digest):
 # Candle contracts omit role entries; use exact accepted Stage5 role binding metadata.
 root=NUM.parent/'阶段5顺序数据验收/B_阶段5用途消费门槛_v1/release_bindings.json'
 release=json.loads(root.read_text());candidate=json.loads(Path(release['inputs']['registry']['path']).read_text());candidate=candidate['records']if isinstance(candidate,dict)else candidate
 byid={x['source_id']:x for x in candidate}
 for sid,record in records.items():
  if not record['accepted_case']:continue
  receipt_names={Path(b['path']).name for b in record['root_receipts']}
  match=[BATCHES[n]for n in receipt_names if n in BATCHES]
  if not match:continue
  folder,kind=match[0];g=group(folder,'technical_bulk',folder);c=json.loads(Path(g['contract']['path']).read_text());d=c['functions'][sid]
  run=NUM/folder/('execution_retry_v2/raw_results.json'if kind=='v6'else'raw_results.json');g.update(technical_kind=kind,expected_output=pin(run),operator=pin(NUM/folder/'native.py'))
  meta=json.loads(run.read_text());versions=sorted({x.get('execution_version','CANDLE_EXACT_FINITE_WINDOW_v1')for x in meta if x['source_id']==sid})
  if d.get('input_bindings'):roles=d['input_bindings']
  elif d.get('array_inputs'):roles=[dict(input=a,actual_fields=['stocks.'+b])for a,b in zip(d['array_inputs'],d['fields'])]
  elif 'role'in d:roles=[dict(input=d['role'],actual_fields=[d['field']])]
  else:
   bindings=byid[sid]['stage6_required_validation_conditions']['explicit_input_bindings'];wanted={'stocks.'+f for f in d['fields']};roles=[]
   for b in bindings:
    fields=sorted(wanted&set(b['actual_fields']))
    if fields:roles.append(dict(input=b['input'],actual_fields=fields))
   assert set().union(*(set(b['actual_fields'])for b in roles))==wanted
  lane='native_raw';mathversion=None
  if kind=='v3'and d['category']=='STABLE_MATH_PROJECT':lane='stable_project_raw';mathversion=d['project_version']
  if kind=='v4'and sid=='TALIB::CDLRICKSHAWMAN':lane='project_exact';mathversion=c['rickshawman_project_version'].split(';')[0]
  if kind=='v5'and sid in c.get('stable_project_variants',{}):lane='project_raw';mathversion=c['stable_project_variants'][sid]['project_version']
  if kind=='v7'and '技术多字段9项目版数值与系数口径中控验收_v1.json'in receipt_names:
   lane='project_raw';mathversion=next(x['project_version']for x in meta if x['source_id']==sid)
  if sid=='TALIB::WAVETREND':mathversion=json.loads((NUM/'A_WAVETREND原生兼容附录_v1/contract.json').read_text())['version'];g['wavetrend_profile']=pin(NUM/'A_WAVETREND原生兼容附录_v1/contract.json')
  for execution in versions:
   pv=(mathversion+':'+execution)if mathversion else execution
   packet=c.get('packet',c.get('input'));basis=folder+':'+packet['sha256']+':'+execution
   route=dict(project_version=pv,input_basis=basis,parameters=d['parameters'],group=g['group'],kind=g['kind'],execution_state='ADAPTER_PENDING',role_bindings=roles,root_receipts=record['root_receipts'],source_entry=d,execution_version=execution,primary_lane=lane,outputs=d.get('outputs',['outReal']),case_selector={'execution_version':execution},math_version=mathversion)
   route['route_id']=digest(dict(source=sid,version=pv,basis=basis,params=d['parameters']))
   record['routes'].append(route)

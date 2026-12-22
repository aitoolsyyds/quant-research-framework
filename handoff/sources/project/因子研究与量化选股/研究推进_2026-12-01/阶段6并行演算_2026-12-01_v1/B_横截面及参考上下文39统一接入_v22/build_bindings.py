from pathlib import Path
import json,hashlib
H=Path(__file__).resolve().parent;N=H.parent;C=N.parent.parent/'中控/新中控接手_2026-12-01'
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def main():
 groups={'CS34':dict(entry=pin(N/'C_横截面时钟缓存修复_v38/component.py'),specs=pin(N/'C_横截面34共享上下文_v36/exact34_specs.json'),receipt=pin(C/'横截面34共享上下文时钟修复中控验收_v1.json')),'RF5':dict(entry=pin(N/'C_参考日期RF五项共享上下文_v37/component.py'),specs=pin(N/'C_参考日期RF五项共享上下文_v37/five_specs.json'),receipt=pin(C/'参考日期RF五项共享上下文中控验收_v1.json'))};records={}
 for group,g in groups.items():
  for s in json.loads(Path(g['specs']['path']).read_text()):
   sid=s['source_id'];assert sid not in records;v=s['binding'];records[sid]=dict(source_id=sid,source_version=s['source_version'],project_version=v['project_version'],input_basis=v['input_basis'],parameters=v['parameters'],variant_key=v['variant_key'],roles=v['role_bindings'],group=group,dto_family='RF_DAILY'if group=='RF5'else'CS_DAILY'if sid.startswith('FORMULAIC101:')else'CS_MONTHLY',unit='1e6 * absolute raw return per USD dollar-volume'if sid.endswith(':ami_126d')else'dimensionless',REAL_supported=False)
 assert len(records)==39
 base=N/'B_已验月窗财报上下文统一接入_v21';data=dict(records=records,groups=groups,base210={f:pin(base/f)for f in ['api.py','supplied_bindings.json','type_provider_pin.json','CODE_READY.json']},held_sources=json.loads((base/'supplied_bindings.json').read_text())['held_sources'],math_coverage_reference=pin(C/'当前533计算验收覆盖_v54.json'),new_math_count=0)
 data['runtime_metadata_pins']=[pin(N/'C_参考日期RF五项共享上下文_v37/dependency_bindings.json'),pin(N/'C_参考日期RF五项共享上下文_v37/role_contract.json'),pin(N/'C_横截面34共享上下文_v36/context.py'),pin(N/'C_横截面34共享上下文_v36/code_manifest.json')]
 (H/'bindings.json').write_text(json.dumps(data,ensure_ascii=False,indent=2)+'\n');print('BOUND39')
if __name__=='__main__':main()

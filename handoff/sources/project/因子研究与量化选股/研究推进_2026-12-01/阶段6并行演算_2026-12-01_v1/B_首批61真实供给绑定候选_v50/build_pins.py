from hashlib import sha256
from pathlib import Path
import json

H=Path(__file__).resolve().parent
N=H.parent
STAGE=N.parent/'阶段5顺序数据验收'
locations={
    'b49':N/'B_准备上下文完整性修复_v49',
    'a61':N/'A_首批61共享行情投影_v61',
    'a63':N/'A_共享投影完成状态修复_v63',
    'a60':N/'A_试点网格与物理读集_v60',
}
manifests={
    'b49':'072eafa2151de492629abd85154f94f35f422903c6d5aa549f928992f481fee1',
    'a61':'dc0ba1484fbbf896a01f6ba972fa9fce5cfa0670a3e87defd541fdd0c1efda5e',
    'a63':'be6c39466e6b30a6796139085baaadd3195e7ffcc1792b805134ab4375beca4f',
    'a60':'b0f702a1a4e3abaefb7bbf1fb92f97636079e403f3570c5c3155e7ad5c6dcda5',
}
pins={}
buffers={}
def add(name,path,expected=None):
    raw=path.read_bytes()
    pin=dict(path=str(path),bytes=len(raw),sha256=sha256(raw).hexdigest())
    if expected is not None:
        assert pin['sha256']==expected if isinstance(expected,str) else (pin['bytes'],pin['sha256'])==(expected['bytes'],expected['sha256']), name
    buffers[name]=raw
    pins[name]=pin

for pkg,files in {'b49':('scoped.py','component_reuse.py','public_pins.json'),
                  'a61':('projection.py','future_input_binding.json'),
                  'a63':('projection.py',),
                  'a60':('first61_exact_price_readset.json','grid_and_counts.json')}.items():
    root=locations[pkg]
    add(pkg+'_manifest',root/'delivery_manifest.json',manifests[pkg])
    members={Path(x.get('relative_path',x.get('path'))).name:x for x in json.loads(buffers[pkg+'_manifest'])['files']}
    for name in files:
        add(pkg+'_'+name,root/name,members[name])
assert pins['a61_projection.py']['sha256'].encode() in buffers['a63_projection.py']
add('descriptor',STAGE/'G2_既有行情注册适配_v1/source_descriptor.json')
add('g2_leaf_adapter',STAGE/'G2_既有行情注册适配_v1/legacy_stocks.py')
readset=json.loads(buffers['a60_first61_exact_price_readset.json'])
assert json.loads(buffers['a61_future_input_binding.json'])['frozen_plan_sha256']==pins['a60_first61_exact_price_readset.json']['sha256']
rf_plan=next(x for k,x in json.loads(buffers['b49_public_pins.json']).items() if k=='rf_plan')
add('c46_plan',Path(rf_plan['path']),rf_plan)
for key,suffix in [('reference_guard','/family_guard_v2/interface.py'),
                   ('reference_parser','/public_support.py')]:
    expected,=[x for x in json.loads(buffers['c46_plan'])['public_pins'] if x['path'].endswith(suffix)]
    add(key,Path(expected['path']),expected)
(H/'bindings.json').write_text(json.dumps(pins,ensure_ascii=False,indent=2)+'\n')
print(json.dumps(dict(pid=__import__('os').getpid(),pins=len(pins),explicit_bytes=sum(len(v) for v in buffers.values()))))

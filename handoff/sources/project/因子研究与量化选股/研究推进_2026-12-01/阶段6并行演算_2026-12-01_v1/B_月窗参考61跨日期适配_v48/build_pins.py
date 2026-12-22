"""Generate pins only from the specifically enumerated public code and control files."""
from pathlib import Path
import hashlib
import json

H = Path(__file__).resolve().parent
N = H.parent
paths = {
    'month_plan': N/'C_REAL月窗与市场56共享接入_v45/plan.json',
    'month_bridge': N/'C_REAL月窗与市场56共享接入_v45/bridge.py',
    'month_units': N/'B_MONTH56输出说明修正_v41/metadata_mapping.json',
    'month_boundary': N/'B_MONTH56输出说明修正_v41/output_metadata.py',
    'rf_plan': N/'C_REAL参考日期RF五项接入_v46/readset_plan.json',
    'rf_context': N/'C_参考日期RF五项共享上下文_v37/component.py',
    'rf_specs': N/'C_参考日期RF五项共享上下文_v37/five_specs.json',
    'rf_bindings': N/'C_参考日期RF五项共享上下文_v37/dependency_bindings.json',
}
pins, buffers = {}, {}
def pin(key, path, expected=None):
    if key in pins:
        raise ValueError(key)
    payload = buffers.get(path)
    if payload is None:
        payload = buffers[path] = path.read_bytes()
    record = dict(path=str(path), bytes=len(payload), sha256=hashlib.sha256(payload).hexdigest())
    if expected and (record['sha256'] != expected['sha256'] or record['bytes'] != expected.get('bytes', record['bytes'])):
        raise ValueError(key)
    pins[key] = record

for key, path in paths.items():
    pin(key, path)
month = json.loads(buffers[paths['month_plan']])
for key, suffix in dict(month_context='/D_月窗48共享上下文适配_v29/context.py',
                        month_specs='/D_月窗48共享上下文适配_v29/specs.json',
                        hl='/local_volume_HL_project_v1/components.py',
                        moments='/OSAP_daily_max_skew_components_v1/moments.py').items():
    row, = [r for r in month['public_pins'] if r['path'].endswith(suffix)]
    pin(key, Path(row['path']), row)
for row in json.loads(buffers[Path(pins['month_specs']['path'])])['records'].values():
    kernel = row['kernel']
    key = 'kernel_'+row['group']
    if key not in pins:
        pin(key, Path(kernel['path']), kernel)
    elif pins[key]['sha256'] != kernel['sha256'] or pins[key]['path'] != kernel['path']:
        raise ValueError('kernel group drift')
for key, row in json.loads(buffers[paths['rf_bindings']]).items():
    pin(key, Path(row['path']), row)
(H/'public_pins.json').write_text(json.dumps(pins, ensure_ascii=False, indent=2)+'\n')
print('PUBLIC_PIN_BUILD', len(pins), sum(map(len,buffers.values())))

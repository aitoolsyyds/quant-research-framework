"""Artificial matching-manifest negative clocks/keys; no payload read."""
from pathlib import Path
from copy import deepcopy
from unittest.mock import patch
import hashlib,json,sys
sys.path.insert(0,'/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/B_阶段6统一调用_v6')
from api import Registry,calculate_batch,H
AUTH={'path': '/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/B_阶段6统一调用_v6/approved_artificial_roots_v1.json', 'bytes': 1192, 'sha256': '56d15d8d7f3583aaf65690b4a412fbf3c5a3acded27219d7546df4322e04329e'}
F=Path(__file__).resolve().parent/'artificial_refusals';F.mkdir(parents=True,exist_ok=True)
m=json.loads((Path(__file__).resolve().parent/'artificial_sma/base_input/manifest.json').read_text());scope=m['scope'];r=Registry();rt=r.routes('TALIB::SMA')[0];call=r.call('TALIB::SMA',source_version=r.data['records']['TALIB::SMA']['source_version'],project_version=rt['project_version'],input_basis=rt['input_basis'],parameters=rt['parameters']);payload=Path(m['payload']['path']).resolve();attempts=[];original=Path.read_bytes

def watch(p):
 if p.resolve()==payload:attempts.append(str(p));raise RuntimeError('DATA_TRIPWIRE')
 return original(p)
checks=[]
for label,mutate in [('late_endpoint_clock',lambda s:s['signal_schedule'][0].update(signal_at='2018-03-01T20:59:59+00:00')),('naive_clock',lambda s:s['signal_schedule'][0].update(signal_at='2018-03-01T21:00:00')),('duplicate_score',lambda s:s['signal_schedule'].append(deepcopy(s['signal_schedule'][0]))),('duplicate_ID',lambda s:s['security_ids'].append(s['security_ids'][0]))]:
 mm=deepcopy(m);mutate(mm['scope']);p=F/(label+'.json');p.write_text(json.dumps(mm));binding=dict(path=str(p.resolve()),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
 with patch.object(Path,'read_bytes',watch):
  try:calculate_batch([call],scope=mm['scope'],input_manifest=binding,execution=dict(root_authorization=AUTH,artifact_root=str(F/label),resume=False),registry=r)
  except (ValueError,AssertionError)as e:checks.append(dict(test=label,error=str(e),status='PASS',payload_reads=len(attempts)))
  else:raise AssertionError('UNEXPECTED_ACCEPT')
 assert not attempts
(F/'result.json').write_text(json.dumps(dict(status='PASS',origin='ARTIFICIAL',checks=checks,real_body_reads=0),indent=2)+'\n');print('PASS',len(checks))

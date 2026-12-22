"""Explicit project-local ARTIFICIAL input/output roots; not a security sandbox."""
from pathlib import Path
import json
from api import H,PROJECT,checked
BUNDLED_PIN = {'path': '/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/B_阶段6统一调用_v6/approved_artificial_roots_v1.json', 'bytes': 1192, 'sha256': '56d15d8d7f3583aaf65690b4a412fbf3c5a3acded27219d7546df4322e04329e'}

C_INDEPENDENT_PIN = {'path': '/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/中控/新中控接手_2026-12-01/C独立统一接口人工根授权_v1.json', 'bytes': 1394, 'sha256': 'e19e395fc64017728bce25a50c03e7a461b5b3ad1bf16728decf5abfa33e0971'}

def authorization(execution):
 pin=execution.get('root_authorization')
 if pin is None:return dict(input_roots=[str(H.resolve())],output_roots=[str(H.resolve())],binding=None)
 if pin not in [BUNDLED_PIN,C_INDEPENDENT_PIN]:raise ValueError('UNRECOGNIZED_ARTIFICIAL_ROOT_AUTHORIZATION_PIN')
 obj=json.loads(checked(pin).read_text())
 if obj['origin']!='ARTIFICIAL'or obj['allow_REAL']is not False or obj['max_rows']!=4096 or obj['max_payload_bytes']!=1048576 or obj['project_root']!=str(PROJECT.resolve()):raise ValueError('ROOT_AUTHORIZATION_SCOPE_MISMATCH')
 for root in obj['input_roots']+obj['output_roots']:
  p=Path(root)
  if not p.is_absolute()or p.resolve()!=p or not p.is_relative_to(PROJECT.resolve()):raise ValueError('CANONICAL_EXPLICIT_PROJECT_ROOT_REQUIRED')
 return dict(input_roots=obj['input_roots'],output_roots=obj['output_roots'],binding=pin)

def require_path(path,policy,kind):
 p=Path(path).resolve()
 if not any(p.is_relative_to(Path(root))for root in policy[kind+'_roots']):raise ValueError('UNAPPROVED_ARTIFICIAL_'+kind.upper()+'_ROOT')
 return p

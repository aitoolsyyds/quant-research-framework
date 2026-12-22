"""Deterministic type-only republishing. No source/cache reader or numerical engine call."""
from pathlib import Path
from datetime import datetime,timezone
import json,hashlib,os,sys,importlib.util
from collections import Counter
from declared_numeric import migrate_legacy_payload,decode_feature
H=Path(__file__).resolve().parent;P=Path('/Users/LOCAL_USER/Documents/项目/量化研究');AUTH=P/'因子研究与量化选股/中控/新中控接手_2026-12-01/D24声明类型修复再发布中控采用_v1.json'
spec=importlib.util.spec_from_file_location('_B19_exact_output_writer',H.parent/'B_阶段6统一调用_v18/output_handling.py');writer=importlib.util.module_from_spec(spec);spec.loader.exec_module(writer)
def pin(p):
 b=Path(p).read_bytes();return dict(path=str(Path(p).resolve()),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def republish(authorization,output_root):
 if set(authorization)!={'path','bytes','sha256'}or Path(authorization['path']).resolve()!=AUTH:raise ValueError('EXACT_TYPE_PUBLICATION_AUTHORITY')
 if pin(AUTH)!=authorization:raise ValueError('AUTHORITY_PIN_DRIFT')
 a=json.loads(AUTH.read_text());plan=json.loads((H/'type_republication_plan.json').read_text())
 if a['status']!='CONTROLLER_ADOPT_D24_DECLARED_TYPE_REPUBLICATION_V19'or a['CODE_READY']!=pin(H/'CODE_READY.json')or a['plan']!=pin(H/'type_republication_plan.json'):raise ValueError('EXACT_TYPE_RELEASE_AND_PLAN')
 if a['input']!=plan['input']:raise ValueError('EXACT_APPROVED_DERIVED_OUTPUT_PIN')
 if a['numeric_runs']!=0 or a['source_reads']!=0 or a['effects_allowed']is not False:raise ValueError('TYPE_ONLY_NO_NUMERIC_SOURCE_EFFECTS')
 m=json.loads((H/'code_manifest.json').read_text())
 for x in m['files']:
  if pin(x['path'])!=x:raise ValueError('TYPE_CODE_PIN_DRIFT')
 root=Path(output_root).resolve();roots=[Path(x)for x in a['allowed_output_roots']]
 if any(not x.is_absolute()or x.resolve()!=x or not x.is_relative_to(P)for x in roots)or not any(root.is_relative_to(x)for x in roots):raise ValueError('TYPE_OUTPUT_ROOT_NOT_APPROVED')
 if root.exists()and any(root.iterdir()):raise ValueError('PRESERVE_EXISTING_TYPE_PUBLICATION')
 limit=a['output_root_cap']
 if type(limit)is not int or not 0<limit<=plan['max_output_root_bytes']:raise ValueError('TYPE_OUTPUT_BUDGET')
 # Authorization and code metadata all passed before the one derived-output open.
 src=Path(plan['input']['path']);size=src.stat().st_size
 if size!=plan['input']['bytes']or size>plan['max_input_bytes']:raise ValueError('DERIVED_INPUT_BYTE_SCOPE')
 raw=src.read_bytes()
 if hashlib.sha256(raw).hexdigest()!=plan['input']['sha256']:raise ValueError('DERIVED_INPUT_SHA_DRIFT')
 original=json.loads(raw);published=[];changes=Counter();keys=set()
 for row in original:
  key=(row['source_id'],row['security_id'],row['period_id'],row['component_id'])
  if key in keys:raise ValueError('DUPLICATE_DERIVED_SOURCE_KEY')
  keys.add(key);new=migrate_legacy_payload(row)
  if {k:v for k,v in new.items()if k!='value_kind'}!={k:v for k,v in row.items()if k!='value_kind'}:raise ValueError('ONLY_KIND_FIELD_CAN_CHANGE')
  decode_feature(new);published.append(new)
  if new['value_kind']!=row['value_kind']:changes['NULL'if row['raw_value']is None else row['source_id']]+=1
 if len(original)!=plan['expected_rows']or sum(changes.values())!=plan['expected_changed_value_kind']or changes['NULL']!=plan['expected_old_float_NULL']or changes['OSAP:2026.10:RDAbility']!=plan['expected_old_float_finite_RDAbility']:raise ValueError('EXACT_ROOT_OBSERVED_KIND_CHANGE_COUNTS')
 sink=writer.OutputRoot(root,limit);body=(json.dumps(published,ensure_ascii=False,separators=(',',':'),allow_nan=False)+'\n').encode();p=sink.write_bytes('feature_rows_declared_decimal.json',body);ref=dict(path=p.name,bytes=len(body),sha256=hashlib.sha256(body).hexdigest())
 sink.write_json('type_publication_receipt.json',dict(status='TYPE_ONLY_PUBLICATION_WAIT_INDEPENDENT_ACCEPTANCE',at=datetime.now(timezone.utc).isoformat(),PID=os.getpid(),input=plan['input'],input_opens=1,input_bytes=len(raw),rows=len(published),kind_changes=dict(changes),all_other_row_fields_exact=True,type_version=plan['publication_type_version'],CODE_READY=pin(H/'CODE_READY.json'),source_reads=0,numeric_runs=0,effects=0))
 return sink.publish('summary.json',artifacts=[ref],counts=dict(rows=len(published),kind_changes=sum(changes.values())))
if __name__=='__main__':
 q=json.load(sys.stdin);republish(q['authorization'],q['output_root'])

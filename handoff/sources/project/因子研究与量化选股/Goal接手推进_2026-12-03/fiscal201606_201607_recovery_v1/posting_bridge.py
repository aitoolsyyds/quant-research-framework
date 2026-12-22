"""Future original transaction binding; no evidence freeze/plan/post occurs on import."""
from pathlib import Path
from types import SimpleNamespace
import ast,json,sys,importlib.util
H=Path(__file__).resolve().parent
s=importlib.util.spec_from_file_location('_fiscal606607_binding_v1',H/'binding.py');b=importlib.util.module_from_spec(s)
if s.name not in sys.modules:sys.modules[s.name]=b;s.loader.exec_module(b)
else:b=sys.modules[s.name]
assert Path(b.__file__).resolve()==H/'binding.py','PRIVATE_BINDING_PATH'
v=b.load_file(H/'verify.py','_fiscal606607_verify_v1');PIPE=v.PIPE;TASK=v.TASK;pin=v.pin;checked=v.checked;phase_evidence=v.phase_evidence;bound=b.bound
SOURCE=H.parent/'fiscal_recovery_posting/posting.py'

def original_transaction():
 for name,expected in {'ledger_context':H.parent/'fiscal_queue_v2/ledger_context.py','evidence_v2':H.parent/'fiscal_queue_v2/evidence_v2.py','collect_readonly':H.parent/'fiscal_queue_v2/collect_readonly.py'}.items():
  if name in sys.modules:assert Path(getattr(sys.modules[name],'__file__','')).resolve()==expected,'POSTER_IMPORT_NAME_POLLUTION:'+name
 text=SOURCE.read_text();edits=[('from prepare import HERE,GOAL,REC,TASK,pin',''),("sys.path.insert(0,str(REC));import recover","recover=RECOVERY_MODULE"),("{'201204','201205'}","{'201606','201607'}")]
 changed=text
 for old,new in edits:assert changed.count(old)==1;changed=changed.replace(old,new)
 restored=changed
 for old,new in reversed(edits):
  if not new:continue
  assert restored.count(new)==1;restored=restored.replace(new,old)
 # Header dependency injection is explicit; only two call-site/period parameters differ in functions.
 original_functions=[ast.dump(n,include_attributes=False)for n in ast.parse(text).body if isinstance(n,ast.FunctionDef)]
 restored_functions=[ast.dump(n,include_attributes=False)for n in ast.parse(restored).body if isinstance(n,ast.FunctionDef)];assert original_functions==restored_functions
 ns=dict(__name__='_isolated_original_fiscal_posting',HERE=H,GOAL=H.parent,REC=H,TASK=TASK,pin=pin,RECOVERY_MODULE=SimpleNamespace(context=bound()['context']))
 exec(compile(changed,str(SOURCE)+':private_exact606607_binding','exec'),ns);return ns

def freeze_evidence():
 phase_evidence('compute');phase_evidence('check');ctl=json.loads((H/'RECOVERY_PLAN.json').read_text());out=Path(ctl['tasks'][TASK]['new_output']);paths=[H/'RECOVERY_PLAN.json',H/'CODE_PINS.json',H/'CODE_RELEASE.json',out/'RECOVERY_INDEPENDENT_CHECK.json',out/'RECOVERY_PRODUCED.json',SOURCE,H/'posting_bridge.py']
 for phase in ['compute','check']:
  paths.extend(H/'native'/TASK/(phase+suffix)for suffix in ['.launch.json','.exit.json'])
 paths.extend(Path(p)for p in json.loads((H/'CODE_PINS.json').read_text()))
 refs={str(p):pin(p)for p in paths};result=dict(status='FISCAL201606_201607_COMPLETED_NATIVE_EVIDENCE_FROZEN_NOT_POSTED',task=TASK,pins=refs,original_scheduler_state_preserved=True,effects=False)
 with(H/'EVIDENCE.json').open('x')as f:json.dump(result,f,indent=2);f.write('\n')
 return result

def export_for_controller():
 """Explicit ROOT-only later call, original shared writer/transaction; not called by run.py or CLI."""
 return original_transaction()['export_for_controller']()

def main():
 assert sys.argv[1:]in [['freeze-evidence'],['plan']]
 if sys.argv[1]=='freeze-evidence':result=freeze_evidence();print(json.dumps(dict(status=result['status'],pins=len(result['pins']))));return
 result=original_transaction()['plan']();print(json.dumps(result))
if __name__=='__main__':main()

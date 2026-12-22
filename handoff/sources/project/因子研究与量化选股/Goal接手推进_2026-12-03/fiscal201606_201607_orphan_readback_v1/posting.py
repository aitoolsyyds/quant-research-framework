"""Original shared ledger transaction, explicit orphan producer evidence + true independent native0."""
from pathlib import Path
from types import SimpleNamespace,FunctionType
import ast,importlib.util,json,sys
H=Path(__file__).resolve().parent;s=importlib.util.spec_from_file_location('_fiscal606607_orphan_api_v1',H/'api.py');a=importlib.util.module_from_spec(s);sys.modules[s.name]=a;s.loader.exec_module(a);SOURCE=H.parent/'fiscal_recovery_posting/posting.py'

def verify_native(made,proof):
 adopted=a.root_adopted();e=adopted['evidence'];assert made['pid']==proof['producer_pid']==29543 and proof['pid']==a.doc(e['check']['exit']['path'])['pid']
 return dict(compute=dict(launch=e['compute']['launch'],observation=e['compute']['observer_terminal'],observer_lease=e['compute']['observer_lease'],native_exit=None,exit_observed=False),check=e['check'])

def namespace():
 for name,path in {'ledger_context':H.parent/'fiscal_queue_v2/ledger_context.py','evidence_v2':H.parent/'fiscal_queue_v2/evidence_v2.py','collect_readonly':H.parent/'fiscal_queue_v2/collect_readonly.py'}.items():
  if name in sys.modules:assert Path(getattr(sys.modules[name],'__file__','')).resolve()==path,'ORIGINAL_POSTER_IMPORT_POLLUTION'
 original=SOURCE.read_text();changed=original
 edits=[('from prepare import HERE,GOAL,REC,TASK,pin',''),('sys.path.insert(0,str(REC));import recover','recover=RECOVERY_MODULE'),("{'201204','201205'}","{'201606','201607'}"),("proof=json.loads((out/'RECOVERY_INDEPENDENT_CHECK.json').read_bytes())","proof=json.loads(ORPHAN_REPORT.read_bytes())"),("proof=pin(out/'RECOVERY_INDEPENDENT_CHECK.json')","proof=pin(ORPHAN_REPORT)"),("independent_check=pin(out/'RECOVERY_INDEPENDENT_CHECK.json')","independent_check=pin(ORPHAN_REPORT)")]
 start=changed.index(' native={}\n');end=changed.index(" need(proof['producer_pid']",start);edits.append((changed[start:end],' native=VERIFY_NATIVE(made,proof)\n'))
 for old,new in edits:assert changed.count(old)==1,(old,changed.count(old));changed=changed.replace(old,new)
 inverse=changed
 for old,new in reversed(edits):
  if new:assert inverse.count(new)==1;inverse=inverse.replace(new,old)
 functions=lambda text:[ast.dump(n,include_attributes=False)for n in ast.parse(text).body if isinstance(n,ast.FunctionDef)]
 assert functions(inverse)==functions(original),'EXACT_REVERSE_ORIGINAL_FUNCTION_AST'
 ns=dict(__name__='_private_orphan_fiscal_posting',HERE=H,GOAL=H.parent,REC=a.REC,TASK=a.TASK,pin=a.pin,ORPHAN_REPORT=H/'ORPHAN_INDEPENDENT_CHECK.json',VERIFY_NATIVE=verify_native,RECOVERY_MODULE=SimpleNamespace(context=a.b.bound()['context']))
 exec(compile(changed,str(SOURCE)+':explicit_nonparent_unknown_producer_evidence','exec'),ns)
 original_verify=ns['verify_recovery']
 def verify(base):
  result=original_verify(base);result['recovery'].update(kind='orphan_compute_unknown_original_independent_check0',compute_native_exit=None,compute_exit_observed=False,root_orphan_adoption=a.pin(H/'ROOT_ORPHAN_ACCEPTANCE.json'));return result
 ns['verify_recovery']=verify
 original_read=ns['read_ledger']
 def read(ctl,base):
  result=original_read(ctl,base);entry=result['index']['pairs'].get(a.TASK)
  if entry:assert entry['recovery']['kind']=='orphan_compute_unknown_original_independent_check0'and entry['recovery']['compute_native_exit']is None and entry['recovery']['compute_exit_observed']is False
  return result
 ns['read_ledger']=read
 return ns

def freeze_evidence():
 admitted=a.root_adopted();paths=[H/'PLAN.json',H/'CODE_RELEASE.json',H/'ORPHAN_INDEPENDENT_CHECK.json',H/'CHECK_COMPLETE.json',H/'ROOT_ORPHAN_ACCEPTANCE.json',a.REC/'RECOVERY_PLAN.json',a.REC/'CODE_PINS.json',a.REC/'CODE_RELEASE.json',SOURCE,H/'posting.py']
 out=Path(a.doc(a.REC/'RECOVERY_PLAN.json')['tasks'][a.TASK]['new_output']);paths.append(out/'RECOVERY_PRODUCED.json');paths.extend(Path(p)for p in a.doc(a.REC/'CODE_PINS.json'))
 for r in [admitted['evidence']['check']['launch'],admitted['evidence']['check']['exit'],admitted['evidence']['compute']['launch'],admitted['evidence']['compute']['observer_terminal'],admitted['evidence']['compute']['observer_lease']]:paths.append(Path(r['path']))
 result=dict(status='ORPHAN_COMPUTE_EXIT_UNKNOWN_TRUE_CHECK0_EVIDENCE_NOT_POSTED',task=a.TASK,pins={str(p):a.pin(p)for p in paths},compute_native_exit=None,all_keys_independent_arithmetic=False,effects=False);a.save(H/'EVIDENCE.json',result);return result

def export_for_controller():return namespace()['export_for_controller']()
if __name__=='__main__':
 assert sys.argv[1:]in [['freeze-evidence'],['plan']]
 if sys.argv[1]=='freeze-evidence':print(json.dumps(freeze_evidence()))
 else:a.root_adopted();print(json.dumps(namespace()['plan']()))

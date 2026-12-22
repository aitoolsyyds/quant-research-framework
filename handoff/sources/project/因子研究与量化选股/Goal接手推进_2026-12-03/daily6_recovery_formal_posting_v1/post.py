"""One adopted recovery scope, original shared writer and unique DAILY6 bucket-year event."""
from pathlib import Path
from types import FunctionType
import importlib.util,json,ast,copy,sys
H=Path(__file__).resolve().parent;G=H.parent;RECOVERY=G/'daily6_50_2020_recovery_v1';SOURCE=G/'other6_full_history_smoke_v1/post.py';TASK='other39-daily6.50.2020'
def load(p,n):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);sys.modules[n]=m;s.loader.exec_module(m);return m
original=load(SOURCE,'_original_daily6_shared_transaction');pin=original.pin

def doc(p):return json.loads(Path(p).read_bytes())
def provenance():
 for r in doc(H/'PLAN.json')['pins']:assert pin(Path(r['path']))==r,'SOURCE_OR_ADOPTION_DRIFT'
 sys.path.insert(0,str(RECOVERY));runner=load(RECOVERY/'run.py','_adopted_daily6_recovery_collector');proof=runner.verified();assert proof==doc(RECOVERY/'VERIFIED_RECOVERY.json')
 adopted=doc(RECOVERY/'ROOT_RECOVERY_ADOPTION.json');assert adopted==dict(status='ROOT_DAILY6_FULL56640_ORIGINAL72_SAMPLE_RECOVERY_ADOPTED_NOT_POSTED',proof=pin(RECOVERY/'VERIFIED_RECOVERY.json'),keys=56640,samples=72,retained_keys=20208,new_keys=36432,old_failed_preserved=True,formal_credit=0)
 for r in doc(H/'RELEASE.json')['pins']if(H/'RELEASE.json').exists()else[]:assert pin(Path(r['path']))==r,'POST_RELEASE_DRIFT'
 return dict(version='DAILY6_FAILED_PREFIX_RECOVERY_FORMAL_V1',adoption=pin(RECOVERY/'ROOT_RECOVERY_ADOPTION.json'),full_recovery_proof=pin(RECOVERY/'VERIFIED_RECOVERY.json'),original_failure=proof['old_failed_native'],retained_keys=20208,new_keys=36432,retained_native_count=14,new_native_count=24,prefix_qa=proof['prefix_qa'],original_scope_still_same=True,all_keys_independent_arithmetic=False)

def assembled():
 tree=ast.parse(SOURCE.read_text());fn=next(n for n in tree.body if isinstance(n,ast.FunctionDef)and n.name=='main');changes=[]
 for n in ast.walk(fn):
  if isinstance(n,ast.Constant)and n.value==70410:n.value=56640;changes.append('scope_keys')
  if isinstance(n,ast.BinOp)and isinstance(n.op,ast.Div)and isinstance(n.left,ast.Name)and n.left.id=='HERE'and isinstance(n.right,ast.Constant)and n.right.value in ['state/attempts','outputs/real_first/RESULT_READY.json']:
   n.left.id='RECOVERY'
   if n.right.value=='outputs/real_first/RESULT_READY.json':n.right.value='outputs/merged/RESULT_READY.json'
   changes.append('isolated_runtime_path')
 site=next(n for n in fn.body if isinstance(n,ast.Assign)and any(isinstance(t,ast.Name)and t.id=='record'for t in n.targets));fn.body.insert(fn.body.index(site)+1,ast.parse("record['recovery']=ADOPTED_RECOVERY_PROVENANCE()").body[0]);changes.append('adopted_recovery_provenance')
 assert changes.count('scope_keys')==6 and changes.count('isolated_runtime_path')==2 and len(changes)==9,changes
 ast.fix_missing_locations(fn);ns=vars(original)|dict(HERE=H,RECOVERY=RECOVERY,TASK=TASK,ADOPTED_RECOVERY_PROVENANCE=provenance)
 return fn,ns,changes

def plan():
 fn,ns,changes=assembled();before=next(i for i,n in enumerate(fn.body)if isinstance(n,ast.With));fn.body=fn.body[:before];ast.fix_missing_locations(fn);exec(compile(ast.Module(body=[fn],type_ignores=[]),str(SOURCE)+':prepare_evidence_only_no_ledger','exec'),ns);ns['main']();return dict(status='PLAN_VERIFIED_NO_FORMAL_WRITE',task=TASK,keys=56640,samples=72,evidence=pin(H/'ROOT_ACCEPTANCE.json'),changes=changes,event=original.EVENT,axis=original.AXIS)
def post():
 fn,ns,_=assembled();exec(compile(ast.Module(body=[fn],type_ignores=[]),str(SOURCE)+':same_original_shared_transaction_recovery_binding','exec'),ns);ns['main']()
if __name__=='__main__':
 assert sys.argv[1:]in[['plan'],['post']];print(json.dumps(plan(),ensure_ascii=False))if sys.argv[1]=='plan'else post()

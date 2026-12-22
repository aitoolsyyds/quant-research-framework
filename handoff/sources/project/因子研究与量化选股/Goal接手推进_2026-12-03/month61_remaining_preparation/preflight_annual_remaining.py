"""Bind exact original annual metadata to bucket15 independently prepared oracle."""
from pathlib import Path
import json,sys,hashlib,ast
HERE=Path(__file__).resolve().parent;PIPE=HERE.parents[1]/'本地自动流水线_2026-12-03'
sys.path.insert(0,str(PIPE/'month61_first_batch_adoption_v1'))
import annual_entry as first
import annual
from controls import bound,doc,read
BUCKET=int(sys.argv[1]);OWN=HERE/f'bucket_{BUCKET:02d}'
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def main():
 original=bound(pin(PIPE/'month61_execution_E_v1/remaining_execution_scope.json'))
 inv=bound(original['inventory']);ready=bound(pin(OWN/'EXPECTED_READY.json'))
 selected=dict(expected_ready=pin(OWN/'EXPECTED_READY.json'),input_acceptance=pin(OWN/'verified_input_v1/input_receipt.json'),oracle_scope=pin(OWN/'execution_scope.json'))
 policy=dict(status=original['status'],stage=original['stage'],effects=False,state_dir=original['state_dir'],inventory=original['inventory'],code=original['code'],archives={},annual={f'month61.{BUCKET}.{y}':selected for y in ready['years']})
 path=OWN/'annual_execution_scope.json';assert not path.exists();path.write_text(json.dumps(policy,ensure_ascii=False,indent=2));adoption=pin(path)
 raw_pin,raw=read(PIPE/'month61_autonomous_v1/annual.py');annual.need(raw_pin==policy['code']['annual'],'FROZEN_ANNUAL')
 node,=(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='binding');source=ast.get_source_segment(raw.decode(),node)
 for old,new in {'home.name == f"bucket_{bucket:02}" and home.parent.parent == B101':'home == OWNED_ORACLE_HOME','Path(chooser["oracle_scope"]["path"]).parent == CTL':'Path(chooser["oracle_scope"]["path"]) == OWNED_ORACLE_PLAN'}.items():
  annual.need(source.count(old)==1,'EXACT_PATH_ADAPTATION');source=source.replace(old,new)
 annual.OWNED_ORACLE_HOME=OWN;annual.OWNED_ORACLE_PLAN=OWN/'execution_scope.json';original_module=annual.module
 def module(name,path,expected,include=None):
  result=original_module(name,path,expected,include)
  if name=='_month61_checker':
   first.ORACLE_HOME=OWN;first.PROOF_STATUS='OWNED_EXACT_B101_ORDINARY_BUCKET_CALCULATION_CHECK_ONLY';first.owned_context(result,expected)
  return result
 annual.module=module;exec(compile(source,str(raw_pin['path'])+':owned_generic_bucket_binding','exec'),vars(annual))
 results=[]
 for scope in sorted(policy['annual']):
  bucket,year=annual.scope_slot(scope);row,=(r for r in inv['rows'] if (r['bucket'],r['year'])==(bucket,year));annual.need(row['route']=='WAIT_B101_EXPECTATION_AND_ADOPTION' and not row['overlay_keys'],'ORDINARY_PENDING_SCOPE')
  _,plan,_,_,_=annual.binding(scope,adoption,policy,inv,row);results.append(dict(scope=scope,keys=plan['exact_scope']['keys'],samples=row['source_expectation_keys']))
 result=dict(status='ORIGINAL_ANNUAL_BINDINGS_PREFLIGHT_PASSED_NOT_EXECUTED',annual_execution_scope=adoption,results=results,keys=sum(r['keys'] for r in results),samples=sum(r['samples'] for r in results),numerical_run=False,effects=False)
 (OWN/'ANNUAL_PREFLIGHT.json').write_text(json.dumps(result,ensure_ascii=False,indent=2));print(json.dumps(result,ensure_ascii=False))
if __name__=='__main__':main()

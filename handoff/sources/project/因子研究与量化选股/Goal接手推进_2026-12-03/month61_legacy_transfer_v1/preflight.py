"""Bind all legacy scopes to original independent expected inputs, without execution."""
from pathlib import Path
import json,sys,hashlib,subprocess
HERE=Path(__file__).resolve().parent;PIPE=HERE.parents[1]/'本地自动流水线_2026-12-03'
sys.path.insert(0,str(PIPE/'month61_autonomous_v1'))
import annual
from controls import bound

def pin(p):
 raw=p.read_bytes();return dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
def main():
 adoption=pin(HERE/'execution_scope.json');policy=bound(adoption);inventory=bound(policy['inventory']);results=[];retained=[]
 for scope in sorted(policy['annual']):
  bucket,year=annual.scope_slot(scope);row,=(r for r in inventory['rows'] if (r['bucket'],r['year'])==(bucket,year))
  assert row['route']=='HELD_OLD_PAUSED_WAVE' and row['overlay_keys']==0
  _,plan,_,_,_=annual.binding(scope,adoption,policy,inventory,row)
  assert plan['exact_scope']['keys']==row['keys']
  evidence=row['legacy_start_evidence']
  if evidence:
   for ref in evidence['commit_pins']:
    assert pin(Path(ref['path']))==ref,'OLD_PARTIAL_DRIFT';retained.append(ref)
  results.append(dict(scope=scope,keys=row['keys'],samples=row['source_expectation_keys'],legacy_partial_keys=evidence['committed_keys'] if evidence else 0))
 assert len(results)==27 and sum(r['keys'] for r in results)==704062
 report=dict(status='ALL27_ORIGINAL_BINDINGS_VERIFIED_NOT_EXECUTED',results=results,keys=704062,samples=sum(r['samples'] for r in results),retained_commit_pins=retained,execution_scope=adoption,old_processes_resumed=False,formula_changes=False,effects=False)
 (HERE/'PREFLIGHT.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in report.items() if k not in ['results','retained_commit_pins']},ensure_ascii=False))
if __name__=='__main__':main()

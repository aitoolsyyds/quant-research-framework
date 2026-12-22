"""Audit frozen partial parts against the exact formal axis without resuming writers."""
from pathlib import Path
import json,hashlib,sys,collections,subprocess
HERE=Path(__file__).resolve().parent;PIPE=HERE.parents[1]/'本地自动流水线_2026-12-03'
sys.path.insert(0,str(PIPE/'month61_autonomous_v1'));import annual
from controls import bound

def pin(p):
 raw=p.read_bytes();return dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
def checked(ref):
 p=Path(ref['path']);assert p.resolve()==p and pin(p)==ref,'OLD_PIN_DRIFT';return p

def main():
 adoption=pin(HERE/'execution_scope.json');policy=bound(adoption);inventory=bound(policy['inventory']);records=[]
 for row in inventory['rows']:
  if row['route']!='HELD_OLD_PAUSED_WAVE' or not row['legacy_start_evidence']:continue
  scope=f"month61.{row['bucket']:02d}.{row['year']}";_,plan,_,_,_=annual.binding(scope,adoption,policy,inventory,row)
  nodes={f'{phase}_{node["sequence"]:02d}':node for phase,group in plan['phase_keys'].items() for node in group['microbatches']}
  evidence=row['legacy_start_evidence'];root=Path(evidence['run_root']);members=[];parts=[];ids=set();keys=0
  assert not root.is_relative_to(HERE) and not HERE.is_relative_to(root)
  for ref in evidence['commit_pins']:
   path=checked(ref);commit=json.loads(path.read_bytes());assert path==root/'baseline'/commit['part']/'commit.json';node=nodes[commit['part']]
   assert commit['keys']==node['keys'] and commit['key_sha256']==node['expected_canonical_key_sha256'] and commit['result_origin']=='REAL' and commit['complete_wire_match'] is True
   assert commit['checkpoint_launcher_sha256']==policy['code']['launcher']['sha256'] and commit['commit_verifier_sha256']==policy['code']['commit_verifier']['sha256']
   ids.add(commit['identity']);keys+=commit['keys'];parts.append(commit['part']);members.append(ref)
   for kind,body in commit['files'].items():assert checked(body)==path.parent/(kind+'.parquet');members.append(body)
   for body in commit['coordinate_pins']:
    f=checked(body);assert f.parent==root/'native_coordinates';assert json.loads(f.with_suffix('.json').read_bytes())==body;members.extend([body,pin(f.with_suffix('.json'))])
  assert len(ids)==1 and keys==evidence['committed_keys'] and len(parts)==evidence['committed_parts']
  records.append(dict(scope=scope,legacy_root=str(root),legacy_identity=next(iter(ids)),committed_keys=keys,remaining_keys=row['keys']-keys,parts=parts,members=members,decoded_wire_rechecked=False,live_target_identity_matched=False))
 assert len(records)==2 and sum(r['committed_keys'] for r in records)==19886
 raw=subprocess.run(['ps','ax','-o','pid=,pgid=,stat=,command='],capture_output=True,text=True,check=True).stdout
 observed=[line.strip() for line in raw.splitlines() if any(r['legacy_root'] in line for r in records)]
 report=dict(status='OLD_PARTIAL_AXIS_AND_ALL_PAYLOAD_PINS_VERIFIED_NOT_TRANSFER_ADOPTION',records=records,retained_keys=19886,remaining_keys=28365,matching_process_lines=observed,old_processes_resumed=False,formula_changes=False,effects=False)
 (HERE/'PARTIAL_READBACK.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in report.items() if k not in ['records','matching_process_lines']},ensure_ascii=False));print('matching legacy processes',len(observed))
if __name__=='__main__':main()

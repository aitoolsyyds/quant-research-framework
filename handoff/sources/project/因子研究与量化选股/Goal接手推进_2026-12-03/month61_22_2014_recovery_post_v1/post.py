"""Explicitly reviewed checkpoint2 compatibility over original monthly transaction."""
from pathlib import Path
import sys,importlib.util,json,hashlib
H=Path(__file__).resolve().parent;G=H.parent;E=G/'month61_22_2014_lifecycle_execution_v2'
sys.path.insert(0,str(E));V3=G/'month61_22_2014_recovery_collection_v3'
_spec=importlib.util.spec_from_file_location('_recovery_actual_adapter_launch_schema',V3/'collect.py');compatibility=importlib.util.module_from_spec(_spec);_spec.loader.exec_module(compatibility)
from recovery_common import pin,checked,doc,need,OLD,ID,STATE
SOURCE=G.parent/'本地自动流水线_2026-12-03/validation/month61_annual_posting_v2/post.py'
need(hashlib.sha256(SOURCE.read_bytes()).hexdigest()=='cbe05d4b7e7f283f8e15074fd4aee14cf1a57a59d56e621f0bef4016cd96637f','ORIGINAL_MONTHLY_TRANSACTION_DRIFT')
s=importlib.util.spec_from_file_location('_checkpoint2_original_monthly_publisher',SOURCE);v=importlib.util.module_from_spec(s);s.loader.exec_module(v)

def record():
 for ref in doc(V3/'RELEASE.json')['pins']:checked(ref)
 result=compatibility.collect()
 if not result['eligible']:return None,result
 root=E/'ROOT_ACCEPTANCE.json'
 if not root.exists():return None,dict(status='WAIT_ROOT_INDEPENDENT_RECOVERY_REVIEW',eligible=False,official_write=False)
 acceptance=doc(root);need(acceptance['status']=='ROOT_CHECKPOINT2_ORIGINAL_STRUCTURE_SAMPLES_AND_RUNTIME_BINDING_ACCEPTED'and acceptance['collection']==result and acceptance['collection_validator_release']==pin(V3/'RELEASE.json'),'ROOT_RECOVERY_EVIDENCE_DRIFT')
 receipt=STATE/'attempts'/ID/'check-002/receipt.json';r=doc(receipt);native={}
 for phase in ['compute','check']:
  p=STATE/'attempts'/ID/(phase+'-002/exit.json');e=doc(p)
  native[phase]=dict(exit=pin(p),pid=e['pid'],wall_seconds=e['wall_seconds'])
 inventory=v.shared.INVENTORY;checked(dict(path=str(inventory),bytes=inventory.stat().st_size,sha256=v.shared.INV_SHA))
 return dict(scope=ID,formal_keys=result['keys'],independent_samples=result['samples'],acceptance=pin(root),inventory=pin(inventory),receipt=pin(receipt),native=native,full_key_sha256=r['scope']['full_key_sha256'],sample_key_sha256=r['scope']['sample_key_sha256'],recovery_runtime_binding=dict(runtime_identity=result['runtime_identity'],logical_identity=result['logical_identity'],execution_release=pin(E/'RELEASE.json'),reused_keys=3599,new_keys=result['new_keys'],legacy_scheduler_status_changed=False),all_keys_independent_arithmetic=False,effects=False),result

def plan():
 r,status=record();return dict(status='READONLY_RECOVERY_POSTING_PLAN',eligible=[]if r is None else[r['scope']],record=r,recovery_status=status['status'],official_write=False)

def post_for_controller():
 r,status=record();need(r is not None,'RECOVERY_NOT_ROOT_ACCEPTED');return v.publish(v.shared.CTL,[r])
if __name__=='__main__':
 need(sys.argv[1:]==['plan'],'READONLY_PLAN_CLI_ONLY');x=plan();(H/'PLAN_RESULT.json').write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:z for k,z in x.items()if k!='record'},ensure_ascii=False))

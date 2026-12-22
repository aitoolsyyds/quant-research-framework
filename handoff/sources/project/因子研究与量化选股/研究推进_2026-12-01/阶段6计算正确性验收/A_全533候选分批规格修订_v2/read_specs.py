"""Read-only metadata overlay; this module runs no factor calculations."""
from pathlib import Path
import json,hashlib,copy
HERE=Path(__file__).resolve().parent
def load(p):return json.loads(Path(p).read_text())
def digest(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def effective_specs():
 overlay=load(HERE/'spec_overlay.json');base=Path(overlay['base_path'])
 if digest(base/'manifest.json')!=overlay['base_manifest_sha256'] or digest(base/'numerical_specs.json')!=overlay['base_specs_sha256']:raise ValueError('Frozen v1 binding mismatch')
 specs=load(base/'numerical_specs.json');patches={p['source_id']:p for p in overlay['patches']}
 immutable={'source_id','concept_family','original_cohort','source_version','exact_formula','source_full_contract','stage5_data_ready','inherited_local_holds'}
 for s in specs:
  p=patches.get(s['source_id'])
  if p:
   if immutable&set(p['replace']):raise ValueError('Immutable source identity/formula cannot be changed by overlay')
   original=hashlib.sha256(json.dumps(s,ensure_ascii=False,sort_keys=True).encode()).hexdigest()
   if original!=p['base_record_sha256']:raise ValueError('Base record mismatch '+s['source_id'])
   for k,v in p['replace'].items():s[k]=copy.deepcopy(v)
   s['local_gates']+=copy.deepcopy(p['append_local_gates'])
  s['execution_registration_gate_ref']=str(HERE/'execution_registration_gate.json')
  s['execution_registration_status']='REQUIRED_NOT_VERIFIED_BY_THIS_METADATA_DELIVERY'
  s['listed_local_gates_exhaustive']=False
 return specs
def all1153_destinations():
 overlay=load(HERE/'spec_overlay.json');base=Path(overlay['base_path']);return load(base/'all1153_destinations.json')
def effective_batches():
 overlay=load(HERE/'spec_overlay.json');base=Path(overlay['base_path']);plan=load(base/'batch_plan.json');b=load(HERE/'batch_plan_overlay.json')
 for move in b['reassignments']:
  for batch in plan['batches']:
   if move['source_id'] in batch['source_ids']:batch['source_ids'].remove(move['source_id']);batch['count']=len(batch['source_ids']);batch['representatives']=[s for s in batch['representatives'] if s!=move['source_id']]
 plan['batches']+=b['new_batches'];plan['version']='stage6-full533-plan-overlay.2';plan['controller_acceptance']=None
 return plan

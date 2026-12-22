"""Read-only segmented provenance to original monthly publisher record; never posts."""
from pathlib import Path
import importlib.util,json,sys,hashlib
H=Path(__file__).resolve().parent;G=H.parent;E=G/'month61_27_2017_microbatch_process_v2';sys.path.insert(0,str(E))
s=importlib.util.spec_from_file_location('_segmented_recovery_runtime_readback',E/'run.py');R=importlib.util.module_from_spec(s);s.loader.exec_module(R)
def records():
 R.metadata();p=R.doc(E/'VERIFIED_RECOVERY.json');root=E/'ROOT_FULL_RECOVERY_ACCEPTANCE.json';R.pin(root)
 assert p['eligible']and p['keys']==27816 and p['samples']==1464 and p['initial_retained_keys']==3843 and p['segmented_new_keys']==23973
 groups=[R.verify_segment(i)for i in range(2,16)];assert groups==p['segments']and groups[-1]['full_scope_complete']and all(not x['full_scope_complete']for x in groups[:-1])
 R.failures();R.native(15,'check');budget=R.load(E/'micro_budget.py','_posting_actual_budget').account(16,require_remaining=False);assert budget==p['logical_compute_budget']and budget['charged_seconds']<=3600
 rp=R.STATE/'attempts'/R.ID/'check-015/receipt.json';r=R.doc(rp);assert r['complete']is True and r['task_identity']==p['logical_identity']and r['comparison']['passed']is True and r['comparison']['abs']==1e-12 and r['comparison']['rel']==1e-10
 ep=rp.with_name('exit.json');e=R.doc(ep)
 return [dict(scope=R.ID,formal_keys=p['keys'],independent_samples=p['samples'],acceptance=R.pin(E/'VERIFIED_RECOVERY.json'),inventory=R.pin(R.PIPE/'month61_autonomous_v1/inventory_v2.json'),receipt=R.pin(rp),native=dict(compute_segments=groups,check=dict(exit=R.pin(ep),pid=e['pid'],wall_seconds=e['wall_seconds'])),full_key_sha256=r['scope']['full_key_sha256'],sample_key_sha256=r['scope']['sample_key_sha256'],gc_runtime_binding=dict(runtime_identity=p['runtime_identity'],logical_identity=p['logical_identity'],initial_retained_keys=3843,segmented_new_keys=23973,final_phase_retained_keys=p['retained_keys'],node=p['node'],code_release=p['code_release'],controller_adoption=R.pin(root),legacy_scheduler_status_changed=False),original_failed_attempts=[x for x in budget['records']if x['index']in [1]],preserved_pid_reuse_stop=dict(status='OLD_CONTROL_STOP_NOT_MATH_FAILURE',refs=[R.pin(p)for p in [R.PRIOR/'RELEASE.json',R.PRIOR/'CODE_RELEASE.json',R.PRIOR/'CONTINUE_RUN.log']+sorted(R.PRIOR.glob('attempts/*73081/FAILED.json'))]),logical_compute_budget=budget,all_keys_independent_arithmetic=False,effects=False)]
if __name__=='__main__':
 assert sys.argv[1:]==['plan'];out=records();R.save(H/'CANDIDATE_RECORDS.json',out);print(json.dumps(dict(records=R.pin(H/'CANDIDATE_RECORDS.json'),scope=R.ID,keys=27816,samples=1464,official_write=False)))

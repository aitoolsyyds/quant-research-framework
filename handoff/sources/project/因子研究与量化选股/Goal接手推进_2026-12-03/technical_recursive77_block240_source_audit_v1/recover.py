"""Original 69-group audit body, exact new stopped-owner frontdoor; no numerical runtime."""
from pathlib import Path
import ast,inspect,importlib.util,sys,os,json
H=Path(__file__).resolve().parent;G=H.parent;R=G/'technical_recursive77_recovery_queue_v3';SCOPE=R/'scopes/block_240'
for key in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[key]='2'
s=importlib.util.spec_from_file_location('_original_full_source_audit',G/'technical_recursive77_v2_failure_audit_v1/audit.py');O=importlib.util.module_from_spec(s);sys.modules[s.name]=O;s.loader.exec_module(O)

def main():
 for ref in O.doc(H/'RELEASE.json')['pins']:assert O.pin(ref['path'])==ref
 plan_ref=O.doc(SCOPE/'PLAN_REF.json');assert O.pin(plan_ref['path'])==plan_ref;plan=O.doc(plan_ref['path']);phase=SCOPE/'native'/plan['task'];e=O.doc(phase/'compute.exit.json');l=O.doc(phase/'compute.launch.json');stop=R/'continuation_control_v4/ROOT_CAPACITY_STOP_INTENT.json';intent=O.doc(stop);selection=O.doc(R/'ROOT_SELECTION.json')
 assert intent['native_pid']==e['pid']==l['pid']==97942 and intent['native_identity']==e['identity']==l['identity']and intent['status']=='ROOT_INTENT_STOP_SINGLE_NATIVE_CURRENT_LAYOUT_PROVEN_UNFINISHABLE';assert e['native_exit']==-15 and e['source']=='OWN_SUBPROCESS_WAIT'and e['reason']is None and l['rss_cap']==1<<30;assert l['argv']==[str(G.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(SCOPE/'recover.py'),'compute',plan['task']];assert selection['release']==O.pin(R/'RELEASE.json')and selection['scope_index']==O.pin(R/'SCOPE_INDEX.json')and plan['id']in selection['allowed_blocks']
 # Original full wire/CRC/grid/clock/seed/boundary/certificate checks retained verbatim.
 text=inspect.getsource(O.main);body=text[text.index(' qa=load('):];old="plan=pin(SCOPE/'PLAN.json')";assert body.count(old)==1;body=body.replace(old,'plan=plan_ref');body=body.replace("(H/'CANONICAL_INSPECTION.json').write_text", "(H/'CANONICAL_INSPECTION.json').write_text")
 namespace=vars(O)|dict(H=H,G=G,V2=R,SCOPE=SCOPE,DAY='2024-12-18',plan=plan,plan_ref=plan_ref,phase=phase)
 exec(compile('if True:\n'+body,str(O.__file__)+':same_full_source_body_new_owner_frontdoor','exec'),namespace)
 result=O.doc(H/'CANONICAL_INSPECTION.json');assert result['keys']==94 and result['sources']==69;result['intentional_capacity_stop']=O.pin(stop);result['interruption_kind']='ROOT_INTENTIONAL_STOP_NOT_ORIGINAL_RESOURCE_FAILURE';result['old_native_reason']=None
 (H/'AUDIT_RESULT.json').write_text(json.dumps(result,indent=2));print(json.dumps(dict(status='ORIGINAL69SOURCE94_CANONICAL_CLOCK_SEED_AUDIT_NEW_ROOT_STOPPED_OWNER',pid=os.getpid(),keys=94,sources=69,old_owner=97942,old_reason=None)))
if __name__=='__main__':main()

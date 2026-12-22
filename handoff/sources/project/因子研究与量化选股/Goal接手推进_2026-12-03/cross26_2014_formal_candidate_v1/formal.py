"""Exact adopted2014 mapping into original cross26 shared transaction; no automatic post."""
from pathlib import Path
from types import FunctionType
import importlib.util,sys,json
H=Path(__file__).resolve().parent;G=H.parent;Y=G/'cross26_2014_2015_parallel_execution_v1/years/2014';TASK='cross26.00.2014'
s=importlib.util.spec_from_file_location('_cross2014_original_shared_formal',G/'cross26_composite_adoption_candidate_v1/formal.py');O=importlib.util.module_from_spec(s);sys.modules[s.name]=O;s.loader.exec_module(O)
pin,checked=O.pin,O.checked
def doc(ref):return O.doc(pin(ref)if isinstance(ref,Path)else ref)

def verify(root,accepted,collection,plan,l,e):
 assert root['status']=='ROOT_FULL_STRUCTURE_FIXED_STATE_SAMPLES_ADOPTED_WAIT_FORMAL_POST'
 assert root['scope']==collection['composite']['output_scope']==plan['scope']and root['scope']['year']=='2014'and root['scope']['bucket']==0 and root['scope']['candidates']==21052
 assert root['keys']==accepted['keys']==collection['composite']['keys']==plan['expected_keys']==254540
 assert root['prespecified_state_samples']==accepted['samples']==312 and root['states']==collection['composite']['states']=={'HELD':254540}
 assert all(root[k]==0 for k in ['finite_arithmetic_sample_cases','accepted_usable_factor_definitions'])and all(root[k]is False for k in ['all_keys_independent_arithmetic','full_reference_pool_confirmed','efficacy_authorized'])
 assert accepted['single_native_compute0_claimed']is False
 assert root['collection']==accepted['collection']and root['native_exit']==accepted['native']['exit']
 assert type(e['native_exit'])is int and e['native_exit']==0 and e['source']=='OWN_SUBPROCESS_WAIT'and e['reason']is None and e['pid']==l['pid']==collection['metadata_merge_pid']and e['identity']==l['identity']and l['rss_cap']==1<<30 and e['peak_sampled_rss']<=1<<30
 expected=[str(G.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(G/'cross26_block_continuation_candidate_v6/execution.py'),'collect',str(Y/'fullcheck_plan/COLLECT_PLAN_REF.json'),str(Y/'fullcheck_plan/full_collection')];assert l['argv']==expected
 assert doc(Y/'fullcheck_plan/COLLECT_PLAN_REF.json')==accepted['collect_plan']
 full=doc(collection['full_check']);gold=doc(plan['gold']);assert full['status']=='passed'and full['complete']is True and full['differences']==0 and full['full_keys']==254540 and full['independent_samples']==gold['sample_count']==len(gold['values'])==312 and full['scope']==root['scope']and full['states']==root['states']and gold['finite_arithmetic_cases']==0
 assert collection['status']=='FULL_COMPOSITE_ORIGINAL_STRUCTURE_AND_FIXED_SAMPLES_PENDING_ROOT_ADOPTION'and collection['composite']['request']==plan['request']and collection['composite']['sources']==26
 assert sum(r['bytes']for r in collection['composite']['files'])==137772543<256<<20

def collect():
 if (H/'RELEASE.json').exists():
  for ref in doc(H/'RELEASE.json')['pins']:checked(ref)
 rootref=pin(Y/'ROOT_FULL_SCOPE_ACCEPTANCE.json');root=doc(rootref);accepted=doc(Y/'ACCEPTED_SCOPE.json');collection=doc(accepted['collection']);plan=doc(accepted['collect_plan']);l=doc(accepted['native']['launch']);e=doc(accepted['native']['exit']);verify(root,accepted,collection,plan,l,e)
 for group in plan['validated_groups']:O.collect_receipt(group,doc(group['proof']),doc(group['check_exit']),doc(group['check_launch']))
 for m in collection['source_member_mapping']:
  checked(m['original']);checked(m['merged']);assert m['original']['bytes']==m['merged']['bytes']and m['original']['sha256']==m['merged']['sha256']
 return dict(task=TASK,evidence=rootref,root_document=root,keys=254540,states=root['states'],prespecified_cases=312)
changes=O.changes
post_for_controller=FunctionType(O.post_for_controller.__code__,O.post_for_controller.__globals__|dict(collect=collect,changes=changes,AXIS=O.AXIS))
def plan():
 r=collect();before=O.S.snapshot(O.S.CTL);added,after=changes(O.S.CTL,before,[r]);assert not added or changes(O.S.CTL,{'raw':after},[r])==([],{})
 return dict(status='READONLY2014_ORIGINAL_SHARED_TRANSACTION_CANDIDATE',eligible=added,keys=254540,state_only=True,usable0=True,full_reference_pool_confirmed=False,official_write=False)
if __name__=='__main__':assert sys.argv[1:]==['plan'];print(json.dumps(plan()))

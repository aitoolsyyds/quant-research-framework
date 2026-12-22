"""Original cross event/metric and shared transaction; strict new composite record admission only."""
from pathlib import Path
from types import FunctionType
import importlib.util,json,sys
H=Path(__file__).resolve().parent;s=importlib.util.spec_from_file_location('_cross2012_mixed_api',H/'api.py');a=importlib.util.module_from_spec(s);sys.modules[s.name]=a;s.loader.exec_module(a)
def base():
 a.services();return a.load(H.parent/'cross26_composite_adoption_candidate_v1/formal.py','_cross2012_original_composite_formal')
def collect():
 a.preflight();binding=H/'ROOT_BINDING.json'
 if not binding.exists():return None
 b=a.doc(a.pin(binding));root=a.doc(b['root']);assert root==b['root_document']and Path(b['root']['path'])==H/'ROOT_FULL_SCOPE_ACCEPTANCE.json'
 assert root['status']=='ROOT_CROSS26_MIXED_ORPHAN_AND_NATIVE_FULL_SCOPE_ADOPTED_NOT_USABLE_FACTOR'and root['scope']==dict(bucket=0,year='2012')and root['keys']==279162 and root['prespecified_state_samples']==312
 result=a.doc(b['result']);assert b['result']==a.pin(H/'RESULT.json');collection=a.doc(result['collection']);admission=a.doc(result['admission']);p=admission['plan'];ready=a.build_plan();assert ready['plan']==p
 e=a.doc(b['check_exit']);l=a.doc(b['check_launch']);assert b['check_exit']==a.pin(H/'native'/a.NATIVE_TASK/'check.exit.json')and b['check_launch']==a.pin(H/'native'/a.NATIVE_TASK/'check.launch.json')
 assert e['source']=='OWN_SUBPROCESS_WAIT'and e['native_exit']==0 and e['reason']is None and e['pid']==l['pid']==result['pid']==collection['metadata_merge_pid']and e['identity']==l['identity']and l['rss_cap']==1<<30 and e['peak_sampled_rss']<=1<<30 and l['argv']==['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(H/'recover.py'),'check',a.NATIVE_TASK]
 full=a.doc(collection['full_check']);composite=collection['composite'];assert full['status']=='passed'and full['complete']is True and full['full_keys']==composite['keys']==p['expected_keys']==root['keys']==279162 and full['scope']==p['scope']==root['scope']and full['independent_samples']==312 and full['differences']==0 and full['states']==composite['states']==root['states']
 assert collection['status']=='FULL_COMPOSITE_ORIGINAL_STRUCTURE_AND_FIXED_SAMPLES_PENDING_ROOT_ADOPTION'and composite['request']==p['request']and composite['sources']==26 and composite['actual_native_provenance']==p['validated_groups']
 assert root['candidate_release']==a.pin(H/'RELEASE.json')
 assert result['orphan_compute_exit']is None and result['single_native_compute_success_claimed']is False and root['orphan_compute_exit']is None and root['single_native_compute_success_claimed']is False
 assert root['finite_arithmetic_sample_cases']==root['accepted_usable_factor_definitions']==0 and root['all_keys_independent_arithmetic']is False and root['efficacy_authorized']is False and root['full_reference_pool_confirmed']is False
 assert root['result']==b['result']and root['check_exit']==b['check_exit']and root['check_launch']==b['check_launch']
 for entry in p['validated_groups']:a.admit(p,entry)
 for mapping in collection['source_member_mapping']:
  a.checked(mapping['original']);a.checked(mapping['merged']);assert mapping['original']['bytes']==mapping['merged']['bytes']and mapping['original']['sha256']==mapping['merged']['sha256']
 assert sum(r['bytes']for r in composite['files'])<256<<20
 gold=a.doc(p['gold']);assert gold['sample_count']==len(gold['values'])==312 and gold['finite_arithmetic_cases']==0
 return dict(task=a.TASK,evidence=b['root'],root_document=root,keys=root['keys'],states=root['states'],prespecified_cases=312)
def plan():
 original=base();r=collect();before=original.S.snapshot(original.S.CTL);added,after=original.changes(original.S.CTL,before,[r]if r else[])
 if added:assert original.changes(original.S.CTL,{'raw':after},[r])==([],{})
 return dict(status='READ_ONLY_MIXED_CROSS2012_ORIGINAL_TRANSACTION_PLAN',waiting_root_binding=r is None,eligible=added,official_write=False)
def post_for_controller():
 original=base();fn=FunctionType(original.post_for_controller.__code__,original.post_for_controller.__globals__|dict(collect=collect,changes=original.changes,AXIS=original.AXIS));return fn()
if __name__=='__main__':assert sys.argv[1:]==['plan'];print(json.dumps(plan()))

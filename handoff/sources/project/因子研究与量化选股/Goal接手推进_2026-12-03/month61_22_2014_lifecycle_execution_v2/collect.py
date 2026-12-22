"""Read-only recovery compatibility: actual runtime + original logical checker.
No source qualification change, schedulerpass fabrication or formal posting.
"""
from recovery_common import *

def collect():
 node,old=verify();terminal=H/'TERMINAL.json'
 if not terminal.exists():return dict(status='WAIT_REAL_NATIVE_RECOVERY_NO_ACCEPTANCE',eligible=False,official_write=False)
 need(doc(terminal)['status']=='ACTUAL_CHECKPOINT2_COMPUTE_CHECK_NATIVE0_PENDING_ROOT_RECOVERY_ADOPTION','ACTUAL_NATIVE_COMPLETION')
 refs=[];bridges={}
 for phase in ['compute','check']:
  folder=STATE/'attempts'/ID/f'{phase}-002';e=doc(folder/'exit.json');launch=doc(folder/'worker_launched.json');completed=doc(folder/'worker_completed.json');bridge=doc(folder/'RUNTIME_LOGICAL_BRIDGE.json')
  need(e['native_exit']==e['supervisor_exit']==0 and e['reason']is None and e['phase']==phase and e['mode']=='checkpoint'and e['attempt']==2 and e['sqlite_written']is False,'REAL_CHECKPOINT2_NATIVE_EXIT0')
  need(e['pid']==e['adapter_pid']==completed['adapter_pid']==bridge['actual_adapter_pid']and e['claim_token']==launch['claim_token']==completed['claim_token']and bridge['actual_adapter_identity']==[launch['pgid'],completed['adapter_start_identity']],'REAL_ADAPTER_IDENTITY')
  need(launch['argv_sha256']==digest(node['task']['command'if phase=='compute'else'check_command'])and bridge['actual_command']==node['task']['command'if phase=='compute'else'check_command'],'NEW_RUNTIME_COMMAND')
  need(bridge['runtime_task_identity']==node['identity']and bridge['logical_task_identity']==old['identity']and bridge['runtime_node']==pin(H/'RECOVERY_NODE.json')and bridge['execution_release']==pin(H/'RELEASE.json')and bridge['legacy_scheduler_status_changed']is False,'EXPLICIT_RUNTIME_LOGICAL_BRIDGE')
  need(e['peak_group_rss_sampled']<=node['work_resource'if phase=='compute'else'check_resource']['rss_bytes'],'ORIGINAL_RESOURCE_CAP')
  for name in ['exit.json','worker_launched.json','worker_completed.json','RUNTIME_LOGICAL_BRIDGE.json']:refs.append(pin(folder/name))
  bridges[phase]=bridge
 oldfailure=doc(OLD/(ID+'.native_run/COMPUTE_WAIT.json'));need(oldfailure['native_exit']==-15 and oldfailure['reason']=='WORKER_GROUP_RSS_CAP','OLD_FAILURE_NOT_ERASED')
 evidence=doc(CAND/'SOURCE_EVIDENCE.json')
 for row in evidence['retained_commits']:
  for r in row['pins']:checked(r)
 logical_receipt=STATE/'attempts'/ID/'check-002/receipt.json';r=doc(logical_receipt)
 need(r['task_id']==ID and r['task_identity']==old['identity']and r['status']=='passed'and r['complete']is True,'ORIGINAL_LOGICAL_CHECKER_RECEIPT_NOT_NEW_SCHEDULERPASS')
 policy=doc(checked(old['execution_scope']));inventory=doc(checked(policy['inventory']));item,=[x for x in inventory['rows']if x['bucket']==22 and x['year']==2014]
 need(r['scope']['bucket']==22 and r['scope']['year']==2014 and r['scope']['full_key_sha256']==item['full_key_sha256']and r['scope']['sample_key_sha256']==item['source_expectation_keys_sha256']and r['scope']['expected_ready_sha256']==evidence['original_expected_ready']['sha256']and r['scope']['policy_sha256']==old['execution_scope']['sha256'],'ORIGINAL_SCOPE_AND_EXPECTATION_HASH')
 need(r['observed']['counts']==dict(structure=dict(mode='full',checked=item['keys'],expected=item['keys'],differences=0),numeric=dict(mode='prespecified_sample',checked=item['source_expectation_keys'],expected=item['source_expectation_keys'],differences=0)),'ORIGINAL_FULL_STRUCTURE_AND_PRESPECIFIED_SAMPLES')
 need(r['comparison']['passed']is True and r['comparison']['mode']=='tolerance'and r['comparison']['abs']==1e-12 and r['comparison']['rel']==1e-10,'ORIGINAL_TOLERANCE_UNCHANGED')
 attempt=OUT/'producer_attempts/002';life=doc(attempt/'LIFECYCLE_BOUNDARY_EVENTS.json');ready=doc(attempt/'RESULT_READY.json');note=ready['input_io']
 need(life['runtime_identity']==node['identity']and life['logical_identity']==old['identity']and life['patch']['lifecycle_patch_sha256']==pin(CAND/'lifecycle.py')['sha256']and life['math_changed']is False,'ACTUAL_LIFECYCLE_PATCH_BINDING')
 need(len(life['events'])==note['counts']['engine_native_calls']and all(e['completed']for e in life['events'])and note['counts']['skipped_existing_keys']==3599 and note['counts']['new_keys']==item['keys']-3599,'EXACT_RETAINED_AND_NEW_COUNTS')
 need(ready['task_identity']==old['identity']and ready['key_count']==item['keys'],'ORIGINAL_READY_LOGICAL_SCOPE')
 binding=doc(checked(ready['compute_binding']));need(binding['expected_ready']==evidence['original_expected_ready']and binding['adoption']==old['execution_scope'],'ORIGINAL_READY_EXPECTATION_AND_ADOPTION')
 need(r['scope']['stage']=='calculation_correctness_only'and r['scope']['efficacy_authorized']is False,'NO_EFFICACY_SCOPE')
 for ref in r['artifacts']:
  actual=pin(ref['path']);need(actual['sha256']==ref['sha256'],'ORIGINAL_RECEIPT_ARTIFACT_HASH');refs.append(actual)
 plan=doc(OUT/'plan.json');expected_parts={f'{phase}_{n["sequence"]:02d}':n for phase,g in plan['phase_keys'].items()for n in g['microbatches']};seen_parts=set()
 for ref in ready['commits']:
  commit=doc(checked(ref));refs.append(ref);part=commit['part'];need(part in expected_parts and part not in seen_parts,'EXACT_FINAL_PART_SET');seen_parts.add(part);target=expected_parts[part]
  need(commit['keys']==target['keys']and commit['key_sha256']==target['expected_canonical_key_sha256']and commit['identity']==note['identity'],'FINAL_PART_SCOPE_KEYS_IDENTITY')
  for payload in list(commit['files'].values())+commit['coordinate_pins']:checked(payload);refs.append(payload)
 need(seen_parts==set(expected_parts),'ALL18_FINAL_COMMITS_REQUIRED')
 # Original independent checker enforces every finalcommit wire/keys; retain
 # actual bound artifacts rather than treating exit0 as numerical acceptance.
 refs.extend([pin(logical_receipt),pin(attempt/'RESULT_READY.json'),pin(attempt/'LIFECYCLE_BOUNDARY_EVENTS.json')])
 return dict(status='INDEPENDENT_RECOVERY_CANDIDATE_AWAITING_ROOT_ADOPTION',eligible=True,logical_scope=ID,runtime_identity=node['identity'],logical_identity=old['identity'],keys=item['keys'],samples=item['source_expectation_keys'],reused_keys=3599,new_keys=item['keys']-3599,evidence=refs,old_failure_preserved=True,legacy_scheduler_status_changed=False,all_keys_independent_arithmetic=False,official_write=False)
if __name__=='__main__':
 need(__import__('sys').argv[1:]==['plan'],'ONLY_READONLY_COLLECTION');r=collect();(H/'COLLECTION_PLAN.json').write_text(json.dumps(r,ensure_ascii=False,indent=2));print(json.dumps(r,ensure_ascii=False))

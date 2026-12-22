"""Generic correctedv3 identity/old-checker collector. No shared-ledger write."""
from gc_common import *
def collect_scope(scope):
 node,old=job(scope);a=node['attempt'];mode=node['mode'];out=output(scope);control=H/'native_runs'/scope;term=control/'TERMINAL.json'
 if not term.exists():return dict(scope=scope,eligible=False,status='WAIT_REAL_NATIVE_TERMINAL')
 need(doc(term)['status']=='NATIVE_COMPUTE_CHECK0_PENDING_ROOT_GC_ADOPTION','NATIVE_TERMINAL')
 evidence=[pin(term)];adapters={}
 for phase in ['compute','check']:
  f=STATE/'attempts'/scope/f'{phase}-{a:03d}';e,l,ad,c,bridge=[doc(f/n)for n in ['exit.json','worker_launched.json','adapter_launched.json','worker_completed.json','RUNTIME_LOGICAL_BRIDGE.json']]
  need(e['native_exit']==e['supervisor_exit']==0 and e['reason']is None and e['phase']==phase and e['mode']==mode and e['attempt']==a and e['sqlite_written']is False,'ACTUAL_NATIVE0_NOT_SCHEDULERPASS')
  for key in ['adapter_pid','argv_sha256','claim_token','pgid','pid','start_identity']:need(ad[key]==c[key],'V3_ADAPTER_COMPLETION_CHAIN:'+key)
  need(ad['pid']==l['pid']and ad['start_identity']==l['start_identity']and ad['adapter_start_identity']==e['adapter_start_identity']and c['native_exit']==e['native_exit']==0 and e['supervisor_pgid']==l['pgid']and e['supervisor_start_identity']==l['start_identity'],'V3_ADAPTER_START_FROM_LAUNCHED_NOT_COMPLETED')
  need(e['adapter_pid']==e['pid']==ad['adapter_pid']==bridge['actual_adapter_pid']and e['claim_token']==l['claim_token']==ad['claim_token'],'ACTUAL_ADAPTER_PID_CLAIM')
  need(bridge['actual_adapter_identity']==[l['pgid'],ad['adapter_start_identity']]and l['argv_sha256']==digest(node['task']['command'if phase=='compute'else'check_command']),'NEW_COMMAND_AND_ACTUAL_IDENTITY')
  need(bridge['runtime_task_identity']==node['identity']and bridge['logical_task_identity']==old['identity']and bridge['runtime_node']==pin(H/'nodes'/(scope+'.json'))and bridge['code_release']==pin(H/'CODE_RELEASE.json')and bridge['legacy_scheduler_status_changed']is False and bridge['logical_scope']==scope and bridge['actual_worker_launch']==pin(f/'worker_launched.json')and bridge['actual_command']==node['task']['command'if phase=='compute'else'check_command'],'EXPLICIT_RUNTIME_LOGICAL_BRIDGE')
  need(e['peak_group_rss_sampled']<=node['work_resource'if phase=='compute'else'check_resource']['rss_bytes'],'ORIGINAL_RSS_CAP')
  for n in ['exit.json','worker_launched.json','adapter_launched.json','worker_completed.json','RUNTIME_LOGICAL_BRIDGE.json']:evidence.append(pin(f/n))
  adapters[phase]=e['adapter_pid']
 policy=doc(checked(old['execution_scope']));inventory=doc(checked(policy['inventory']));b,y=map(int,scope.split('.')[1:]);item,=[r for r in inventory['rows']if(r['bucket'],r['year'])==(b,y)]
 rp=STATE/'attempts'/scope/f'check-{a:03d}/receipt.json';r=doc(rp);need(r['task_id']==scope and r['task_identity']==old['identity']and r['status']=='passed'and r['complete']is True,'ORIGINAL_LOGICAL_CHECKER_RESULT')
 s=r['scope'];need(s['family']=='MONTH61'and s['bucket']==b and s['year']==y and s['full_key_sha256']==item['full_key_sha256']and s['sample_key_sha256']==item['source_expectation_keys_sha256']and s['expected_ready_sha256']==policy['annual'][scope]['expected_ready']['sha256']and s['policy_sha256']==old['execution_scope']['sha256']and s['stage']=='calculation_correctness_only'and not s['efficacy_authorized'],'ORIGINAL_SCOPE_EXPECTATION_AND_POLICY')
 need(r['observed']['counts']==dict(structure=dict(mode='full',checked=item['keys'],expected=item['keys'],differences=0),numeric=dict(mode='prespecified_sample',checked=item['source_expectation_keys'],expected=item['source_expectation_keys'],differences=0)),'FULL_STRUCTURE_AND_ORIGINAL_SAMPLES')
 need(r['comparison']['passed']is True and r['comparison']['mode']=='tolerance'and r['comparison']['abs']==1e-12 and r['comparison']['rel']==1e-10,'ORIGINAL_TOLERANCE')
 attempt=out/'producer_attempts'/f'{a:03d}';ready=doc(attempt/'RESULT_READY.json');life=doc(attempt/'LIFECYCLE_BOUNDARY_EVENTS.json');note=ready['input_io'];retained=node['retained_keys']
 need(ready['task_identity']==old['identity']and ready['key_count']==item['keys']and note['pid']==adapters['compute']and note['counts'].get('skipped_existing_keys',0)==retained and note['counts'].get('new_keys',0)==item['keys']-retained,'REAL_RETAINED_AND_NEW_KEYS')
 need(life['runtime_identity']==node['identity']and life['logical_identity']==old['identity']and life['math_changed']is False and life['patch']['lifecycle_patch_sha256']==pin(CAND/'lifecycle.py')['sha256']and len(life['events'])==note['counts']['engine_native_calls']and all(x['completed']for x in life['events']),'PROVEN_LIFECYCLE_PATCH_AND_REAL_CALL_COUNT')
 note_path=out/f'invocation_baseline_{adapters["compute"]}.json';need(doc(note_path)==note,'ACTUAL_PRODUCER_INVOCATION_NOTE');evidence.append(pin(note_path))
 binding=doc(checked(ready['compute_binding']));need(binding['expected_ready']==policy['annual'][scope]['expected_ready']and binding['adoption']==old['execution_scope'],'ORIGINAL_BINDING_UNCHANGED')
 plan=doc(out/'plan.json');parts={f'{p}_{n["sequence"]:02d}':n for p,g in plan['phase_keys'].items()for n in g['microbatches']};seen=set()
 for ref in ready['commits']:
  v=doc(checked(ref));tag=v['part'];need(tag in parts and tag not in seen,'DISJOINT_FINAL_PARTS');seen.add(tag);target=parts[tag];need(v['keys']==target['keys']and v['key_sha256']==target['expected_canonical_key_sha256']and v['identity']==note['identity'],'FINAL_PART_SCOPE_IDENTITY');evidence.append(ref)
  for payload in list(v['files'].values())+v['coordinate_pins']:checked(payload);evidence.append(payload)
 need(seen==set(parts),'COMPLETE_FINAL_PART_SET')
 for ref in r['artifacts']:need(pin(ref['path'])['sha256']==ref['sha256'],'ORIGINAL_CHECK_ARTIFACT_HASH')
 if mode=='checkpoint':
  retained_doc=doc(H/'CHECKPOINT_RETAINED.json')
  for ref in retained_doc['pins']:checked(ref)
  need(doc(OLD/(scope+'.native_run/COMPUTE_WAIT.json'))['native_exit']==-15,'OLD_FAILURE_PRESERVED')
 evidence.extend([pin(rp),pin(attempt/'RESULT_READY.json'),pin(attempt/'LIFECYCLE_BOUNDARY_EVENTS.json')])
 return dict(status='VERIFIED_GC_RUNTIME_AND_LOGICAL_INDEPENDENT_CHECK_WAIT_ROOT_ADOPTION',eligible=True,scope=scope,keys=item['keys'],samples=item['source_expectation_keys'],retained_keys=retained,runtime_identity=node['identity'],logical_identity=old['identity'],node=pin(H/'nodes'/(scope+'.json')),code_release=pin(H/'CODE_RELEASE.json'),evidence=evidence,legacy_scheduler_status_changed=False,all_keys_independent_arithmetic=False,official_write=False)
if __name__=='__main__':
 import sys
 need(len(sys.argv)==3 and sys.argv[1]=='plan','READONLY_PLAN_SCOPE');r=collect_scope(sys.argv[2]);(H/('PLAN_'+sys.argv[2]+'.json')).write_text(json.dumps(r,ensure_ascii=False,indent=2));print(json.dumps({k:v for k,v in r.items()if k!='evidence'},ensure_ascii=False))

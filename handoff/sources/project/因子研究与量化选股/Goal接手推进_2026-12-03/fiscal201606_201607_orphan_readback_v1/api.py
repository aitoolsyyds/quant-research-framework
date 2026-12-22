"""Strict post-orphan readback: unknown producer exit remains unknown; independent check gets its own wait."""
from pathlib import Path
from types import FunctionType
import ast,importlib.util,json,sys,hashlib
from collections import Counter
H=Path(__file__).resolve().parent;G=H.parent;REC=G/'fiscal201606_201607_recovery_v1';OBS=G/'fiscal29543_orphan_observer_v1';TASK='fiscal162.201606.201607';CHECK_TASK=TASK+'.orphan_readback_v1'
s=importlib.util.spec_from_file_location('_fiscal606607_binding_v1',REC/'binding.py');b=importlib.util.module_from_spec(s)
if s.name not in sys.modules:sys.modules[s.name]=b;s.loader.exec_module(b)
else:b=sys.modules[s.name]
assert Path(b.__file__).resolve()==REC/'binding.py'
v=b.load_file(REC/'verify.py','_fiscal606607_verify_v1');original_restore=b.load_file(REC/'state_restore.py','_fiscal606607_state_restore_v1')
pin=v.pin;checked=v.checked

def doc(p):return json.loads(Path(p).read_bytes())
def save(p,j):
 with Path(p).open('x')as f:json.dump(j,f,indent=2);f.write('\n')
 return pin(p)
def preflight():
 p=doc(H/'PLAN.json')
 for r in p['pins']+doc(H/'CODE_RELEASE.json')['pins']:checked(r)
 launch=doc(checked(p['compute_launch']));assert launch['pid']==29543 and launch['identity']==p['target_identity']and launch['rss_cap']==3<<30 and launch['argv']==['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(REC/'recover.py'),'compute',TASK]
 lease=doc(checked(p['observer_lease']));dispatch=doc(checked(p['observer_dispatch']));assert lease['pid']==dispatch['pid']==47567 and lease['identity']==dispatch['identity']and lease['target_identity']==p['target_identity']and dispatch['target_pid']==29543
 return p

def disappeared():
 p=preflight();assert v.process_identity(29543)is None,'WAIT_EXACT_PRODUCER_STILL_LIVE_NO_READBACK'
 terminal=doc(OBS/'ORPHAN_TERMINAL.json');assert terminal['target_pid']==29543 and terminal['target_identity']==p['target_identity']and terminal['native_exit']is None and terminal['exit_observed']is False and terminal['source']=='NONPARENT_OBSERVATION_NOT_WAIT'and terminal['status']=='EXACT_ORPHAN_DISAPPEARANCE_OBSERVED_EXIT_UNKNOWN'
 assert not(REC/'native'/TASK/'compute.exit.json').exists(),'UNEXPECTED_OLD_EXIT_REQUIRES_NEW_REVIEW'
 return dict(native_exit=None,exit_observed=False,source='ORPHAN_DISAPPEARANCE_OBSERVED_NO_WAIT',launch=p['compute_launch'],observer_terminal=pin(OBS/'ORPHAN_TERMINAL.json'),observer_lease=p['observer_lease'],observer_dispatch=p['observer_dispatch'],signal_requested=terminal['signal_requested'],prior_unobserved_budget_interval_unknown=True)

def produced_complete():
 unknown=disappeared();ctl=doc(REC/'RECOVERY_PLAN.json');spec=ctl['tasks'][TASK];out=Path(spec['new_output']);made=doc(out/'RECOVERY_PRODUCED.json');assert made['pid']==29543 and made['task']==TASK and made['policy']==ctl['policy']and made['source_attempt']==spec['source_attempt']
 result=doc(checked(made['result']));assert result['prepared_objects']==709 and result['prepared_bytes']==350760923 and set(result['months'])=={'201606','201607'}
 assert sum(m['keys']for m in result['months'].values())==765450
 _,actual_spec,_,parts=b.bound()['context'](TASK);assert actual_spec==spec;batch,old,runtime,plans,*_=parts
 for month,m in result['months'].items():
  runtime.samples=runtime.sample_by_month[month];states=Counter();month_keys=0
  refs={x['bucket']:x['commit']for x in m['buckets']};assert len(m['buckets'])==len(refs)==64 and set(refs)==set(range(64));assert m['keys']==spec['calculation_plan']['months'][month]['total_keys']and m['retained_buckets']==len(spec['retained'][month])and m['new_buckets']==len(spec['missing'][month])
  for bucket,ref in refs.items():
   c=doc(checked(ref));states.update(c['states']);month_keys+=c['keys'];root=Path(spec['source_attempt']['path']).parent if str(bucket)in spec['retained'][month]else out
   if str(bucket)in spec['retained'][month]:assert ref==spec['retained'][month][str(bucket)]
   else:assert bucket in spec['missing'][month]
   assert Path(ref['path'])==root/('period='+month)/f'bucket={bucket:02d}'/'commit.json'and c['bucket']==bucket and c['period']==month and c['decision_at']==spec['calculation_plan']['months'][month]['decision_at']and c['origin']=='REAL'and c['status']=='COLUMNAR_BUCKET_ROUNDTRIP_VERIFIED'
   batch.verified_commit(old,runtime,ref,plans[month],'REAL',False,expected_dir=root/('period='+month))
   for payload in c['files'].values():checked(payload)
  assert month_keys==m['keys']and dict(states)==m['states']
 return dict(compute=unknown,produced=pin(out/'RECOVERY_PRODUCED.json'),result=made['result'],keys=765450,compute_success_claimed=False)

def independent_function():
 old=b.bound();source=b.SOURCE.read_text();node=next(n for n in ast.parse(source).body if isinstance(n,ast.FunctionDef)and n.name=='independent');original=ast.get_source_segment(source,node);site="out/'RECOVERY_INDEPENDENT_CHECK.json'";replacement="ORPHAN_REPORT";assert original.count(site)==1;changed=original.replace(site,replacement);assert ast.dump(ast.parse(changed.replace(replacement,site)),include_attributes=False)==ast.dump(ast.parse(original),include_attributes=False)
 ns=dict(old,ORPHAN_REPORT=H/'ORPHAN_INDEPENDENT_CHECK.json');exec(compile(changed,str(b.SOURCE)+':only_isolated_report_destination','exec'),ns)
 return ns['independent']

def check_evidence():
 admitted=produced_complete();folder=H/'native'/CHECK_TASK;l=doc(folder/'check.launch.json');e=doc(folder/'check.exit.json');proof=doc(H/'ORPHAN_INDEPENDENT_CHECK.json')
 assert l['pid']==e['pid']==proof['pid']and l['identity']==e['identity']and e['source']=='OWN_SUBPROCESS_WAIT'and type(e['native_exit'])is int and e['native_exit']==0 and e['reason']is None and v.process_identity(e['pid'])is None
 assert l['rss_cap']==2<<30 and e['peak_sampled_rss']<=l['rss_cap']and l['argv']==['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(H/'recover.py'),'check',CHECK_TASK]
 assert proof['status']=='MIXED_INDEPENDENT_CHECK_PASSED_NOT_FORMALLY_POSTED'and proof['producer_pid']==29543 and proof['task']==TASK and proof['result']==admitted['result']and proof['all_keys_independent_arithmetic']is False
 reports={x['period']:x for x in proof['reports']};assert set(reports)=={'201606','201607'}and sum(x['keys']for x in reports.values())==765450
 for r in reports.values():assert r['status']=='PASS_FULL_MONTH_KEYS_WIRE_CLOCKS_AND2916_INDEPENDENT_CASES'and r['independent_cases']==2916 and r['difference_count']==0 and r['effects']is False
 return dict(compute=admitted['compute'],check=dict(launch=pin(folder/'check.launch.json'),exit=pin(folder/'check.exit.json'),proof=pin(H/'ORPHAN_INDEPENDENT_CHECK.json')),keys=765450,samples=5832,compute_native_exit=None,original_compute_wait_not_invented=True)

def root_adopted():
 evidence=check_evidence();r=doc(H/'ROOT_ORPHAN_ACCEPTANCE.json');assert r['status']=='ROOT_ADOPTED_ORPHAN_COMPUTE_UNKNOWN_AND_TRUE_INDEPENDENT_CHECK0'and r['evidence']==evidence and r['plan']==pin(H/'PLAN.json')and r['code_release']==pin(H/'CODE_RELEASE.json')
 return dict(evidence=evidence,root_adoption=pin(H/'ROOT_ORPHAN_ACCEPTANCE.json'))

def state_dependency():
 adopted=root_adopted();released=doc(OBS/'LEASE_RELEASED.json');assert released['status']=='ROOT_REVIEWED_RELEASE_TARGET_ALREADY_GONE'and released['native_exit']is None and released['terminal']==pin(OBS/'ORPHAN_TERMINAL.json')and v.process_identity(47567)is None,'WAIT_OBSERVER_LEASE_RELEASED_AND_GONE'
 return adopted|dict(observer_release=pin(OBS/'LEASE_RELEASED.json'))

def partial_inventory():
 """After writer gone: full typed committed-bucket salvage, not independent arithmetic or compute success."""
 unknown=disappeared();ctl=doc(REC/'RECOVERY_PLAN.json');spec=ctl['tasks'][TASK];_,_,_,parts=b.bound()['context'](TASK);batch,old,runtime,plans,*_=parts;roots=[Path(spec['source_attempt']['path']).parent,Path(spec['new_output'])];report={}
 for month in ['201606','201607']:
  runtime.samples=runtime.sample_by_month[month];refs={};keys=0
  for root in roots:
   for path in sorted(root.glob('period='+month+'/bucket=*/commit.json')):
    ref=pin(path);c=batch.verified_commit(old,runtime,ref,plans[month],'REAL',True,expected_dir=root/('period='+month));assert c['bucket']not in refs,'DUPLICATE_BUCKET_ACROSS_DECLARED_ROOTS';refs[c['bucket']]=ref;keys+=c['keys']
  layout=runtime.provider.bucket.layout(plans[month]);missing=sorted(set(layout)-set(refs));report[month]=dict(verified_commits=refs,verified_keys=keys,missing=missing,missing_keys=sum(len(runtime.provider.bucket.keys_for(plans[month],layout[n]))for n in missing),expected_keys=plans[month]['expected_keys'])
 result=dict(status='POST_ORPHAN_COMMITTED_FULL_TYPED_SALVAGE_ONLY_NOT_INDEPENDENT_ARITHMETIC',compute=unknown,months=report,full_produced_marker=(Path(spec['new_output'])/'RECOVERY_PRODUCED.json').exists(),needs_missing_bucket_continuation=any(r['missing']for r in report.values()),formal_credit=0)
 save(H/'PARTIAL_COMMIT_INVENTORY.json',result);return result

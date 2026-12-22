"""Pure in-memory writer mutation tests; no shared lock/write/transaction invoked."""
from pathlib import Path
import importlib.util,json
H=Path(__file__).resolve().parent;s=importlib.util.spec_from_file_location('_momvol_post_test',H/'post.py');m=importlib.util.module_from_spec(s);s.loader.exec_module(m)
L=m.L;counts=dict(SOURCE_NULL=1,HELD=489676);record=dict(task=m.TASK,keys=m.TOTAL,states=counts,evidence=dict(path='/ARTIFICIAL/root',bytes=1,sha256='a'*64),denominator_source_plan=dict(path='/ARTIFICIAL/old489677plan',bytes=1,sha256='b'*64));state=dict(raw={L.PROGRESS:b'{}',L.EVENTS:b'',L.INDEX:b'ARTIFICIAL_UNCHANGED_INDEX'})
added,after=m.changes(None,state,[record]);assert added==[m.TASK]and after[L.INDEX]==state['raw'][L.INDEX];axis=json.loads(after[L.PROGRESS])[m.AXIS];assert axis['percent']is None and axis['planned_keys']==489677 and axis['frozen_489677_state_axis_complete']is True and axis['full_state_axis_complete']is False and axis['accepted_usable_factor_definitions']==axis['finite_arithmetic_sample_cases']==0;assert m.changes(None,dict(raw=after),[record])==([],{})
checks=['one_event_memory_change_only','fiscal_index_bytes_unchanged','replay_idempotent','CHNR_pending_percent_not100','state_axis_not_usable_finite_factor','strict_project_return_policy_no_author_fill0']
for label,rec in[('wrong_keys',record|dict(keys=489678)),('finite_state',record|dict(states={'FINITE':489677})),('wrong_task',record|dict(task='OTHER'))]:
 try:m.changes(None,state,[rec])
 except ValueError:checks.append('reject_'+label)
 else:raise AssertionError(label)
try:m.changes(None,dict(raw=after|{L.EVENTS:after[L.EVENTS]+after[L.EVENTS]}),[record])
except ValueError:checks.append('duplicate_event_rejected')
else:raise AssertionError()
assert m.post_for_controller.__code__ is m.base.post_for_controller.__code__;checks.append('exact_original_atomic_post_codeobject')
print(json.dumps(dict(status='PURE_MEMORY_POST_PARAMETER_TESTS_NO_OFFICIAL_WRITE',checks=checks,count=len(checks),shared_lock_called=False,atomic_commit_called=False,actual_post=False)))

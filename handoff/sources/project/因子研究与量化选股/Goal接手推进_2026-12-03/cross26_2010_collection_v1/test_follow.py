"""Synthetic owner/terminal transitions only; never call publication or launch processes."""
from copy import deepcopy
import json
import follow as f

def main():
 owner=dict(lane=0);jobs={'cross26.00.2010':26};exit=dict(source='OWN_SUBPROCESS_WAIT',native_exit=0,reason=None)
 exits={(next(iter(jobs)),phase):exit.copy() for phase in ['compute','check']}
 terminal=dict(status='OWNED_CROSS26_2010_SCOPES_COMPUTED_CHECKED_NOT_POSTED',formal_posted=False,efficacy_authorized=False,scopes=1,keys=26)
 assert f.terminal_from_proofs(owner,None,{},jobs)['status']=='OWNER_MISSING'
 assert f.terminal_from_proofs(owner,terminal,exits,jobs)['status']=='COMPUTED_CHECKED_TERMINAL'
 bad=deepcopy(exits);bad[(next(iter(jobs)),'compute')]['native_exit']=-15
 assert f.terminal_from_proofs(owner,None,bad,jobs)['status']=='FAILED_NATIVE_PROOF'
 try:f.terminal_from_proofs(owner,terminal,{next(iter(exits)):exit.copy()},jobs)
 except ValueError:pass
 else:raise AssertionError('Incomplete native terminals accepted')
 tasks=set(jobs);complete=[dict(lane=0,status='COMPUTED_CHECKED_TERMINAL')]
 result=dict(progress=dict(accepted_scopes={next(iter(jobs)):dict(keys=26)}),errors=[])
 assert f.classify_end(complete,result,tasks)=='ALL62_COMPUTED_CHECKED_AND_POSTED'
 assert f.classify_end(complete,dict(progress=dict(accepted_scopes={}),errors=[]),tasks)=='PARTIAL_OR_FAILED_NOT_GOAL_COMPLETE'
 assert f.classify_end([dict(status='LIVE')],result,tasks) is None
 assert f.classify_end([dict(status='OWNER_MISSING'),dict(status='LIVE')],result,tasks)=='OWNER_MISSING'
 assert f.classify_end([dict(status='FAILED_NATIVE_PROOF')],result,tasks)=='PARTIAL_OR_FAILED_NOT_GOAL_COMPLETE'
 out=dict(status='SYNTHETIC_OWNER_TERMINAL_FOLLOWER_TRANSITIONS_PASSED',owner_missing_not_success=True,missing_terminal_rejected=True,native_failure_retained=True,incomplete_not_success=True,only_all_posted_complete=True,no_process_started=True,official_write=False)
 (f.HERE/'FOLLOW_TEST.json').write_text(json.dumps(out,ensure_ascii=False,indent=2));print(json.dumps(out,ensure_ascii=False))
if __name__=='__main__':main()

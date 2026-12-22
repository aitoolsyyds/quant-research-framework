"""Isolated handover model with genuine local subprocess native exits."""
from copy import deepcopy
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest

from real_world import NativeChild, Real
from supervisor import old_handoff, supervise


class Fixture:
    is_real=False
    target='checkpoint'
    threshold=1
    full_buckets=4
    old_ids={'old':'old-id'}
    new_ids=old_ids|{'sibling':'sibling-id',target:'cp-id'}
    old_owner=dict(pid=9,pgid=9,start_identity='old')
    scope=dict(origin='ARTIFICIAL')
    call_script="""from pathlib import Path
import sys, time
p=Path(sys.argv[1])
deadline=time.monotonic()+4
while not p.exists() and time.monotonic()<deadline:
    time.sleep(.01)
raise SystemExit(int(sys.argv[2]) if p.exists() else 99)
"""

    def __init__(self,root,option=None):
        self.core=Real().core
        self.root=root
        self.option=option
        self.stage='old'
        self.launches=[]
        self.children={}
        self.actions=[]
        self.pauses=0
        self.ticks=0
        self.generation=0
        self.prefix={'202001:00':{'commit':{'sha256':'artificial-before'}}}
        self.read_before=self.root/'allow-fixture-pause'
        self.read_after=self.root/'allow-fixture-resume'

    @staticmethod
    def row(id,state,**kw):
        return dict(identity=id,state=state,phase='check',calculated=state=='passed',pid=None)|kw

    def preflight(self):
        pass

    def process(self,pid):
        if pid==9:
            if self.option=='pid-reused':
                return 50,'unknown'
            return (9,'old') if not self.ticks else None
        return self.core.process_identity(pid)

    def idle_lock(self):
        if self.stage=='old' and self.option=='old-lock':
            return self.ticks>1
        return True

    def sleep(self):
        self.ticks+=1

    def snapshot(self):
        if self.stage=='old':
            state='running' if self.ticks==0 else 'passed'
            if self.option=='old-failed':
                state='failed'
            return dict(rows={'old':self.row('old-id',state)}, owner=self.old_owner,paused=False,generation=0)
        siblings='pending' if self.option=='other-not-passed' and self.ticks<3 else 'passed'
        rows={'old':self.row('old-id','passed'),'sibling':self.row('sibling-id',siblings)}
        if self.stage=='first':
            rows[self.target]=self.row('cp-id','running',phase='compute',mode='fresh',pid=8,
                                       compute_attempts=1,check_attempts=0)
            if self.option=='cp-finished':
                rows[self.target]=self.row('cp-id','passed')
            return dict(rows=rows,owner=self.children['run'].identity,paused=False,generation=self.generation)
        if self.stage=='paused':
            rows[self.target]=self.row('cp-id','paused',phase='compute',mode='fresh',
                                       compute_attempts=1,check_attempts=0)
            return dict(rows=rows,owner=self.children['run'].identity,paused=True,generation=self.generation)
        rows[self.target]=self.row('cp-id','passed',mode='checkpoint',compute_attempts=2,check_attempts=1)
        return dict(rows=rows,owner=self.children['resume'].identity,paused=False,generation=self.generation)

    def passed_proofs(self,rows,ids):
        return {'old':{'compute_native_exit':0,'check_native_exit':0,'origin':'ARTIFICIAL'}}

    def worker_live(self,row):
        return row.get('pid')==8

    def bucket_pins(self,*,hash_payload):
        if self.stage=='paused' and self.option=='prefix-drift':
            return {'202001:00':{'commit':{'sha256':'fixture-drift'}}}
        return deepcopy(self.prefix)

    def launch(self,action,dest):
        self.launches.append(action)
        log=dest/(action+'.log')
        release,code=(self.read_before,3) if action=='run' else (self.read_after,0)
        if action=='resume' and self.option=='resume-exit-failed':
            code=1
        obj=NativeChild([sys.executable,'-B','-c',self.call_script,str(release),str(code)],
                        log,self.core.process_identity)
        self.children[action]=obj
        self.stage='first' if action=='run' else 'finished'
        if action=='resume':
            self.read_after.touch()
        return obj

    def pause(self,dest,first,gated):
        if self.option=='owner-gate-conflict':
            raise ValueError('PAUSE_OWNER_OR_TASK_CHANGED')
        self.pauses+=1
        self.stage='paused'
        self.generation=1
        command=[sys.executable,'-B','-c','from pathlib import Path; import sys; Path(sys.argv[1]).touch()',str(self.read_before)]
        return dict(exit=subprocess.run(command,shell=False).returncode,argv=command)

    def paused_proof(self,row):
        return dict(mode='fresh',origin='ARTIFICIAL')

    def pending(self):
        return []

    def final_result(self, rows, snapshot):
        if self.option=='missing-bucket':
            raise ValueError('FIXTURE_MISSING_BUCKET_FROM_RESUME')
        self.prefix.update({f'202001:{i:02}':{'commit':{'sha256':'new'}} for i in range(1,4)})
        return dict(all_tasks_passed=3,commits=4,original_commits=len(snapshot),
                    new_commits=4-len(snapshot),origin='ARTIFICIAL',effective_testing=False)

    def cleanup(self):
        self.read_before.touch()
        self.read_after.touch()
        for child in self.children.values():
            child.child.wait(timeout=6)


class Handover(unittest.TestCase):
    def invoke(self, option=None, error=None):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory).resolve()
            world=Fixture(root,option)
            run=root/'run'
            try:
                if error:
                    with self.assertRaisesRegex(ValueError,error):
                        supervise(world,run,0.05)
                else:
                    self.assertEqual(supervise(world,run,0.05)['new_commits'],3)
                return world.launches,world.pauses,{p.name[4:-5]:p.read_text() for p in run.glob('*.json')}
            finally:
                world.cleanup()

    def test_natural_exit_then_one_pause_and_checkpoint(self):
        commands,pauses,events=self.invoke('old-lock')
        self.assertEqual((commands,pauses),(['run','resume'],1))
        self.assertIn('"exit": 3',events['first_scheduler_terminal'])
        self.assertIn('"exit": 0',events['resume_scheduler_terminal'])
        self.assertIn('UNKNOWN_NON_CHILD_EXIT_STATUS',events['old_nine_settled'])
        self.assertIn('recovery_verified',events)

    def test_waits_for_other_tasks_before_pause(self):
        result=self.invoke('other-not-passed')
        self.assertEqual(result[:2],(['run','resume'],1))

    def test_old_failed_or_pid_reused_never_launches(self):
        for option,reason in [('old-failed','OLD_QUEUE_NOT_NATURALLY_SETTLING'),
                              ('pid-reused','OLD_SCHEDULER_PID_IDENTITY_CONFLICT')]:
            self.assertEqual(self.invoke(option,reason)[:2],([],0))

    def test_no_pause_after_target_already_settled(self):
        self.assertEqual(self.invoke('cp-finished','TARGET_SETTLED_BEFORE_SAFE_PAUSE')[:2],(['run'],0))

    def test_owner_gate_conflict_does_not_issue_pause(self):
        self.assertEqual(self.invoke('owner-gate-conflict','PAUSE_OWNER_OR_TASK_CHANGED')[:2],(['run'],0))

    def test_changed_commit_never_resumes(self):
        self.assertEqual(self.invoke('prefix-drift','RETAINED_BUCKETS_CHANGED')[:2],(['run'],1))

    def test_failed_native_resume_is_not_retried(self):
        launches,pauses,events=self.invoke('resume-exit-failed','RESUME_SCHEDULER_FAILED_OR_LOCK_BUSY')
        self.assertEqual((launches,pauses),(['run','resume'],1))
        self.assertIn('"exit": 1',events['resume_scheduler_terminal'])

    def test_incomplete_final_output_is_not_declared_verified(self):
        _,_,events=self.invoke('missing-bucket','FIXTURE_MISSING_BUCKET_FROM_RESUME')
        self.assertNotIn('recovery_verified',events)
        self.assertIn('halted',events)


if __name__=='__main__':
    unittest.main(verbosity=2)

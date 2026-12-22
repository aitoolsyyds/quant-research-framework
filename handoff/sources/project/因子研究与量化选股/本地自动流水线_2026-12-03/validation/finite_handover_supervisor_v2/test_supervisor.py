"""Isolated handover model with genuine local subprocess native exits."""
from copy import deepcopy
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

import real_world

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


class DriftFixture(Fixture):
    """Exercise the real frozen-member verifier exclusively on temporary files."""

    verify_frozen_code=Real.verify_frozen_code
    adopt_supervisor_code=Real.adopt_supervisor_code

    def __init__(self,root,mutation):
        super().__init__(root,'other-not-passed' if mutation=='before-pause' else None)
        self.mutation=mutation
        self.changed=False
        self.scheduler_code=root/'bundle'
        self.supervisor_code=root/'supervisor'
        self.scheduler_code.mkdir()
        self.supervisor_code.mkdir()
        self.bundle_members=tuple(
            self._source(self.scheduler_code/name) for name in ('pipeline.py','scheduling.py')
        )
        self.self_refs=tuple(
            self._source(self.supervisor_code/name) for name in ('entry.py','real_world.py','supervisor.py')
        )
        self.bundle_manifest=self._manifest(self.scheduler_code/'delivery_manifest.json',self.bundle_members)
        self.self_manifest=self._manifest(self.supervisor_code/'delivery_manifest.json',self.self_refs)
        self.supervisor_manifest=None
        self.supervisor_members=()
        self.completed_preflights=0

    @staticmethod
    def _pin(path):
        raw=path.read_bytes()
        return dict(path=str(path),bytes=len(raw),sha256=sha256(raw).hexdigest())

    def _source(self,path):
        path.write_bytes(b'version = 1\n')
        return self._pin(path)

    def _manifest(self,path,refs):
        path.write_text(json.dumps({'members':refs},ensure_ascii=False))
        return self._pin(path)

    def _mutate(self,path):
        before=path.stat()
        path.write_bytes(path.read_bytes().replace(b'1',b'2'))
        os.utime(path,ns=(before.st_atime_ns,before.st_mtime_ns))
        after=path.stat()
        assert before.st_size==after.st_size and before.st_mtime_ns==after.st_mtime_ns
        self.changed=True

    def preflight(self):
        self.verify_frozen_code()
        self.completed_preflights+=1

    def sleep(self):
        super().sleep()
        if self.stage=='old' and self.mutation=='before-run' and not self.changed:
            self._mutate(self.scheduler_code/'pipeline.py')
        if self.stage=='first' and self.mutation=='before-pause' and not self.changed:
            self._mutate(self.scheduler_code/'scheduling.py')

    def pending(self):
        if self.mutation=='before-resume' and not self.changed:
            self._mutate(self.supervisor_code/'supervisor.py')
        return []


class VersionDrift(unittest.TestCase):
    def exercise(self,mutation,reason,launches,pauses,preflights):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory).resolve()
            world=DriftFixture(root,mutation)
            run=root/'run'
            try:
                with patch.multiple(real_world,V2=world.scheduler_code,HERE=world.supervisor_code):
                    # Initial supervisor-code adoption and the initial preflight both succeed.
                    world.adopt_supervisor_code(world.self_manifest,world.self_refs)
                    with self.assertRaisesRegex(ValueError,reason):
                        supervise(world,run,0.05)
                self.assertTrue(world.changed)
                self.assertEqual(world.completed_preflights,preflights)
                self.assertEqual(world.launches,launches)
                self.assertEqual(world.pauses,pauses)
                terminal=list(run.glob('*_halted.json'))
                self.assertEqual(len(terminal),1)
                record=json.loads(terminal[0].read_bytes())
                self.assertEqual(record['event'],'halted')
                self.assertIn(reason,record['error'])
                self.assertEqual(record['retries'],0)
                self.assertTrue(record['manual_review_required'])
                self.assertFalse(list(run.glob('*_recovery_verified.json')))
            finally:
                world.cleanup()

    def test_entry_same_size_and_mtime_drift_blocks_first_handover(self):
        self.exercise('before-run','FROZEN_V2_MEMBER_DRIFT:pipeline.py',[],0,1)

    def test_scheduling_same_size_and_mtime_drift_blocks_pause_after_wait(self):
        self.exercise('before-pause','FROZEN_V2_MEMBER_DRIFT:scheduling.py',['run'],0,2)

    def test_adopted_supervisor_same_size_and_mtime_drift_blocks_resume(self):
        self.exercise('before-resume','SUPERVISOR_CODE_DRIFT:supervisor.py',['run'],1,3)

    def test_symlink_to_identical_bytes_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory).resolve()
            original=root/'pipeline.py'
            original.write_bytes(b'version = 1\n')
            ref=DriftFixture._pin(original)
            target=root/'relocated.py'
            original.rename(target)
            original.symlink_to(target)
            with self.assertRaisesRegex(ValueError,'FROZEN_V2_MEMBER_DRIFT:pipeline.py'):
                real_world.verify_frozen_members(root,[ref],'FROZEN_V2_MEMBER_DRIFT')


if __name__=='__main__':
    unittest.main(verbosity=2)

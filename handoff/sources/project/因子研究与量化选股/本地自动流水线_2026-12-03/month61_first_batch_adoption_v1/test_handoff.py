"""Synthetic next-stage transition cases and bounded input-route negatives."""
from copy import deepcopy
import json
import os
import unittest

from common import HOME,bound,doc
from annual_entry import bind_annual
from stage import validate_handoff


class FirstMonth61Stage(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.diff,_=doc(HOME/"identity_diff.json")
        cls.older=cls.diff["unchanged"]
        cls.extra={k:v["identity"] for k,v in cls.diff["added"].items()}
        cls.settings,_=doc(HOME/"adoption_bytes.candidate.json")
        cls.inventory=bound(cls.settings["inventory"])
        cls.row,=(r for r in cls.inventory["rows"] if (r["bucket"],r["year"])==(14,2010))

    def setUp(self):
        self.rows={k:dict(identity=v,state="passed") for k,v in self.older.items()}
        self.status=dict(versions=self.diff["old_versions"],paused=False,active_tasks=[],pending_queue_total=0,
                         counts=dict(total=13,passed=13,reused=0))

    def enter(self, action="run", *, paused=False):
        return validate_handoff(self.status,self.rows,paused,self.older,self.extra,self.diff["old_versions"],
                                self.diff["versions"],action)

    def adopted(self):
        self.rows.update({k:dict(identity=v,state="pending") for k,v in self.extra.items()})
        self.status["versions"]=self.diff["versions"]

    def test_naturally_completed_predecessor(self):
        self.assertEqual(self.enter(),"settled_parent")

    def test_explicit_resume_does_not_take_old_ledger(self):
        with self.assertRaisesRegex(ValueError,"FIRST_ADOPTION_REQUIRES_NATURALLY_SETTLED_RUN"):
            self.enter("resume")

    def test_old_running_task_rejects_transition(self):
        self.rows[next(iter(self.older))]["state"]="running"
        with self.assertRaisesRegex(ValueError,"NOT_NATURALLY_COMPLETE"):
            self.enter()

    def test_stale_active_projection_rejects_first_transition(self):
        self.status["active_tasks"]=[dict(id="old")]
        with self.assertRaisesRegex(ValueError,"STATUS_NOT_SETTLED"):
            self.enter()

    def test_old_paused_flag_rejects_transition(self):
        with self.assertRaisesRegex(ValueError,"FIRST_ADOPTION_REQUIRES_NATURALLY_SETTLED_RUN"):
            self.enter(paused=True)

    def test_wrong_parent_config_version_rejects(self):
        self.status["versions"]=self.diff["old_versions"]|{"config_sha256":"0"*64}
        with self.assertRaisesRegex(ValueError,"LEDGER_VERSION"):
            self.enter()

    def test_identity_drift_rejects(self):
        self.rows[next(iter(self.older))]["identity"]="0"*64
        with self.assertRaisesRegex(ValueError,"LIVE_TASK_IDENTITY_DRIFT"):
            self.enter()

    def test_missing_prior_and_partial_new_set_rejected(self):
        del self.rows[next(iter(self.older))]
        k=next(iter(self.extra))
        self.rows[k]=dict(identity=self.extra[k],state="pending")
        with self.assertRaisesRegex(ValueError,"UNEXPECTED_LIVE_LEDGER_TASK_SET"):
            self.enter()

    def test_restart_after_atomic_registration_before_status_publication(self):
        self.adopted()
        self.status["versions"]=self.diff["old_versions"]
        self.assertEqual(self.enter(),"registered_before_snapshot")

    def test_completed_restart_retains_tasks_and_uses_run(self):
        self.adopted()
        for k in self.extra:
            self.rows[k]["state"]="passed" if k=="month61.14.2010" else "reused"
        self.assertEqual(self.enter(),"same_batch_restart")

    def test_explicit_resume_after_pause(self):
        self.adopted()
        with self.assertRaisesRegex(ValueError,"SELECT_RUN_OR_RESUME"):
            self.enter(paused=True)
        self.assertEqual(self.enter("resume",paused=True),"same_batch_restart")

    def test_explicit_resume_after_interruption_without_global_pause(self):
        self.adopted()
        self.rows["month61.14.2010"]["state"]="interrupted"
        with self.assertRaisesRegex(ValueError,"SELECT_RUN_OR_RESUME"):
            self.enter()
        self.assertEqual(self.enter("resume"),"same_batch_restart")

    def test_real_oracle_pin_mismatch_rejected(self):
        wrong=deepcopy(self.settings)
        wrong["annual"]["month61.14.2010"]["expected_ready"]["sha256"]="0"*64
        with self.assertRaisesRegex(ValueError,"EXACT_REAL_OWNED_ORACLE_PINS"):
            bind_annual(wrong,self.inventory,self.row)

    def test_wrong_scope_is_rejected_before_loading_quotes(self):
        with self.assertRaisesRegex(ValueError,"FIRST_MONTH61_ANNUAL_SCOPE"):
            bind_annual(self.settings,self.inventory,self.row|{"bucket":12})

    def test_six_modes_and_old_dependencies(self):
        self.assertEqual(len(self.older),13)
        self.assertEqual(set(self.diff["queue"][:13]),set(self.older))
        self.assertEqual(set(self.diff["queue"][13:]),set(self.extra))
        for k,row in self.diff["added"].items():
            self.assertEqual(set(row["dependencies"]),set(self.older))
            self.assertEqual(row["mode"],"checkpoint" if k=="month61.14.2010" else "reuse_only")


if __name__=="__main__":
    suite=unittest.defaultTestLoader.loadTestsFromTestCase(FirstMonth61Stage)
    result=unittest.TextTestRunner(verbosity=2).run(suite)
    print(json.dumps(dict(pid=os.getpid(),tests=result.testsRun,failures=len(result.failures),errors=len(result.errors),
                          real_runs=0,scratch_only=True)))
    raise SystemExit(not result.wasSuccessful())

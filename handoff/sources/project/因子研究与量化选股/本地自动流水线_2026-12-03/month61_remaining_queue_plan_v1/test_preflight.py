"""Validate partition and disk arithmetic with public plan metadata and synthetic capacities."""
import json
import os
from pathlib import Path
import unittest

from preflight import ARCHIVE,FIRST_SCOPE,GIB,THIS,scope,preflight,wave_budget


class RemainingPlan(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.real=preflight(free=15*GIB)
        cls.jobs=cls.real["jobs"]
        cls.limits=cls.real["resource_snapshot"]["global_limits"]
        cls.stubs=[dict(id=f"fixture-{i}") for i in range(50)]

    def test_partition_has_no_duplicate_prior_or_unregistered_work(self):
        self.assertEqual(len({scope(row) for row in self.jobs}),1024)
        self.assertEqual(sum(r["keys"] for r in self.jobs),29870297)
        self.assertEqual(sum(r["keys"] for r in self.jobs if r["route"].startswith("first19")),140300)
        self.assertEqual({scope(r) for r in self.jobs if r["route"].startswith("first19")},ARCHIVE|{FIRST_SCOPE})
        self.assertTrue(all(not r["currently_eligible_to_launch"] for r in self.jobs))

    def test_oracle_reuse_never_selects_paused_jobs_for_ordinary_wave(self):
        legacy=self.real["legacy_transfer"]
        self.assertEqual(legacy["ready_with_existing_oracle"],27)
        self.assertEqual(sum(x["committed_keys"] for x in legacy["frozen_partial_evidence"]),19886)
        self.assertEqual(self.real["resource_snapshot"]["wave"]["post_handoff_compute_candidates"],[])
        self.assertEqual(len(self.real["oracle_input_groups"]),48)
        group=self.real["oracle_input_groups"][0]
        self.assertEqual((group["bucket"],group["years"],group["samples"]),(14,list(range(2011,2026)),21960))

    def test_mixed_overlay_never_borrows_base_readiness(self):
        overlay=self.real["overlay"]
        self.assertFalse(overlay["data_ready"])
        self.assertEqual(len(overlay["affected"]),4)
        self.assertEqual(sum(r["candidate_sensitive_keys"] for r in overlay["affected"]),2318)
        self.assertEqual(sum(r["ordinary_keys"] for r in overlay["affected"]),124013)

    def test_below_floor_leaves_even_oracle_preparation_empty(self):
        plan=wave_budget(8*GIB-1,self.limits,2*GIB,self.stubs,{"fixture":True})
        self.assertEqual(plan["post_handoff_compute_candidates"],[])
        self.assertEqual(plan["post_handoff_prepare_candidates"],[])
        self.assertEqual(plan["next_wave_discretionary_bytes"],0)

    def test_wave_bounds_subtract_archive_checks_before_annual_admission(self):
        plan=wave_budget(99*GIB,self.limits,2*GIB,self.stubs)
        count=len(plan["post_handoff_compute_candidates"])
        per=plan["new_annual_retention_charge_bytes"]
        archive=plan["archive_replay_retention_reserve_bytes"]
        self.assertLessEqual(per*count+archive,2*GIB)
        self.assertGreater(per*(count+1)+archive,2*GIB)
        self.assertEqual(plan["current_launch_count"],0)

    def test_new_budget_resampled_after_predecessor_storage_consumed(self):
        initial=wave_budget(12*GIB,self.limits,2*GIB,self.stubs)
        reduced=wave_budget(8*GIB+256*2**20,self.limits,2*GIB,self.stubs)
        self.assertTrue(initial["post_handoff_compute_candidates"])
        self.assertFalse(reduced["post_handoff_compute_candidates"])


if __name__=="__main__":
    r=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(RemainingPlan))
    print(json.dumps(dict(pid=os.getpid(),checks=r.testsRun,errors=len(r.errors),failures=len(r.failures),
                          real_production=False,effects=False),sort_keys=True))
    raise SystemExit(not r.wasSuccessful())

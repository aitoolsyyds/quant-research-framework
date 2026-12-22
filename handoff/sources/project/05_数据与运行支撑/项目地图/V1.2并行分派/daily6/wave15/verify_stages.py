"""Run the V3 parent's six-stage readiness check with actual private plan subprocesses."""
import fcntl
import os
from pathlib import Path
import sys
from tempfile import mkdtemp
from types import SimpleNamespace
import json

from verify_interface import HERE, MONTH, at
import launch57 as L


def main():
    root = Path(mkdtemp(prefix="v3-six-stage-fixture-",dir=HERE))
    bound = L.prospective_binding()
    prior = HERE.with_name("wave10")
    sys.path.insert(0,str(prior))
    try:
        fixture = at(prior/"rehearse_native.py","_same_scheduler_stage_fixture")
    finally:
        sys.path.remove(str(prior))
    synthetic = "synthetic-daily-57-stage-gate"
    fixture.L = SimpleNamespace(board_runner=L.board_runner)
    fixture.TASK = synthetic
    runner, config, policy, lease = fixture.setup(root,"success",bound)
    assert runner.RUN.is_relative_to(root) and lease.is_relative_to(root) and lease!=L.R.LOCK
    m = L.W.checked(L.S.pin(MONTH/"PAIR_INTERFACE.json"))
    hooks = at(MONTH/"controller_hooks.py","_exact_month43_v3_stage_validation")
    pair = dict(pair=[synthetic,L.MONTH],daily=dict(scope=synthetic,owner=str(runner.RUN)),
                month=m["monthly"], installed=m["installed"],original_parent_source=m["original_parent_source"])
    original = hooks.hooks(m,pair)
    dry_run = [L.R.PYTHON,"-B","-u",bound["installed"]["scheduler"]["path"],
               "--config",str(config),"--policy",str(policy),"plan"]
    assert L.S.read(config)["scope"]["origin"]=="SYNTHETIC"
    with lease.open("rb") as handle:
        fd = handle.fileno()
        fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
        for phase in L.PHASES:
            assert original.final_daily_plan(pair,os.getpid()) is None
            code,_,proof = runner.native_phase(phase,dry_run,lease=fd,timeout=20)
            assert code==0 and L.S.read(proof)["native_exit"]==0
        staged = original.final_daily_plan(pair,os.getpid())
        assert staged["task"]==synthetic and tuple(staged["native_preparation"])==L.PHASES
        for step in staged["native_preparation"].values():
            assert L.W.checked(step["launch"])["shared_lease_fd"]==fd
        try:
            original.final_daily_plan(pair,os.getpid()+1)
        except ValueError as error:
            assert "DAY_NATIVE_PREP_" in str(error)
            rejected = str(error)
        else:
            raise AssertionError("The V3 readiness gate accepted a foreign parent PID")
    assert not (runner.RUN/"state").exists() and not runner.OUTPUT.exists() and not L.BOARD.exists()
    report = dict(status="PASS_V3_SIX_PHASE_ACTUAL_PRIVATE_PLAN_RELEASE_GATE",scope=synthetic,
        expected_refusal_until_final_phase=True,foreign_parent_refusal=rejected,fixture_only=True,
        six_phase_readback=staged,actual_original_lock_opened=False,production_started=False)
    target = HERE/"V3_SIX_PHASE_GATE.json"
    L.P.write(target,report)
    print(json.dumps(L.S.pin(target),ensure_ascii=False))


if __name__=="__main__":
    main()

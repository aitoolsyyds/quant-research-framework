"""Review the Daily54 interface with the original plan and fresh synthetic native attempts."""
import json
from pathlib import Path
import subprocess
from tempfile import mkdtemp

import launch54 as L

S, R = L.S, L.R


def main():
    bound = S.read(L.MATERIAL)
    assert bound == L.prospective_binding() and not L.BOARD.exists()
    interface = S.read(L.HERE/"PAIR_DAILY_BINDING.json")
    leg = interface["daily"]
    assert leg["staging"] == S.pin(L.MATERIAL) and leg["launcher"] == bound["launcher"]
    assert leg["owner"] == bound["board"] and leg["output"] == bound["output"]
    assert not interface["controller_slot_supplied"]
    base = Path(mkdtemp(prefix="daily54-synthetic-", dir=L.HERE))
    frozen = S.read(L.PREVIEW)["next_preflight"]
    argv = list(frozen["next_native_replay_argv"])
    argv[3] = bound["installed"]["scheduler"]["path"]
    sandbox_plan = subprocess.run(argv, capture_output=True, text=True, timeout=30, check=True)
    actual = json.loads(sandbox_plan.stdout)
    original = frozen["native_plan"]["dry_runs"]["exact_registry"]["body"]
    assert actual["dry_run"] and actual["tasks"] == original["tasks"] and actual["tasks"][0]["id"] == L.TASK
    assert not (Path(frozen["native_plan"]["owner"])/"state").exists()
    runtime = subprocess.run(L.D.runtime_readback_argv(bound["installed"]), capture_output=True, text=True, timeout=20, check=True)
    runtime_proof = json.loads(runtime.stdout)
    assert not runtime_proof["real_task_started"]
    old = S.load("daily54_wave10_native_fixture", L.HERE.parent/"wave10/rehearse_native.py")
    old.L = L
    old.TASK = "synthetic-daily-54-2023"
    passed = old.native_boundary(base/"success","success",bound)
    failed = old.native_boundary(base/"failure","native_failure",bound)
    uncertain = old.fixture_owner_and_uncertain(base)
    missing = base/"no-real-slot.json"
    invoke = [R.PYTHON,"-B","-u",str(L.HERE/"launch54.py"),"run-inherited","--slot",str(missing),
              "--slot-sha256","0"*64,"--production-lease-fd","99"]
    with subprocess.Popen(invoke, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as p:
        stdout, stderr = p.communicate(timeout=20)
        assert p.returncode != 0 and not stdout and "no-real-slot.json" in stderr
        refusal = S.pin(L.HERE/f"REFUSAL_OR_FAILURE_{p.pid}.json")
        assert S.read(refusal["path"])["scheduler_started_receipt"] is None
    assert not (L.HERE/"launch-owner.lock").exists() and not L.BOARD.exists()
    receipt = dict(status="PASS_DAILY54_NATIVE_INTERFACE_AND_SYNTHETIC_RECOVERY", at=R.now(), task=L.TASK,
        staging=S.pin(L.MATERIAL), interface=S.pin(L.HERE/"PAIR_DAILY_BINDING.json"), installed_plan_argv=argv,
        installed_plan=actual, original_identity_matched=True, runtime=runtime_proof,
        native_success=passed, native_failure=failed, native_unknown=uncertain, missing_slot_refusal=refusal,
        actual_board_created=False, market_input_decoded=False, original_lock_opened=False,
        native_production_started=False, formal_writes=0)
    out = L.HERE/"DAILY54_INTERFACE_REHEARSAL.json"
    if out.exists():
        out = base/out.name
    L.atomic_json(out, receipt)
    print(json.dumps(S.pin(out),ensure_ascii=False))


if __name__ == "__main__":
    main()

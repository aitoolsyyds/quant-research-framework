"""Exercise the original parent loader and deny unsafe starts in private fixtures."""
import fcntl
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
from tempfile import mkdtemp

HERE = Path(__file__).resolve().parent
LANES = HERE.parents[1]
PARENT_GATE = LANES / "monthly/wave24/queue_gate.py"
MONTH = LANES / "monthly/wave25"


def monthly_overlap(L, bound):
    S, W = L.S, L.W
    interface_ref = S.pin(MONTH / "PAIR_INTERFACE.json")
    interface = W.checked(interface_ref)
    control = W.checked(interface["month_control"])
    m = control["month"]
    assert interface["scope"] == m["scope"] == "month61.36.2015"
    assert (m["keys"], m["samples"]) == (23180, 1464) and not interface["controller_slot_issued"]
    assert control["shared_lock_path"] == bound["shared_lock_path"] == str(L.R.LOCK)
    assert interface["installed"] == control["installed"] == bound["installed"]
    left, right = map(Path, (bound["board"], m["owner"]))
    assert left.resolve() == left and right.resolve() == right
    assert not (left.is_relative_to(right) or right.is_relative_to(left))
    assert len({bound["private_scheduler_lock"], m["private_lock"], str(L.R.LOCK)}) == 3
    assert not any(Path(path).exists() for path in (m["state"], m["output"], bound["native_state"], bound["output"]))
    year = W.checked(m["year_readset"])
    month_payloads = year["prepared_payloads"] + year["B_payloads"] + year["public_references"]
    shared = {ref["path"]: ref for ref in month_payloads}
    overlap = [r for r in bound["input_refs"] if r["path"] in shared]
    assert all(ref == shared[ref["path"]] for ref in overlap)
    assert {ref["path"] for ref in bound["cache"]}.isdisjoint(ref["path"] for ref in year["prepared_payloads"])
    retained = W.checked(m["source"])
    assert retained["scope"] == m["scope"] and retained["earlier_unposted"] and retained["earlier_reasons"]
    resources = control["resource"]["work_resource"]
    cap = bound["caps"]
    return dict(monthly_interface=interface_ref, monthly_scope=m["scope"], monthly_keys=m["keys"],
                monthly_samples=m["samples"], monthly_private_lock=m["private_lock"], monthly_owner=m["owner"],
                daily_private_lock=bound["private_scheduler_lock"], daily_owner=bound["board"],
                shared_production_lock=bound["shared_lock_path"], shared_readonly_refs=overlap,
                prepared_market_paths_overlap=0, paired_rss_bytes=cap["rss_bytes"]+resources["rss_bytes"],
                paired_threads=cap["threads"]+resources["threads"],
                paired_output_bytes=cap["output_bytes"]+resources["output_bytes"],
                reserve_before_outputs=cap["min_free_disk_bytes"], earlier_candidates_kept=m["source"],
                earlier_monthly_dispositions=retained["earlier_reasons"], monthly_market_payloads_opened=0,
                production_started=False)


def private_fd(L, installed, fixture):
    lease, wrong, private = (fixture / name for name in ("held.synthetic.lock", "wrong.synthetic.lock", "private"))
    lease.touch(exist_ok=False)
    wrong.touch(exist_ok=False)
    private.mkdir()
    results = {}
    with lease.open("rb") as handle, wrong.open("rb") as wrong_handle:
        fd = handle.fileno()
        first = L.D.verify_inherited_fd(installed, fd, lease, private)
        assert first.returncode != 0 and "PRODUCTION_LEASE_WAS_NOT_HELD" in first.stderr
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        second = L.D.verify_inherited_fd(installed, fd, lease, private)
        assert second.returncode == 0 and second.stdout.strip() == str(fd)
        third = L.D.verify_inherited_fd(installed, wrong_handle.fileno(), lease, private)
        assert third.returncode != 0 and "PRODUCTION_LEASE_FILE_IDENTITY" in third.stderr
    for case, run in (("unlocked_fd", first), ("held_fd", second), ("wrong_inode", third)):
        assert str(L.R.LOCK) not in run.args
        results[case] = dict(argv=run.args, native_exit=run.returncode, stdout=run.stdout, stderr=run.stderr)
    return results


def test_missing_authority(L, root):
    absent = root / "ABSENT_CONTROLLER_SLOT.json"
    inert = root / "INERT_UNSIGNED_FIXTURE.json"
    L.P.write(inert, {"issuer_chat": "ISOLATED_TEST_FIXTURE", "purpose": "Test rejected issuer before any real lease access"})
    tests = (("missing_slot", absent, "0"*64, absent.name),
             ("wrong_pin", inert, "0"*64, "CONTROLLER_ORDER_REQUIRED"),
             ("wrong_issuer", inert, L.S.pin(inert)["sha256"], "CONTROLLER_ORDER_REQUIRED"))
    output = {}
    for name, path, digest, error in tests:
        argv = [L.R.PYTHON, "-I", "-B", "-u", str(HERE / "launch56.py"), "run-inherited", "--slot", str(path),
                "--slot-sha256", digest, "--production-lease-fd", "99"]
        child = subprocess.run(argv, cwd=L.S.BOARD, capture_output=True, text=True, timeout=25)
        assert child.returncode == 1 and not child.stdout and error in child.stderr
        ref = json.loads(child.stderr.splitlines()[0])
        refusal = L.W.checked(ref)
        assert refusal["slot"] == str(path) and refusal["scheduler_started_receipt"] is None
        assert not refusal["native_result_present"] and not refusal["formal_written"]
        err = root / f"{name}.stderr"
        err.write_text(child.stderr, encoding="utf-8")
        output[name] = dict(argv=argv, native_exit=child.returncode, stderr=L.S.pin(err), refusal=ref)
        assert not L.BOARD.exists() and not (HERE / "launch-owner.lock").exists()
    return output


def main():
    assert sys.flags.isolated == 1 and str(HERE) not in sys.path
    spec = importlib.util.spec_from_file_location("_actual_day55_parent_loader", PARENT_GATE)
    parent_gate = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(parent_gate)
    launcher = parent_gate.pin(HERE / "launch56.py")
    L = parent_gate.daily_module(launcher)
    bound = L.prospective_binding()
    assert bound == L.W.checked(L.S.pin(L.MATERIAL)) and bound["launcher"] == launcher
    binding_ref = L.S.pin(HERE / "PAIR_DAILY_BINDING.json")
    binding = L.W.checked(binding_ref)
    assert binding["daily"]["staging"] == L.S.pin(L.MATERIAL) and not binding["controller_slot_supplied"]
    predecessor = L.predecessor_facts()
    try:
        L.checked_predecessors({"predecessors": []})
    except ValueError as error:
        assert "PAIRED_PREDECESSOR_REQUIRED" in str(error)
        empty_predecessor_rejection = str(error)
    else:
        raise AssertionError("Missing prior daily predecessor was accepted")
    runner = L.board_runner()
    assert (runner.RUN, runner.OUTPUT, runner.PREP, runner.TASK, runner.KEYS, runner.SAMPLES) == (
        L.BOARD, L.OUT, L.FROZEN, L.TASK, L.P.KEYS, L.P.SAMPLES)
    fixture = Path(mkdtemp(prefix="interface-fixture-", dir=HERE))
    outcomes = test_missing_authority(L, fixture)
    fd_results = private_fd(L, bound["installed"], fixture)
    joint = monthly_overlap(L, bound)
    final = L.P.scheduling()
    assert final["available_memory_bytes"] >= joint["paired_rss_bytes"]
    assert final["available_disk_bytes"] >= joint["reserve_before_outputs"] + joint["paired_output_bytes"]
    assert not L.BOARD.exists() and not L.RESULT.exists() and not (HERE / "launch-owner.lock").exists()
    pred_file = HERE / "PREDECESSOR_EVIDENCE.json"
    L.atomic_json(pred_file, predecessor)
    report = dict(status="PASS_DAY56_NATIVE_ADMISSION_AND_ISOLATED_REFUSALS", scope=L.TASK, at=L.R.now(),
                  original_parent_loader=L.S.pin(PARENT_GATE), pair_daily_binding=binding_ref,
                  predecessor=L.S.pin(pred_file), empty_predecessor_rejection=empty_predecessor_rejection,
                  authority_refusals=outcomes, private_descriptor_fixture=fd_results, monthly_compatibility=joint,
                  latest_shared_lock_observation=final, controller_slot_issued=False, production_started=False,
                  formal_write=False, clickup_write=False, real_shared_lock_opened=False)
    L.P.write(HERE / "INTERFACE_VERIFICATION.json", report)
    print(json.dumps(L.S.pin(HERE / "INTERFACE_VERIFICATION.json"), ensure_ascii=False))


if __name__ == "__main__":
    main()

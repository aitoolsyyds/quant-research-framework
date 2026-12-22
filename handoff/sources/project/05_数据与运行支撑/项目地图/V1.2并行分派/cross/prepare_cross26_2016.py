"""Bind the original next segment to an isolated plan and run its native preflight."""

from copy import deepcopy
import fcntl
import json
from pathlib import Path
import sys

from audit_cross26_2016 import HERE, document, pin


def write_plan_file(path, value):
    encoded = (json.dumps(value, ensure_ascii=False, indent=2) + "\n").encode()
    if path.exists():
        if path.read_bytes() != encoded:
            raise ValueError(f"Existing isolated plan differs: {path}")
        return
    with path.open("xb") as handle:
        handle.write(encoded)


def main():
    audit_path = HERE / "cross26_2016_audit.json"
    audit = json.loads(audit_path.read_bytes())
    old_ref = audit["next_historical_segment"]["frozen_plan"]
    plan = document(old_ref)
    old_invocation = deepcopy(plan["execution_invocation"])
    assert plan["offsets"] == [16, 24] and audit["next_historical_segment"]["status"] == "EXIT_UNKNOWN_NO_OUTPUT"
    program = Path(old_invocation["program"]["path"])
    assert pin(program) == old_invocation["program"]
    sys.path.insert(0, str(program.parent))
    import execution
    from receipts import segment_invocation
    from runtime_binding import expected_runtime

    assert Path(execution.__file__) == program
    folder = HERE / "cross26_00_2016_segment_016_024"
    folder.mkdir(exist_ok=True)
    assert folder.resolve() == folder
    target = folder / "output"
    wrapper = folder / "PLAN_REF.json"
    plan_file = folder / "PLAN.json"
    assert not target.exists() and not target.is_symlink()
    assert target != Path(old_invocation["target"])
    invocation = plan["execution_invocation"]
    invocation["plan_ref_file"] = str(wrapper)
    invocation["target"] = str(target)
    for field in ("expected_segment_argv", "expected_runtime_argv"):
        invocation[field] = old_invocation[field][:-2] + [str(wrapper), str(target)]
    assert (plan | {"execution_invocation": old_invocation}) == document(old_ref)

    write_plan_file(plan_file, plan)
    reference = pin(plan_file)
    write_plan_file(wrapper, reference)
    argv = segment_invocation(plan, reference)
    runtime_argv, _ = expected_runtime(argv, invocation)
    request, _, _ = execution.context(plan)
    blocks, total = execution.inventory(request, plan["offsets"])
    assert total == plan["full_output_endpoints"]
    assert [day for block in blocks.values() for day in block] == plan["selected_endpoint_dates"]

    with (HERE.parent / "v12-heavy.lock").open("rb") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            held = False
        except BlockingIOError:
            held = True
    print(json.dumps({
        "status": "ORIGINAL_NATIVE_PREFLIGHT_PASSED_NO_COMPUTE",
        "audit": pin(audit_path),
        "frozen_source_plan": old_ref,
        "isolated_plan": reference,
        "isolated_wrapper": pin(wrapper),
        "checked_source_pins": len(plan["source_pins"]),
        "expected_keys": plan["expected_keys"],
        "sessions": len(plan["selected_endpoint_dates"]),
        "target": str(target),
        "native_argv": argv,
        "expected_runtime_argv": runtime_argv,
        "heavy_lock_held_at_probe": held,
        "resource_contract": {key: plan[key] for key in ("threads", "rss_bytes", "output_bytes")},
        "factor_runs": 0,
    }, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()

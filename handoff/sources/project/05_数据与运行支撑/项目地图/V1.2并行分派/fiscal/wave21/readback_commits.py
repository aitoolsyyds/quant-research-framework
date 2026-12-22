"""Read committed fiscal buckets under the independently admitted Wave21 recovery."""
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sys
from time import time_ns


HOME = Path(__file__).resolve().parent
ATTEMPT = HOME / "controller_candidate/production_candidate_resume_002"
READBACK = HOME.with_name("wave20") / "readback_commits.py"


def main():
    period, = sys.argv[1:]
    assert period in {"201908", "201909"}
    spec = spec_from_file_location("_fiscal_committed_bucket_readback", READBACK)
    verifier = module_from_spec(spec)
    spec.loader.exec_module(verifier)
    stage = ATTEMPT / "STAGING.json"
    run = ATTEMPT / "run-001"
    admitted = run / "admission.json"
    identity = run / "compute.identity.json"
    launch = run / "compute.launch.json"
    stage_pin = verifier.pinned(stage)
    admission_data, native_data, launch_data = (json.loads(p.read_bytes()) for p in (admitted, identity, launch))
    assert admission_data["staged"] == stage_pin and stage_pin["sha256"] == native_data["staged_sha256"]
    assert admission_data["pid"] == native_data["ppid"] and launch_data["pid"] == native_data["pid"]
    assert launch_data["heavy_lock_inode"] == admission_data["lock_inode"] == native_data["inherited_lock_inode"]
    assert launch_data["heavy_lock_device"] == admission_data["lock_device"] == native_data["inherited_lock_device"]
    result = verifier.read_period(period, preflight=stage, output=run / "output")
    assert verifier.pinned(stage) == stage_pin
    result.update(admission=verifier.pinned(admitted), native_identity=verifier.pinned(identity),
                  native_launch=verifier.pinned(launch), independent_structure_verifier=verifier.pinned(READBACK))
    receipt = HOME / f"MODERATOR_{period}_COMMITTED_{time_ns()}.json"
    with receipt.open("x", encoding="utf-8") as handle:
        json.dump(result, handle, ensure_ascii=False, indent=2)
        handle.write("\n")
    assert json.loads(receipt.read_bytes()) == result
    print(json.dumps({k: v for k, v in result.items() if k != "commit_refs"}, ensure_ascii=False))
    print(receipt)


if __name__ == "__main__":
    assert __debug__
    main()

"""Reproduce original day01 producer preflight with exactly the same frozen inputs."""

from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[5]
BOARD = ROOT / "因子研究与量化选股"
MANAGED = HERE.parent / "managed_pair_candidate"
OLD = MANAGED / "branches/other39-daily6.01.2024"
JOB = MANAGED / "controller_runs/day01-month31-after-fiscal128"
PINNED_PLAN = "f45dd49bf72ef54d0209b9f410a9c4d3e1f78a722ee61d1e1e68690eb898489f"


def read(path):
    return json.loads(path.read_bytes())


def pin(path):
    raw = path.read_bytes()
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def write(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False) + "\n")
    return pin(path)


def reproduce(owner, published):
    # Keep old large oracle receipts as the read-only evidence they are. These
    # blobs are not signed or reused as a new producer's actual A/B terminal.
    for name in ("entry.py", "EXPECTED_READY.json", "ORACLE_ROOT_ACCEPTANCE.json"):
        (owner / name).write_bytes((OLD / name).read_bytes())
    adjustment = read(OLD / "ADOPTION.json") | {"independent_ready": pin(owner / "EXPECTED_READY.json")}
    request = read(OLD / "REQUEST.json") | {
        "output": str(owner / "outputs/real_first"),
        "adoption": write(owner / "ADOPTION.json", adjustment),
        "independent_ready": pin(owner / "EXPECTED_READY.json"),
    }
    write(owner / "REQUEST.json", request)
    original_plan = request["plan"]
    assert pin(Path(original_plan["path"])) == original_plan and original_plan["sha256"] == PINNED_PLAN
    release = read(OLD / "RELEASE.json")
    revised = []
    for ref in release["pins"]:
        path = Path(ref["path"])
        assert pin(path) == ref
        revised.append(pin(owner / path.name) if path.parent == OLD else ref)
    write(owner / "RELEASE.json", release | {"pins": revised})
    argv = [sys.executable, "-B", str(owner / "entry.py"), "preflight"]
    run = subprocess.run(argv, cwd=owner, capture_output=True, text=True, check=False, timeout=30)
    assert not (owner / "outputs").exists() and not (owner / "state").exists()
    assert run.returncode == (0 if published else 1)
    if published:
        assert run.stdout.strip() == "ORIGINAL_REAL_REQUEST_METADATA_BOUND_NO_FORMULA" and not run.stderr
    else:
        assert "pin_path_or_budget" in run.stderr and str(owner / "REQUEST.json") in run.stderr
    return {"argv": argv, "actual_exit": run.returncode, "stdout": run.stdout, "stderr": run.stderr,
            "in_exact_producer_board": owner.is_relative_to(BOARD), "original_plan": original_plan,
            "private_request": pin(owner / "REQUEST.json"), "entry_bytes_unchanged": pin(owner / "entry.py")["sha256"]}


def main():
    true_log = OLD / "native/producer_preflight.log"
    true_wait = read(OLD / "native/producer_preflight.exit.json")
    parent_wait = read(JOB / "WAIT.json")
    assert true_wait["native_wait"] and true_wait["native_exit"] == 1 and true_wait["log"] == pin(true_log)
    assert "pin_path_or_budget" in true_log.read_text() and not OLD.is_relative_to(BOARD)
    preserved = {name: pin(OLD / name) for name in
                 ("entry.py", "REQUEST.json", "ADOPTION.json", "EXPECTED_READY.json",
                  "ORACLE_ROOT_ACCEPTANCE.json", "RELEASE.json", "native/producer_preflight.log")}
    with TemporaryDirectory(prefix=".daily01-metadata-preflight-", dir=BOARD) as private_in:
        with TemporaryDirectory(prefix=".outside-metadata-preflight-", dir=HERE) as private_out:
            inside, outside = reproduce(Path(private_in), True), reproduce(Path(private_out), False)
    assert before_paths(preserved)
    assert inside["entry_bytes_unchanged"] == outside["entry_bytes_unchanged"] == preserved["entry.py"]["sha256"]
    assert inside["original_plan"] == outside["original_plan"]
    result = {"observed_at": datetime.now(timezone.utc).isoformat(), "producer_board": str(BOARD),
              "old_native_producer_log": pin(true_log), "old_native_producer_wait": true_wait, "old_joint_wait": parent_wait,
              "private_inside_board": inside, "private_outside_board": outside, "preserved_inputs": preserved,
              "formulas_run": 0, "actual_production_lock_operations": 0, "official_writes": 0}
    with (HERE / sys.argv[1]).open("x") as stream:
        json.dump(result, stream, ensure_ascii=False, indent=2)
        stream.write("\n")


def before_paths(preserved):
    return all(pin(OLD / name) == ref for name, ref in preserved.items())


if __name__ == "__main__":
    main()

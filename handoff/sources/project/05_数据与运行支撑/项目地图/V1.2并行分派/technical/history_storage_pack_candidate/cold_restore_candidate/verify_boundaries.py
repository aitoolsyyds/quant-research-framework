"""Exercise refusal paths using candidate-owned mutant inputs and stages."""
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys

import cold_restore as c

CASE = c.HERE / "fixtures"
CASE.mkdir(exist_ok=True)


def run(*args, reason):
    argv = [sys.executable, "-B", str(c.HERE / "cold_restore.py"), *args]
    out = subprocess.run(argv, capture_output=True, text=True, check=False, timeout=10)
    value = json.loads(out.stdout)
    assert out.returncode == 75 and reason in value["reason"], (out.returncode, value, out.stderr)
    return {"exit": out.returncode, "reply": value}


def main():
    before = c.pin(c.ARCHIVE)
    data = c.ARCHIVE.read_bytes()
    results = {}
    files = (("truncated", data[: len(data) // 2]), ("same-size-drift", bytes([data[0] ^ 1]) + data[1:]))
    for name, sample in files:
        target = CASE / (name + ".zst")
        target.write_bytes(sample)
        results[name] = run("restore", f"reject-{name}", "--archive", str(target), reason="RESTORE_ARCHIVE_SHA_MISMATCH")
        assert not (c.JOBS / f"reject-{name}").exists()
    original_target = c.probe.FACTOR / "Goal接手推进_2026-12-03"
    results["original_target"] = run("restore", str(original_target), reason="RESTORE_TARGET_MUST_BE_PRIVATE_JOB_NAME")
    symlink = c.JOBS / "reject-symlink"
    symlink.symlink_to(CASE, target_is_directory=True)
    results["symlink_target"] = run("restore", symlink.name, reason="RESTORE_REFUSES_SYMLINK_OR_SOURCE_TARGET")
    symlink.unlink()
    job = c.JOBS / "sealed-c140-002"
    prior = sorted(path for path in (job / "staged").rglob("*") if path.is_file())
    assert len(prior) == 37
    indexes = {str(path.relative_to(job / "staged")): c.file_fields(c.pin(path)) for path in prior}
    results["duplicate_restore"] = run("restore", job.name, reason="RESTORE_TARGET_ALREADY_EXISTS_USE_RESUME")
    assert {str(path.relative_to(job / "staged")): c.file_fields(c.pin(path)) for path in prior} == indexes
    mutant = next(path for path in sorted((c.JOBS / "sealed-c140-001/staged").rglob("*")) if path.is_file())
    old = mutant.read_bytes()
    mutant.write_bytes(bytes([old[0] ^ 1]) + old[1:])
    results["staged_member_drift"] = run("resume", "sealed-c140-001", reason="SOURCE_PIN_DRIFT")
    assert mutant.read_bytes() != old and not (c.JOBS / "sealed-c140-001/content").exists()
    results["staged_member_drift"]["old_sha256"] = sha256(old).hexdigest()
    results["staged_member_drift"]["kept_candidate_path"] = str(mutant)
    assert c.pin(c.ARCHIVE) == before
    output = {"status": "PASS_PRIVATE_TRUNCATION_DRIFT_TARGET_DUPLICATE_AND_STAGED_SHA_REFUSALS",
              "archive": before, "refusals": results, "previous_actual_interruption_exit": 79,
              "previous_durable_members": indexes, "source_pack_remained_byte_exact": True}
    print(json.dumps(output, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()

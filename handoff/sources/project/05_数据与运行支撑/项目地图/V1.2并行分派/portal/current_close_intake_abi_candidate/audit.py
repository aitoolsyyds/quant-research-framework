"""Compare actual read-only close proof across the two project Python runtimes."""

from datetime import datetime, timezone
from hashlib import sha256
import importlib.metadata
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory


HERE = Path(__file__).resolve().parent
PORTAL = HERE.parent
PROJECT = HERE.parents[4]
CAPTURE = PORTAL / "dec08_licensed_close_capture"
PREPARE = PORTAL / "close_authority_release_candidate/prepare_release.py"
SYSTEM = "/Library/Frameworks/Python.framework/Versions/3.12/bin/python3"
VENV = PROJECT / ".venv-qlib/bin/python"
BATCH = "sharadar-20261208-052350-original"


def now():
    return datetime.now(timezone.utc).isoformat()


def run(argv, cwd=PROJECT):
    proc = subprocess.run(argv, cwd=cwd, capture_output=True, text=True, check=False, timeout=60)
    return proc.returncode, json.loads(proc.stdout)


def run_environment(module, state):
    spec = importlib.util.spec_from_file_location("original_prepare_release", PREPARE)
    prepare = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(prepare)
    status_code, status = run([sys.executable, "-B", CAPTURE / "capture.py", "status"])
    proof_code, proof = prepare.inspect(module, BATCH, now())
    result = {
        "python": sys.executable,
        "prefix": sys.prefix,
        "packages": {name: importlib.metadata.version(name) for name in ("numpy", "pandas", "pyarrow")},
        "capture_status": {"exit": status_code, "value": status},
        "prepare_original_inspect": {
            "exit": proof_code,
            "batch_id": proof.get("batch_id"),
            "rows": len(proof.get("rows", [])),
            "reason": proof.get("reason"),
        },
    }
    if state is None:
        return result
    argv = [sys.executable, "-B", "-m", "domains.data_support.close_batches"]

    def sqlite_cli(op, *scope):
        return run([*argv, op, "--state", state, "--as-of", now(), *scope], prepare.ENGINE)

    registration_code, registration = sqlite_cli("register", "--batch-id", BATCH)
    replay_code, replay = sqlite_cli("register", "--batch-id", BATCH)
    read_code, readback = sqlite_cli("read-batch", "--batch-id", BATCH)
    old_code, old = sqlite_cli("read-session", "--session", "2026-12-07")
    current_code, current = sqlite_cli("read-session", "--session", "2026-12-08")
    result["private_state_only"] = {
        "register_exit": registration_code,
        "repeat_register_exit": replay_code,
        "fresh_process_read_batch_exit": read_code,
        "same_native_packet": registration == replay == readback,
        "append_seq": readback.get("append_seq"),
        "prior_session_exit": old_code,
        "prior_session_rows": len(old.get("revisions", [])),
        "current_session_exit": current_code,
        "current_session_rejection": current.get("reason"),
    }
    return result


def audit():
    spec = importlib.util.spec_from_file_location("original_prepare_release", PREPARE)
    prepare = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(prepare)
    code = prepare.MODULE.read_bytes()
    source, authority = prepare.active_authority(prepare.MODULE, code)
    assert BATCH in json.loads(authority)["batches"]
    with TemporaryDirectory(prefix="abi-compare-", dir=HERE) as tmp:
        root = Path(tmp)
        module = root / prepare.MODULE.name
        module.write_bytes(code)
        (root / source.name).write_bytes(authority)
        state = root / "private_state"
        state.mkdir()
        system_exit, system = run([SYSTEM, "-B", __file__, module])
        venv_exit, venv = run([VENV, "-B", __file__, module, state])
    assert system_exit == venv_exit == 0
    assert system["capture_status"]["exit"] == venv["capture_status"]["exit"] == 0
    failed = system["prepare_original_inspect"]
    success = venv["prepare_original_inspect"]
    assert failed["exit"] == 2 and "numpy.dtype size changed" in failed["reason"]
    assert success["exit"] == 0 and success["batch_id"] == BATCH and success["rows"] == 4
    assert venv["private_state_only"] == {
        "register_exit": 0, "repeat_register_exit": 0, "fresh_process_read_batch_exit": 0,
        "same_native_packet": True, "append_seq": 1, "prior_session_exit": 0, "prior_session_rows": 2,
        "current_session_exit": 2, "current_session_rejection": "CLOSE_BATCH_NOT_VISIBLE",
    }
    return {
        "observed_at_utc": now(),
        "original_batch": BATCH,
        "network_requests": 0,
        "production_database_operations": 0,
        "actual_original_files": {
            str(path): sha256(body).hexdigest()
            for path, body in ((prepare.MODULE, code), (source, authority), (PREPARE, PREPARE.read_bytes()),
                               (CAPTURE / "capture.py", (CAPTURE / "capture.py").read_bytes()),
                               (CAPTURE / "follow_capture.py", (CAPTURE / "follow_capture.py").read_bytes()))
        },
        "system": system,
        "venv": venv,
    }


if __name__ == "__main__":
    args = sys.argv[1:]
    result = run_environment(Path(args[0]), Path(args[1]) if len(args) == 2 else None) if args else audit()
    print(json.dumps(result, ensure_ascii=False, indent=2))

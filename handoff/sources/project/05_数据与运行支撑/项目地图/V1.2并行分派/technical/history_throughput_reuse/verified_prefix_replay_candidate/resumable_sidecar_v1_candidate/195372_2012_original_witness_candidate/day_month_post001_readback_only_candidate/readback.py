"""Recheck the original committed post-001 in a clean identity subprocess."""
from contextlib import contextmanager
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import FunctionType

HERE = Path(__file__).resolve().parent
ROOT = next(p for p in HERE.parents if p.name == "量化研究")
LANES = ROOT / "05_数据与运行支撑/项目地图/V1.2并行分派"
ADOPT = LANES / "monthly/daily_month_next_after_wave27_import_recovery_candidate/adoption_candidate"
SOURCE = ADOPT / "adopt.py"
SOURCE_SHA = "6e9bc0437c37e723a767c4e100a90125f4dfdc78a4709077c8d7a7fc48cd616d"
GRANT = ADOPT / "CONTROLLER_ACTUAL_DAY02_MONTH33_GRANT.json"
GRANT_SHA = "dd5b07dffd632eef42c659ae0d77b6015af30e11db33f88487af3ffc46d7f5b6"
WAIT = ADOPT / "post-001/POST_WAIT.json"
WAIT_SHA = "efa00c287585fc822030b4b796f2b1dcf70af0b21d484c15c1c54cda1536bc87"
POST = ADOPT / "FORMAL_POST.json"
POST_SHA = "b76b817375e191f2b44040964aa86cdb935bcc088727c6257a0076a04645c584"
JOB = "day02-month33-after-cross016-024"
PRIVATE = HERE / "local_readback_temp"


def need(condition, reason):
    if not condition:
        raise ValueError(reason)


def digest(path):
    need(path.resolve() == path and path.is_file(), "EXACT_ORIGINAL_READBACK_PATH_REQUIRED")
    return sha256(path.read_bytes()).hexdigest()


def load():
    need(digest(SOURCE) == SOURCE_SHA, "ORIGINAL_ADOPTER_SOURCE_CHANGED")
    spec = spec_from_file_location("_actual_day_month_original_adopter_readback", SOURCE)
    run = module_from_spec(spec)
    spec.loader.exec_module(run)
    return run


def guard(event, args):
    if event.startswith("socket.") or event in {"fcntl.flock", "fcntl.lockf"}:
        raise PermissionError("READBACK_ONLY_NO_LOCK_OR_NETWORK")
    if event in {"os.mkdir", "os.remove", "os.rmdir", "os.rename", "os.symlink", "os.link", "os.chmod"}:
        path = Path(os.fsdecode(args[0]))
        # TemporaryDirectory uses relative names below its descriptor for cleanup.
        if path.is_absolute() and not path.resolve().is_relative_to(PRIVATE):
            raise PermissionError("READBACK_MUTATION_OUTSIDE_PRIVATE_TEMP:" + str(path))
    if event == "open" and not isinstance(args[0], int):
        path = Path(os.fsdecode(args[0])).resolve()
        flags = args[2]
        if path.suffix == ".lock":
            raise PermissionError("READBACK_ONLY_NO_LOCK_OPEN:" + str(path))
        if flags & (os.O_CREAT | os.O_WRONLY | os.O_RDWR | os.O_TRUNC | os.O_APPEND) and not path.is_relative_to(PRIVATE):
            raise PermissionError("READBACK_ONLY_NO_SHARED_WRITE:" + str(path))


def identity(pid):
    argv = [sys.executable, "-I", "-B", str(Path(__file__).resolve()), "identity", str(pid)]
    with subprocess.Popen(argv, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as child:
        stdout, stderr = child.communicate(timeout=15)
        need(child.returncode == 0 and not stderr, "CLEAN_ORIGINAL_IDENTITY_SUBPROCESS_FAILED:" + stderr)
    result = json.loads(stdout)
    need(result["requested_pid"] == pid and result["child_pid"] == child.pid, "RECHECK_ACTUAL_IDENTITY_SUBPROCESS")
    return result["identity"]


def run():
    need(sys.flags.isolated and sys.flags.dont_write_bytecode, "EXACT_ISOLATED_READBACK_PYTHON_REQUIRED")
    need(digest(WAIT) == WAIT_SHA and digest(GRANT) == GRANT_SHA and digest(POST) == POST_SHA,
         "ACTUAL_COMMITTED_POST_OR_GRANT_PIN_CHANGED")
    waited = json.loads(WAIT.read_bytes())
    need(waited["source"] == "ACTUAL_PARENT_WAIT" and type(waited["native_exit"]) is int and waited["native_exit"] == 0,
         "ORIGINAL_FORMAL_POST_CHILD_MUST_HAVE_EXITED_0")
    sys.addaudithook(guard)
    original = load()
    if len(sys.argv) == 3 and sys.argv[1] == "identity":
        pid = int(sys.argv[2])
        need(pid == waited["pid"], "ONLY_ACTUAL_POST_001_IDENTITY_MAY_BE_READ")
        found = original.post_identity(pid)
        return {"requested_pid": pid, "identity": found, "child_pid": os.getpid()}
    need(sys.argv[1:] == ["readback"], "READBACK_ONLY_NO_POST_MODE")
    PRIVATE.mkdir(exist_ok=True)
    original.P.TemporaryDirectory = lambda **kwargs: TemporaryDirectory(prefix=kwargs["prefix"], dir=PRIVATE)
    # Keep the original review guard and narrow its write root to our private trial.
    audit = original.P.guard.__wrapped__
    relocated = FunctionType(audit.__code__, vars(original.P) | {"HERE": PRIVATE}, audit.__name__,
                             audit.__defaults__, audit.__closure__)
    original.P.guard = contextmanager(relocated)
    identity_observations = []

    def clean_identity(pid):
        found = identity(pid)
        identity_observations.append({"pid": pid, "identity": found})
        return found

    original.post_identity = clean_identity
    grant = original.pin(GRANT)
    before = {path: original.pin(path) for path in (POST, WAIT, GRANT, SOURCE)}
    result = original.final_readback(JOB, grant, seal=False)
    need(result["post_wait"] == before[WAIT] and result["formal_post"] == before[POST]
         and result["formal_grant"] == before[GRANT] and result["repeat_added"] == 0
         and result["key_total_this_pair"] == 94065 and result["sample_total_this_pair"] == 1536,
         "ACTUAL_READBACK_NOT_ORIGINAL_POST001")
    need(len(identity_observations) == 1 and before == {path: original.pin(path) for path in before},
         "ACTUAL_ORIGINAL_POST_EVIDENCE_CHANGED")
    return {"status":"ORIGINAL_COMMITTED_POST001_READBACK_NO_WRITE_PASSED", "formal_result":result,
            "isolated_original_identity":identity_observations[0], "production_lock_opened":False,
            "formal_written":False, "native_relaunched":False}


if __name__ == "__main__":
    print(json.dumps(run(), ensure_ascii=False, indent=2))

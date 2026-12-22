"""Use the day02/month33 original actual verifier without invoking release or production."""
from hashlib import sha256
import json
import os
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
LANES = HERE.parents[5]
DAY = LANES / "monthly/daily_month_next_after_wave27_import_recovery_candidate/managed_pair_candidate"
RELEASE_SHA = "cd01f62459a2538d877faf14dc13882c2926cee2d4823db1caa3417ec2577e79"


def protected(event, args):
    if event.startswith("socket.") or event in {"fcntl.flock", "fcntl.lockf"}:
        raise PermissionError("ONLY_ORIGINAL_NATIVE_RECEIPT_READS")
    if event == "open" and not isinstance(args[0], int):
        path = Path(os.fsdecode(args[0])).resolve()
        if path.suffix in {".lock", ".parquet", ".npz", ".gz", ".csv", ".arrow"} or args[2] & (
            os.O_CREAT | os.O_WRONLY | os.O_RDWR | os.O_TRUNC | os.O_APPEND):
            raise PermissionError("READONLY_NATIVE_METADATA_ONLY:" + str(path))


def main():
    assert sys.flags.isolated and sys.flags.dont_write_bytecode and len(sys.argv) == 2
    job = Path(sys.argv[1])
    assert job.resolve() == job and job.parent == DAY / "controller_runs"
    source = DAY / "release.py"
    assert source.resolve() == source and sha256(source.read_bytes()).hexdigest() == RELEASE_SHA
    sys.addaudithook(protected)
    sys.path.insert(0, str(DAY))
    import release
    assert Path(release.__file__) == source
    parent, result, custody, phases = release.actual(job)
    inode = {"path": custody["lock"], "device": custody["device"], "inode": custody["inode"]}
    print(json.dumps({"status": "READ_BACK_ORIGINAL_DAY02_MONTH33_PARENT_AND_AB", "parent": parent, "result": result,
                      "inode": inode, "original_AB": phases, "production_lock_opened": False}, ensure_ascii=False))


if __name__ == "__main__":
    main()

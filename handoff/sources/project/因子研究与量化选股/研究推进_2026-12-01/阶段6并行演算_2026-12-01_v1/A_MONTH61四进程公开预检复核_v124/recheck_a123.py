"""Replay the A123 public fixture with the original or narrowly fixed audit."""

import argparse
import json
import os
from pathlib import Path
import stat
import sys

HERE = Path(__file__).resolve().parent
BASE = HERE.parent / "A_MONTH61受限四进程调度候选_v123"
sys.path.insert(0, str(BASE))
import test_public as fixture

DATA_SUFFIXES = {".parquet", ".arrow", ".gz", ".zip", ".npz", ".csv"}
DEVNULL = Path(os.devnull)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("reproduce", "corrected"))
    args = parser.parse_args()
    work = HERE / args.mode
    work.mkdir()
    counts = {"devnull_rw": 0, "fixture_launch_attempts": 0, "denied": []}
    assert stat.S_ISCHR(DEVNULL.stat().st_mode)

    def public_only(event, audit_args):
        if event == "open" and isinstance(audit_args[0], (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(audit_args[0])).absolute()
            flags = audit_args[2]
            if path.suffix in DATA_SUFFIXES or path.name == "dependency_windows.json":
                counts["denied"].append("data_body")
                raise AssertionError(path)
            mutating = flags & (os.O_CREAT | os.O_TRUNC | os.O_APPEND)
            if flags & os.O_ACCMODE != os.O_RDONLY or mutating:
                if path == DEVNULL and flags & os.O_ACCMODE == os.O_RDWR and not mutating:
                    counts["devnull_rw"] += 1
                    if args.mode == "corrected":
                        return
                if not path.is_relative_to(work):
                    counts["denied"].append("outside_fixture_write")
                    raise AssertionError(path)
        elif event == "subprocess.Popen":
            command = audit_args[1]
            if str(fixture.FIXTURE) not in command:
                counts["denied"].append("unapproved_command")
                raise AssertionError(command)
            counts["fixture_launch_attempts"] += 1

    sys.addaudithook(public_only)
    shell_rows = []
    try:
        shell_rows.append(fixture.exercise(work, "frozen_two", 2, baseline=True))
    except AssertionError as error:
        if args.mode != "reproduce" or error.args != (DEVNULL,):
            raise
        frozen = work / "frozen_two"
        assert not list((frozen / "runs").iterdir())
        assert not list((frozen / "gate").iterdir())
        assert not list((frozen / "native").glob("exit_*.json"))
        assert counts == {"devnull_rw": 1, "fixture_launch_attempts": 0,
                          "denied": ["outside_fixture_write"]}
        fixture.save(work / "pre_launch_failure.json", {
            "pid": os.getpid(), "exception": repr(error), "audit": counts,
            "started_workers": 0, "committed_keys": 0,
        })
        raise

    assert args.mode == "corrected"
    shell_rows.append(fixture.exercise(work, "candidate_two", 2))
    shell_rows.append(fixture.exercise(work, "candidate_four", 4))
    assert [run["measured_high_water"] for run in shell_rows] == [2, 2, 4]
    assert shell_rows[0]["results"] == shell_rows[1]["results"] == shell_rows[2]["results"]
    assert counts["fixture_launch_attempts"] == 24
    assert counts["devnull_rw"] == 24 and not counts["denied"]

    negatives = [
        (HERE / "out_of_fixture_probe.txt", os.O_WRONLY | os.O_CREAT, "outside_fixture_write"),
        (DEVNULL, os.O_WRONLY | os.O_TRUNC, "outside_fixture_write"),
        (work / "synthetic_probe.parquet", os.O_RDONLY, "data_body"),
        (work / "dependency_windows.json", os.O_RDONLY, "data_body"),
    ]
    for path, flags, expected in negatives:
        try:
            fd = os.open(path, flags)
        except AssertionError as error:
            assert error.args == (path,) and counts["denied"][-1] == expected
        else:
            os.close(fd)
            raise AssertionError(f"Unexpected open of {path}")
    assert not negatives[0][0].exists()
    record = {
        "status": "PUBLIC_FIXTURE_RECHECK_PASS", "pid": os.getpid(), "runs": shell_rows,
        "audit": counts, "synthetic_keys_per_run": 16,
        "expected_failed_worker_prefixes_retained": 3,
        "real_formula_calls": 0, "real_body_reads": 0, "effects": False,
    }
    print(json.dumps(fixture.save(work / "result.json", record), ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()

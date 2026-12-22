"""Generate a partial and a complete native inbox in the wave18 sandbox."""
from contextlib import closing
from hashlib import sha256
import sqlite3
import subprocess
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "wave17"))
from verify_wave17 import PROJECT, ENV, mirror_worker, write

case = HERE / "sample"
case.mkdir()
owner, sources = mirror_worker(case)
state = owner / "case"
inbox = state / "inbox.sqlite3"
worker = state / "worker_state/worker.sqlite3"
commands = []


def run(label, cutoff, limit):
    argv = [sys.executable, "-B", str(owner / "close_host.py"), "run-once", "--state", str(state),
            "--through", cutoff, "--worker-limit", "3", "--delivery-limit", str(limit)]
    process = subprocess.run(argv, cwd=PROJECT, env=ENV, text=True, capture_output=True, timeout=20)
    (case / (label + ".log")).write_text(process.stdout + process.stderr)
    commands.append({"label": label, "argv": argv, "exit_code": process.returncode})
    from json import loads
    assert process.returncode == 0, process.stderr
    return loads(process.stdout)


def sqlite_archive(path, to):
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as source:
        with closing(sqlite3.connect(to)) as target:
            source.backup(target)


partial = run("partial", "2021-11-25T21:15:00Z", 5)
assert partial["inbox"]["received"] == 5 and partial["inbox"]["pending"] == 16
sqlite_archive(inbox, case / "partial.sqlite3")
sqlite_archive(worker, case / "partial_worker.sqlite3")
full = run("completed_first_batch", "2021-11-25T21:15:00Z", 48)
assert full["inbox"]["received"] == 21 and full["inbox"]["pending"] == 0
sqlite_archive(inbox, case / "complete.sqlite3")
sqlite_archive(worker, case / "complete_worker.sqlite3")
assert all(sha256(Path(path).read_bytes()).hexdigest() == digest for path, digest in sources.items())
write(case / "metadata.json", {"commands": commands, "partial": partial["inbox"], "complete": full["inbox"],
                                "pinned_source": sources})

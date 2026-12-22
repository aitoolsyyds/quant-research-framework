"""Prove observable overlap and phase order on the original coordinator's private inode."""
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import verify_private_inode as trial


if __name__ == "__main__":
    trial.c.need(sys.flags.isolated and sys.flags.dont_write_bytecode, "ISOLATED_INERT_PARALLEL_FIXTURE_ONLY")
    trial.SCOPE.write_text("""import json
import os
from pathlib import Path
import subprocess
import sys
import time

role, fd, mode, marker_name = sys.argv[1:]
marker = Path(marker_name)
overlap = marker.with_name("month-phases.json")
item = os.fstat(int(fd))
if role == "daily" and mode == "good":
    marker.write_text(str(os.getpid()))
    deadline = time.monotonic() + 4
    while not overlap.is_file() and time.monotonic() < deadline:
        time.sleep(.01)
    assert overlap.is_file(), "MONTH_PHASES_DID_NOT_FINISH_DURING_PRIVATE_DAILY"
elif role == "month" and mode == "good":
    day = int(marker.read_text())
    phases = []
    for phase in ("compute", "check"):
        started = time.monotonic()
        child = subprocess.run([sys.executable, "-I", "-B", "-u", __file__, phase, fd, mode, marker_name],
                               pass_fds=(int(fd),), capture_output=True, text=True, timeout=2)
        record = json.loads(child.stdout)
        assert child.returncode == 0 and record["role"] == phase
        assert (record["device"], record["inode"]) == (item.st_dev, item.st_ino)
        phases.append(record | {"actual_exit": child.returncode, "started": started, "ended": time.monotonic()})
    next_file = overlap.with_suffix(".draft")
    next_file.write_text(json.dumps({"day": day, "month": os.getpid(), "phases": phases}))
    next_file.rename(overlap)
result = {"role": role, "device": item.st_dev, "inode": item.st_ino}
if role in ("compute", "check"):
    result["pid"] = os.getpid()
print(json.dumps(result), flush=True)
""")
    sys.addaudithook(trial.audit)
    approved = trial.c.pinned(trial.c.W24, "61f00305ce9ce71e0108dd52766cb83550b363f2bba3c080a9beec23e9c632b1")
    callbacks = trial.ctl.engine({"original_parent_source": approved})
    positive = trial.check("good", callbacks.joined)
    negative = trial.check("no-plan", callbacks.joined)
    overlap_path = trial.ROOT / "good/month-phases.json"
    overlap = trial.c.read(overlap_path)
    day_wait = trial.c.read(trial.ROOT / "good/daily.exit.json")
    month_wait = trial.c.read(trial.ROOT / "good/month.exit.json")
    day_launch = trial.c.read_pin(day_wait["launch"])
    month_launch = trial.c.read_pin(month_wait["launch"])
    phases = overlap["phases"]
    trial.c.need(overlap["day"] == day_launch["pid"] and overlap["month"] == month_launch["pid"]
                 and day_launch["at"] < month_launch["at"]
                 and [p["role"] for p in phases] == ["compute", "check"] and phases[0]["ended"] <= phases[1]["started"]
                 and all(p["actual_exit"] == 0 and (p["device"], p["inode"]) == (trial.INODE["device"], trial.INODE["inode"])
                         for p in phases) and positive["actual_exit"] == 0
                 and negative["actual_exit"] == 1 and negative["month_launched"] is False,
                 "PRIVATE_OBSERVED_PARALLEL_ORDER_AND_SAME_INODE_CHANGED")
    print(json.dumps({"status": "ORIGINAL_PRIVATE_DAILY_PREP_MONTH_A_B_OVERLAP_AND_RELEASE_PASSED",
                      "fixture_only": True, "positive": positive, "no_daily_readiness": negative,
                      "actual_inert_phase_overlap": trial.c.pin(overlap_path), "actual_inert_phases": overlap,
                      "day_could_exit_only_after_month_B": True, "production_started": False,
                      "production_lock_opened": False, "formal_written": False}, indent=2))

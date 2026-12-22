import json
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

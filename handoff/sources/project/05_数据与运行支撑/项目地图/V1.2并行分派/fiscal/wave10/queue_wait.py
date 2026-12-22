"""Observe the two directed jobs without joining their flock ahead of them."""
from datetime import datetime, timezone
import json
import subprocess
import sys
import time

import run_pair as pair


def monthly_job_present():
    out = subprocess.check_output(["/bin/ps", "-ww", "-axo", "state=,command="], text=True, timeout=5)
    exact = str(pair.MONTH / "next_recovery.py")
    return any(exact in line and "next_recovery.py run" in line and
               not line.lstrip().startswith("Z") for line in out.splitlines())


def note(event, facts):
    record = {"at": datetime.now(timezone.utc).isoformat(), "event": event}
    print(json.dumps(record | facts, ensure_ascii=False), flush=True)


def main(sha):
    assert pair.A.pin(pair.STAGING)["sha256"] == sha
    prior = None
    while True:
        observed = pair.prerequisites()
        if observed != prior:
            note("PREREQUISITES_OBSERVED", observed)
            prior = observed
        if observed["ready"]:
            result = pair.run(sha)
            if result != 75:
                return result
            note("READY_WAITING_FOR_SHARED_FLOCK", {})
        elif observed["technical_error"]:
            note("TECHNICAL_WORK_ENDED_WITH_ERROR", observed)
            return 75
        elif not observed["technical_alive"] and not observed["technical_completed"]:
            note("TECHNICAL_WORK_HAS_NO_SUCCESS_RECEIPT", observed)
            return 75
        elif not observed["monthly_verified"] and not monthly_job_present():
            note("MONTHLY_WORK_HAS_NO_ACTIVE_RUN_OR_SUCCESS_RECEIPT", observed)
            return 75
        time.sleep(12)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("queue_wait.py <STAGING_SHA>")
    raise SystemExit(main(sys.argv[1]))

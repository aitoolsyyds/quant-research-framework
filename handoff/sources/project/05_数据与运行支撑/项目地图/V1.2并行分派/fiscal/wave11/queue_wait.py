"""Wait on the documented reservation order without competing for an earlier flock."""
import json
import sys
import time

import run_pair as pair


def note(event, facts):
    print(json.dumps({"at": pair.A.now(), "event": event} | facts, ensure_ascii=False), flush=True)


def main(sha):
    assert pair.A.pin(pair.STAGING)["sha256"] == sha
    past = None
    while True:
        observed = pair.prerequisites()
        if observed != past:
            note("PREDECESSORS_OBSERVED", observed)
            past = observed
        if observed["ready"]:
            code = pair.run(sha)
            if code != 75:
                return code
            note("PREDECESSORS_PASSED_WAITING_FOR_SHARED_FLOCK", {})
        elif observed["technical_error"] or (not observed["technical_alive"] and not observed["technical_completed"]):
            note("TECHNICAL_RESERVATION_HAS_NO_PASS", observed)
            return 75
        elif not observed["cross_alive"] and not observed["cross_completed"]:
            note("CROSS26_RESERVATION_HAS_NO_PASS", observed)
            return 75
        time.sleep(12)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("queue_wait.py <STAGING_SHA>")
    raise SystemExit(main(sys.argv[1]))

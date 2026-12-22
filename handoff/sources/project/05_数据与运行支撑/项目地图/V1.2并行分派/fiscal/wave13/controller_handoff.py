"""Read-only predecessor proof used by the main controller to sign its actual slot."""
import json
import sys

import run_pair as r
import wave13_admission as order


def main():
    assert sys.argv[1:] == ["predecessor"]
    stage = r.A.read(r.STAGING)
    active = r.A.checked(stage["technical_active_binding"])
    outcome = order.technical_completion(r, active)
    if outcome is None:
        print(json.dumps({"status":"WAIT_FOR_REAL_TECHNICAL_TERMINAL",
                          "technical_scope":order.TECH_TASK,"resources":r.resources(),
                          "lock_attempted":False,"production_started":False},ensure_ascii=False))
        return 75
    result = {"status":"TECHNICAL_NATIVE_COMPLETE_AND_RELEASED","technical_completion":outcome,
              "resources":r.resources(),"lock_attempted":False,"production_started":False}
    print(json.dumps(result,ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

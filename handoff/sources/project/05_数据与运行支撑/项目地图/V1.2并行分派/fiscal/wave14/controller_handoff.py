"""Emit actual read-only technical predecessor evidence for the controller."""
import json
import sys
import run_pair as r
import wave14_admission as gate


def main():
    assert sys.argv[1:] == ["predecessor"]
    stage = r.A.read(r.STAGING)
    pinned = r.A.checked(stage["technical_active_binding"])
    seen = gate.technical_completion(r,pinned)
    passed = bool(seen and seen["status"]=="PASSED_NATIVE_COMPUTE_AND_CHECK_AND_OBSERVED_OLD_RELEASE")
    report = {"status":"TECHNICAL_NATIVE_TERMINAL_READY_FOR_CONTROLLER_REVIEW" if passed else "WAIT_FOR_TECHNICAL_AND_CONTROLLER",
              "technical_completion":seen,"technical_scope":gate.TECH_TASK,
              "resources":r.resources(),"lock_attempted":False,"production_started":False}
    print(json.dumps(report,ensure_ascii=False))
    return 0 if passed else 75


if __name__=="__main__":
    raise SystemExit(main())

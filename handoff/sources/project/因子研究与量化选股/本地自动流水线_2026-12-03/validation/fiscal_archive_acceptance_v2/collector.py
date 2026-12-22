"""Keep failed, uncredited fiscal pairs separate from verified publications."""
import argparse
from hashlib import sha256
import importlib.util
import json
import os
from pathlib import Path
import sqlite3
from types import FunctionType

HERE = Path(__file__).resolve().parent
V1 = HERE.with_name("fiscal_archive_acceptance_v1")
ENTRY = V1 / "collector.py"
BINDING = V1 / "binding.candidate.json"
ENTRY_SHA = "1094d330f0103162e83b9833c1d4e0c393e3cbd63abb554768ed903d00740403"
BINDING_SHA = "99d98a934ce0d2782094f835ccfbb006001b148dbadfc3c138aa53a4cfcf051f"
ADOPTION_SHA = "34d38f30a955f5b64a32c76c7f699b1f454c24c139e6f489bd638b858f30a4bd"
TARGETS = {"fiscal162.201204.201205", "fiscal162.201206.201207", "fiscal162.201208.201209"}
OLD_WATCH = 3599


def load_original():
    raw = ENTRY.read_bytes()
    if ENTRY.resolve() != ENTRY or sha256(raw).hexdigest() != ENTRY_SHA:
        raise ValueError("FROZEN_COLLECTOR_V1_DRIFT")
    spec = importlib.util.spec_from_file_location("_approved_archive_collector_v1", ENTRY)
    old = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(old)
    return old


v1 = load_original()


def isolate(report, existing):
    """Only isolate terminal native failures in the exact uncredited remainder."""
    errors, incomplete = [], []
    verified = {r["task_id"] for r in report["verified"]}
    for issue in report["exceptions"]:
        k = issue.get("task_id")
        if (k in TARGETS and k not in existing and k not in verified
                and issue["code"] == "TASK_NOT_ACCEPTED"
                and report["states"].get(k) in {"blocked", "failed"}):
            incomplete.append(issue | {"state": report["states"][k], "formal_keys_added": 0})
        else:
            errors.append(issue)
    return report | {"exceptions": errors, "incomplete_pairs": incomplete}


def collect(context, *, verify_body, existing=None):
    report, stats = v1.collect(context, verify_body=verify_body, existing=existing)
    return isolate(report, existing or {}), stats


# Invoke the original export function with the local classification at its existing collection seam.
# It retains its actual adoption, the single shared lock, whole-result check and atomic journal.
export = FunctionType(v1.export.__code__, v1.export.__globals__ | {
    "collect": collect, "OLD_PIDS": (*v1.OLD_PIDS, OLD_WATCH),
})


def plan(context):
    found, paused = v1.previous.snapshot(context["base"])
    official = v1.read_ledger(v1.evidence.CTL, context["base"])
    indexed = official["index"]["pairs"]
    v1.need(set(TARGETS) <= found.keys(), "MISSING_EXACT_ORIGINAL_SCOPE")
    for k in TARGETS:
        r = found[k]
        v1.need(r["identity"] == context["base"]["nodes"][k]["identity"], "TASK_IDENTITY_DRIFT:"+k)
        if k in indexed:
            v1.need(r["state"] == "passed" and r["result_identity"] == indexed[k]["sqlite_result_identity"],
                    "ACCEPTED_RESULT_DRIFT:"+k)
    return dict(pid=os.getpid(), paused=paused, states={k:found[k]["state"] for k in sorted(TARGETS)},
                blocking_reasons={k:found[k]["reason"] for k in sorted(TARGETS)
                                  if found[k]["state"] in {"blocked","failed"}},
                pending_export=sorted(k for k in TARGETS if found[k]["state"]=="passed" and k not in indexed),
                accepted_periods=len(official["official"]), accepted_keys=sum(official["official"].values()),
                body_opens=0,effects=False)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("command",choices=("plan","export"))
    p.add_argument("--adoption-sha")
    a=p.parse_args()
    try:
        context=v1.load(BINDING,BINDING_SHA)
        now=plan(context)
        if a.command=="plan":
            result=now
        else:
            v1.need(a.adoption_sha==ADOPTION_SHA,"SAME_ADOPTED_WRITER_REQUIRED")
            if now["pending_export"] and not now["paused"]:
                result=export(context,a.adoption_sha)
            else:
                result=dict(added=[],reason="PAUSED_OR_NO_NEW_PASSED_PAIR",current=now,effects=False)
        print(json.dumps(result,ensure_ascii=False,sort_keys=True))
        return 0
    except (OSError,ValueError,KeyError,TypeError,sqlite3.Error,RuntimeError) as exc:
        print(json.dumps(dict(status="REJECTED",reason=str(exc),effects=False),ensure_ascii=False))
        return 2


if __name__=="__main__":
    raise SystemExit(main())

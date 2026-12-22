"""Review the recovered original release and post only the real Wave28 run."""

from datetime import datetime, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys


HERE = Path(__file__).resolve().parent
ROOT = next(path for path in HERE.parents if path.name == "量化研究")
MANAGED = HERE.parent / "managed_candidate"
ADOPT = HERE / "adopt.py"
RECOVERY = MANAGED / "controller_actual_release_recovery_001"
AUDIT = HERE / "controller_actual_formal_watch_001"
CHAT = "REF_REDACTED"
SCOPE = "fiscal162.202010.202011"
RELEASE_SHA = "dc2ad734813fd23946feb1d397461151fa901fb1ec65d3488f0890909cbb25c6"


def need(condition, reason):
    if not condition:
        raise ValueError(reason)


def now():
    return datetime.now(timezone.utc).isoformat()


def read(path):
    return json.loads(path.read_bytes())


def pin(path):
    raw = path.read_bytes()
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def checked(ref):
    path = Path(ref["path"])
    need(path.resolve() == path and path.is_relative_to(ROOT) and pin(path) == ref,
         "Exact prior evidence changed: " + str(path))
    return read(path)


def seal(path, value):
    with path.open("x", encoding="utf-8") as out:
        json.dump(value, out, ensure_ascii=False, indent=2)
        out.write("\n")
        out.flush()
        os.fsync(out.fileno())
    need(read(path) == value, "Written evidence did not read back")
    return pin(path)


def verify():
    release_path = HERE / "RELEASE.json"
    release = pin(release_path)
    need(release["sha256"] == RELEASE_SHA
         and all(pin(Path(x["path"])) == x for x in read(release_path)["files"].values()),
         "Original Wave28 adoption release changed")
    source_path = RECOVERY / "RESULT.json"
    source = read(source_path)
    terminal = checked(source["actual_terminal"])
    rel = checked(source["same_inode_release"])
    old = checked(source["earlier_bad_argv"])
    parent = checked(terminal["parent_actual_wait"])
    waits = [checked(phase["wait"]) for phase in terminal["native"].values()]
    need(source["status"] == "WAVE28_NATIVE_READBACK_VERIFIED" and source["formal_written"] is False
         and terminal["wave28_scope"] == terminal["scope"] == SCOPE
         and (terminal["keys"], terminal["fixed_samples"]) == (818262, 5832)
         and parent["source"] == "ACTUAL_PARENT_WAIT" and parent["native_exit"] == 0
         and len(waits) == 2 and all(w["source"] == "OWN_SUBPROCESS_WAIT" and w["exit_code"] == 0 for w in waits)
         and old["exit"] == 75 and rel["closed"] is True and rel["acquired"] is True
         and rel["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE" and rel["inode"] == 103179891
         and terminal["release"] == source["same_inode_release"], "Current real Wave28 original closure does not match")
    return release, pin(source_path), source["actual_terminal"]


def invoke(action, *args):
    argv = [sys.executable, "-I", "-B", str(ADOPT), "attempt-001", action, *args]
    out, err = (AUDIT / (action + suffix) for suffix in (".stdout", ".stderr"))
    with out.open("xb") as stdout, err.open("xb") as stderr, subprocess.Popen(
            argv, cwd=ROOT, stdout=stdout, stderr=stderr) as child:
        launch = seal(AUDIT / (action + ".LAUNCH.json"), {"at": now(), "pid": child.pid, "argv": argv})
        code = child.wait()
    receipt = seal(AUDIT / (action + ".WAIT.json"), {"source": "ACTUAL_OWNER_SUBPROCESS_WAIT",
                   "exit": code, "pid": child.pid, "at": now(), "launch": launch,
                   "stdout": pin(out), "stderr": pin(err)})
    print(json.dumps({"action": action, "exit": code, "wait": receipt}, ensure_ascii=False), flush=True)
    need(code == 0, "Original " + action + " exited " + str(code) + " after invocation. Preserve its actual files.")
    return receipt


def main():
    release, recovered, terminal = verify()
    if sys.argv[1:] == ["verify"]:
        print(json.dumps({"adoption_release": release, "original_recovery": recovered,
                          "actual_terminal": terminal}, ensure_ascii=False))
        return 0
    need(sys.argv[1:] == ["run"] and os.environ.get("CODEX_THREAD_ID") == CHAT, "Original coordinator only")
    need(not (HERE / "post-001").exists() and not (HERE / "FINAL_READBACK.json").exists(), "A formal attempt already exists")
    AUDIT.mkdir()
    seal(AUDIT / "START.json", {"at": now(), "pid": os.getpid(), "scope": SCOPE,
          "release": release, "original_recovery": recovered, "actual_terminal": terminal})
    try:
        gate = invoke("gate")
        review_wait = invoke("review-once")
        review_path = HERE / "INDEPENDENT_REVIEW.json"
        review = read(review_path)
        ready = pin(review_path)
        binding = pin(HERE / "ADOPTION_BINDING.json")
        need(review["status"] == "PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE28_EVIDENCE"
             and review["scope"] == SCOPE and review["binding"] == binding,
             "Original Wave28 independent review changed scope or binding")
        note = seal(AUDIT / "INDEPENDENT_ACTUAL_READBACK.json", {"gate": gate, "review_wait": review_wait,
                    "review": ready, "binding": binding, "formal_written": False})
        post = invoke("post-once", binding["sha256"], ready["sha256"])
        final_path = HERE / "FINAL_READBACK.json"
        final = read(final_path)
        native_post = checked(final["post_wait"])
        formal = checked(final["formal_receipt"])
        need(final["status"] == "WAVE28_FISCAL132_READBACK" and final["scope"] == SCOPE
             and final["native_readback"] == terminal and native_post["source"] == "ACTUAL_PARENT_WAIT"
             and native_post["exit"] == 0 and all(pin(Path(ref["path"])) == ref for ref in final["formal_books"].values())
             and (formal["official_months"], formal["official_keys"], formal["keys_this_pair"],
                  formal["samples_this_pair"], formal["repeat_added"]) == (132, 50920974, 818262, 5832, 0),
             "Formal Wave28 actual ledger acknowledgement does not match")
        result = seal(AUDIT / "RESULT.json", {"status": "WAVE28_ACTUAL_FORMAL132_RECEIPT_READ_BACK",
                 "at": now(), "post_outer_wait": post, "independent": note,
                 "final": pin(final_path), "totals": [132, 50920974]})
    except (KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError) as error:
        seal(AUDIT / "FAILURE.json", {"status": "PRESERVE_EXACT_FORMAL_WAVE28_STATE",
             "reason": str(error), "at": now()})
        print(str(error), file=sys.stderr)
        return 75
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

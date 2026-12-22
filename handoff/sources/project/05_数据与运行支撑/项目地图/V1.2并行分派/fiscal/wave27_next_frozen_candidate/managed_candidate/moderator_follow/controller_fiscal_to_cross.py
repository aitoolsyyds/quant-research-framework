"""Continue one approved fiscal batch and the next original Cross26 segment."""
import argparse
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
import time


FOLLOW = Path(__file__).resolve().parent
FISCAL = FOLLOW.parents[1]
LANES = FISCAL.parents[1]
ROOT = LANES.parents[2]
ADOPTION = FISCAL / "adoption_candidate"
CROSS = LANES / "cross26/wave18_2017_00_016_024_after_fiscal_candidate"
REVIEW_WATCH = FOLLOW / "actual_independent_review_watch"
CONTROLLER = "REF_REDACTED"
FISCAL_SCOPE, CROSS_SCOPE, SEGMENT = "fiscal162.202008.202009", "cross26.00.2017", "016_024"


def require(test, reason):
    if not test:
        raise ValueError(reason)


def now():
    return datetime.now(timezone.utc)


def read(path):
    return json.loads(path.read_bytes())


def pin(path):
    data = path.read_bytes()
    return {"path": str(path), "bytes": len(data), "sha256": sha256(data).hexdigest()}


def seal(path, value):
    with path.open("x", encoding="utf-8") as handle:
        json.dump(value, handle, ensure_ascii=False, indent=2)
        handle.write("\n")
        handle.flush()
        os.fsync(handle.fileno())
    require(read(path) == value, "receipt readback differs: " + path.name)
    return pin(path)


def released(folder, name, digest, members):
    manifest = folder / name
    ref = pin(manifest)
    require(ref["sha256"] == digest, "released manifest changed: " + name)
    for filename, expected in read(manifest)[members].items():
        require(pin(folder / filename) == expected, "released file changed: " + filename)
    return ref


def releases():
    return [
        released(ADOPTION, "ADOPTION_CANDIDATE_RELEASE.json",
                 "c2d8b20dcc7f7db58a5c3a40d75dee52ed082340c4eb3213d5a9d31e007f6ff9", "files"),
        released(CROSS, "RELEASE.json",
                 "58220554f8ad61f249a9073e65e04bfbac09f36cb7ef06873c354a5943f58553", "paths"),
    ]


def watcher_identity(pid):
    proc = subprocess.run(["ps", "-ww", "-p", str(pid), "-o", "pid=,lstart=,command="],
                          capture_output=True, check=False, text=True)
    return proc.stdout.strip() if proc.returncode == 0 else ""


def wait_review(start, identity):
    result = REVIEW_WATCH / "RESULT.json"
    deadline = time.monotonic() + 3600
    while True:
        try:
            proof = read(result)
        except (FileNotFoundError, json.JSONDecodeError):
            pass
        else:
            require(proof["status"] == "ACTUAL_INDEPENDENT_REVIEW_AVAILABLE_FOR_CONTROLLER"
                    and proof["formal_write"] is False, "independent review did not pass")
            return proof
        if time.monotonic() >= deadline:
            raise ValueError("original review still unresolved after the bounded wait")
        if watcher_identity(start["pid"]) != identity:
            raise ValueError("original review watcher ended without a readable result")
        time.sleep(10)


def review_digests(proof):
    review = ADOPTION / "INDEPENDENT_REVIEW.json"
    binding = ADOPTION / "ADOPTION_BINDING.json"
    wait = ADOPTION / "REVIEW_PROCESS_WAIT.json"
    require(proof["original_review"] == pin(review) and proof["post_binding"] == pin(binding)
            and proof["original_review_wait"] == pin(wait), "review custody changed")
    result, native = read(review), read(wait)
    require(result["status"] == "PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE27_EVIDENCE"
            and result["scope"] == FISCAL_SCOPE and result["binding"] == pin(binding)
            and result["official_added"] == 0 and native["source"] == "ACTUAL_PARENT_WAIT"
            and type(native["native_exit"]) is int and native["native_exit"] == 0,
            "review or actual subprocess wait did not pass")
    observed = read(REVIEW_WATCH / "review-once.WAIT.json")
    digests = [proof[key]["sha256"] for key in ("post_binding", "original_review")]
    release = json.loads(observed["stdout"])
    require(observed["exit"] == 0 and release["formal_write"] is False
            and release["post_argv"][-5:] == [str(ADOPTION / "adopt.py"), "attempt-001", "post", *digests],
            "actual review did not release these exact transaction digests")
    return digests


def invoke(out, name, entry, *args):
    argv = [sys.executable, "-I", "-B", str(entry), *args]
    with subprocess.Popen(argv, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as proc:
        launch = seal(out / (name + ".LAUNCH.json"), {"at": now().isoformat(), "pid": proc.pid, "argv": argv})
        stdout, stderr = proc.communicate()
    waited = seal(out / (name + ".WAIT.json"),
                  {"at": now().isoformat(), "pid": proc.pid, "launch": launch,
                   "exit": proc.returncode, "stdout": stdout, "stderr": stderr})
    print(json.dumps(waited, ensure_ascii=False), flush=True)
    require(proc.returncode == 0, "original entry failed: " + name)
    return json.loads(stdout)


def issue_cross(out, final):
    entry = CROSS / "managed.py"
    offer = invoke(out, "03-cross-preflight", entry, "preflight")
    require(offer["status"] == "STAGE_TEMPLATE_ONLY_READY_FOR_ORIGINAL_COORDINATOR"
            and offer["coordinator_supplies"] == ["start_at", "end_at"], "Cross is not ready to sign")
    slot = offer["slot_fields"]
    predecessor = slot["predecessors"]["refs"]["wave27"]
    exact = slot["exact_segment"]
    require(slot["scope"] == CROSS_SCOPE and slot["segment"] == SEGMENT and slot["issuer_chat"] == CONTROLLER
            and slot["formal_credit"] == 0 and (exact["keys"], exact["fixed_HELD_samples"]) == (16224, 15)
            and predecessor["formal"] == pin(ADOPTION / "FINAL_READBACK.json")
            and predecessor["same_inode_release"] == final["same_inode_release"], "Cross original successor binding differs")
    started = now()
    require(datetime.fromisoformat(slot["predecessors"]["formal_at"]) <= started, "predecessor time is in the future")
    ref = seal(CROSS / "SLOT-attempt-001.json", slot | {"start_at": started.isoformat(),
               "end_at": (started + timedelta(minutes=30)).isoformat()})
    invoke(out, "04-cross-dispatch", entry, "dispatch", ref["sha256"])
    end = invoke(out, "05-cross-read-and-close", entry, "read-and-close", ref["sha256"])
    receipt = read(CROSS / "attempt-001/SAME_INODE_RELEASE.json")
    require((end["scope"], end["segment"], end["keys"], end["fixed_HELD_samples"]) == (CROSS_SCOPE, SEGMENT, 16224, 15)
            and end["full_bucket_year"] is False and end["formal_credit"] == 0
            and end["same_inode_release"] == pin(CROSS / "attempt-001/SAME_INODE_RELEASE.json")
            and receipt["acquired"] is True and receipt["closed"] is True, "Cross terminal did not read back")
    return end["native_terminal_readback"]


def run(out, immutable):
    started = read(REVIEW_WATCH / "START.json")
    identity = watcher_identity(started["pid"])
    require(identity or (REVIEW_WATCH / "RESULT.json").is_file(), "original review watcher unavailable")
    require(os.environ.get("CODEX_THREAD_ID") == CONTROLLER, "wrong current controller chat")
    seal(out / "START.json", {"at": now().isoformat(), "pid": os.getpid(), "watch": pin(REVIEW_WATCH / "START.json"),
         "watch_identity": identity, "released_inputs": immutable, "scope": FISCAL_SCOPE, "next_cross": SEGMENT})
    proof = wait_review(started, identity)
    require(releases() == immutable, "source release changed while waiting")
    adopter = ADOPTION / "adopt.py"
    posted = invoke(out, "01-fiscal-post-once", adopter, "attempt-001", "post-once", *review_digests(proof))
    final = invoke(out, "02-fiscal-final-readback", adopter, "attempt-001", "final-readback")
    formal = read(ADOPTION / "FORMAL_ACCEPTANCE.json")
    require(posted == final == read(ADOPTION / "FINAL_READBACK.json")
            and final["status"] == "WAVE27_FISCAL130_READBACK" and final["scope"] == FISCAL_SCOPE
            and final["formal_receipt"] == pin(ADOPTION / "FORMAL_ACCEPTANCE.json")
            and (formal["official_months"], formal["official_keys"], formal["repeat_added"]) == (130, 50102712, 0),
            "fiscal formal custody readback did not pass")
    fiscal = pin(ADOPTION / "FINAL_READBACK.json")
    seal(out / "FISCAL_POSTED.json", {"at": now().isoformat(), "result": fiscal, "scope": FISCAL_SCOPE})
    cross = issue_cross(out, final)
    seal(out / "RESULT.json", {"status": "FISCAL_POSTED_AND_CROSS_SEGMENT_INDEPENDENTLY_READ_BACK",
         "at": now().isoformat(), "fiscal_formal": fiscal, "cross_terminal": cross, "cross_formal_bucket_credit": 0})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("verify", "run"))
    args = parser.parse_args()
    immutable = releases()
    if args.mode == "verify":
        print(json.dumps({"inputs": immutable, "status": "PINNED_RELEASES_VERIFIED"}, ensure_ascii=False))
        return 0
    out = FOLLOW / "controller_fiscal_to_cross_attempt_001"
    out.mkdir()
    try:
        run(out, immutable)
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as error:
        seal(out / "FAILURE.json", {"status": "STOPPED_PRESERVE_ACTUAL_RECEIPTS",
             "at": now().isoformat(), "reason": str(error),
             "controller_fiscal_readback_present": (out / "FISCAL_POSTED.json").is_file()})
        print(str(error), file=sys.stderr)
        return 75
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

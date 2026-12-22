"""Post the Wave31 pair only after its actual physical review has been recorded."""
import fcntl
import os
import sys
import time

from moderator_follow_cross import CANDIDATE, HERE, ISSUER, JOB, SCOPES, checked_json, pin, publish, read

ADOPTION = CANDIDATE / "admission" / "adopt.py"
READBACK = HERE / "MODERATOR_PAIR_ACCEPTANCE_READY.json"
FORMAL = HERE / "accepted_native_pair" / "FORMAL_POST.json"
PASS = "NATIVE_PAIR_FORMAL_READBACK_PASSED"
DECISION = "POST_WAVE31_ACTUAL_DAILY62_2023_AND_MONTH33_2017_TOGETHER"


def wait_for_review(parent):
    until = time.monotonic() + 14_400
    while time.monotonic() < until:
        if READBACK.is_file():
            return read(READBACK)
        try:
            os.kill(parent, 0)
        except ProcessLookupError:
            if not READBACK.is_file():
                raise RuntimeError("PAIR_CONTROLLER_EXITED_WITHOUT_PHYSICAL_REVIEW")
            continue
        time.sleep(5)
    raise TimeoutError("PAIR_PHYSICAL_REVIEW_UNOBSERVED")


def verify_plan(plan, reviewed):
    assert reviewed["status"] == "ORIGINAL_PHYSICAL_PAIR_CANDIDATES_VERIFIED" and not reviewed["formal_write"]
    assert plan["decision"] == DECISION and plan["issuer_chat"] == ISSUER and plan["pair"] == SCOPES
    assert plan["formal_output"] == str(FORMAL) and plan["admission_source"] == pin(ADOPTION)
    evidence = plan["evidence"]
    assert evidence["job"] == JOB.name and evidence["pair"] == reviewed["pair"] == pin(JOB / "RESULT.json")
    assert evidence["parent_wait"] == reviewed["parent_wait"] == pin(JOB / "WAIT.json")
    assert evidence["same_inode_release"] == reviewed["release"] == pin(JOB / "SAME_INODE_RELEASE.json")
    assert evidence["daily"] == reviewed["candidates"]["daily"]
    assert evidence["month"] == reviewed["candidates"]["monthly"]
    assert evidence["projected_counts"] == {
        "MONTH61_formal_axis_current": [659, 18990459],
        "OTHER39_daily6_formal_axis_current": [901, 53766108],
    }
    assert len(plan["books"]) == 3 and plan["books"] == evidence["formal_three_books_before"]


def post(reviewed):
    command = [sys.executable, "-B", str(ADOPTION)]
    plan = checked_json([*command, "plan", "--job", JOB.name], 300)
    verify_plan(plan, reviewed)
    grant = ADOPTION.parent / "MODERATOR_ACTUAL_PAIR_GRANT.json"
    if grant.exists():
        assert read(grant) == plan, "EXISTING_GRANT_MISMATCH"
        grant_ref = pin(grant)
    else:
        grant_ref = publish(grant, plan)
    receipt = checked_json([*command, "post-for-coordinator", "--job", JOB.name,
                           "--grant", str(grant), "--grant-sha256", grant_ref["sha256"]], 300)
    assert receipt["status"] == PASS and receipt["formal_post"] == pin(FORMAL) and receipt["repeat_added"] == 0
    settled = read(FORMAL)
    assert settled["status"] == PASS and settled["counts"] == plan["evidence"]["projected_counts"]
    assert settled["pair"] == reviewed["pair"] and settled["same_inode_release"] == reviewed["release"]
    assert [event["slots"] for event in settled["events"]] == [[scope] for scope in reversed(SCOPES)]
    return receipt


def follow(parent):
    assert os.environ.get("CODEX_THREAD_ID") == ISSUER
    with (HERE / "moderator_pair_admission.lock").open("a") as marker:
        try:
            fcntl.flock(marker.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("WAVE31_ADMISSION_ALREADY_WAITING", flush=True)
            return 75
        print(f"WAITING_FOR_WAVE31_PHYSICAL_REVIEW pid={os.getpid()} predecessor={parent}", flush=True)
        print(post(wait_for_review(parent)), flush=True)
    return 0


if __name__ == "__main__":
    assert __debug__ and len(sys.argv) == 2
    raise SystemExit(follow(int(sys.argv[1])))

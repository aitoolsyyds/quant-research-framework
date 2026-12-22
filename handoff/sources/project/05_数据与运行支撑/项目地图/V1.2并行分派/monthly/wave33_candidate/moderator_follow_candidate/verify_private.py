"""Check the follower, its real private wait, and all three small book readbacks."""

from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import follow as f


def absent(action, why, kind):
    try:
        action()
    except kind as error:
        assert why in str(error), error
        return str(error)
    raise AssertionError(why)


def readiness(base):
    state = base / "state"
    with patch.dict(f.os.environ, {"CODEX_THREAD_ID": f.ISSUER}), \
         patch.object(f, "FORMAL_PAIR", base / "never-posted.json"), \
         patch.object(f, "verify_custody", side_effect=f.Pending("MISSING_PRIVATE_WAVE24")), \
         patch.object(f, "start_dispatch", side_effect=AssertionError("unsafe start")) as start:
        missing = absent(lambda: f.follow(base / "not-created-job", state, 0, 1), "MISSING_PRIVATE_WAVE24", f.Pending)
        assert not start.called and not (state / "DISPATCH_INTENT.json").exists()
    with patch.dict(f.os.environ, {"CODEX_THREAD_ID": "another"}):
        rejected = absent(lambda: f.follow(base / "not-created-job", state, 0, 1), "ORIGINAL_COORDINATOR", ValueError)
    return {"missing_predecessor": missing, "wrong_chat_refused": rejected, "dispatch_attempts": 0}


def formal_result(base):
    base.mkdir()
    job = base / f.DEFAULT_JOB
    job.mkdir()
    state = base / "state"
    state.mkdir()
    approved = base / "grant.json"
    outfile = base / "receipt.json"
    progress, ledger, index = [base / n for n in ("阶段进度百分比_当前.json", "验收记录.jsonl", "自动财报162阶段验收索引_v1.json")]
    progress.write_text("{}\n")
    ledger.write_text('{"fixture":"older official event"}\n')
    index.write_text("{}\n")
    books = {path.name: f.pin(path) for path in (progress, ledger, index)}
    day = f.publish(base / "day.json", {"fixture": "day"})
    material = {"fixture": "month"}
    month = f.publish(base / "month.json", material)
    review = {"pair": {"test": 1}, "parent_wait": {"test": 2}, "release": {"test": 3},
              "candidates": {"daily": day, "monthly": month}}
    events = [{"slots": [f.MONTH], "evidence": material, "effects": False},
              {"slots": [f.DAY], "evidence": day, "effects": False}]
    record = {"status": f.PASS, "repeat_added": 0, "counts": f.COUNTS, "pair": review["pair"],
              "parent_actual_wait": review["parent_wait"], "same_inode_release": review["release"],
              "daily_candidate": day, "month_candidate": month, "events": events, "formal_write": True}
    with ledger.open("a") as stream:
        for row in events:
            stream.write(json.dumps(row) + "\n")
    progress.write_text(json.dumps({k: {"accepted_bucket_years": v[0], "accepted_keys": v[1]} for k, v in f.COUNTS.items()}))
    receipt = f.publish(outfile, record)
    plan = {"books": books}
    f.publish(state / "FORMAL_PLAN.json", plan)
    f.publish(state / "REVIEW_READY.json", review)
    f.publish(state / "STAGED.json", {"fiscal_final": {"fixture": "fiscal124"}})
    grant = f.publish(approved, plan)
    response = {"status": f.PASS, "formal_post": receipt, "repeat_added": 0}
    output, errors = state / "post.stdout", state / "post.stderr"
    argv = f.command(f.ADOPT, "post-for-coordinator", "--job", job.name, "--grant", grant["path"], "--grant-sha256", grant["sha256"])
    with patch.object(f, "FORMAL_PAIR", outfile), patch.object(f, "GRANT", approved):
        report = f.read_formal(job, review, plan, exact_totals=True)
        intent = f.publish(state / "POST_INTENT.json", {"argv": argv, "grant": grant, "at": f.now().isoformat()})
        fixture_program = f"print({json.dumps(response)!r})"
        with output.open("w") as out, errors.open("w") as err:
            with subprocess.Popen([sys.executable, "-I", "-B", "-c", fixture_program], stdout=out, stderr=err) as proc:
                launch = f.publish(state / "POST_LAUNCH.json", {"intent": intent, "pid": proc.pid, "at": f.now().isoformat()})
                code = proc.wait(timeout=10)
        row = {"source": "ACTUAL_PARENT_WAIT", "pid": proc.pid, "native_exit": code, "launch": launch,
               "stdout": f.pin(output), "stderr": f.pin(errors), "at": f.now().isoformat()}
        post = state / "POST_WAIT.json"
        post.write_text(json.dumps(row | {"native_exit": 2}))
        failed = absent(lambda: f.final_proof(job, state, report), "WAVE33_EXACT_FORMAL_CHILD_WAIT_REQUIRED", ValueError)
        assert not (state / "FINAL_READBACK.json").exists()
        post.write_text(json.dumps(row))
        final = f.final_proof(job, state, report)
        assert final["post_wait"] == f.pin(post) and final["formal_events"] == events
        assert final["formal_books"] == {path.name: f.pin(path) for path in (progress, ledger, index)}
        assert f.final_proof(job, state, report) == final
        post.write_text(json.dumps(row | {"native_exit": False}))
        absent(lambda: f.final_proof(job, state, report), "WAVE33_EXACT_FORMAL_CHILD_WAIT_REQUIRED", ValueError)
    return {"private_original_wait_exit": code, "all_three_books_read_back": True, "earlier_event_prefix_preserved": True,
            "failed_or_boolean_post_rejected": failed, "final_replay_unchanged": True}


if __name__ == "__main__":
    with TemporaryDirectory(prefix="wave33-follower-private-", dir=f.HERE) as temporary:
        base = Path(temporary)
        result = {"status": "PASS_PRIVATE_WAVE33_FOLLOWER", "predecessor": readiness(base), "post": formal_result(base / "post"),
                  "at": datetime.now(timezone.utc).isoformat(), "production_started": False,
                  "production_lock_opened": False, "formal_write": False}
    print(json.dumps(result, ensure_ascii=False))

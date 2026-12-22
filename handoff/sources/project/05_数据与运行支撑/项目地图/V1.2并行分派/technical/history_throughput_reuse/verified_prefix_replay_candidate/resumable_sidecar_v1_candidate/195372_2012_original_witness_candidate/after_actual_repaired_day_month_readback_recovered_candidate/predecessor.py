"""Allow only the actual already-committed day/month formal readback recovery."""
from hashlib import sha256
import json
from pathlib import Path
from types import ModuleType

HERE = Path(__file__).resolve().parent
PREVIOUS = HERE.parent / "after_actual_repaired_day_month_run002_candidate"
SOURCE = PREVIOUS / "predecessor.py"
SOURCE_SHA = "ad5ede734ccc6af227196d17ff33ea5b34f6e55b87d2ef74dcf4aec7ddbcf3f0"
OUTER_FAILURE_SHA = "ed9504836070f069ec84ffc9cc77784709cae2c87fa89044fd0a0be536d64556"
OUTER_WAIT_SHA = "b93e45f559f35c79be92c38c8d7b8af9ac85bfb9af418bee111887faa50c450b"
READBACK = HERE.parent / "day_month_post001_readback_only_candidate/ACTUAL_READBACK_PRIVATE_002.json"
READBACK_SHA = "522a1f2c53ed1ff5cd2d9e6cbd0b3b82a1c74f44cc9cdaaeec2b28da5120b700"

raw = SOURCE.read_bytes()
if SOURCE.resolve() != SOURCE or sha256(raw).hexdigest() != SOURCE_SHA:
    raise ValueError("EXACT_RUN002_DAY_PREDECESSOR_SOURCE_DRIFT")
prior = ModuleType("_195372_reconstructed_day_post001_readback_only")
prior.__file__ = str(SOURCE)
exec(compile(raw, str(SOURCE), "exec"), vars(prior))

PROJECT, LANES, LOCK = prior.PROJECT, prior.LANES, prior.LOCK
Pending, need, pin, read, exact, timestamp = prior.Pending, prior.need, prior.pin, prior.read, prior.exact, prior.timestamp
inode, order, zero, stream_refs, preview_idle = prior.inode, prior.order, prior.zero, prior.stream_refs, prior.preview_idle
OUTER, FINAL, ADOPT = prior.OUTER, prior.FINAL, prior.ADOPT


def read_only_recovery():
    failure_path = OUTER / "FAILURE.json"
    projection_path = OUTER / "RESULT.json"
    original_wait_path = OUTER / "08-post-once.WAIT.json"
    if not projection_path.is_file() or not FINAL.is_file():
        raise Pending("WAIT_DAY02_MONTH33_COMMITTED_POST001_READBACK_PROJECTION")
    failure = pin(failure_path)
    waited = pin(original_wait_path)
    outer = read(projection_path)
    wait_body = exact(waited, original_wait_path)
    receipt = exact(outer["recovered_final_readback"], READBACK)
    canonical = pin(FINAL)
    final = exact(canonical, FINAL)
    post = exact(final["post_wait"], ADOPT / "post-001/POST_WAIT.json")
    before = read(failure_path)
    need(failure["sha256"] == OUTER_FAILURE_SHA and waited["sha256"] == OUTER_WAIT_SHA
         and outer["preserved_outer_failure"] == failure and outer["formal"] == canonical
         and outer["failure_resolved_as"] == "ACTUAL_FORMAL_POST_ALREADY_PASSED_READBACK_ONLY"
         and before["status"] == "PRESERVE_REPAIRED_NATIVE_PAIR_ATTEMPT" and before["reason"] == "Repaired bundle child failed: 08-post-once"
         and wait_body["exit"] == 2
         and json.loads(wait_body["stdout"])["reason"] == "RUNTIME_MODULE_ALREADY_LOADED contracts,month61_w14_native_standalone_lease_v1,pipeline,processes,state",
         "EXACT_DAY002_OUTER_READBACK_FAILURE_AND_PROJECTION_REQUIRED")
    need(outer["recovered_final_readback"]["sha256"] == READBACK_SHA
         and receipt["status"] == "ORIGINAL_COMMITTED_POST001_READBACK_NO_WRITE_PASSED" and receipt["formal_result"] == final
         and receipt["formal_written"] is receipt["production_lock_opened"] is receipt["native_relaunched"] is False
         and post["source"] == "ACTUAL_PARENT_WAIT" and zero(post["native_exit"]) and not (ADOPT / "post-002").exists(),
         "EXACT_ALREADY_COMMITTED_POST001_NO_REPOST_REQUIRED")
    order(post["at"], wait_body["at"], before["at"], outer["at"])
    return {"recovery_readback": outer["recovered_final_readback"], "preserved_outer_failure": failure,
            "preserved_outer_post_readback_wait": waited, "existing_actual_post001": final["post_wait"]}


def predecessor():
    if not (OUTER / "FAILURE.json").is_file():
        return prior.predecessor()
    recover = read_only_recovery()
    proof = prior.v3.predecessor()
    day = prior.formal_day_custody(proof)
    need(day["actual_formal_parent"] == recover["existing_actual_post001"], "REPAIRED_DAY_ACTUAL_FORMAL_PARENT_DRIFT")
    return proof | {"repaired_day_controller_adoption": day | recover,
                    "minimum_new_slot_start": max(proof["minimum_new_slot_start"], day["minimum_new_slot_start"], key=timestamp)}

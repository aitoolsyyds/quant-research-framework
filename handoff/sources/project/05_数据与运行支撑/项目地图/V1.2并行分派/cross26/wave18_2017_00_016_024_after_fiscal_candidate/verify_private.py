"""Re-run real private supervision and refuse earlier-scope or concurrent claims."""
from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path
import sys
from tempfile import mkdtemp
from types import ModuleType
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import managed as M

N = M.P
OLD = M._ORIGINAL.with_name("verify_private.py")
OLD_SHA = "fe98fe939be6c037cd20158f824b7c4c195e990151d29f1b73cf4ae34eefeed1"


def private_helpers():
    raw = OLD.read_bytes()
    assert sha256(raw).hexdigest() == OLD_SHA
    raw = raw.decode().replace("[0, 8]", "[16, 24]").replace("16484", "16224")
    raw = raw.replace('sample_keys"]) == 46', 'sample_keys"]) == 15')
    raw = raw.replace(
        '    q = A.save(bad / "QUEUE.json", queue | {"jobs": [original_job, *queue["jobs"][1:]]})',
        '    prefix_home = bad / "private-completed-prefix"\n'
        '    prefix_home.mkdir()\n'
        '    A.save(prefix_home / "COMPLETED.json", {"validated_group": {"fixture": "000_008"}})\n'
        '    prefix = queue["jobs"][0] | {"directory": str(prefix_home)}\n'
        '    q = A.save(bad / "QUEUE.json", queue | {"jobs": [prefix, original_job]})')
    raw = raw.replace('make_validation=must_never_make_b)', 'make_validation=must_never_make_b, '
                      'validated_job=lambda q, job, proof: E.need(job["id"] == "000_008" '
                      'and proof == {"fixture": "000_008"}, "PREFIX_MUST_BE_REVALIDATED_FIRST"))')
    scope = ModuleType("_cross26_original_private_supervision")
    scope.__file__ = str(OLD)
    exec(compile(raw, str(OLD), "exec"), vars(scope))
    return scope


def gate_tests(old, live, root):
    ready = deepcopy(live)
    owner = root / "private-output"
    private_lock = {"path": str(root / "private-fixture"), "device": 881, "inode": 229}
    ready["status"] = M.READY
    ready["production_inode_metadata"] = private_lock
    ready["native_template"]["future_owner"] = str(owner)
    ready["wave27_priority_predecessors"] = {"status": N.PREDECESSOR_READY,
        "refs": {"fixture_only": True}, "actual_formal_wait": {"fixture_only": True},
        "original_AB": {"fixture_only": True}, "released_at": "2026-12-08T21:40:00+00:00",
        "formal_at": "2026-12-08T21:40:01+00:00", "observed_open_pids": []}
    held = deepcopy(ready)
    held["status"] = held["wave27_priority_predecessors"]["status"] = "WAIT_OTHER_PRODUCTION_INODE_OPENERS"
    held["wave27_priority_predecessors"]["observed_open_pids"] = [M.os.getpid()]
    foreign = deepcopy(held)
    foreign["wave27_priority_predecessors"]["observed_open_pids"] = [M.os.getpid(), M.os.getpid() + 1]
    wrong_scope = deepcopy(ready)
    wrong_scope["exact_segment"]["keys"] = 16484
    old_plan = deepcopy(ready)
    old_plan["original_queue"]["sha256"] = "0" * 64
    pending = deepcopy(ready)
    pending["status"] = pending["wave27_priority_predecessors"]["status"] = N.PREDECESSOR_PENDING
    with patch.multiple(N, FUTURE_OWNER=owner, ACTIVE_JOURNAL=root / "absent-journal"),          patch.object(M.M, "lock_identity", return_value=private_lock):
        before, after = M.stage_fields(ready), M.stage_fields(held, held=True)
        assert before == after and before["segment"] == "016_024"
        assert before["predecessors"]["formal_at"] == "2026-12-08T21:40:01+00:00"
        receipts = [
            old.refuses(lambda: M.stage_fields(foreign, held=True), "EXCLUSIVE_SELF_DESCRIPTOR"),
            old.refuses(lambda: M.stage_fields(pending), "WAIT_FOR_REAL_WAVE27_FORMAL_AND_RELEASE"),
            old.refuses(lambda: M.stage_fields(wrong_scope), "SEGMENT_AND_NEW_OUTPUT_OWNER"),
            old.refuses(lambda: M.stage_fields(old_plan), "SEGMENT_AND_NEW_OUTPUT_OWNER"),
        ]
    with patch.object(M, "ATTEMPT", root / "actual-original-sequence-a-failure"):
        kept = M.C.pin(M.ATTEMPT / "native" / M.TASK / "compute.exit.json")
        receipts.append(old.refuses(lambda: M.dispatch({}, {}), "PRESERVE_EXISTING_2017_ATTEMPT"))
        assert M.C.pin(Path(kept["path"])) == kept
    with patch.dict(M.os.environ, {"CODEX_THREAD_ID": "unrelated-private-chat"}):
        receipts.append(old.refuses(lambda: M.auth("0" * 64), "COORDINATOR_ORIGINAL_CHAT_REQUIRED"))
    return {"private_slot_stable_when_only_original_holder": True, "refusal_cases": receipts,
            "actual_failed_attempt_preserved_byte_for_byte": True}


def main():
    live = json.loads((HERE / "ACTUAL_PREFLIGHT.json").read_bytes())
    old = private_helpers()
    root = Path(mkdtemp(dir=HERE, prefix="private-016-024-")).resolve()
    old.fence(root)
    evidence = old.fixture(root, M.original_reader())
    gates = gate_tests(old, live, root)
    return {"status": "WAVE18_PRIVATE_REAL_ORIGINAL_AB_FAILURE_RECOVERY_VERIFIED", "scope": M.SCOPE,
            "segment": M.SEGMENT, "actual_metadata_status": live["status"], "evidence": evidence,
            "gate_rehearsal": gates, "issued": False, "production_started": False,
            "production_lock_opened": False, "formal_credit": 0}


if __name__ == "__main__":
    assert sys.flags.isolated and sys.flags.dont_write_bytecode
    print(json.dumps(main(), ensure_ascii=False, indent=2))

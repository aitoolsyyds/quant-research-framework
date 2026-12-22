"""Check the new proof gate using private copies of already-observed metadata."""
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
from tempfile import mkdtemp
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
spec = spec_from_file_location("_private_recovered_post001_gate", HERE / "controller.py")
c = module_from_spec(spec)
spec.loader.exec_module(c)
p = c.P
tmp = Path(mkdtemp(prefix="proof-fixture-", dir=HERE))
outer = tmp / "outer"
adopt = tmp / "adopt"
post = adopt / "post-001" / "POST_WAIT.json"
final = adopt / "FINAL_READBACK.json"
readback = tmp / "readback.json"
completed = {}


def save(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data))
    return p.pin(path)


def refuses(label, expected, runnable):
    try:
        runnable()
    except ValueError as e:
        assert str(e).startswith(expected), (label, expected, str(e))
        completed[label] = str(e)
    else:
        raise AssertionError(label)


assert c.ENTRY == HERE / "controller.py" and c.ATTEMPT == HERE.parent / "attempt-001"
assert Path(c.F.__file__) == HERE.parent / "future.py"
failure_body = p.read(p.OUTER / "FAILURE.json")
failure = save(outer / "FAILURE.json", failure_body)
waited = save(outer / "08-post-once.WAIT.json", p.read(p.OUTER / "08-post-once.WAIT.json"))
succeeded = p.read(p.FINAL)
succeeded["post_wait"] = save(post, p.read(p.ADOPT / "post-001/POST_WAIT.json"))
final_ref = save(final, succeeded)
source = p.read(p.READBACK)
source["formal_result"] = succeeded
old_readback = save(readback, source)
projection = p.read(p.OUTER / "RESULT.json") | {
    "formal":final_ref,"recovered_final_readback":old_readback,"preserved_outer_failure":failure}
projection_file = outer / "RESULT.json"
with patch.multiple(p, OUTER=outer, FINAL=final, ADOPT=adopt, READBACK=readback,
                      OUTER_FAILURE_SHA=failure["sha256"], OUTER_WAIT_SHA=waited["sha256"], READBACK_SHA=old_readback["sha256"]):
    refuses("missing_projection", "WAIT_DAY02_MONTH33_COMMITTED_POST001_READBACK_PROJECTION", p.read_only_recovery)
    save(projection_file, projection)
    assert p.read_only_recovery() == p.read_only_recovery()
    completed["exact_scope_previous_failure_passes_with_actual_success_projection"] = True
    save(projection_file, projection | {"failure_resolved_as":"RETRIED_POST"})
    refuses("wrong_resolution", "EXACT_DAY002_OUTER_READBACK_FAILURE_AND_PROJECTION_REQUIRED", p.read_only_recovery)
    save(projection_file, projection | {"recovered_final_readback":save(tmp / "copied_readback.json", source)})
    refuses("alternate_recovery_path", "EXACT_PREDECESSOR_PIN_CHANGED", p.read_only_recovery)
    save(projection_file, projection)
    (adopt / "post-002").mkdir()
    refuses("a_second_post_attempt_is_rejected", "EXACT_ALREADY_COMMITTED_POST001_NO_REPOST_REQUIRED", p.read_only_recovery)
    (adopt / "post-002").rename(adopt / "private_post002_refusal_proved")
    with patch.object(p, "READBACK_SHA", "0"*64):
        refuses("wrong_recovery_sha", "EXACT_ALREADY_COMMITTED_POST001_NO_REPOST_REQUIRED", p.read_only_recovery)

print(json.dumps({"status":"PASS_PRIVATE_ALREADY_COMMITTED_DAY_MONTH_POST001_GATE","checks":completed,"formal_credit":0},indent=2))

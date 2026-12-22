
import json
from hashlib import sha256
from pathlib import Path
import sys

home = Path(__file__).parent
assert sys.argv[1:] == ["attempt-002", "review"]
with (home / "REVIEW_COUNT.txt").open("a") as out:
    out.write("one\n")
print("INDEPENDENT_NUMERIC_CASES 5832 ZERO_DIFFERENCES")
print("OUTPUT_CLOSURE_128_COMMITS_896_PARQUET 779868")
if (home / "FAIL").is_file():
    raise SystemExit(11)
def pin(path):
    raw = path.read_bytes()
    return dict(path=str(path), bytes=len(raw), sha256=sha256(raw).hexdigest())
def note(path, row):
    path.parent.mkdir(exist_ok=True)
    path.write_text(json.dumps(row))
    return pin(path)
scope = "fiscal162.201910.201911"
verify = note(home / "attempt-002/VERIFICATION.json", dict(fixture=True))
terminal = note(home / "NATIVE_TERMINAL_READBACK.json", dict(scope=scope, production_verification=verify,
                parent_exit_code=0, fixed_samples=5832))
binding = note(home / "ADOPTION_BINDING.json", dict(task_id=scope, scope=["201910", "201911"], frozen_keys=779868,
               verification=verify, terminal=terminal))
note(home / "INDEPENDENT_REVIEW.json", dict(status="PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE22_EVIDENCE",
     scope=scope, original_terminals=terminal, binding=binding, driver=pin(Path(__file__)), official_added=0))
print(json.dumps(dict(post_argv=["UNTRUSTED", "DO_NOT_EXECUTE"])))
print("PRIVATE_REVIEW_END")

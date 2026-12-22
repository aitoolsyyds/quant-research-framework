"""Resume the original formal transaction after an actual first-parent startup failure."""
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import os
from pathlib import Path
import subprocess
import sys
import time


HERE = Path(__file__).resolve().parent
RECOVERY = HERE / "actual_release_argument_recovery"
OLD = HERE / "controller_fiscal_to_cross_attempt_001"
OUT = RECOVERY / "formal_parent_resume"
source = HERE / "controller_fiscal_to_cross.py"
if sha256(source.read_bytes()).hexdigest() != "c73fa530847b6d49c703195371461597eb38a7bfe052d8549d9008a306cfeb6e":
    raise ValueError("original controller source changed")
spec = spec_from_file_location("_original_fiscal_phase_functions_after_parent_repair", source)
original = module_from_spec(spec)
spec.loader.exec_module(original)
need, now, pin, read, seal, invoke = original.require, original.now, original.pin, original.read, original.seal, original.invoke
ADOPT = original.ADOPTION


def await_review():
    invocation_file = ADOPT / "REVIEW_INVOCATION.json"
    wait_file = ADOPT / "REVIEW_PROCESS_WAIT.json"
    invocation = read(invocation_file)
    pid = invocation["issuer_pid"]
    identity = original.watcher_identity(pid)
    until = time.monotonic() + 600
    while not wait_file.is_file():
        need(bool(identity) and original.watcher_identity(pid) == identity and time.monotonic() < until,
             "new actual independent reviewer did not complete")
        time.sleep(4)
    wait = read(wait_file)
    review = pin(ADOPT / "INDEPENDENT_REVIEW.json")
    binding = pin(ADOPT / "ADOPTION_BINDING.json")
    checked = read(ADOPT / "INDEPENDENT_REVIEW.json")
    need(wait["source"] == "ACTUAL_PARENT_WAIT" and wait["native_exit"] == 0
         and wait["invocation"] == pin(invocation_file)
         and checked["status"] == "PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE27_EVIDENCE"
         and checked["scope"] == original.FISCAL_SCOPE and checked["binding"] == binding
         and checked["driver"] == pin(ADOPT / "adopt.py") and checked["official_added"] == 0,
         "new actual review or binding differs")
    return binding["sha256"], review["sha256"]


def main():
    need(os.environ.get("CODEX_THREAD_ID") == original.CONTROLLER, "original coordinator is required")
    adopted = pin(ADOPT / "adopt.py")
    need(adopted["sha256"] == "f72a4c0cbca793f1792188c88f2bf8ccad49410de8bc9a4e6551f7fb60076a8d",
         "fixed adopter digest changed")
    need(not (ADOPT / "post-002").exists() and not (ADOPT / "FORMAL_ACCEPTANCE.json").exists()
         and not (OLD / "RESULT.json").exists(), "unknown existing formal or continuation receipt")
    prior_failure = pin(RECOVERY / "continued_controllers/fiscal_and_cross/01-fiscal-post-once.WAIT.json")
    need(prior_failure["sha256"] == "6dc731076441cfe06b8593679cfa9ebe7a8c45db760f9dc7c18046abaad40698",
         "existing failed parent record differs")
    OUT.mkdir()
    seal(OUT / "START.json", {"at": now().isoformat(), "pid": os.getpid(),
         "adoption": adopted, "actual_first_post_failure": prior_failure})
    try:
        args = await_review()
        posted = invoke(OUT, "01-post-resume", ADOPT / "adopt.py", "attempt-001", "post-resume", *args)
        final = invoke(OUT, "02-formal-final-readback", ADOPT / "adopt.py", "attempt-001", "final-readback")
        form = read(ADOPT / "FORMAL_ACCEPTANCE.json")
        final_path = ADOPT / "FINAL_READBACK.json"
        need(final == posted == read(final_path) and final["status"] == "WAVE27_FISCAL130_READBACK"
             and final["scope"] == original.FISCAL_SCOPE and (form["official_months"], form["official_keys"]) == (130, 50102712)
             and form["repeat_added"] == 0, "resumed actual fiscal publication did not read back")
        fiscal = pin(final_path)
        seal(OUT / "FISCAL_POSTED.json", {"at": now().isoformat(), "result": fiscal})
        original.released(original.CROSS, "RELEASE.json",
            "58220554f8ad61f249a9073e65e04bfbac09f36cb7ef06873c354a5943f58553", "paths")
        cross = original.issue_cross(OUT, final)
        result = {"status":"FISCAL_POSTED_AND_CROSS_SEGMENT_INDEPENDENTLY_READ_BACK",
                  "at":now().isoformat(),"fiscal_formal":fiscal,"cross_terminal":cross,"cross_formal_bucket_credit":0}
        actual = seal(OUT / "RESULT.json", result)
        seal(OLD / "RESULT.json", result | {"actual_recovery_receipt": actual,
             "earlier_failure_preserved": pin(OLD / "FAILURE.json"), "actual_post_resume_source": prior_failure})
    except (ValueError, OSError, TypeError, KeyError, subprocess.SubprocessError) as error:
        seal(OUT / "FAILURE.json", {"status": "PRESERVE_CURRENT_RECOVERY_ATTEMPT",
             "at": now().isoformat(), "reason": str(error)})
        print(str(error), file=sys.stderr)
        return 75
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

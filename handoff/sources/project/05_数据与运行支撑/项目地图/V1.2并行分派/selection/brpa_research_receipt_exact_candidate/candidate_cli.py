"""Replay the proposed module through the original historical feedback CLI in private state."""
from pathlib import Path
import os
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))

from prepare import BINDING, CANDIDATE, HERE, ROOT, SOURCE, SOURCE_SHA, check, digest, read


def proposed_module():
    from domains.historical_performance import research_registration

    binding = read(BINDING)
    check(binding["original_module"]["sha256"] == digest(SOURCE) == SOURCE_SHA
          and binding["formal_authorization_created"] is False, "PRIVATE_BASELINE_MISMATCH")
    for key in ("case", "candidate_module", "original_01_and_02_machine_evidence"):
        ref = binding[key]
        path = (ROOT / ref["path"]).resolve()
        check(path.is_relative_to(ROOT) and digest(path) == ref["sha256"], "PINNED_PRIVATE_REPLAY_CHANGED")
    check(ROOT / binding["candidate_module"]["path"] == CANDIDATE, "PRIVATE_CANDIDATE_PATH_MISMATCH")
    namespace = vars(research_registration).copy()
    exec(compile(CANDIDATE.read_bytes(), str(CANDIDATE), "exec"), namespace)
    return research_registration, namespace


def main():
    check(len(sys.argv) >= 5 and sys.argv[1] == "--state-dir"
          and sys.argv[3] in ("receive-research", "read-research")
          and sys.argv.count("--state-dir") == 1, "PRIVATE_RECEIPT_COMMAND_REQUIRED")
    state = Path(sys.argv[2])
    check(state.is_absolute() and state.is_dir() and state.resolve() == state and state.name == "state"
          and state.parent.parent == HERE and state.parent.name.startswith("run-"), "PRIVATE_RECEIPT_STATE_REQUIRED")

    def private_only(event, args):
        if event.startswith("socket."):
            raise PermissionError("EXTERNAL_ACCESS_FORBIDDEN")
        if event == "open":
            file, _, flags = args
            write = flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND)
            if write and (not isinstance(file, (str, bytes)) or
                          not Path(os.fsdecode(file)).resolve().is_relative_to(state)):
                raise PermissionError("PRIVATE_RECEIPT_STATE_REQUIRED")
        if event == "sqlite3.connect":
            address = str(args[0])
            expected = state / "feedback_receipts.sqlite3"
            if address not in (str(expected), expected.as_uri() + "?mode=ro"):
                raise PermissionError("PRIVATE_RECEIPT_SQLITE_REQUIRED")

    from domains.historical_performance import feedback

    sys.addaudithook(private_only)
    original, proposed = proposed_module()
    vars(original).update(proposed)
    feedback.main()


if __name__ == "__main__":
    main()

"""Read the genuine Wave31 publisher and reject malformed receipt variants in memory."""
from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path
import sys
from types import FunctionType

sys.path.insert(0, str(Path(__file__).resolve().parent))
import gate as G


PAST = G.CROSS.parent / "fiscal/wave31_next_frozen_readonly_candidate/adoption_candidate"
PAST_FINAL_SHA = "614d17b0d5c22c807d7fc431d16529f207d038251f1644808df57ed81a6a6157"


def replace(document, field, value):
    document[field] = value
    return document


def misplaced(document):
    document["launch"]["path"] = document["launch"]["path"].replace("post-001", "post-002")
    return document


def old_native_schema(document):
    document["native_exit"] = document.pop("exit")
    return document


def reject(action, exact_error):
    try:
        action()
    except (ValueError, OSError) as issue:
        G.need(exact_error in str(issue), "UNEXPECTED_NEGATIVE_EVIDENCE:" + str(issue))
        return str(issue)
    raise ValueError("EXPECTED_FORMAL_POST_REFUSAL_WAS_ACCEPTED:" + exact_error)


def mutate_receipt(name, mutation):
    def read(ref, path):
        actual = G.at_path(ref, path)
        return mutation(deepcopy(actual)) if path.name == name else actual
    return read


def read_unchanged_adoption_fields(final, board_ref, acceptance, release):
    original = G.at_path(final["native_readback"], board_ref / "NATIVE_TERMINAL_READBACK.json")
    wait = G.at_path(final["native_wait"], board_ref / "WAIT.json")
    G.O.parent(wait)
    terminal = G.at_path(acceptance["actual_native_terminal"], PAST / "NATIVE_TERMINAL_READBACK.json")
    review = G.at_path(final["independent_review"], PAST / "INDEPENDENT_REVIEW.json")
    binding = G.at_path(final["adoption_binding"], PAST / "ADOPTION_BINDING.json")
    event = final["formal_event"]
    G.need(original["release"] == terminal["release"] == final["same_inode_release"]
           and original["parent_actual_wait"] == release["native_parent_wait"] == final["native_wait"]
           and terminal["original_launch"] == wait["launch"]
           and terminal["production_verification"] == original["production_verification"] == binding["verification"]
           and terminal["native"] == original["native"] and set(original["native"]) == {"compute", "check"}
           and set(original["wave_pids_absent_from_same_inode"]) ==
           {wait["pid"], *(child["pid"] for child in original["native"].values())}
           and all(G.zero(child["exit_code"]) for child in original["native"].values())
           and binding["terminal"] == review["original_terminals"] == acceptance["actual_native_terminal"]
           and review["binding"] == final["adoption_binding"] and acceptance["original_journal_review"] == final["independent_review"]
           and acceptance["scope"] == acceptance["task"] == event["task_id"] == final["scope"]
           and acceptance["added"] == [final["scope"]] and G.zero(acceptance["repeat_added"])
           and acceptance["status"] == "PASS_FISCAL_202105_202106_OFFICIAL"
           and event["event"] == "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1" and event["periods"] == binding["scope"]
           and (event["added_keys"], event["prespecified_numeric_cases"]) ==
           (original["keys"], original["fixed_samples"]) == (acceptance["keys_this_pair"], acceptance["samples_this_pair"])
           and acceptance["formal_index"] == final["formal_books"][G.C.INDEX],
           "PAST_REAL_FISCAL_TERMINAL_OR_FORMAL_FIELD_DRIFT")
    event_ref = final["formal_books"][G.C.EVENTS]
    with Path(event_ref["path"]).open("rb") as stream:
        historical = stream.read(event_ref["bytes"])
    G.need(len(historical) == event_ref["bytes"] and sha256(historical).hexdigest() == event_ref["sha256"]
           and json.loads(historical.splitlines()[-1]) == event, "PAST_REAL_HISTORICAL_EVENT_PREFIX_DRIFT")
    return {"native_wait_exit_field": "native_exit", "native_ab_exit_field": "exit_code",
            "release_field": "native_parent_wait", "accepted_formal_ref": final["formal_receipt"],
            "matching_native_release_and_adoption_verification_refs": True,
            "matching_fiscal_event_prefix_verified": True}


def main():
    G.need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "EXACT_ISOLATED_FORMAL_POST_CHECK_REQUIRED")
    sys.addaudithook(G.fence)
    final_ref = G.sealed(PAST / "FINAL_READBACK.json", PAST_FINAL_SHA)
    final = G.exact(final_ref)
    acceptance = G.at_path(final["formal_receipt"], PAST / "FORMAL_ACCEPTANCE.json")
    release = G.exact(final["same_inode_release"])
    arguments = (PAST / "adopt.py", "attempt-003", release["closed_at"], acceptance["at"])
    post = G.formal_post_custody(final, *arguments)
    result = read_unchanged_adoption_fields(final, Path(final["native_readback"]["path"]).parent, acceptance, release)
    negatives = {}
    variants = (
        ("native_exit_used_on_formal_post", "POST_WAIT.json", old_native_schema, "EXIT_SCHEMA_OR_PROCESS_IDENTITY_MISMATCH"),
        ("boolean_post_exit", "POST_WAIT.json", lambda r: replace(r, "exit", False), "EXIT_SCHEMA_OR_PROCESS_IDENTITY_MISMATCH"),
        ("nonzero_post_exit", "POST_WAIT.json", lambda r: replace(r, "exit", 1), "POST_NOT_SUCCESSFUL"),
        ("substituted_launch_path", "POST_WAIT.json", misplaced, "UNEXPECTED_ACTUAL_RECEIPT_OWNER"),
        ("changed_wait_pid", "POST_WAIT.json", lambda r: replace(r, "pid", r["pid"] + 1), "EXIT_SCHEMA_OR_PROCESS_IDENTITY_MISMATCH"),
        ("wrong_launch_identity", "POST_LAUNCH.json",
         lambda r: replace(r, "identity", [r["pid"] + 1, r["identity"][1]]), "EXIT_SCHEMA_OR_PROCESS_IDENTITY_MISMATCH"),
        ("fake_wait_origin", "POST_WAIT.json", lambda r: replace(r, "source", "SYNTHETIC"), "SOURCE_OR_EXACT_INTENT_MISMATCH"),
        ("changed_stderr_digest", "POST_WAIT.json",
         lambda r: replace(r, "stderr", r["stderr"] | {"sha256": "0" * 64}), "EXACT_STDOUT_STDERR_MISMATCH"),
        ("foreign_stdout_path", "POST_WAIT.json",
         lambda r: replace(r, "stdout", r["stdout"] | {"path": r["stderr"]["path"]}), "EXACT_STDOUT_STDERR_MISMATCH"),
        ("altered_intent_argv", "POST_INTENT.json", lambda r: replace(r, "argv", r["argv"][:-1]), "SOURCE_OR_EXACT_INTENT_MISMATCH"),
        ("rewound_intent_time", "POST_INTENT.json", lambda r: replace(r, "at", "2000-01-01T00:00:00+00:00"), "ACTUAL_TIME_ORDER_DRIFT"),
    )
    for label, name, mutation, marker in variants:
        local = FunctionType(G.formal_post_attempt.__code__, vars(G) | {"at_path": mutate_receipt(name, mutation)})
        reader = FunctionType(G.formal_post_custody.__code__, vars(G) | {"formal_post_attempt": local})
        negatives[label] = reject(lambda: reader(final, *arguments), marker)
    negatives["wrong_expected_publisher"] = reject(
        lambda: G.formal_post_custody(final, arguments[0].with_name("other.py"), *arguments[1:]),
        "SOURCE_OR_EXACT_INTENT_MISMATCH")
    bad_owner = deepcopy(final)
    bad_owner["post_wait"]["path"] = str(PAST / "post-003/POST_WAIT.json")
    negatives["unregistered_post_folder"] = reject(
        lambda: G.formal_post_custody(bad_owner, *arguments), "OUTSIDE_EXACT_ADOPTION_ATTEMPT")
    bad_formal = deepcopy(final)
    bad_formal["formal_receipt"]["sha256"] = "0" * 64
    negatives["stdout_returns_different_formal_receipt"] = reject(
        lambda: G.formal_post_custody(bad_formal, *arguments), "DID_NOT_RETURN_EXACT_ACCEPTANCE_RECEIPT")
    old_exit_failure = reject(lambda: G.O.parent(post | {"native_exit": 1}), "NONZERO_OR_NONACTUAL_PARENT_WAIT")
    schema = {"formal_exit_field": "exit", "prior_real_post_pid": post["pid"], "prior_real_status": post["exit"],
              "prior_final": final_ref, "prior_post": final["post_wait"], "receipt_contract": result,
              "native_parent_nonzero_still_refused": old_exit_failure, "refused_variants": negatives}
    return {"status": "REAL_WAVE31_FORMAL_POST_SCHEMA_REPLAY_PASS", "wave32_archived_final_exists": G.FISCAL_FINAL.is_file(),
            "wave32_final_constructed": False, "production_effects": False, "checks": schema}


if __name__ == "__main__":
    print(json.dumps(main(), ensure_ascii=False, indent=2))

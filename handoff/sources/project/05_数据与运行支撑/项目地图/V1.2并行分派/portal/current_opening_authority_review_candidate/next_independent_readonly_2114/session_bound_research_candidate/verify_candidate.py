"""Read actual session boundaries and exercise crossed receipt boundaries privately."""
from argparse import ArgumentParser
from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import session_bound_research as candidate


IDS = ("SHARADAR:198508", "SHARADAR:199233")
OPEN = "2026-12-09"
REGISTERED = "2026-12-08T22:46:43.344531Z"
BEFORE_REGISTRATION = "2026-12-08T22:46:43.344530Z"
PATH = Path(candidate.__file__).resolve()


def check(condition, reason):
    if not condition:
        raise AssertionError(reason)


def cli(opening, cutoff, code, verdict, *extra, flags=IDS):
    argv = [sys.executable, "-I", "-B", str(PATH), "--opening-date", opening, "--as-of", cutoff]
    for security in flags:
        argv.extend(("--security-id", security))
    argv.extend(extra)
    invocation = subprocess.run(argv, capture_output=True, text=True, timeout=30, check=False)
    value = json.loads(invocation.stdout)
    check(invocation.returncode == code and not invocation.stderr and
          verdict in (value["status"], value.get("reason")), f"{argv}: {value} {invocation.stderr}")
    return {"argv": argv, "exit": invocation.returncode, "result": value}


def state():
    paths = [candidate.STATE / "quote_batches.sqlite3",
             candidate.PORTAL / "local/policies.sqlite3",
             candidate.PORTAL / "local/opportunities.sqlite3"]
    check(all(path.is_file() for path in paths), "CANONICAL_STATE_MISSING")
    return {str(path): sha256(path.read_bytes()).hexdigest() for path in paths}


def injected_rejection(values, batch, expected):
    with patch.object(candidate.close_batches, "valuation_marks", return_value=values),          patch.object(candidate.close_batches, "read", return_value=batch):
        try:
            candidate.prepare(OPEN, REGISTERED, [IDS[0]])
        except ValueError as error:
            check(str(error) == expected, "NEGATIVE_CONTROL_REJECTED_FOR_DIFFERENT_REASON")
            return {"status": "rejected", "reason": str(error), "scope": "private_in_memory_control"}
    raise AssertionError("NEGATIVE_CONTROL_WAS_ACCEPTED")


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--observed-as-of", required=True)
    args = parser.parse_args()
    before = state()
    cases = {
        "actual_prior_close": cli(OPEN, REGISTERED, 0, "unsigned_valuation_review_ready"),
        "actual_one_microsecond_before_registration": cli(OPEN, BEFORE_REGISTRATION, 75, "awaiting_visible_licensed_05_batch"),
        "actual_live_next_open_pending": cli("2026-12-10", args.observed_as_of, 75, "awaiting_prior_session_close"),
        "future_cutoff": cli("2026-12-10", "2099-12-09T21:00:00Z", 2, "CLOSE_BATCH_QUERY_FUTURE"),
        "wrong_expected_prior": cli("2026-12-10", args.observed_as_of, 2, "01_REVIEW_WRONG_EXPECTED_PRIOR_SESSION",
                                    "--expected-prior-session", "2026-12-08"),
        "wrong_opening_day": cli("2026-12-12", args.observed_as_of, 2, "01_REVIEW_NOT_A_BOUND_XNAS_SESSION"),
        "opening_instant_cutoff": cli("2026-12-08", "2026-12-08T14:30:00Z", 2, "01_REVIEW_CUTOFF_AT_OR_AFTER_OPEN"),
        "ticker_alias_is_not_permanent_identity": cli(OPEN, REGISTERED, 2, "01_REVIEW_UNKNOWN_OR_DUPLICATE_STABLE_SECURITY_ID",
                                                   flags=("MSFT",)),
    }
    # The calendar opening-clock negative is historical by this verifier's actual wall clock.
    ready = cases["actual_prior_close"]["result"]
    next_open = cases["actual_live_next_open_pending"]["result"]
    check(ready["required_close_session"] == "2026-12-08" and ready["execution_eligible"] is False
          and ready["order_authorization"] is False
          and {security: row["close_usd"] for security, row in ready["marks"].items()} ==
          {IDS[0]: "476.88", IDS[1]: "126.31"}, "ACTUAL_CLOSE_DID_NOT_MATCH_ORIGINAL")
    check(next_open["required_close_session"] == "2026-12-09" and next_open["marks"] == {},
          "PREVIOUS_SESSION_VALUE_CROSSED_TO_NEXT_PROPOSED_OPEN")
    check(cases["actual_one_microsecond_before_registration"]["result"]["marks"] == {}, "UNREGISTERED_MARK_LEAKED")

    close05 = candidate.close_batches
    actual = close05.valuation_marks(candidate.STATE, day="2026-12-08", as_of=REGISTERED)
    batch = close05.read(candidate.STATE, REGISTERED, False, batch=actual["provenance"][IDS[0]]["batch_id"])
    values, revised = deepcopy(actual), deepcopy(batch)
    later = "2026-12-08T22:46:43.344532Z"
    values["provenance"][IDS[0]]["registered_at"] = later
    values["provenance"][IDS[0]]["revision"] = 2
    revised["registered_at"] = later
    cases["late_revision_guard"] = injected_rejection(values, revised, "01_REVIEW_05_WRONG_SESSION_LICENSE_OR_KNOWLEDGE_CLOCK")
    wrong = deepcopy(actual)
    wrong["provenance"][IDS[0]]["session_date"] = "2026-12-07"
    cases["wrong_source_session_guard"] = injected_rejection(wrong, batch, "01_REVIEW_05_WRONG_SESSION_LICENSE_OR_KNOWLEDGE_CLOCK")
    changed = deepcopy(actual)
    changed["marks"][IDS[0]] = "0.01"
    cases["mark_digest_guard"] = injected_rejection(changed, batch, "01_REVIEW_05_MARK_SHA_MISMATCH")
    no_license = deepcopy(batch)
    no_license["proof"]["license_sha256"] = "0" * 64
    cases["license_digest_guard"] = injected_rejection(actual, no_license, "01_REVIEW_05_WRONG_SESSION_LICENSE_OR_KNOWLEDGE_CLOCK")
    changed_receipt = deepcopy(batch)
    changed_receipt["proof"]["response_sha256"] = "0" * 64
    cases["catalog_digest_guard"] = injected_rejection(actual, changed_receipt, "01_REVIEW_05_BATCH_CATALOG_SHA_MISMATCH")
    after = state()
    check(before == after, "CANONICAL_DATABASE_BYTES_CHANGED_DURING_PROBE")
    print(json.dumps({"status": "CANDIDATE_VERIFIED", "observed_as_of": args.observed_as_of,
                      "canonical_sha256_before_and_after": before, "cases": cases}, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()

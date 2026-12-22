"""Replay the original and proposed 02 historical judgment clocks in isolation."""
from datetime import datetime, timezone
from hashlib import file_digest
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch


HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
LANES = HERE.parents[1]
SOURCE = HERE.parent / "judgment_target.py"
ORIGINAL_CLI = HERE.parent / "selection.py"
BASELINE_FIXTURE = HERE.parent / "wave19/verify_wave19.py"
ENGINE = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
MANAGED = ENGINE / "domains/user_config/managed_open_target.py"
MANAGED_FIXTURE = LANES / "portal/managed_open_target_publisher_candidate/verify_canonical_publisher.py"
PATCH = HERE / "clock_precision.patch"
CUT = "2023-08-22T13:29:29.500000000Z"
EARLY = "2023-08-22T13:29:29.499999999Z"
LATE = "2023-08-22T13:29:29.500000001Z"
MICRO = "2023-08-22T13:29:29.500000+00:00"


def check(condition, message):
    if not condition:
        raise AssertionError(message)


def digest(path):
    with path.open("rb") as handle:
        return file_digest(handle, "sha256").hexdigest()


def load(path):
    return json.loads(path.read_bytes())


def dump(path, doc):
    path.write_text(json.dumps(doc, ensure_ascii=False, indent=2) + "\n")


def imported(name, path):
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def attempt(call):
    try:
        return "ACCEPTED", call()
    except ValueError as exc:
        return str(exc), None


def native_cli(cli, card):
    result = subprocess.run([sys.executable, "-B", str(cli), "--judgment-card", str(card),
                             "--admission-id", "clock-compat-test-unregistered"],
                            capture_output=True, text=True, cwd=PROJECT, check=False, timeout=35)
    check(not result.stderr, result.stderr)
    return {"exit_code": result.returncode, **json.loads(result.stdout)}


def raw_cases(gate, patched):
    raw = load(LANES / "research/wave13/preopen.json")
    cross = load(LANES / "research/wave12/opening_capture.json")["zm_opening_cross"]
    preopen = raw["observations"]["research_cutoff"]["order_observation"]
    archived = load(LANES / "research/wave13/zip_preopen.json")["captured_at"]
    ask = preopen["best_among_tracked_only"]["sell"]["added"]["vendor_receive_at"]
    removal = raw["research_sell_updates_before_loo"][0]["vendor_receive_at"]
    cross_receive = cross["vendor_receive_utc"]
    parsed = {}
    for value in (ask, removal, cross_receive, CUT, MICRO, EARLY, LATE):
        before, old = attempt(lambda: gate.clock(value))
        after, exact = attempt(lambda: patched.clock(value))
        check(after == "ACCEPTED" and (before == "ACCEPTED" if value == MICRO else before == "UTC_CLOCK_REQUIRED"),
              (value, before, after))
        parsed[value] = {"native_before": before, "candidate_after": after, "iso_output": exact.isoformat()}
        check(patched.clock(exact.isoformat()) == exact, ("round trip", value))
        if old is not None:
            check(old.isoformat() == exact.isoformat(), "legacy microsecond representation drift")
    check(patched.clock(ask) < patched.clock(CUT) == patched.clock(MICRO) < patched.clock(removal)
          < patched.clock(cross_receive), "real venue receive order")
    check(patched.clock(EARLY) < patched.clock(CUT) < patched.clock(LATE), "1 ns order")
    invalid = {}
    for value in (None, "2023-08-22T13:29:29.500000000", "2023-08-22 13:29:29.5Z",
                  "2023-08-22T14:29:29.5+01:00", "2023-08-22T09:29:29.5-04:00",
                  "2023-08-22T13:29:29.5-00:00", "2023-08-22T13:29:29.5+0000",
                  "2023-08-22T13:29:29.5000000001Z", "2023-08-22T13:29:29.Z",
                  "2023-08-22T13:29:29z", "2023-08-22T13:29:29Z\n", "2023-02-29T13:29:29.000000000Z",
                  "2023-08-22T13:29:60.000000000Z"):
        reason, _ = attempt(lambda: patched.clock(value))
        check(reason in ("UTC_CLOCK_REQUIRED", "UTC_CLOCK_INVALID"), (value, reason))
        invalid[repr(value)] = reason
    quote_controls = {}
    for name, received, after_expected in (
        ("1ns_before", EARLY, "ACCEPTED"), ("exact_cutoff", MICRO, "ACCEPTED"),
        ("1ns_after", LATE, "QUOTE_NOT_KNOWN_BY_DECISION"), ("actual_late_archive", archived, "QUOTE_NOT_KNOWN_BY_DECISION"),
        ("actual_missing_project_receive", None, "UTC_CLOCK_REQUIRED"),
    ):
        row = {"observed_at": ask, "available_at": ask, "project_received_at": received}
        before, _ = attempt(lambda: gate.observed_by(row, gate.clock(MICRO), "QUOTE_NOT_KNOWN_BY_DECISION"))
        after, _ = attempt(lambda: patched.observed_by(row, patched.clock(MICRO), "QUOTE_NOT_KNOWN_BY_DECISION"))
        check(before == "UTC_CLOCK_REQUIRED" and after == after_expected, (name, before, after))
        quote_controls[name] = {"before": before, "after": after, "input_project_receive": received,
                                "test_only_receipt_for_boundary": name in {"1ns_before", "exact_cutoff", "1ns_after"}}
    return {"timing": parsed, "clock_format_refusals": invalid, "market_row_receipt_gate": quote_controls}


def legacy_case(module, fixture, root, *, tamper=None):
    card, quote, admission, target, intake = fixture.fixture()
    if tamper:
        tamper(card, quote, admission, target, intake)
    quote_path, approval_path = root / "quote.json", root / "approval.json"
    dump(quote_path, quote)
    quote_ref = {"path": quote_path.name, "sha256": digest(quote_path)}
    card["quote_sha256"] = quote_ref["sha256"]
    card["card_id"] = module.object_hash(card)
    admission.update(card_id=card["card_id"], quote_ref=quote_ref, root_target_id=module.object_hash(target))
    admission["limit"]["card_id"] = card["card_id"]
    journal = admission["card_journal"]
    journal.setdefault("complete_through", card["decision_at"])
    event = {"version": 1, "card_id": card["card_id"], "state": "candidate", "supersedes_card_id": None,
             "effective_at": fixture.INITIAL, "available_at": fixture.INITIAL, "project_received_at": fixture.INITIAL}
    for event_extra in journal.get("events", []):
        event_extra["supersedes_card_id"] = card["card_id"]
    journal["events"] = [event, *journal.get("events", [])]
    dump(approval_path, admission)
    aid = admission["admission_id"]
    module.HISTORICAL_ADMISSIONS[aid] = {"path": approval_path.name, "sha256": digest(approval_path)}
    try:
        return attempt(lambda: module.build_candidate(card, aid, root, lambda: [
            (intake, {"status": "TARGET", "target": target, "target_id": module.object_hash(target)})
        ]))
    finally:
        module.HISTORICAL_ADMISSIONS.clear()


def fixture_boundaries(baseline, patched, fixture, root):
    root.mkdir()
    before, before_target = legacy_case(baseline, fixture, root)
    after, after_target = legacy_case(patched, fixture, root)
    check(before == after == "ACCEPTED" and json.dumps(before_target) == json.dumps(after_target),
          "old target bytes or target ID drift")
    results = {"existing_microsecond_target_id": before_target["target_id"]}
    early, cutoff, late = "2026-01-05T21:00:00.999999999Z", fixture.DECISION, "2026-01-05T21:00:01.000000001Z"
    expiry_near = "2026-01-06T14:30:00.000000001Z"

    def withdrawal(received, journal):
        journal.update(events=[{"version": 2, "card_id": "d" * 64, "state": "withdrawn",
                                "effective_at": fixture.INITIAL, "available_at": fixture.INITIAL,
                                "project_received_at": received}])

    def exact_decision_variants(card, quote, admission, target, intake):
        card.update(decision_at=late)
        quote.update(project_received_at=late)
        target.update(decision_at=late)
        intake.update(decision_at=late.replace("Z", "+00:00"))
        admission["funds_and_positions"].update(snapshot_as_of=late, project_received_at=late)

    for name, mutate, expected in (
        ("quote_1ns_before", lambda c, q, a, t, i: q.update(project_received_at=early), "ACCEPTED"),
        ("quote_1ns_after", lambda c, q, a, t, i: q.update(project_received_at=late), "QUOTE_NOT_KNOWN_BY_DECISION"),
        ("quote_expires_at_cutoff", lambda c, q, a, t, i: q.update(valid_until=cutoff), "STALE_QUOTE_REFERENCE"),
        ("quote_expires_1ns_after", lambda c, q, a, t, i: q.update(valid_until=late), "ACCEPTED"),
        ("journal_1ns_short", lambda c, q, a, t, i: a["card_journal"].update(complete_through=early), "CARD_JOURNAL_SCOPE_OR_COVERAGE"),
        ("withdrawal_1ns_before", lambda c, q, a, t, i: withdrawal(early, a["card_journal"]), "CARD_NOT_CURRENT_AT_DECISION"),
        ("withdrawal_at_cutoff", lambda c, q, a, t, i: withdrawal(cutoff, a["card_journal"]), "CARD_NOT_CURRENT_AT_DECISION"),
        ("withdrawal_1ns_after", lambda c, q, a, t, i: withdrawal(late, a["card_journal"]), "ACCEPTED"),
        ("card_ingested_1ns_late", lambda c, q, a, t, i: c.update(project_received_at=late), "CARD_RECEIVED_AFTER_DECISION"),
        ("funds_as_of_1ns_late", lambda c, q, a, t, i: a["funds_and_positions"].update(snapshot_as_of=late), "HISTORICAL_ACCOUNT_SNAPSHOT_UNPROVED"),
        ("score_clock_1ns_late", lambda c, q, a, t, i: i.update(decision_at=late), "ORIGINAL_TARGET_SCORE_OR_CLOCK_MISMATCH"),
        ("opening_clock_1ns_late", lambda c, q, a, t, i: i.update(earliest_execution_at=expiry_near), "ORIGINAL_TARGET_SESSION_MISMATCH"),
        ("both_exact_nanosecond_decisions", exact_decision_variants, "ACCEPTED"),
        ("analysis_expiry_1ns_after_open", lambda c, q, a, t, i: c.update(valid_until=expiry_near), "ACCEPTED"),
    ):
        actual, target = legacy_case(patched, fixture, root, tamper=mutate)
        check(actual == expected, (name, actual, expected))
        results[name] = actual
        if target:
            check(target["target"]["order_authorization"] is False
                  and target["target"]["execution_eligibility"] is False, "fixture gained authorization")
            if name == "analysis_expiry_1ns_after_open":
                check(target["target"]["expires_at"] == "2026-01-06T14:30:00.000000001+00:00", target)
                results["serialized_analysis_expiry"] = target["target"]["expires_at"]
            if name == "both_exact_nanosecond_decisions":
                check(target["target"]["decision_at"] == late.replace("Z", "+00:00"), target)
                results["serialized_analysis_decision"] = target["target"]["decision_at"]
    return results


def managed_publication(private, managed_path, patched_path, fixture):
    setup = imported("canonical_current_target_fixture", MANAGED_FIXTURE)
    candidate = imported("domains.user_config._private_current_target", managed_path)
    canonical = setup.adapter
    setup.HERE = HERE
    results = {}
    for label, adapter, card_source in (
        ("original", canonical, SOURCE), ("candidate", candidate, patched_path),
    ):
        scope = private / f"managed-{label}"
        scope.mkdir()
        setup.adapter = adapter
        with patch.object(adapter, "CONTROL_DIR", HERE), patch.object(adapter, "CARD_CHAIN_SOURCE", card_source):
            try:
                verdict = setup.verify(scope)
                card, _, admission, _, _ = fixture.fixture()
                card["card_id"] = "a" * 64
                journal = admission["card_journal"] | {
                    "complete_through": fixture.DECISION,
                    "events": [{"version": 1, "state": "candidate", "supersedes_card_id": None,
                                "card_id": card["card_id"], "effective_at": fixture.INITIAL,
                                "available_at": fixture.INITIAL, "project_received_at": fixture.INITIAL}],
                }
                decision = datetime.fromisoformat(fixture.DECISION)
                active_until = adapter.card_chain()(journal, card, decision)
                check(type(active_until) is datetime and active_until == datetime.fromisoformat(fixture.END)
                      and datetime.fromisoformat(fixture.OPEN) < min(active_until, datetime.fromisoformat(fixture.END)),
                      "managed datetime expiry comparison changed")
                nano_journal = {**journal, "complete_through": "2026-01-05T21:00:01.000000001Z"}
                precision, _ = attempt(lambda: adapter.card_chain()(nano_journal, card, decision))
                check(precision == "UTC_CLOCK_REQUIRED", "managed precision contract unexpectedly changed")
            finally:
                adapter.card_chain.cache_clear()
        results[label] = {
            "status": verdict["status"], "signed_target_id": verdict["private_signed_target_id"],
            "native_03_receipt_id": verdict["private_native_03_target_receipt"]["receipt_id"],
            "legal_empty": verdict["legal_empty"]["reason"], "refusals": verdict["verified_rejections"],
            "canonical_current_approval": verdict["actual_authority_readback"]["canonical_current_run_probe"],
            "managed_datetime_active_until": active_until.isoformat(), "managed_unsupported_nanoseconds": precision,
            "orders": verdict["orders"], "production_writes": verdict["production_writes"],
        }
    check(all(results["original"][key] == results["candidate"][key] for key in results["original"]
              if key not in {"signed_target_id", "native_03_receipt_id"}), "managed publisher regression")
    return results


def main():
    checksums = {path: digest(path) for path in (SOURCE, MANAGED)}
    baseline = imported("judgment_target", SOURCE)
    fixture = imported("wave19_existing_fixtures", BASELINE_FIXTURE)
    with TemporaryDirectory(prefix="verify-", dir=HERE) as temporary:
        private = Path(temporary)
        patched_path, managed_path = (private / path.relative_to(PROJECT) for path in checksums)
        for original, copy in zip(checksums, (patched_path, managed_path), strict=True):
            copy.parent.mkdir(parents=True)
            shutil.copyfile(original, copy)
        for check_flag in (["--check"], []):
            subprocess.run(["git", "apply", *check_flag, str(PATCH)], cwd=private, check=True)
        patched = imported("private_precision_judgment_target", patched_path)
        private_cli = patched_path.with_name(ORIGINAL_CLI.name)
        shutil.copyfile(ORIGINAL_CLI, private_cli)
        timing = raw_cases(baseline, patched)
        cards = {
            "Zoom": HERE.parent / "wave25/original_card_wrappers/zoom.json",
            "AMTX": LANES / "research/wave27/amtx_final_membership_registration.json",
        }
        real = {symbol: [native_cli(cli, card) for cli in (ORIGINAL_CLI, private_cli)]
                for symbol, card in cards.items()}
        check(all(original == candidate == {"exit_code": 2, "status": "REJECTED", "reason": "ANNOTATION_OR_UNQUALIFIED_CARD"}
                  for original, candidate in real.values()), real)
        qualified_card = private / "qualified_format_only_control.json"
        body = fixture.fixture()[0]
        dump(qualified_card, {"card": {**body, "card_id": baseline.object_hash(body)}})
        no_admission = [native_cli(cli, qualified_card) for cli in (ORIGINAL_CLI, private_cli)]
        check(all(result["reason"] == "NO_REGISTERED_HISTORICAL_ADMISSION" and result["exit_code"] == 2
                  for result in no_admission), no_admission)
        historical_tests = {}
        for name, module in (("original", baseline), ("candidate", patched)):
            fixture.gate = module
            case_root = private / name
            case_root.mkdir()
            historical_tests[name] = fixture.fixture_checks(case_root)
        check(historical_tests["original"] == historical_tests["candidate"], "old boundary fixture results changed")
        new = fixture_boundaries(baseline, patched, fixture, private / "precision-fixture")
        current = managed_publication(private, managed_path, patched_path, fixture)
        patched_sha = digest(patched_path)
        managed_sha = digest(managed_path)
    check(checksums == {path: digest(path) for path in checksums}
          and not baseline.HISTORICAL_ADMISSIONS and not patched.HISTORICAL_ADMISSIONS,
          "canonical source or native admission map changed")
    out = {
        "status": "PASS_PRIVATE_02_NANOSECOND_PRECISION_PATCH", "verified_at": datetime.now(timezone.utc).isoformat(),
        "source_sha256": checksums[SOURCE], "candidate_sha256": patched_sha, "patch_sha256": digest(PATCH),
        "managed_source_sha256": checksums[MANAGED], "managed_candidate_sha256": managed_sha,
        "actual_02_readonly_cli_before_after": real, "no_registered_admission_before_after": no_admission,
        "raw_and_cutoff_verification": timing, "existing_wave19_cases": historical_tests["candidate"],
        "additional_private_full_gate_cases": new,
        "managed_current_publisher_original_candidate": current,
        "real_targets_added": 0, "orders_added": 0, "canonical_files_changed": 0,
    }
    dump(HERE / "RESULT.json", out)
    print(out["status"], out["verified_at"], len(historical_tests["candidate"]), "legacy fixture cases", len(new) - 3, "new full-gate cases")


if __name__ == "__main__":
    main()

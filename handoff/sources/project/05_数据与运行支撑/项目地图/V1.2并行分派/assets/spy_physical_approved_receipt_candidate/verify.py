"""Run the isolated candidate and the original Wave7 regression against its patched copy."""
from argparse import ArgumentParser
from concurrent.futures import ThreadPoolExecutor
from hashlib import file_digest
import importlib.util
import json
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory

from receipt_candidate import CATALOG_SHA, HERE, ReceiptBook, digest, now

ROOT = HERE.parents[4]
LANES = HERE.parents[1].relative_to(ROOT)
PINS = {
    LANES / "assets/wave13/verify_spy_physical.py": "85e62c7dac58d3c03ed42ed6ec01721faec11d71de31cc74257c23b17d282725",
    LANES / "execution/p1_send_guard.py": "728bbec7f237f8b7a500d014e55443a58bd7b255d20a34ccad46d079d697100f",
    LANES / "execution/p1_open_evidence.json": "213df33c75c9ab442886c47e63cfe97bfcfca2dd8a9a0a99a461622f86bb3aab",
    LANES / "execution/wave7/physical_expiry.py": "272c980bb7702b7e0f6180f2a3de1b6d5a05a6041f30a2b733735bb383fd7232",
    LANES / "execution/wave7/verify_physical.py": "17318c21a9c119857ed7c3961c2f9807981330b0ae58f533e8707b6e6d3488ff",
    LANES / "execution/wave7/synthetic_evidence.json": "662134a5f8576f9eeaa0ac8c72f56d3ac05f223dde0cb44f9a3d16a72adec0d4",
    LANES / "assets/wave14/moderator_canonical_1539/actual_04_report.json":
        "7cc965e2cdb037ee31659f085f0eb91c4915e21b677d737f74e095e96c0232aa",
    LANES / "portal/performance.py": "aeff7e7c279c1f82dfcc9b066190f91abb9fff9791cb59e5e92c0a0ce2c97e90",
}
FIXTURES = json.loads((HERE / "fixture_payloads.json").read_bytes())
EXPIRY = "2024-12-20"
VALUE = "2024-12-23"
AFTER_VALUE = "2024-12-24"
EXERCISE_CASE = "fixture-exercise"
CONTRARY_CASE = "fixture-contrary"


def check(condition, label):
    if not condition:
        raise ValueError(label)


def source(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def raw(record):
    return json.dumps(record, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()


class Clock:
    def __init__(self):
        self.at = EXPIRY + "T20:50:00Z"

    def __call__(self):
        return self.at

    def move(self, at):
        self.at = at


def candidate_checks(private, engine, performance):
    path = private / "physical.sqlite3"
    clock = Clock()
    book = ReceiptBook(path, engine, performance, clock)
    observed = []

    def expect(name, condition):
        check(condition, name)
        observed.append({"check": name, "status": "PASS"})

    def rejects(name, reason, act):
        before = source(path) if path.exists() else None
        try:
            act()
        except ValueError as error:
            check(str(error) == reason, (name, reason, str(error)))
        else:
            raise ValueError((name, "unexpectedly accepted"))
        check((source(path) if path.exists() else None) == before, (name, "rejection changed bytes"))
        observed.append({"check": name, "status": "REJECTED", "reason": reason})

    def intake(name):
        return book.intake(raw(FIXTURES[name]))

    def post(case, receipt, request, cut=None):
        return book.post(case, receipt, request, cut or clock())

    for case in (EXERCISE_CASE, CONTRARY_CASE):
        position = intake(case + "-position")
        expect(case + "_intake_clock_is_receiver", position["received_at"] == clock())
        intake(case + "-open-mark")
    rejects("early_expiry_bind", "PHYSICAL_EXPIRY_NOT_REACHED", lambda: book.initialize(EXERCISE_CASE))
    rejects("2023_legacy_case_never_authorized", "ACCOUNT_CASE_NOT_APPROVED",
            lambda: book.initialize("historical-reference"))
    rejects("unreviewed_raw_hash", "RECEIPT_NOT_IN_APPROVED_CATALOG",
            lambda: book.intake(raw({**FIXTURES["exercise"], "source_id": "replaced"})))
    rejects("duplicate_json_field", "DUPLICATE_RECEIPT_FIELD", lambda: book.intake(b'{"scope":1,"scope":2}'))
    rejects("source_available_after_actual_intake", "RECEIPT_NOT_YET_SOURCE_AVAILABLE", lambda: intake("exercise"))
    clock.move(EXPIRY + "T21:00:00Z")
    first = book.initialize(EXERCISE_CASE)
    book.initialize(CONTRARY_CASE)
    expect("initial_position_unresolved", first["state"]["unresolved_contracts"] == 1
           and first["state"]["nav_cents"] is None)
    rejects("manual_claim_before_real_intake", "ORIGINAL_PROJECT_INTAKE_MISSING",
            lambda: post(EXERCISE_CASE, "exercise", "early-exercise"))
    rejects("late_exercise_not_visible_on_expiry", "PHYSICAL_EXPIRY_UNRESOLVED_AS_OF",
            lambda: book.report(EXERCISE_CASE, clock()))

    clock.move(VALUE + "T14:30:00Z")
    for key in ("wrong-account", "wrong-series", "wrong-side"):
        rejects(key, "RECEIPT_ACCOUNT_SERIES_POSITION_MISMATCH", lambda: intake(key))
    for key in ("rule", "clearing-member-only"):
        rejects(key, "CUSTOMER_ACCOUNT_PRIMARY_RECEIPT_REQUIRED", lambda: intake(key))
    actual = intake("exercise")
    rejects("late_exercise_cutoff", "RECEIPT_AFTER_CUTOFF",
            lambda: post(EXERCISE_CASE, "exercise", "exercise-too-early", EXPIRY + "T21:05:00Z"))
    rejects("same_receipt_new_source_alias", "DUPLICATE_SOURCE_RECEIPT", lambda: intake("alias-source"))
    rejects("receipt_for_wrong_initialized_account", "ORIGINAL_PROJECT_INTAKE_MISSING",
            lambda: post(CONTRARY_CASE, "exercise", "exercise-wrong-case"))
    clock.move(VALUE + "T14:30:05Z")
    dup = intake("exercise")
    expect("duplicate_intake_returns_original_timestamp", dup == {**actual, "status": "REPLAYED"})
    exercised = post(EXERCISE_CASE, "exercise", "exercise-post")
    expect("exercise_has_no_cash_or_share_delta", exercised["event"]["detail"]["cash_delta_cents"] == 0
           and exercised["event"]["detail"]["share_delta"] == 0)
    rejects("old_cut_cannot_read_later_post_on_retry", "PRIOR_POST_AFTER_CUTOFF",
            lambda: post(EXERCISE_CASE, "exercise", "exercise-post", VALUE + "T14:30:01Z"))
    rejects("future_report_cut", "FUTURE_DECISION_CUTOFF",
            lambda: book.report(EXERCISE_CASE, VALUE + "T14:30:06Z"))

    clock.move(VALUE + "T14:36:00Z")
    intake("wrong-funding")
    rejects("funding_wrong_exercise_link", "FUNDING_POSITION_MISMATCH",
            lambda: post(EXERCISE_CASE, "wrong-funding", "wrong-fund-post"))
    intake("funded")

    clock.move(VALUE + "T15:02:00Z")
    invalid_delivery = {
        "no-cash-leg": "INCOMPLETE_OR_EXTRA_RECEIPT_FIELDS", "wrong-direction": "PHYSICAL_DELIVERY_DIRECTION_MISMATCH",
        "partial-size": "PHYSICAL_DELIVERY_TERMS_MISMATCH", "wrong-strike-cash": "PHYSICAL_DELIVERY_TERMS_MISMATCH",
        "unsettled": "BOTH_SETTLED_DELIVERY_LEGS_REQUIRED", "nonzero-fees": "NONZERO_FEE_OUTSIDE_FIXTURE_SCOPE",
    }
    for key, reason in invalid_delivery.items():
        rejects(key, reason, lambda: intake(key))
    intake("delivery")
    rejects("delivery_after_expiry_cut_before_actual_intake", "RECEIPT_AFTER_CUTOFF",
            lambda: post(EXERCISE_CASE, "delivery", "too-early-delivery", VALUE + "T15:01:59Z"))
    rejects("delivery_without_posted_funding", "UNCONFIRMED_EXERCISE_OR_FUNDING",
            lambda: post(EXERCISE_CASE, "delivery", "cash-unreserved"))
    funded = post(EXERCISE_CASE, "funded", "funding-post")["event"]
    expect("funds_reserved_no_external_cash_flow", funded["state"]["reserved_cash_cents"] == 4_400_000
           and funded["state"]["cash_cents"] == 5_000_000)
    rejects("request_key_conflict_with_changed_receipt", "EVENT_KEY_PAYLOAD_CONFLICT",
            lambda: post(EXERCISE_CASE, "delivery", "funding-post"))

    clock.move(VALUE + "T15:03:00Z")
    with ThreadPoolExecutor(max_workers=2) as pool:
        attempts = list(pool.map(lambda _: post(EXERCISE_CASE, "delivery", "delivery-post"), (1, 2)))
    posted = attempts[0]["event"]
    expect("concurrent_retries_post_once_both_legs", sorted(row["status"] for row in attempts) == ["INSERTED", "REPLAYED"]
           and posted == attempts[1]["event"] and posted["detail"]["cash_delta_cents"] == -4_400_000
           and posted["detail"]["share_delta"] == 100)
    expect("new_request_alias_reuses_delivery_event",
           post(EXERCISE_CASE, "delivery", "new-delivery-alias") == {"status": "REPLAYED", "event": posted})
    intake("second-delivery")
    rejects("second_authorized_shape_cannot_double_post", "CASE_ALREADY_TERMINAL",
            lambda: post(EXERCISE_CASE, "second-delivery", "second-delivery-post"))
    rejects("whole_position_received_without_share_mark", "ORIGINAL_PROJECT_INTAKE_MISSING",
            lambda: book.report(EXERCISE_CASE, clock()))
    rejects("report_during_original_pending", "PHYSICAL_EXPIRY_UNRESOLVED_AS_OF",
            lambda: book.report(EXERCISE_CASE, VALUE + "T15:02:59Z"))
    intake("nonexercise")
    no_action = post(CONTRARY_CASE, "nonexercise", "contrary-post")["event"]
    contrary = book.report(CONTRARY_CASE, clock())
    expect("nonexercise_no_shares_no_debit", no_action["state"]["shares"] == 0
           and no_action["state"]["cash_cents"] == 5_100_000 and contrary["closing_nav"] == "51000.00")

    clock.move(AFTER_VALUE + "T15:15:00Z")
    intake(EXERCISE_CASE + "-share-mark")
    rejects("late_share_mark_cannot_backfill_prior_report", "RECEIPT_AFTER_CUTOFF",
            lambda: book.report(EXERCISE_CASE, AFTER_VALUE + "T15:14:59Z"))
    report = book.report(EXERCISE_CASE, clock())
    reopened = ReceiptBook(path, engine, performance, clock)
    expect("native_04_exactly_matches_original_03_private_event", report == reopened.report(EXERCISE_CASE, clock())
           and report["source_ledger_id"] == posted["ledger_id"] and report["event_upper_seq"] == 3
           and report["first_input_complete_at"] == clock()
           and (report["opening_nav"], report["closing_nav"]) == ("50400.00", "50500.00"))
    with reopened.transaction(readonly=True) as db:
        expect("native_03_persistent_events_and_integrity", db.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
               and [row[0] for row in db.execute("SELECT COUNT(*) FROM physical_events GROUP BY case_id ORDER BY case_id")]
               == [2, 4])
    without_clock = ReceiptBook(private / "wall_clock.sqlite3", engine, performance)
    before = now()
    actual_wall = without_clock.intake(raw(FIXTURES[EXERCISE_CASE + "-position"]))["received_at"]
    expect("default_receiver_captures_host_wall_clock", engine.instant(before) <= engine.instant(actual_wall)
           <= engine.instant(now()))
    clock.move("2030-01-01T00:00:00Z")
    rejects("expired_scope_rejects_post", "CASE_AUTHORITY_NOT_EFFECTIVE",
            lambda: post(EXERCISE_CASE, "delivery", "after-expiry"))
    return {"checks": observed, "delivered_03_event": posted, "nonexercise_03_event": no_action,
            "delivered_04_report": report, "nonexercise_04_report": contrary}


def regression(private):
    old = load("sealed_wave13", ROOT / LANES / "assets/wave13/verify_spy_physical.py")
    mirror, before = old.mirror(private)
    wave7 = mirror / old.PHYS
    for name in ("verify_physical.py", "synthetic_evidence.json"):
        shutil.copyfile(ROOT / old.PHYS / name, wave7 / name)
    subprocess.run(["patch", "-p1", "-i", str(HERE / "wave7_lifecycle.patch")],
                   cwd=wave7, check=True, capture_output=True, timeout=15)
    report_dir = wave7 / "regression"
    native = subprocess.run([sys.executable, "-B", str(wave7 / "verify_physical.py"), str(report_dir)],
                            cwd=mirror, check=True, capture_output=True, timeout=90, text=True)
    original = json.loads(native.stdout)
    states = json.loads((report_dir / "final_states.json").read_bytes())
    sealed = json.loads((ROOT / old.PHYS / "moderator_recheck/final_states.json").read_bytes())
    check(states == sealed, "regression did not reproduce exact originals")
    check(all(source(ROOT / rel) == sha for rel, sha in before.items()), "mirror sources changed")
    return original, wave7


def main(mode):
    check(all(source(ROOT / path) == sha for path, sha in PINS.items()), "pinned source changed")
    with TemporaryDirectory(dir=HERE, prefix="private-") as folder:
        private = Path(folder)
        old, wave7 = regression(private)
        engine = load("candidate_physical", wave7 / "physical_expiry.py")
        performance = load("native_performance", ROOT / LANES / "portal/performance.py")
        candidate = candidate_checks(private, engine, performance)
    wave14 = json.loads((ROOT / LANES / "assets/wave14/moderator_canonical_1539/actual_04_report.json").read_bytes())
    check(performance.build_report(wave14["input"]) == wave14["report"], "original Wave14 04 report drift")
    result = {"status": "ISOLATED_CANDIDATE_ONLY_FORMAL_AUTHORITY_AND_REAL_RECEIPTS_MISSING",
              "candidate": candidate, "original_wave7_patched_regression": old,
              "original_wave14_04_rebuilt_nav": wave14["report"]["closing_nav"],
              "original_source_sha256": {str(p): sha for p, sha in PINS.items()},
              "fixture_authority_sha256": CATALOG_SHA, "actual_account_authority": None,
              "original_2023_account_outcome_still_unresolved": True}
    result_file = HERE / "RESULT.json"
    if mode == "stage":
        result_file.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    check(json.loads(result_file.read_bytes()) == result, "sealed candidate result drift")
    print(result["status"], len(candidate["checks"]), old, digest(result_file.read_bytes()))


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("stage", "verify"))
    main(parser.parse_args().mode)

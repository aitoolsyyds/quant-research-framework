"""Re-run canonical annotation intake and 02, and test the candidate's rejection boundaries."""
from copy import deepcopy
from datetime import datetime, timedelta
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory

import pyarrow.parquet as pq

import judgment_target as gate


HERE = Path(__file__).resolve().parent
P = HERE.parents[4]
MAP = HERE.parents[2]
REL = Path("05_数据与运行支撑/项目地图/V1.2并行分派/selection")
S = HERE.parent
PORTAL = P / "05_数据与运行支撑/Investment_OS_2.0"
P1 = P / "因子研究与量化选股/V1.2选股制作/build_p1_target.py"
P1PACK = MAP / "V1.2_P1共用测试包_1.0.0"
SYN = MAP / "V1.2_P2固定样例联验/one_command_run_002"
REAL = (
    ("mara-mom12m-202105", S.parent / "research/wave14/mara_case.json", "Mom12m-202105"),
    ("amtx-russell-reconstitution-short-term-202106", S.parent / "research/wave17/amtx_managed_case.json", "Mom12m-202106"),
)
VERIFIED_QUOTE_REF = S / "wave14/review.json"
COMMANDS = []


def check(valid, reason):
    if not valid:
        raise AssertionError(reason)


def read(path):
    return json.loads(path.read_bytes())


def write(path, body):
    path.write_text(json.dumps(body, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def run(argv, code=0, *, wd=P, env=None):
    args = [str(word) for word in argv]
    process = subprocess.run(args, cwd=wd, env=env, text=True, capture_output=True, check=False)
    COMMANDS.append({"argv": args, "cwd": str(wd), "exit_code": process.returncode,
                     "stdout_sha256": sha256(process.stdout.encode()).hexdigest(), "stderr": process.stderr})
    check(process.returncode == code, (args, process.returncode, process.stdout, process.stderr))
    return process.stdout, process.stderr


def python(program, *args, **options):
    return run([sys.executable, "-B", program, *args], **options)


def replay(mirror, patched):
    root = mirror / REL
    root.mkdir(parents=True)
    (mirror / "因子研究与量化选股").symlink_to(P / "因子研究与量化选股", target_is_directory=True)
    for name in ("selection.py", "policy.json", "target.schema.json", "verify_selection.py"):
        shutil.copyfile(S / name, root / name)
    if patched:
        run(["git", "apply", "--check", HERE / "selection_judgment.patch"], wd=mirror)
        run(["git", "apply", HERE / "selection_judgment.patch"], wd=mirror)
        check(digest(root / "judgment_target.py") == digest(HERE / "judgment_target.py"), "candidate patch code drift")
    python(root / "selection.py", "--output", root / "replay")
    return root


def native_intake(tmp, original):
    state = tmp / "portal_state"
    state.mkdir()
    portal_env = dict(os.environ, PYTHONPATH=str(S.parent / "portal"))

    def feedback(*args, code=0):
        return json.loads(python("-m", "domains.historical_performance.feedback", "--state-dir", state, *args,
                                 wd=PORTAL, env=portal_env, code=code)[0])

    verified = read(VERIFIED_QUOTE_REF)["inputs"]["quotes"]
    check(digest(Path(verified["path"])) == verified["sha256"], "frozen daily research quotes altered")
    findings = []
    for case_id, path, batch_filename in REAL:
        original_case = read(path)
        card, old_target = original_case["card"], original_case["originating_02_research_target"]
        target = read(original / "replay" / f"{batch_filename}.json")
        check(target["target_id"] == old_target["target_id"], "moved 02 root target")
        record = next(row for row in target["target"]["positions"]
                      if row["security_id"] == card["licensed_score_security_id"])
        check(record["rank"] == old_target["rank"] and record["score"] == old_target["score"], "moved score or rank")
        args = ("receive-research", "--case-id", case_id, "--card-id", card["card_id"],
                "--target-id", old_target["target_id"])
        result = feedback(*args)
        check(result == feedback(*args) and result["status"] == "RESEARCH_EVIDENCE_ACCEPTED"
              and result["analysis_eligibility"]["status"] == "NO_ANALYSIS_TARGET"
              and result["historical_project_ingestion_at"] is None and result["analysis_target"] is None
              and result["order_target"] is None, "canonical research scope or duplicate drift")
        receipt = datetime.fromisoformat(result["received_at"])
        old_time = datetime.fromisoformat(card["decision_at"])
        check(old_time < receipt, "artificial backdated canonical intake")
        query = ("read-research", "--receipt-id", result["receipt_id"], "--as-of")
        check(feedback(*query, old_time.isoformat(), code=2)["reason"] == "RESEARCH_RECEIPT_NOT_VISIBLE",
              "research receipt visible at historical decision")
        check(feedback(*query, (receipt - timedelta(microseconds=1)).isoformat(), code=2)["reason"]
              == "RESEARCH_RECEIPT_NOT_VISIBLE" and feedback(*query, receipt.isoformat()) == result,
              "canonical receipt timing/readback")
        day = datetime.fromisoformat(target["target"]["earliest_execution_at"]).date()
        permaticker = int(record["security_id"].removeprefix("SHARADAR:"))
        observation = pq.read_table(verified["path"], columns=["open", "field_issue_mask", "zero_volume"],
                                    filters=[("permaticker", "==", permaticker), ("date", "==", day)]).to_pylist()
        check(len(observation) == 1 and not observation[0]["zero_volume"]
              and observation[0]["field_issue_mask"] == 0, "original fixed-open research observation")
        findings.append({"case_id": case_id, "case_path": str(path), "card": card, "latest_receipt": result,
                         "root_position": record, "research_open_after_decision": observation[0]["open"],
                         "research_open_timestamp": target["target"]["earliest_execution_at"],
                         "research_open_basis": "supplier split-adjusted daily field; no executable receipt"})
    return findings


def no_real_qualification(tmp, original, patched, cases):
    manifest = digest(P1PACK / "manifest.json")
    p1_real = python(P1, "--card", SYN / "01_value.json", "--manifest-sha256", manifest)
    check(json.loads(p1_real[0]) == read(SYN / "02_target.json"), "legacy P1 fixture changed")
    negatives = {}
    for case in cases:
        path = Path(case["case_path"])
        symbol = case["card"]["symbol"]
        _, p1_error = python(P1, "--card", path, "--manifest-sha256", manifest, code=1)
        check("UNSUPPORTED_CARD_SCOPE" in p1_error, "original P1 accepted a real research annotation")
        args = ["--judgment-card", path, "--admission-id", case["case_id"]]
        out, original_error = python(original / "selection.py", *args, code=2)
        check(not out and "required" in original_error, "original 02 target CLI unexpectedly accepts judgment")
        verdict = json.loads(python(patched / "selection.py", *args, code=2)[0])
        check(verdict == {"status": "REJECTED", "reason": "ANNOTATION_OR_UNQUALIFIED_CARD"}, "annotation promoted")
        claimed = dict(case["card"], purpose=gate.QUALIFICATION, decision="candidate", analysis_eligible=True,
                       order_authorization=False, security_id=case["root_position"]["security_id"],
                       security_class="common_stock")
        claimed.pop("card_id")
        claimed["card_id"] = gate.object_hash(claimed)
        rewrapped = tmp / f"{symbol}_relabeled_test_only.json"
        write(rewrapped, {"card": claimed})
        unpinned = json.loads(python(patched / "selection.py", "--judgment-card", rewrapped,
                                            "--admission-id", case["case_id"], code=2)[0])
        check(unpinned == {"status": "REJECTED", "reason": "NO_REGISTERED_HISTORICAL_ADMISSION"},
              "self-resealed annotation could create an admission")
        negatives[symbol] = {"original_p1": "UNSUPPORTED_CARD_SCOPE", "original_real_02_cli": "NO_CARD_ARGUMENT",
                             "candidate_02": verdict["reason"], "relabeled_and_rehashed": unpinned["reason"]}
    return negatives


DECISION = "2026-01-05T21:00:01Z"
INITIAL = "2026-01-05T20:59:50Z"
BEGIN = "2026-01-05T20:59:00Z"
OPEN = "2026-01-06T14:30:00Z"
END = "2026-01-06T21:00:00Z"
AFTER = "2026-01-05T21:00:01.000001Z"


def fixture():
    id_fields = {"security_id": "SHARADAR:987654321", "strategy_id": "isolated-fixture-02", "currency": "USD"}
    identity_keys = dict(id_fields, instrument_id="SIMULATED-COMMON-NEVER-EXCHANGED", listing_mic="XNAS",
                         security_class="common_stock")
    clocks = {"observed_at": INITIAL, "available_at": INITIAL, "project_received_at": INITIAL}
    interval = {"effective_from": BEGIN, "effective_until": END}
    card = dict(identity_keys, publisher="01", purpose=gate.QUALIFICATION,
                decision="candidate", analysis_eligible=True, order_authorization=False, path="value",
                series_id="fixture-card-series", version=1, supersedes_card_id=None, decision_at=DECISION,
                effective_at=INITIAL, project_received_at=INITIAL, valid_until=END, buy_price_cap="10.5",
                quote_id="fixture-reference-quote")
    quote = dict(identity_keys, **clocks, kind="executable_offer", price_basis="unadjusted_per_share",
                 quote_id=card["quote_id"], source_record_id="fixture-quote-source",
                 source_license_scope="existing_local_historical_analysis",
                 ask="10.5", ask_size="100", valid_until="2026-01-05T21:01:00Z")
    common = dict(id_fields, **clocks, **interval)
    bindings = {"synthetic_only": "no market facts asserted"}
    position = {"security_id": card["security_id"], "rank": 2, "score": "0.99", "target_weight": "0.1"}
    root_target = dict(id_fields, publisher="02", scope="historical_research_only", batch_id="fixture-batch",
                       decision_at=DECISION, earliest_execution_at=OPEN, expires_at=END, positions=[position],
                       bindings=bindings)
    intake = {key: root_target[key] for key in ("batch_id", "decision_at", "earliest_execution_at", "bindings")}
    admission = {
        "schema": "V1.2.02.historical_judgment_admission.v1",
        "admission_id": "test-seam-no-persisted-admission",
        "batch_id": root_target["batch_id"],
        "root_target_id": gate.object_hash(root_target),
        "card_journal": {key: card[key] for key in ("series_id", "security_id", "strategy_id", "path")},
        "identity": dict(identity_keys, **clocks, **interval, source_record_id="fixture-identity"),
        "eligibility": dict(common, eligible=True, source_record_id="fixture-eligibility"),
        "approval": dict(common, order_authorization=False, scope=gate.TARGET_SCOPE, account_id="fixture-acct",
                         source_record_id="fixture-analysis-permission"),
        "limit": dict(common, buy_price_cap=card["buy_price_cap"], source_record_id="fixture-limit-permission"),
        "funds_and_positions": dict(id_fields, observed_at=DECISION, available_at=DECISION, project_received_at=DECISION,
                                    account_id="fixture-acct", snapshot_as_of=DECISION, nav="1000", cash="200",
                                    held_shares="3", source_record_id="fixture-balance"),
    }
    return card, quote, admission, root_target, intake


def fixture_checks(tmp):
    fixture_dir = tmp / "synthetic_validation_only"
    fixture_dir.mkdir()
    quote_path = fixture_dir / "quote.json"
    record_path = fixture_dir / "approval.json"
    test_results = {}

    def execute(name, reason, *, card_changes=None, quote_changes=None, tweak=None, corrupt=False):
        card, quote, admission, root, intake = fixture()
        card.update(card_changes or {})
        quote.update(quote_changes or {})
        write(quote_path, quote)
        qref = {"path": str(quote_path.relative_to(tmp)), "sha256": digest(quote_path)}
        card["quote_sha256"] = qref["sha256"]
        card["card_id"] = gate.object_hash(card)
        admission.update(card_id=card["card_id"], quote_ref=qref)
        admission["limit"]["card_id"] = card["card_id"]
        event = {"version": 1, "card_id": card["card_id"], "supersedes_card_id": None,
                 "state": "candidate", "effective_at": INITIAL, "available_at": INITIAL, "project_received_at": INITIAL}
        admission["card_journal"].update(events=[event], complete_through=DECISION)
        batch = [(intake, {"status": "TARGET", "target_id": gate.object_hash(root), "target": root})]
        if tweak:
            tweak(admission, batch)
        write(record_path, admission)
        aid = admission["admission_id"]
        gate.HISTORICAL_ADMISSIONS[aid] = {"path": str(record_path.relative_to(tmp)), "sha256": digest(record_path)}
        if corrupt:
            quote_path.write_bytes(quote_path.read_bytes() + b" ")
        try:
            outcome = gate.build_candidate(card, aid, tmp, lambda: deepcopy(batch))
        except (ValueError, TypeError) as found:
            check(str(found) == reason, (name, str(found), reason))
            test_results[name] = str(found)
        else:
            check(reason is None and outcome["status"] == "ANALYSIS_TARGET"
                  and outcome["target_id"] == gate.object_hash(outcome["target"]), (name, "unexpected result"))
            target = outcome["target"]
            check(target["position"] == root["positions"][0] and target["order_authorization"] is False
                  and target["execution_eligibility"] is False and target["reference_quote_id"] == quote["quote_id"]
                  and target["requires_new_pre_execution_card_and_market_check"] is True,
                  "synthetic test output reweighted or authorized")
            test_results[name] = "PASS_SYNTHETIC_ONLY"

    def add_withdrawal(admission, _, received, effective=INITIAL):
        event = admission["card_journal"]["events"][-1]
        admission["card_journal"]["events"].append(dict(
            event, version=2, card_id="b"*64, state="withdrawn", supersedes_card_id=event["card_id"],
            project_received_at=received, effective_at=effective,
        ))

    execute("exact_limit_and_exact_receipt_boundary", None)
    execute("later_revision_has_no_backdating", None,
            tweak=lambda a, b: add_withdrawal(a, b, AFTER))
    execute("withdrawn_at_decision", "CARD_NOT_CURRENT_AT_DECISION",
            tweak=lambda a, b: add_withdrawal(a, b, DECISION))
    execute("scheduled_withdrawal_known_by_decision", "CARD_OR_PERMISSION_EXPIRES_BEFORE_OPEN",
            tweak=lambda a, b: add_withdrawal(a, b, DECISION, OPEN))
    execute("old_version", "CARD_NOT_CURRENT_AT_DECISION", card_changes={"version": 2})
    execute("version_fork", "BROKEN_CARD_VERSION_CHAIN",
            tweak=lambda a, b: a["card_journal"]["events"][0].update(supersedes_card_id="f"*64))
    execute("incomplete_card_journal", "CARD_JOURNAL_SCOPE_OR_COVERAGE",
            tweak=lambda a, b: a["card_journal"].update(complete_through=INITIAL))
    execute("expiry_equals_open", "CARD_OR_PERMISSION_EXPIRES_BEFORE_OPEN", card_changes={"valid_until": OPEN})
    execute("card_received_one_microsecond_late", "CARD_RECEIVED_AFTER_DECISION",
            card_changes={"project_received_at": AFTER})
    execute("timezone_missing", "UTC_CLOCK_REQUIRED", card_changes={"project_received_at": DECISION[:-1]})
    execute("ticker_only", "PERMANENT_COMMON_SECURITY_REQUIRED", card_changes={"security_id": "MARA"})
    execute("same_ticker_other_permanent_id", "SECURITY_IDENTITY_MISMATCH",
            tweak=lambda a, b: a["identity"].update(security_id="SHARADAR:789"))
    execute("historical_eligibility_missing", "HISTORICAL_ELIGIBILITY_UNPROVED",
            tweak=lambda a, b: a["eligibility"].update(eligible=False))
    execute("permission_not_known_by_decision", "ANALYSIS_PERMISSION_NOT_KNOWN_BY_DECISION",
            tweak=lambda a, b: a["approval"].update(project_received_at=AFTER))
    execute("account_mismatch", "HISTORICAL_ACCOUNT_SNAPSHOT_UNPROVED",
            tweak=lambda a, b: a["funds_and_positions"].update(account_id="another-account"))
    execute("limit_null", "INVALID_BUY_LIMIT", card_changes={"buy_price_cap": None})
    execute("limit_nonfinite", "INVALID_BUY_LIMIT", card_changes={"buy_price_cap": "NaN"})
    execute("limit_different_from_approved", "LIMIT_APPROVAL_MISMATCH", card_changes={"buy_price_cap": "9.00"})
    execute("ask_above_cap", "REFERENCE_ASK_ABOVE_BUY_LIMIT", quote_changes={"ask": "10.500001"})
    execute("wrong_quote_hash", "QUOTE_HASH_BINDING_MISMATCH",
            tweak=lambda a, b: a["quote_ref"].update(sha256="0"*64))
    execute("mutated_quote_bytes", "ARTIFACT_HASH_MISMATCH", corrupt=True)
    execute("source_escapes_project", "ARTIFACT_OUTSIDE_PROJECT",
            tweak=lambda a, b: a["quote_ref"].update(path="/outside/project.json"))
    execute("late_quote", "QUOTE_NOT_KNOWN_BY_DECISION", quote_changes={"project_received_at": AFTER})
    execute("cutoff_quote_already_expired", "STALE_QUOTE_REFERENCE", quote_changes={"valid_until": DECISION})
    execute("close_instead_of_executable_quote", "INELIGIBLE_QUOTE_REFERENCE", quote_changes={"kind": "daily_close"})
    execute("adjusted_quote_instead_of_unadjusted", "INELIGIBLE_QUOTE_REFERENCE", quote_changes={"price_basis": "split_adjusted"})
    execute("scope_without_raw_execution_permission", "INELIGIBLE_QUOTE_REFERENCE",
            quote_changes={"source_license_scope": "daily_research_only"})
    execute("no_canonical_replay", "ORIGINAL_SCORE_REPLAY_NOT_COVERED", tweak=lambda a, b: b.clear())
    execute("different_replay_id", "ORIGINAL_TARGET_SCORE_OR_CLOCK_MISMATCH",
            tweak=lambda a, b: a.update(root_target_id="0"*64))
    execute("replay_clock_conflict", "ORIGINAL_TARGET_SCORE_OR_CLOCK_MISMATCH",
            tweak=lambda a, b: b[0][0].update(decision_at=AFTER))
    execute("replay_open_clock_conflict", "ORIGINAL_TARGET_SESSION_MISMATCH",
            tweak=lambda a, b: b[0][0].update(earliest_execution_at=AFTER))

    def unselected(admission, batch):
        envelope = batch[0][1]
        envelope["target"]["positions"] = []
        admission["root_target_id"] = envelope["target_id"] = gate.object_hash(envelope["target"])

    execute("strict_identity_eligible_but_unselected", "SECURITY_NOT_IN_ORIGINAL_SELECTED_SLOTS", tweak=unselected)
    gate.HISTORICAL_ADMISSIONS.clear()
    return test_results


def main():
    protected = (S / "selection.py", S / "policy.json", S / "target.schema.json", S / "verify_selection.py", P1,
                 PORTAL / "domains/historical_performance/research_registration.py",
                 PORTAL / "domains/historical_performance/feedback.py", VERIFIED_QUOTE_REF,
                 *sorted((S / "candidates").glob("*.json")), *(row[1] for row in REAL))
    before = {str(p): digest(p) for p in protected}
    with TemporaryDirectory(prefix="qa-", dir=HERE) as dir_name:
        tmp = Path(dir_name)
        original, patched = replay(tmp / "original", False), replay(tmp / "candidate", True)
        check(sorted(p.name for p in (patched / "replay").glob("*.json"))
              == sorted(p.name for p in (S / "candidates").glob("*.json")), "missing replay files")
        payload = "import json,sys; from pathlib import Path; from verify_selection import verify_boundaries,verify_candidates; " \
                  "print(json.dumps({'original':verify_candidates(Path(sys.argv[1]),Path(sys.argv[2])), " \
                  "'patched':verify_candidates(Path(sys.argv[1]),Path(sys.argv[3])), 'boundaries':verify_boundaries()}))"
        verification = json.loads(python("-c", payload, S / "candidates", original / "replay", patched / "replay",
                                         wd=patched)[0])
        actual = native_intake(tmp, original)
        blocked = no_real_qualification(tmp, original, patched, actual)
        synthetic = fixture_checks(tmp)
        after = {str(p): digest(p) for p in protected}
        check(before == after, "shared inputs changed")
        verified = {
            "status": "PASS_CANDIDATE_WITH_REAL_QUALIFICATION_PENDING",
            "business_status": "ISSUES",
            "canonical_02_reproduction": verification,
            "canonical_01_annotations": actual,
            "real_target_rejections": blocked,
            "test_only_checks": synthetic,
            "real_qualified_cards": 0,
            "new_real_targets": 0,
            "orders_created": 0,
            "protected_inputs_before_after": before,
            "commands": COMMANDS,
        }
        write(HERE / "verification.json", verified)
    print(json.dumps({"status": verified["status"], "real_root_replay": verification["patched"],
                      "canonical_annotations": len(actual), "real_card_rejected": len(blocked),
                      "isolated_synthetic_checks": len(synthetic), "child_processes": len(COMMANDS),
                      "shared_files_unchanged": len(before)}, ensure_ascii=False))


if __name__ == "__main__":
    main()

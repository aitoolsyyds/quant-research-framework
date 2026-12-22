"""Run the original 02, native 03 entries and the copied P1 regression."""
from contextlib import closing
from difflib import unified_diff
from hashlib import sha256
import json
from pathlib import Path
import shlex
import shutil
import sqlite3
import subprocess
import sys

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[4]
MAP = Path("05_数据与运行支撑/项目地图")
LANE = MAP / "V1.2并行分派"
EXEC = LANE / "execution"
SELECT = LANE / "selection"
NATIVE = Path("03_风控与交易执行/V1.2自有模拟")
P1 = MAP / "V1.2_P1共用测试包_1.0.0"
P2 = MAP / "V1.2_P2固定样例联验"
P2_FIRST = P2 / "one_command_run_002"
ADOPTION = SELECT / "wave19/MODERATOR_CANONICAL_ADOPTION.json"
CLOSED_BOOKS = (
    (EXEC / "wave5/coverage/Mom12m_packet.json", EXEC / "wave5/actual/Mom12m.sqlite3"),
    (EXEC / "wave5/coverage/AssetGrowth_packet.json", EXEC / "wave5/actual/AssetGrowth.sqlite3"),
    (EXEC / "wave11/moderator_recheck/input/03_packet.json", EXEC / "wave11/moderator_recheck/input/03.sqlite3"),
)
REPLACEMENTS = {"continuous_paper.py": EXEC, "paper_ledger.py": NATIVE}
ADDITIONS = {"p1_open_evidence.json": EXEC, "p1_send_guard.py": EXEC}
OPEN = "2026-12-08T14:30:00Z"


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def read(path):
    return json.loads(path.read_bytes())


def dump(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")
    return path


def hash_body(value):
    return sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def patch():
    parts = []
    for filename, base in {**REPLACEMENTS, **ADDITIONS}.items():
        after = (HERE / "candidate" / filename).read_text().splitlines(keepends=True)
        old = HERE / "baseline" / filename
        before = old.read_text().splitlines(keepends=True) if old.exists() else []
        path = base / filename
        parts.extend(unified_diff(before, after, f"a/{path}" if old.exists() else "/dev/null", f"b/{path}"))
    (HERE / "03_guarded_open.patch").write_text("".join(parts))


def rows(db):
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
        observed = {name: conn.execute(f"SELECT COUNT(*) FROM {name}").fetchone()[0]
                    for name in ("execution_intent", "execution_event", "opening_evidence")}
        observed["fills"] = conn.execute("SELECT COUNT(*) FROM execution_event WHERE fill_id IS NOT NULL").fetchone()[0]
        return observed


ANALYSIS_BODY = """
import sys,json
from pathlib import Path
import judgment_target as gate
from verify_wave19 import fixture, INITIAL, DECISION
out=Path(sys.argv[1])
card, quote, admission, root, intake = fixture()
def save(name, body):
    path = out / name
    path.write_text(json.dumps(body))
    return {"path": name, "sha256": __import__("hashlib").sha256(path.read_bytes()).hexdigest()}
quote_ref = save("quote.json", quote)
card["quote_sha256"] = quote_ref["sha256"]
card["card_id"] = gate.object_hash(card)
admission.update(card_id=card["card_id"], quote_ref=quote_ref)
admission["limit"]["card_id"] = card["card_id"]
event = {"version": 1, "card_id": card["card_id"], "supersedes_card_id": None, "state": "candidate",
         "effective_at": INITIAL, "available_at": INITIAL, "project_received_at": INITIAL}
admission["card_journal"].update(events=[event], complete_through=DECISION)
gate.HISTORICAL_ADMISSIONS[admission["admission_id"]] = save("approval.json", admission)
root_record = {"status": "TARGET", "target_id": gate.object_hash(root), "target": root}
print(json.dumps(gate.build_candidate(card, admission["admission_id"], out, lambda: [(intake, root_record)])))
"""


HISTORICAL_TEST = """
import json,sys
from pathlib import Path
import historical_portfolio as native
pairs = sys.argv[1:-1]
research = json.loads(Path(sys.argv[-1]).read_text())
verified = []
for i in range(0, len(pairs), 2):
    packet, db = map(Path,pairs[i:i+2])
    raw = json.loads(packet.read_text())
    original = native.load_book(db, native.hash_body(raw))
    events = native.events_for(raw)
    assert events == original["events"]
    verified.append({"source": str(packet), "run_id": original["run_id"], "events": len(events),
                     "last_nav": events[-1]["nav_exact"], "last_ledger_id": events[-1]["ledger_id"]})
raw["periods"][0]["target"] = research
try:
    native.events_for(raw)
except ValueError as error:
    assert str(error) == "HISTORICAL_TARGET_BINDING_MISMATCH"
else:
    raise AssertionError("analysis envelope passed native historical acceptance")
print(json.dumps({"historical_reopened": verified, "mixed_packet_error": "HISTORICAL_TARGET_BINDING_MISMATCH"}))
"""


def run(out, *, canonical=False):
    out.mkdir()
    mirror = out / "mirror"
    checks, commands = [], []

    def check(label, ok):
        assert ok, label
        checks.append(label)

    def call(label, argv, *, status=0, reason=None, as_json=True):
        args = [str(arg) for arg in argv]
        p = subprocess.run(args, cwd=mirror, text=True, capture_output=True, timeout=45)
        log = out / (label + ".log")
        log.write_text(p.stdout + p.stderr)
        commands.append({"label": label, "command": shlex.join(args), "cwd": str(mirror), "exit_code": p.returncode,
                         "output": str(log)})
        check(label + " exit code", p.returncode == status)
        if reason:
            check(label + " diagnostic", reason in p.stderr)
        if as_json and p.stdout:
            return json.loads(p.stdout)

    authority = read(ROOT / ADOPTION)
    actual = {row["symbol"]: Path(row["original_card"]).relative_to(ROOT) for row in authority["native_candidate_refusals"]}
    files = [*(EXEC / filename for filename in ("continuous_paper.py", "market_fixture.json", "verify_continuous.py", "for_04.py")),
             *(NATIVE / n for n in ("paper_ledger.py", "historical_portfolio.py")),
             *(P1 / n for n in ("fixture.json", "manifest.json", "expected.json", "contract.schema.json", "verify.py")),
             P2 / "local_01_02_03_receipt.json", P2_FIRST / "02_target.json", P2_FIRST / "01_value.json",
             ADOPTION, SELECT / "selection.py", SELECT / "judgment_target.py", SELECT / "wave19/verify_wave19.py",
             LANE / "portal/performance.py", LANE / "portal/ledger_inputs.py",
             *(path for pair in CLOSED_BOOKS for path in pair), *actual.values()]
    if canonical:
        files += [path / filename for filename, path in ADDITIONS.items()]
    seals = {str(path): digest(ROOT / path) for path in files}
    for path in files:
        target = mirror / path
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(ROOT / path, target)
    if not canonical:
        check("candidate starts with current P1 source",
              all(digest(HERE / "baseline" / file) == seals[str(path / file)] for file, path in REPLACEMENTS.items()))
        patchfile = HERE / "03_guarded_open.patch"
        call("patch_check", ["patch", "-p1", "-f", "--dry-run", "-i", patchfile], as_json=False)
        call("patch_apply", ["patch", "-p1", "-f", "-i", patchfile], as_json=False)
    check("isolated source includes reviewed guarded-open files",
          all(digest(mirror / path / file) == digest(HERE / "candidate" / file)
              for file, path in {**REPLACEMENTS, **ADDITIONS}.items()))
    paper, prior = mirror / EXEC / "continuous_paper.py", mirror / NATIVE / "paper_ledger.py"
    market = mirror / EXEC / "market_fixture.json"
    target_catalog = read(mirror / EXEC / "p1_open_evidence.json")
    old = read(mirror / P2_FIRST / "02_target.json")
    target = target_catalog["target"]
    check("guard adds only one typed profile to the independently accepted 02 synthetic intent",
          target["target"] == {**old["target"], "execution_profile": "P1_GUARDED_OPEN_V1"}
          and target["target_id"] == hash_body(target["target"]) and target["target_id"] != old["target_id"]
          and target_catalog["source"]["target_sha256"] == seals[str(P2_FIRST / "02_target.json")]
          and target_catalog["source"]["card_sha256"] == seals[str(P2_FIRST / "01_value.json")])
    target_file = dump(out / "approved_p1_target.json", target)
    target_id = target["target_id"]

    def command(label, db, *args, entry=paper, **kw):
        return call(label, [sys.executable, "-B", entry, "--db", db, *args], **kw)

    def submit(label, db, doc=target_file, **kw):
        return command(label, db, "submit", "--target", doc, "--market", market, "--market-sha256", digest(market),
                       "--context", "day1", **kw)

    def observe(label, db, evidence, **kw):
        return command(label, db, "record-opening-evidence", "--target-id", target_id, "--evidence-id", evidence, **kw)

    def claim(label, db, *, event="one-at-open", direct=False, **kw):
        option = ("advance", "--kind", "claim", "--at", OPEN) if direct else ("receive-open", "--received-at", OPEN)
        return command(label, db, *option, "--target-id", target_id, "--event-id", event, **kw)

    def fill(label, db, **kw):
        return command(label, db, "advance", "--kind", "match", "--target-id", target_id, "--event-id", "first-fill",
                       "--at", OPEN, "--slice", "1", **kw)

    rejected_02 = {}
    for symbol, path in actual.items():
        result = call("canonical_02_" + symbol, [sys.executable, "-B", mirror / SELECT / "selection.py",
                                                "--judgment-card", mirror / path, "--admission-id", "unregistered-review"],
                      status=2)
        check(symbol + " remains an annotation with no 02 execution target",
              result == {"status": "REJECTED", "reason": "ANNOTATION_OR_UNQUALIFIED_CARD"})
        rejected_02[symbol] = result
        result_path = dump(out / f"{symbol}_02_rejection.json", result)
        db = out / f"no_{symbol}.sqlite3"
        submit("refuse_03_" + symbol, db, result_path, status=2, reason="NO_TARGET")
        check("no 03 ledger created for " + symbol, not db.exists())

    seam = out / "analysis_fixture_only"
    seam.mkdir()
    path_setup = "import sys; sys.path[:0]=sys.argv[2:4]\n"
    candidate = call("canonical_02_analysis_builder_synthetic_seam",
                     [sys.executable, "-B", "-c", path_setup + ANALYSIS_BODY, seam, mirror / SELECT, mirror / SELECT / "wave19"])
    analysis_file = dump(out / "actual_02_analysis_only_output.json", candidate)
    check("real 02 code produces an analysis-only envelope with no order authorization under a synthetic admission",
          candidate["status"] == "ANALYSIS_TARGET" and candidate["target"]["target_kind"] == "POSITION_WEIGHT_CANDIDATE"
          and candidate["target"]["execution_eligibility"] is False and candidate["target"]["order_authorization"] is False)
    relabeled = dump(out / "relabeled_02_analysis_only_output.json", {**candidate, "status": "TARGET"})
    for i, path in enumerate((analysis_file, relabeled)):
        db = out / f"no_analysis_{i}.sqlite3"
        submit(f"continuous_does_not_submit_analysis_{i}", db, path, status=2, reason="RESEARCH_TARGET_NOT_EXECUTABLE")
        command(f"single_p1_does_not_submit_analysis_{i}", db, "submit", "--target", path, entry=prior,
                status=2, reason="RESEARCH_TARGET_NOT_EXECUTABLE")
        check("analysis rejection makes no native SQLite file", not db.exists())

    bad_body = {**target["target"], "target_quantity": "9.000000"}
    bad = dump(out / "self_resealed_profile.json", {**target, "target": bad_body, "target_id": hash_body(bad_body)})
    false_profile = out / "no_false_profile.sqlite3"
    submit("rehashed_profile_is_not_approved", false_profile, bad, status=2, reason="P1_PROFILE_TARGET_NOT_APPROVED")
    command("old_single_p1_cannot_accept_the_new_profile", false_profile, "submit", "--target", target_file, entry=prior,
            status=2, reason="APPROVED_PROFILE_REQUIRES_CONTINUOUS")
    check("unauthorized profile creates no DB", not false_profile.exists())

    accepted = out / "guarded_positive.sqlite3"
    initial = submit("guarded_authorized_submit", accepted)
    check("approved isolated profile is pending and reserves $106 with no fill",
          initial["status"] == "PENDING" and initial["reserved_cash"] == "106.00"
          and rows(accepted) == {"execution_intent": 1, "execution_event": 1, "opening_evidence": 0, "fills": 0})
    checksum = digest(accepted)
    claim("direct_claim_without_current_receipt", accepted, direct=True, status=2, reason="P1_CURRENT_OPENING_EVIDENCE_MISSING")
    fill("cannot_match_before_claim", accepted, status=2, reason="SEND_NOT_CLAIMED")
    submit("legacy_route_cannot_replace_this_pending_account_at_open", accepted, mirror / P2_FIRST / "02_target.json",
           status=2, reason="ACCOUNT_HAS_UNRESOLVED_ORDER")
    observe("reject_unregistered_receipt", accepted, "self-reported",
            status=2, reason="P1_OPENING_EVIDENCE_UNKNOWN")
    check("missing, unknown and skipped prechecks leave the original DB unchanged", digest(accepted) == checksum)
    first = observe("observe_authoritative_opening_bundle", accepted, "valid")
    repeat = observe("same_observation_replay", accepted, "valid")
    check("opening evidence insertion replay does not add a row",
          repeat == {**first, "status": "REPLAYED"} and rows(accepted)["opening_evidence"] == 1)
    approved = claim("latest_evidence_allows_original_receive_open", accepted)
    audit = approved["pre_send_recheck"]
    check("claim stores the four latest evidence IDs, funds, and exact receipt identity",
          approved["status"] == "SEND_CLAIMED" and audit["reason"] == "P1_OPENING_RECHECK_PASSED"
          and audit["evidence_sha256"] == first["evidence_sha256"] and
          (audit["card_id"], audit["quote_id"], audit["risk_id"], audit["funds_id"], audit["available_cash"]) ==
          (target["target"]["card_id"], "QUOTE-OPEN-10", "CONFIG-01", "P1-OPEN-AVAILABLE", "1000.00"))
    checksum = digest(accepted)
    check("claim retry after process reopen preserves database and exact result",
          claim("reopen_and_replay_same_open_event", accepted) == approved and digest(accepted) == checksum)
    traded = fill("only_the_original_model_matches_approved_order", accepted)
    check("original first synthetic fill is two units at $10, cash $979.50 after $0.50 fee",
          traded["quantity"] == "2.000000" and traded["cash"] == "979.50" and traded["fees"] == "0.50"
          and traded["pre_send_recheck"] == audit and rows(accepted)["fills"] == 1)

    denied = {}
    for evidence, state, why in (
        ("card_withdrawn", "WITHDRAWN_BEFORE_SEND", "P1_LATEST_CARD_NOT_VALID_FOR_TARGET"),
        ("card_replaced", "WITHDRAWN_BEFORE_SEND", "P1_LATEST_CARD_NOT_VALID_FOR_TARGET"),
        ("quote_over_cap", "PRICE_OUT_OF_BOUNDS", "P1_CURRENT_QUOTE_ABOVE_CARD_CAP"),
        ("quote_stale", "MARKET_HALTED", "P1_CURRENT_OPEN_QUOTE_UNAVAILABLE"),
        ("risk_changed", "RISK_RECHECK_REJECT", "P1_CURRENT_RISK_LIMIT"),
        ("funds_restricted", "RISK_RECHECK_REJECT", "P1_CURRENT_FUNDS_OR_POSITION_UNAVAILABLE"),
        ("funds_stale", "RISK_RECHECK_REJECT", "P1_CURRENT_FUNDS_OR_POSITION_UNAVAILABLE"),
    ):
        db = out / (evidence + ".sqlite3")
        submit("submit_then_" + evidence, db)
        newer = observe("newer_" + evidence, db, evidence)
        observe("older_valid_after_" + evidence, db, "valid")
        blocked = claim("direct_claim_" + evidence, db, direct=True)
        denied[evidence] = blocked["pre_send_recheck"]
        check("latest registered revision blocks the start for " + evidence,
              blocked["status"] == state and denied[evidence]["reason"] == why
              and denied[evidence]["evidence_sha256"] == newer["evidence_sha256"] and blocked["reserved_cash"] == "0.00"
              and blocked["mark_price"] is None
              and rows(db) == {"execution_intent": 1, "execution_event": 2, "opening_evidence": 2, "fills": 0})
        fill("cannot_fill_for_" + evidence, db, status=2, reason="INTENT_TERMINAL")

    late = out / "late_quote.sqlite3"
    submit("late_case_submit", late)
    observe("late_evidence_rehearsal", late, "late_only")
    claim("post_open_bundle_cannot_send_at_open", late, status=2, reason="P1_CURRENT_OPENING_EVIDENCE_MISSING")
    check("late packet creates no simulated send claim or fill", rows(late)["execution_event"] == 1)
    counterfeit = out / "resealed_opening_evidence.sqlite3"
    submit("approved_fixture_before_evidence_corruption", counterfeit)
    observe("p1_opening_row_before_change", counterfeit, "valid")
    with closing(sqlite3.connect(counterfeit)) as db, db:
        body, = db.execute("SELECT body FROM opening_evidence WHERE evidence_id='valid'").fetchone()
        falsified = json.loads(body)
        falsified["evidence"]["funds"]["available_cash"] = "999.00"
        db.execute("UPDATE opening_evidence SET body=?,digest=? WHERE evidence_id='valid'",
                   (json.dumps(falsified, sort_keys=True, separators=(",", ":")), hash_body(falsified)))
    checksum = digest(counterfeit)
    claim("new_hash_cannot_approve_changed_source_evidence", counterfeit, status=2, reason="P1_OPENING_EVIDENCE_BINDING_CHANGED")
    check("changed evidence with recalculated self-hash leaves SQLite unchanged and no send recorded",
          digest(counterfeit) == checksum and rows(counterfeit)["execution_event"] == 1)
    moved = out / "moved_latest_evidence.sqlite3"
    submit("approved_fixture_before_revision_clock_corruption", moved)
    observe("p1_opening_valid_prior", moved, "valid")
    observe("p1_opening_new_withdrawal", moved, "card_withdrawn")
    with closing(sqlite3.connect(moved)) as db, db:
        db.execute("UPDATE opening_evidence SET received_at='2026-12-08T14:30:01Z' WHERE evidence_id='card_withdrawn'")
    checksum = digest(moved)
    claim("moving_latest_withdrawal_to_future_does_not_fall_back", moved,
          status=2, reason="P1_OPENING_EVIDENCE_BINDING_CHANGED")
    check("a moved receipt clock cannot allow the older valid acknowledgement",
          digest(moved) == checksum and rows(moved)["execution_event"] == 1)
    guard_source = mirror / EXEC / "p1_open_evidence.json"
    original = guard_source.read_bytes()
    try:
        guard_source.write_bytes(original + b" ")
        submit("broken_approved_source_cannot_admit", false_profile, status=2, reason="P1_OPENING_EVIDENCE_CATALOG_CHANGED")
    finally:
        guard_source.write_bytes(original)
    check("sealed catalog failure had no write and bytes have been restored",
          not false_profile.exists() and digest(guard_source) == digest(HERE / "candidate/p1_open_evidence.json"))

    original_db = out / "legacy_single.sqlite3"
    legacy = command("old_single_p1_accepts_original_target", original_db, "submit", "--target",
                     mirror / P2_FIRST / "02_target.json", entry=prior)
    check("old raw P1 reserve remains 106.00", legacy["reserved_cash"] == "106.00" and legacy["status"] == "PENDING")
    legacy_claim = command("old_single_p1_original_claim", original_db, "advance", "--target-id", old["target_id"],
                           "--kind", "claim", "--event-id", "legacy-claim", "--at", OPEN, entry=prior)
    check("old raw P1 claim continues using original path", legacy_claim["status"] == "SEND_CLAIMED")
    legacy_regression = call("continuous_legacy_regression", [sys.executable, "-B", mirror / EXEC / "verify_continuous.py",
                                                            "--out", mirror / EXEC / "wave21_regression"])
    check("legacy P1 four-period regression passed", legacy_regression["status"] == "PASS")
    historical = call("original_stock_reopen_and_full_event_recount",
                      [sys.executable, "-B", "-c", "import sys;sys.path.insert(0,sys.argv.pop(1))\n" + HISTORICAL_TEST,
                       mirror / NATIVE, *(mirror / path for pair in CLOSED_BOOKS for path in pair), analysis_file])
    check("three stock histories retain native events; mixed analysis input rejected",
          len(historical["historical_reopened"]) == 3
          and historical["mixed_packet_error"] == "HISTORICAL_TARGET_BINDING_MISMATCH")
    check("all real sources and copied stock ledgers unaltered", all(digest(ROOT / path) == seal for path, seal in seals.items())
          and all(digest(mirror / pair[1]) == seals[str(pair[1])] for pair in CLOSED_BOOKS))
    dump(out / "verification.json", {"status": "PASS", "mode": "canonical" if canonical else "candidate",
                                     "direct_checks": checks, "commands": commands, "input_seals": seals,
                                     "actual_02_results": rejected_02, "approved_claim": approved, "example_fill": traded,
                                     "rejected_pre_send": denied, "old_p1_regression": legacy_regression,
                                     "original_historical": historical})
    print(f"PASS {len(checks)} guarded/interface checks; {len(commands)} direct processes; original P1 {legacy_regression}")


if __name__ == "__main__":
    if sys.argv[1] == "--build-patch":
        patch()
    else:
        output = (HERE / sys.argv[1]).resolve()
        assert output.parent == HERE
        run(output, canonical="--canonical" in sys.argv[2:])

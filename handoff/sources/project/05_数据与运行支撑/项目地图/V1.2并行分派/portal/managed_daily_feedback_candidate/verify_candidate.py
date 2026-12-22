"""Verify managed feedback using the saved isolated IOC run and signed 01 source."""

import argparse
from datetime import datetime, timedelta, timezone
from copy import deepcopy
from decimal import Decimal
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch


HERE = Path(__file__).resolve().parent
ENGINE = HERE.parents[3] / "Investment_OS_2.0"
IOC_HOME = HERE.parent / "managed_open_sources_increment_integration"
IOC = IOC_HOME / "pipeline-ioc-partial-jxzo4kai"
ORIGIN_HOME = HERE.parent / "managed_open_01_evidence_candidate"
ORIGIN = ORIGIN_HOME / "acceptance-iwd2l3zi"
sys.path.insert(0, str(ENGINE))
from domains.data_support import close_batches
from domains.historical_performance import feedback, managed_batch_close
from domains.opportunities import managed_open_evidence
from domains.user_config import managed_close as native, managed_increment, managed_open_sources as sources, replay
from performance import document, instant, timestamp

def implementation(canonical):
    if canonical:
        from domains.historical_performance import managed_feedback
        assert Path(managed_feedback.__file__).resolve() == ENGINE.resolve() / "domains/historical_performance/managed_feedback.py"
        return managed_feedback
    path = HERE / "overlay/domains/historical_performance/managed_feedback.py"
    spec = spec_from_file_location("domains.historical_performance._isolated_managed_feedback", path)
    candidate = module_from_spec(spec)
    spec.loader.exec_module(candidate)
    return candidate


def read(path):
    return json.loads(path.read_bytes())


def sha(path):
    return sha256(path.read_bytes()).hexdigest()


def before(at):
    return timestamp((instant(at) - timedelta(microseconds=1)).isoformat())


def deny(action, reason):
    try:
        action()
    except (ValueError, KeyError) as error:
        observed = getattr(error, "code", str(error))
        assert observed == reason, observed
        return observed
    raise AssertionError(reason)


def real_signed_01():
    result = read(ORIGIN / "RESULT.json")
    expected = result["02_target_canonical_receiver"]
    run, session = expected["run_id"], expected["session_date"]
    registry_file = ORIGIN / "private/private-authority-with-01.json"
    state = ORIGIN / "private/state"
    original = sha(state / "policies.sqlite3")
    with (patch.multiple(native, REGISTRY=registry_file, REGISTRY_SHA=sha(registry_file)),
          patch.object(sources, "CONTROL_DIR", ORIGIN_HOME),
          patch.object(managed_open_evidence, "CONTROL_DIR", ORIGIN_HOME)):
        registry = native.registry()
        approval = registry["runs"][run]
        origin, _, publishers, _ = sources.publisher_authority(registry["calendar"], approval, run)
        open_at, closes = sources.session_times(origin, session)
        store = replay.shared_store(state / "policies.sqlite3")
        with store.transaction() as db:
            replay.verify_namespace(store, db)
            receipt = sources.get(store, db, run, session, sources.TARGET)
            assert receipt == expected
            target = sources.validate_registered_target(receipt, publishers, approval, run, session, open_at, closes[session])
        verified = module.verified_01(target, receipt, approval, publishers)
        assert verified["source_mode"] == managed_open_evidence.P1_CONTROL
        exported = result["01_isolated_export"]["decisions"]
        assert {v["security_id"]: v["card_id"] for v in verified["versions"]} == {
            security: pair["card"]["card_id"] for security, pair in exported.items()}
        altered = deepcopy(target)
        altered["selection_evidence"]["judgment_card_ids"] = {next(iter(exported)): "0" * 64}
        deny(lambda: module.verified_01(altered, receipt, approval, publishers),
             "MANAGED_FEEDBACK_01_02_CARD_VERSION_MISMATCH")
        altered = deepcopy(target)
        wrong = ORIGIN / "private/received-wrong-signature.json"
        altered["selection_evidence"]["native_01_receipt"] = {"path": str(wrong.relative_to(replay.PROJECT)), "sha256": sha(wrong)}
        deny(lambda: module.verified_01(altered, receipt, approval, publishers), "01_OPEN_NATIVE_RECEIPT_SIGNATURE_INVALID")
    assert sha(state / "policies.sqlite3") == original
    return {"source": verified, "source_run_id": run, "actual_02_target_receipt_id": receipt["receipt_id"],
            "separate_preopen_01_case": True}


def request(blob):
    return dict(report_id=blob["report_id"], target_id=blob["target"]["target_id"],
                target_receipt_id=blob["target"]["target_receipt_id"], ledger_id=blob["source_ledger_id"],
                policy_id=blob["policy_id"])


def revision(state, original, blob, selector, store, old_one, old_two):
    cutoff = timestamp((instant(original["registered_at"]) + timedelta(seconds=1)).isoformat())
    assert instant(cutoff) < datetime.now(timezone.utc)
    real = close_batches.valuation_marks
    asset, = original["positions"]
    session = original["session_date"]

    def corrected_quotes(path, *, day, as_of):
        if day != session or as_of != cutoff:
            return real(path, day=day, as_of=as_of)
        out = deepcopy(real(path, day=day, as_of=original["quote_cutoff"]))
        mark = str(Decimal(out["marks"][asset]) + Decimal("1"))
        out["known_as_of"] = cutoff
        out["marks"][asset] = mark
        provenance = out["provenance"][asset]
        provenance.update(revision=provenance["revision"] + 1, revision_source_received_at=cutoff, registered_at=cutoff,
                          mark_sha256=document([asset, day, close_batches.authority()["valuation_basis"], mark])[1])
        return out

    with patch.object(close_batches, "valuation_marks", corrected_quotes):
        new = managed_batch_close.publish(state, original["source_id"], original["source_run_id"], session, cutoff, isolated=True)
        assert new["revision"] == 2 and new["supersedes"] == original["receipt_id"]
        late = selector[:4] + (new["registered_at"],)
        assert module.load_source(*selector) == blob
        newer = module.load_source(*late)
        assert newer["report_id"] != blob["report_id"] and newer["feedback_id"] != blob["feedback_id"]
        assert newer["opening_ledger_id"] == blob["opening_ledger_id"] and newer["target"] == blob["target"]
        deny(lambda: store.receive_daily(*late, "02", **request(blob)), "MANAGED_FEEDBACK_REPORT_VERSION_MISMATCH")
        other = module.ManagedReceiptStore(state / "private_never_received.sqlite3")
        deny(lambda: other.receive_daily(*selector, "02", **request(blob)), "MANAGED_FEEDBACK_SUPERSEDED_BEFORE_RECEIPT")
        assert not other.read_daily("02", new["registered_at"])
        superseded = None
        if hasattr(module, "deliver_daily"):
            reported = {"source_run_id": selector[1], "strategy": selector[2], "session_date": session,
                        "daily_report": {"report_id": blob["report_id"], "receipt_id": original["receipt_id"],
                                         "registered_at": original["registered_at"],
                                         "ledger_snapshot_id": original["ledger_snapshot_id"]}}
            with patch.object(module, "ManagedReceiptStore", lambda _: other):
                superseded = module.deliver_daily(state, reported)
            assert superseded["status"] == "superseded" and superseded["receipts"] == []
            assert {entry["consumer"] for entry in superseded["errors"]} == {"01", "02"}
            assert not other.path.exists()
        new_receipt = store.receive_daily(*late, "02", **request(newer))
        assert old_one == store.read_daily("01", new_receipt["received_at"], old_one["receipt_id"])[0]
        assert old_two == store.read_daily("02", new_receipt["received_at"], old_two["receipt_id"])[0]
        assert store.receive_daily(*selector, "02", **request(blob)) == old_two
        assert new_receipt["receipt_id"] != old_two["receipt_id"] and newer["feedback_available_at"] == new["registered_at"]
        return {"old_report": blob["report_id"], "new_report": newer["report_id"], "new_receipt": new_receipt,
                "old_receipts_read_back_unchanged": True, "late_new_old_receipt_rejected": True,
                "superseded_delivery": superseded}


def run_cases(root, independently_signed):
    data = read(IOC / "RESULT.json")
    original = data["portal_reopened"]["at_report_registration"]["managed_close"]
    registry = IOC / "intake/combined-registry.json"
    source_state = IOC / "intake/state"
    state = root / "state"
    untouched = {str(p): sha(p) for p in source_state.rglob("*.sqlite3")}
    shutil.copytree(source_state, state)
    before_feedback = {name: sha(state / name) for name in ("policies.sqlite3", "admitted_history.sqlite3")}
    selector = (state, original["source_run_id"], original["strategy_id"], original["session_date"], original["registered_at"])
    with (patch.multiple(native, REGISTRY=registry, REGISTRY_SHA=sha(registry)),
          patch.object(sources, "CONTROL_DIR", IOC_HOME),
          patch.object(managed_increment, "CONTROL_DIR", IOC_HOME)):
        deny(lambda: module.load_source(*selector[:4], before(selector[4])), "MANAGED_FEEDBACK_04_NOT_YET_AVAILABLE")
        blob = module.load_source(*selector)
        assert blob["feedback_available_at"] == original["registered_at"]
        assert blob["report_id"] == original["report"]["report_id"] and blob["native_01"] is None
        assert blob["source_ledger_id"] == original["ledger_snapshot_id"]
        assert blob["opening_ledger_id"] == data["03_native_open_event"]["ledger_id"]
        assert blob["target"]["target_receipt_id"] == data["target_intake"]["receipt"]["receipt_id"]
        assert blob["target"]["target_registered_at"] == data["target_intake"]["receipt"]["registered_at"]
        store = module.ManagedReceiptStore(feedback.receipt_path(state))
        req = request(blob)
        assert not store.read_daily("01", blob["feedback_available_at"])
        deny(lambda: store.receive_daily(*selector, "01", **req,
             judgment_versions_sha256=independently_signed["source"]["version_set_sha256"]),
             "MANAGED_FEEDBACK_UNVERIFIED_OR_WRONG_01_VERSION")
        deny(lambda: store.receive_daily(*selector, "02", **(req | {
            "target_receipt_id": independently_signed["actual_02_target_receipt_id"]})),
             "MANAGED_FEEDBACK_02_TARGET_OR_ORIGINAL_RECEIPT_MISMATCH")
        deny(lambda: store.receive_daily(*selector, "02", **(req | {"ledger_id": "0" * 64})),
             "MANAGED_FEEDBACK_SOURCE_LEDGER_OR_POLICY_MISMATCH")
        one = store.receive_daily(*selector, "01", **req)
        assert one["research_attachment"] == "unlinked_historical_research_observation"
        assert not store.read_daily("02", one["received_at"])
        two = store.receive_daily(*selector, "02", **req)
        assert two["research_attachment"] == "frozen_signed_02_target"
        assert instant(blob["feedback_available_at"]) < instant(one["received_at"]) < instant(two["received_at"])
        assert one["receipt_clock"] == two["receipt_clock"] == "wall_clock_utc"
        assert store.read_daily("01", one["received_at"], one["receipt_id"]) == [one]
        assert not store.read_daily("02", before(two["received_at"]), two["receipt_id"])
        assert not store.read_daily("01", two["received_at"], two["receipt_id"])
        assert store.read_daily("02", two["received_at"], two["receipt_id"]) == [two]
        assert store.receive_daily(*selector, "02", **req) == two
        assert before_feedback == {name: sha(state / name) for name in before_feedback}
        rev = revision(state, original, blob, selector, store, one, two)
    assert untouched == {str(p): sha(p) for p in source_state.rglob("*.sqlite3")}
    return {"feedback": blob, "consumer_01": one, "consumer_02": two, "revision": rev,
            "input_portfolio_and_04_files_unchanged_by_feedback": True}


def cli_rejections(root):
    snapshot = IOC / "intake/state"
    state = root / "cli_state"
    shutil.copytree(snapshot, state)
    assert not (state / "feedback_receipts.sqlite3").exists()
    before = {path.relative_to(state): sha(path) for path in state.rglob("*.sqlite3")}
    old = read(IOC / "RESULT.json")
    row = old["portal_reopened"]["at_report_registration"]["managed_close"]
    target = old["target_intake"]["receipt"]
    cli = [sys.executable, "-B", "-m", "domains.historical_performance.managed_feedback", "--state-dir", str(state)]
    scope = ["--strategy-id", row["strategy_id"], "--session-date", row["session_date"], "--as-of", row["registered_at"]]
    checks = {
        "real_saved_run_without_canonical_authority": (
            [*cli, "receive", "--source-run-id", row["source_run_id"], *scope, "--consumer", "02",
             "--report-id", row["report"]["report_id"], "--target-id", target["target_id"],
             "--target-receipt-id", target["receipt_id"], "--ledger-id", row["ledger_snapshot_id"],
             "--policy-id", row["policy_id"]], "MANAGED_CLOSE_NO_AUTHORIZED_ACTIVE_RUN"),
        "unregistered_run": ([*cli, "inspect", "--source-run-id", "0" * 64, *scope], "MANAGED_CLOSE_NOT_REGISTERED"),
    }
    proof = {}
    for label, (argv, reason) in checks.items():
        proc = subprocess.run(argv, cwd=ENGINE.resolve(), capture_output=True, text=True, timeout=30, check=False)
        result = json.loads(proc.stdout)
        assert proc.returncode == 2 and not proc.stderr and result == {"status": "REJECTED", "reason": reason}, (
            proc.returncode, proc.stdout, proc.stderr)
        proof[label] = {"returncode": proc.returncode, "reason": result["reason"], "without_authority_override": True}
    assert not (state / "feedback_receipts.sqlite3").exists()
    assert before == {path.relative_to(state): sha(path) for path in state.rglob("*.sqlite3")}
    return proof | {"no_receipt_store_created": True, "isolated_03_04_databases_unchanged": True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("outfile", nargs="?", type=Path, help="An unused overlay proof file.")
    parser.add_argument("--canonical", action="store_true", help="Import and verify the actual installed module.")
    parser.add_argument("--output-dir", type=Path, help="A new private directory for canonical evidence.")
    args = parser.parse_args()
    if args.canonical:
        if args.outfile or not args.output_dir:
            parser.error("--canonical requires --output-dir.")
        owner = args.output_dir.resolve()
        if not owner.is_relative_to(HERE) or owner.exists():
            parser.error("--output-dir must be a new directory under this candidate.")
        owner.mkdir()
        outfile = owner / "VERIFICATION.json"
    else:
        if args.output_dir:
            parser.error("--output-dir is reserved for canonical evidence.")
        owner = HERE
        outfile = args.outfile.resolve() if args.outfile else HERE / "VERIFICATION.json"
        if not outfile.is_relative_to(HERE) or outfile.exists():
            parser.error("The overlay proof path must be new and under this candidate.")
    global module
    module = implementation(args.canonical)
    physical = Path(module.__file__).resolve()
    baseline = sha(physical)
    with TemporaryDirectory(prefix="managed-daily-feedback-", dir=owner) as temp:
        origin = real_signed_01()
        result = {"status": "PASS_04_MANAGED_DAILY_TO_01_AND_02_ISOLATED", "ioc": run_cases(Path(temp), origin),
                  "independent_signed_01_branch": origin, "formal_writes": 0, "external_calls": 0, "adoption": "none",
                  "input_mode": "canonical" if args.canonical else "overlay",
                  "module": {"path": str(physical), "sha256": baseline}}
        if args.canonical:
            result["canonical_cli_rejections"] = cli_rejections(Path(temp))
    assert sha(physical) == baseline
    with outfile.open("x", encoding="utf-8") as out:
        json.dump(result, out, ensure_ascii=False, indent=2)
        out.write("\n")
    print(outfile)


if __name__ == "__main__":
    main()

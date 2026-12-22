"""Run a single isolated P1 judgment through 05, 02, 03, 04 and both feedback receipts."""

from contextlib import ExitStack
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from importlib.util import module_from_spec, spec_from_file_location
import json
from multiprocessing import get_context
import os
from pathlib import Path
import signal
import sqlite3
import sys
from tempfile import mkdtemp
from unittest.mock import patch
from urllib.parse import urlencode

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

import verify_handoff as case
from domains.data_support import close_batches, managed_open_market as market
from domains.historical_performance import (
    close_reports, feedback, managed_batch_close, managed_close, managed_close_due, managed_close_once, managed_feedback,
)
from domains.user_config import managed_increment as execute
from history import PortalHistory
from performance import document, instant, timestamp


def market_fixture():
    location = case.HERE.with_name("managed_open_market_publisher_candidate") / "verify_canonical_publisher.py"
    spec = spec_from_file_location("_original_market_fixture_for_feedback", location)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def verify_portal_http(state, run, strategy, session, published, before_publish, portal):
    location = case.HERE.with_name("managed_ioc_orders_display_candidate") / "verify_candidate.py"
    spec = spec_from_file_location("_original_portal_http_for_feedback", location)
    server = module_from_spec(spec)
    spec.loader.exec_module(server)
    paths = tuple(sorted(state.glob("*.sqlite3")))
    original = {path: case.pin(path) for path in paths}
    pending = close_reports.managed_day(state, run, strategy, date.fromisoformat(session), before_publish)

    def query(http, when):
        return http("/api/research-close?" + urlencode({"strategy": strategy, "period": "day", "date": session,
                    "reported_at": when, "managed_run": run}))

    with server.original_http(state, close_reports, case.ENGINE) as http:
        with query(http, before_publish) as response:
            early = json.load(response)
            assert response.status == 200 and early == pending
            assert early["phase"] == "pending" and "opening_rejection" not in early
        for _ in range(2):
            with query(http, published) as response:
                assert response.status == 200 and json.load(response) == portal
        with http("/apps/web/research-close.js") as response:
            assert response.read() == (case.ENGINE / "apps/web/research-close.js").read_bytes()
    assert original == {path: case.pin(path) for path in paths}
    return {"before_publication": early, "published": portal, "repeat_matches": True, "database_hashes_unchanged": True}


def verify(root, *, due=False, kill_after_01=False, rejected_target=False):
    root = root.resolve()
    source = market_fixture()
    sources, selection, opening, replay, native = (
        case.sources, case.selection, case.opening, case.replay, case.native)
    session, security = case.SESSION, case.SECURITY
    protected = [case.ENGINE / "local" / name for name in ("opportunities.sqlite3", "policies.sqlite3",
                 "data_support/quote_batches.sqlite3")] + [native.REGISTRY]
    original = {str(path): case.pin(path) for path in protected}

    state, source_registry, plan, run, _ = case.setup(root / "input", cap="10.50",
                                                      open_execution_policy=None if rejected_target else execute.OPEN_IOC)
    agents = (sources.TARGET, sources.MARKET, selection.REVIEW_ROLE, market.SOURCE_ROLE, case.handoff.ROLE)
    keys = {role: Ed25519PrivateKey.generate() for role in agents}
    registry_data = case.read(source.make_authority(state.parent, source_registry, run, keys, session=session,
                                                    valid_from="2026-12-07T00:00:00Z"))
    registry_data["calendar"] = native.registry()["calendar"]
    grant = registry_data["runs"][run]
    publisher_pin = grant["open_input_publishers"]
    publishers = case.read(replay.PROJECT / publisher_pin["path"])
    publishers["publishers"][sources.TARGET]["selection_reviewer"] = {
        "reviewer_id": "fixture-independent-selection-review",
        "public_key": keys[selection.REVIEW_ROLE].public_key().public_bytes_raw().hex(),
    }
    grant["open_input_publishers"] = case.ref(case.write(state.parent / "all-publishers.json", publishers))
    seed_path = state.parent / "02-target.json"
    seed = case.read(seed_path)
    grant["open_01_evidence"] = case.ref(case.write(state.parent / "original-01-grant.json", {
        "schema": case.handoff.AUTHORITY, "scope": sources.CONTROL, "run_id": run, "path": "value",
        "purpose": selection.OPEN_DECISION_PURPOSE, "policy_id": seed["policy_id"], "policy_sha256": seed["policy_sha256"],
        "strategy_id": seed["strategy_id"], "native_mode": case.handoff.P1_CONTROL,
        "producer_id": "01-private-native-receipt", "public_key": keys[case.handoff.ROLE].public_key().public_bytes_raw().hex(),
        "identities": {security: {"security_id": security, "native_instrument_id": "SIM-US-001",
                                  "instrument_id": "private-SIM-US-001-mapping", "listing_mic": "XNAS"}},
    }))
    registry = case.write(state.parent / "combined-authority.json", registry_data)
    options = {"control_registry": registry, "control_sha": case.pin(registry)}
    clock = instant("2026-12-04T21:00:03Z")
    shared = replay.shared_store
    init_history = PortalHistory.__init__

    def private_store(path):
        assert path.resolve().is_relative_to(root)
        store = shared(path)
        store.clock = lambda: clock
        return store

    def private_history(self, path, *args, **kwargs):
        assert Path(path).resolve().is_relative_to(root)
        init_history(self, path, clock=lambda: clock)

    class PrivateDateTime(datetime):
        @classmethod
        def now(cls, tz=timezone.utc):
            return clock.astimezone(tz)

    def run_at(time):
        nonlocal clock
        clock = instant(time)

    with ExitStack() as stack:
        for module in (sources, selection, opening, market, execute):
            stack.enter_context(patch.object(module, "CONTROL_DIR", case.HERE))
        stack.enter_context(patch.multiple(
            native, REGISTRY=registry, REGISTRY_SHA=options["control_sha"],
            REGISTRY_STATE=state / "policies.sqlite3", REGISTRY_RELEASES=state / "registry-releases",
            REGISTRY_TRUSTED_HEAD_SHA=None,
        ))
        stack.enter_context(patch.object(replay, "shared_store", private_store))
        stack.enter_context(patch.object(replay, "now", lambda: clock))
        stack.enter_context(patch.object(PortalHistory, "__init__", private_history))
        stack.enter_context(patch.object(managed_batch_close, "datetime", PrivateDateTime))
        stack.enter_context(patch.object(managed_close, "datetime", PrivateDateTime))
        opening.admit(state, plan, plan_sha256=case.pin(plan), approved_registry_path=registry,
                      registry_sha256=options["control_sha"])
        run_at("2026-12-07T21:00:03Z")
        prior = native.finish(private_store(state / "policies.sqlite3"), run, "2026-12-07", "2026-12-07T21:00:00Z",
                              grant["policy_id"], grant["opening_baseline"]["ledger_snapshot_id"],
                              read_only=False)["receipt"]
        run_at("2026-12-07T21:12:02Z")
        rows = case.native_rows()[:1]
        received = case.receive_01(state.parent, "original", run, keys[case.handoff.ROLE], rows, case.REVIEW,
                                   "2026-12-07T21:12:01Z")
        decisions = case.handoff.build(state, run, session, case.DECISION, case.REVIEW, {security}, received, **options)
        reviewed = case.selection_proof(state.parent, seed_path, run, prior, decisions, received, keys[selection.REVIEW_ROLE])
        target = selection.publish(state, run, session, reviewed, keys[sources.TARGET].sign, **options)
        target_id = target["target_id"]
        run_at("2026-12-07T21:12:03Z")
        target_receipt = sources.register(state, run, session, sources.TARGET, target["envelope"], **options)["receipt"]

        # The price crosses the original P1 buy limit. No closing share price is needed.
        packet = source.source_case(root, run, target_id, keys, "approved", executable="4", opening_price="12",
                                    session=session)
        run_at(f"{session}T14:30:03Z")
        quote = market.publish(state, run, session, target_id, packet, keys[sources.MARKET].sign, **options)
        run_at(f"{session}T14:30:04Z")
        market_receipt = sources.register(state, run, session, sources.MARKET, quote["envelope"], **options)["receipt"]
        run_at(f"{session}T14:30:05Z")
        execution = execute.receive(state, run, session, target_id, **options)
        if rejected_target:
            order = None
            assert execution["status"] == "risk_rejected" and execution["receipt"]["ledger_snapshot_id"] is None
            assert execution["receipt"]["risk"]["reason"] == "MANAGED_TARGET_EXECUTION_PRICE_LIMIT"
            assert execute.receive(state, run, session, target_id, **options) == {
                "status": "replayed", "receipt": execution["receipt"],
            }
        else:
            order, = execution["receipt"]["opening_orders"]
            assert order["filled_quantity"] == "0" and order["constraints"] == ["price_limit"]
        assert execution["receipt"]["open_input_receipts"]["market_receipt_id"] == market_receipt["receipt_id"]

        run_at(f"{session}T21:01:00Z")
        cutoff = f"{session}T21:00:01Z"
        delivery_runs = None
        if due:
            original_receive = managed_feedback.ManagedReceiptStore.receive_daily

            def temporarily_unavailable(inbox, state, run, strategy, day, as_of, consumer, **bindings):
                if consumer == "02":
                    if kill_after_01:
                        os.kill(os.getpid(), signal.SIGKILL)
                    raise sqlite3.OperationalError("ISOLATED_02_RECEIPT_TEMPORARY_FAILURE")
                return original_receive(inbox, state, run, strategy, day, as_of, consumer, **bindings)

            with patch.object(managed_feedback.ManagedReceiptStore, "receive_daily", temporarily_unavailable):
                if kill_after_01:
                    child = get_context("fork").Process(target=managed_close_due.run_due, args=(state, cutoff),
                                                        kwargs={"isolated": True})
                    child.start()
                    try:
                        child.join(20)
                        assert child.exitcode == -signal.SIGKILL
                    finally:
                        if child.is_alive():
                            child.kill()
                            child.join(5)
                else:
                    attempted = managed_close_due.run_due(state, cutoff, isolated=True)
            if kill_after_01:
                stopped = managed_feedback.ManagedReceiptStore(feedback.receipt_path(state))
                received_01, = stopped.read_daily("01", timestamp(clock.isoformat()))
                assert stopped.read_daily("02", timestamp(clock.isoformat())) == []
                original_report = managed_close.read(state, run, seed["strategy_id"], session, timestamp(clock.isoformat()))
                first_receipt_id = received_01["receipt_id"]
                attempted = {"actual_child_pid": child.pid, "actual_exit": child.exitcode,
                             "report_id": original_report["report"]["report_id"], "01_receipt_id": first_receipt_id}
            else:
                first, = attempted["research_feedback"]
                assert first["status"] == "pending" and len(first["receipts"]) == 1
                assert first["errors"] == [{"consumer": "02", "reason": "ISOLATED_02_RECEIPT_TEMPORARY_FAILURE"}]
                first_receipt_id = first["receipts"][0]["receipt_id"]
            run_at(f"{session}T21:01:02Z")
            retried = managed_close_due.run_due(state, cutoff, isolated=True)
            close, = [row for row in retried["sessions"] if row["session_date"] == session]
            second, = retried["research_feedback"]
            assert second["status"] == "received" and second["errors"] == []
            assert len(second["receipts"]) == 2 and second["receipts"][0]["receipt_id"] == first_receipt_id
            if kill_after_01:
                assert close["daily_report"]["report_id"] == attempted["report_id"]
            else:
                assert close["daily_report"] == attempted["sessions"][-1]["daily_report"]
                assert second["receipts"][0] == first["receipts"][0]
            third = managed_close_due.run_due(state, cutoff, isolated=True)
            assert third["research_feedback"] == retried["research_feedback"]
            delivery_runs = [attempted, retried, third]
        else:
            close = managed_close_once.run_once(state, run, date.fromisoformat(session),
                                                close_batches.authority()["source_id"], cutoff, isolated=True)
        assert close["daily_report"] and close["native_close"]["event_upper_seq"] == (3 if rejected_target else 4)
        strategy, published = close["strategy"], close["daily_report"]["registered_at"]
        selector = (state, run, strategy, session, published)
        before_publish = timestamp((instant(published) - timedelta(microseconds=1)).isoformat())
        rejected = {"before_04_publish": case.reject(
            lambda: managed_feedback.load_source(state, run, strategy, session, before_publish),
            "MANAGED_FEEDBACK_04_NOT_YET_AVAILABLE")}
        feedback_source = managed_feedback.load_source(*selector)
        bound = feedback_source["native_01"]
        assert bound["signed_receipt"] == received and bound["versions"][0]["native_card_id"] == rows[0]["native_card_id"]
        assert feedback_source["target"]["target_receipt_id"] == target_receipt["receipt_id"]
        assert feedback_source["opening_ledger_id"] == execution["receipt"]["ledger_snapshot_id"]
        if rejected_target:
            assert feedback_source["opening_event_upper_seq"] is None
            assert feedback_source["execution_outcome"] == execution["receipt"]["risk"]
            assert feedback_source["opening_recorded_at"] == execution["receipt"]["recorded_at"]
        else:
            assert "execution_outcome" not in feedback_source

        inbox = managed_feedback.ManagedReceiptStore(feedback.receipt_path(state))
        bindings = {"report_id": feedback_source["report_id"], "target_id": target_id,
                    "target_receipt_id": target_receipt["receipt_id"], "ledger_id": feedback_source["source_ledger_id"],
                    "policy_id": feedback_source["policy_id"]}
        rejected["wrong_native_01"] = case.reject(
            lambda: inbox.receive_daily(*selector, "01", **bindings, judgment_versions_sha256="0" * 64),
            "MANAGED_FEEDBACK_UNVERIFIED_OR_WRONG_01_VERSION")
        if due:
            receipt1, = inbox.read_daily("01", timestamp(clock.isoformat()))
            receipt2, = inbox.read_daily("02", timestamp(clock.isoformat()))
        else:
            run_at(f"{session}T21:01:01Z")
            receipt1 = inbox.receive_daily(*selector, "01", **bindings, judgment_versions_sha256=bound["version_set_sha256"])
            run_at(f"{session}T21:01:02Z")
            receipt2 = inbox.receive_daily(*selector, "02", **bindings)
        assert receipt1["research_attachment"] == "verified_native_01_version_set"
        assert receipt2["research_attachment"] == "frozen_signed_02_target"
        assert receipt1["feedback"] == receipt2["feedback"] == feedback_source
        assert inbox.read_daily("01", receipt2["received_at"], receipt1["receipt_id"]) == [receipt1]
        assert inbox.read_daily("02", receipt1["received_at"], receipt2["receipt_id"]) == []
        assert inbox.read_daily("02", receipt2["received_at"], receipt2["receipt_id"]) == [receipt2]
        portal = close_reports.managed_day(state, run, strategy, date.fromisoformat(session), published)
        portal_http = None
        if rejected_target:
            assert "opening_execution" not in portal and Decimal(feedback_source["net_return_pct"]) == 0
            denial = portal["opening_rejection"]
            assert denial["reason"] == feedback_source["execution_outcome"]["reason"]
            assert denial["receipt_sha256"] == feedback_source["target"]["opening_execution_receipt_sha256"]
            assert denial["target_id"] == target_id and denial["security_id"] == security
            before_denial = timestamp((instant(denial["recorded_at"]) - timedelta(microseconds=1)).isoformat())
            assert close_reports.opening_rejection(state, run, portal["managed_close"], before_denial) is None
            ledger = private_store(state / "policies.sqlite3")
            receipt_key = f"{run}/{target_id}"
            receipt = execution["receipt"]
            modified = receipt | {"risk": receipt["risk"] | {"reason": "ALTERED_BUT_REHASHED_TEST_RECEIPT"}}
            with ledger.transaction(write=True) as db:
                db.execute("UPDATE portal_records SET body=?,digest=? WHERE kind=? AND id=?",
                           (*document(modified), execute.RECEIPT_KIND, receipt_key))
            rejected["altered_03_reason"] = case.reject(
                lambda: managed_feedback.load_source(*selector), "MANAGED_TARGET_RISK_RECEIPT_DRIFT")
            rejected["altered_portal_03_reason"] = case.reject(
                lambda: close_reports.managed_day(state, run, strategy, date.fromisoformat(session), published),
                "MANAGED_TARGET_RISK_RECEIPT_DRIFT")
            with ledger.transaction(write=True) as db:
                db.execute("DELETE FROM portal_records WHERE kind=? AND id=?", (execute.RECEIPT_KIND, receipt_key))
            assert managed_feedback.deliver_daily(state, close) is None
            with ledger.transaction(write=True) as db:
                ledger.put(db, execute.RECEIPT_KIND, receipt_key, f"{run}/{session}", receipt)
            assert managed_feedback.load_source(*selector) == feedback_source
            portal_http = verify_portal_http(state, run, strategy, session, published, before_publish, portal)
        else:
            assert portal["opening_execution"][0]["opening_orders"] == [order]
            assert "opening_rejection" not in portal
        assert portal["ledger_snapshot_id"] == feedback_source["source_ledger_id"]
    assert original == {str(path): case.pin(path) for path in protected}
    return {"status": "PASS_SINGLE_P1_RUN_TO_BOTH_LOCAL_RESEARCH_FEEDBACK_RECEIVERS",
            "isolated_injected_clocks": True, "synthetic_open_market": True, "closing_holdings_required_marks": False,
            "source_run_id": run, "signed_01": bound, "target_receipt_id": target_receipt["receipt_id"],
            "market_receipt_id": market_receipt["receipt_id"], "opening_order": order, "execution": execution, "close": close,
            "portal": portal, "portal_http": portal_http, "feedback_receipts": [receipt1, receipt2], "rejected": rejected,
            "automatic_delivery": delivery_runs,
            "canonical_sources_unchanged": original, "production_writes": 0}


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--due", action="store_true")
    parser.add_argument("--kill-after-01", action="store_true")
    parser.add_argument("--rejected-target", action="store_true")
    args = parser.parse_args()
    root = Path(mkdtemp(prefix="feedback-chain-", dir=case.HERE))
    print(case.write(root / "RESULT.json",
                     verify(root, due=args.due or args.kill_after_01, kill_after_01=args.kill_after_01,
                            rejected_target=args.rejected_target)))

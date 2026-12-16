"""Isolated receipt, order and ledger checks. No network or real account."""
import sqlite3
import unittest
from copy import deepcopy

import test_execution_orders as fixtures
from test_execution_orders import at, SID
from domains.control.contracts import digest
from domains.execution import service


def paired():
    intent = fixtures.intent()
    key=intent["intent_id"]
    events=[fixtures.event(intent,1,"accepted"),fixtures.event(intent,2,"fill",31)]
    scope={k:intent[k] for k in ("run_id","account_id","position_id","config_id","mode","currency","schema_version")}
    def proof(source, minute):
        return dict(scope,source_ref=source,source_version="1",published_at=at(minute),
                    available_at=at(minute),read_at=at(minute))
    opening=dict(proof("start",21),as_of=at(21),calendar_ref="cal",cost_method="FIFO",
        cash_cents=200000,instruments={SID:"AAA"},strategy_ids=["s"],
        lots=[dict(strategy_id="s",instrument_id=SID,qty=90,cost_cents=80000)],orders=[],unsettled=[])
    common=dict(instrument_id=SID,order_id=key,side="BUY")
    reserve=dict(common,qty=10,price_cents=1050,fee_cents=100,demands={"s":10})
    fill=dict(common,qty=4,price_cents=1000,fee_cents=30,fee_ref="policy-1",
              fill_id="fill-2",price_basis="raw",status="confirmed",settle_at=at(42))
    history=[dict(proof("book"+str(i),minute),seq=i,event_id="e"+str(i),revision=1,
                  kind=kind,occurred_at=at(minute),payload=payload)
             for i,(minute,kind,payload) in enumerate([(30,"reserve",reserve),(31,"fill",fill)],1)]
    policy=dict(account_id="a",config_id="c",mode="paper_simulation",currency="USD",fee_ref="policy-1",
                source_ref="rates",version=1,rounding="half_up_per_fill",effective_at=at(4),
                available_at=at(3),valid_until=at(49),minimum_fee_cents=30,
                commission_bps=0,buy_tax_bps=0,sell_tax_bps=0)
    reference=dict(instrument_id=SID,currency="USD",price_basis="raw",price_cents=1000,
                    embedded_spread_cents=0,observed_at=at(24),available_at=at(25),source_ref="quote")
    charges={"fill-2":dict(policy=policy,reference=reference)}
    return dict(intent=intent,events=events,opening=opening,history=history,charges=charges,as_of=at(39))


def terminal_pair(order_status, ledger_kind):
    data=paired()
    intent=data["intent"]
    if order_status=="cancelled":
        events=[fixtures.event(intent,1,"accepted"), fixtures.event(intent,2,"cancel_request",31),
                fixtures.event(intent,3,"cancel_confirmed",32,cancelled_qty=10)]
    else:
        events=[fixtures.event(intent,1,order_status,32)]
    data.update(events=events,charges={})
    data["history"][1].update(kind=ledger_kind,occurred_at=at(32),published_at=at(32),
        available_at=at(32),read_at=at(32),payload=dict(order_id=intent["intent_id"],status="confirmed"))
    return data


def compare(data):
    return service.compare_fills(**data,pins=digest([data[k] for k in
        ("intent","events","opening","history","charges","as_of")]))


class IntegratedExecution(unittest.TestCase):
    def setUp(self):
        self.db=sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        service.install(self.db)
        self.db.execute("BEGIN IMMEDIATE")

    def save(self,proposal,version=3):
        account=dict(account_id="a",mode="paper_simulation",currency="USD",position_id="p",
                     version=version,status="reconciled",as_of=at(21),valid_until=at(51))
        return service.stage(self.db,proposal,account=account,source_ref="proof",as_of=at(23),
                             expected_sha256=digest([proposal,account]))

    def test_atomic_replay_and_changed_account(self):
        proposal=fixtures.propose(*fixtures.example())
        original=self.save(proposal)
        self.assertEqual(original,self.save(proposal))
        with self.assertRaisesRegex(ValueError,"RECHECK_ACCOUNT"):
            self.save(proposal,4)
        req,snap=fixtures.example()
        snap["terms"][SID]["fee_cents"]=99
        with self.assertRaisesRegex(ValueError,"INTENT_CONFLICT"):
            self.save(fixtures.propose(req,snap))
        self.assertEqual(original,self.save(proposal))
        self.db.execute("UPDATE execution_intent_review SET body='{}'")
        with self.assertRaisesRegex(ValueError,"JOURNAL_MISMATCH"):
            self.save(proposal)

    def test_late_conflict_does_not_save_first_leg(self):
        proposal=fixtures.propose(*fixtures.example())
        proposal["intents"]*=2
        with self.assertRaisesRegex(ValueError,"PROPOSAL_MISMATCH"):
            self.save(proposal)
        self.assertEqual(self.db.execute("SELECT count(*) FROM execution_intent_review").fetchone()[0],0)
        self.assertTrue(self.db.in_transaction)

    def test_four_actual_shares_and_six_pending(self):
        check=compare(paired())
        self.assertEqual(check["status"],"matched_records")
        self.assertEqual(check["order"]["filled_qty"],4)
        self.assertEqual(check["order"]["remaining_qty"],6)
        self.assertEqual(check["book"]["positions"][SID]["qty"],94)
        self.assertEqual(check["book"]["cash_cents"],195970)
        self.assertEqual(check["book"]["frozen_cents"],6*1050+70)
        self.assertEqual(check["costs"]["fill-2"]["fee_cents"],30)
        self.assertFalse(check["execution_eligible"])
        for status,kind in (("rejected","reject"),("cancelled","cancel")):
            with self.subTest(status=status):
                result=compare(terminal_pair(status,kind))
                self.assertEqual(result["status"],"matched_records")
                self.assertEqual(result["book"]["frozen_cents"],0)
                self.assertFalse(result["execution_eligible"])
        data=paired()
        data.update(events=[],charges={},history=data["history"][:1])
        self.assertEqual(compare(data)["status"],"pending")
        for kind in ("cancel","reject"):
            with self.subTest(kind=kind):
                data=terminal_pair("not_submitted",kind)
                self.assertEqual(compare(data)["status"],"pending")
                data["events"]=[fixtures.event(data["intent"],1,"expired",50,cancelled_qty=10)]
                data["as_of"]=at(51)
                self.assertEqual(compare(data)["status"],"pending")

    def check_action_delivery(self):
        data = paired()
        row = dict(data["history"][1], seq=3, event_id="e3", kind="action", source_ref="dividend:1",
                   occurred_at=at(32), published_at=at(32), available_at=at(32), read_at=at(32),
                   payload=dict(instrument_id=SID, action_type="dividend", action_id="corp1",
                                policy_ref="policy", effective_at=at(32),
                                terms=dict(per_share_cents=25, pay_at=at(45))))
        data["history"].append(row)
        raw = dict(event_id="corp1", type="dividend", amount="0.25", currency="USD",
                   effective_at=at(32), pay_at=at(45))
        quote = dict(security_id=SID, observed_at=at(30), field="closeunadj", value=10,
                     currency="USD", adjustment="raw", actions=[raw])
        notice = dict(security_id=SID, source_ref="dividend:1", source_version="1", revision=1,
                      published_at=at(32), available_at=at(32), withdrawn_at=None,
                      policy_ref="policy", action=raw, quote=quote)
        with self.assertRaisesRegex(ValueError, "ACTION_AUTHORITY_REQUIRED"):
            compare(data)

        def review(change):
            submitted = deepcopy(data)
            original = deepcopy(notice)
            if change == "cash":
                submitted["history"][-1]["payload"]["terms"]["per_share_cents"] = 99
            if change == "adjusted":
                original["quote"].update(field="closeadj", adjustment="full")
            if change == "identity":
                original["security_id"] = "another"
            calls = []
            def resolve(scope, cutoff, now):
                calls.append(scope)
                self.assertEqual((cutoff, now), (at(39), at(39)))
                return dict(ledger_id=scope, cutoff_at=cutoff, purpose="LEDGER_ACTIONS",
                            history_sha256=digest([submitted["opening"], submitted["history"]]),
                            valid_from=at(21), valid_until=at(40), complete=True, policy_ref="policy",
                            revoked=change == "withdrawn" and len(calls) == 2,
                            notices=[original], notices_sha256=digest([original]))
            result = compare(dict(submitted, resolve_actions=resolve))
            self.assertEqual(len(calls), 2)
            return result

        result = review("ok")
        self.assertEqual(result["book"]["actions"]["corp1"]["cash_change_cents"], 94 * 25)
        self.assertEqual(result["book"]["available_cents"], compare(paired())["book"]["available_cents"])
        self.assertFalse(result["execution_eligible"])
        for change, reason in (("cash", "ACTION_TERMS"), ("adjusted", "ACTION_PRICE_ORIGIN"),
                               ("identity", "ACTION_SOURCE"), ("withdrawn", "ACTION_RIGHTS")):
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, reason):
                review(change)

    def test_mismatched_broker_record_is_never_matched(self):
        self.check_action_delivery()
        data=paired()
        data["history"][1]["payload"]["price_cents"]=999
        with self.assertRaisesRegex(ValueError,"LEDGER_FILL_MISMATCH"):
            compare(data)
        data=paired()
        data["events"].append(deepcopy(data["events"][1]))
        self.assertEqual(compare(data)["book"]["positions"][SID]["qty"],94)
        data["charges"].clear()
        with self.assertRaisesRegex(ValueError,"FILL_COVERAGE"):
            compare(data)
        for demands in ({"other":10},{"s":9,"other":1}):
            with self.subTest(demands=demands):
                data=paired()
                data["opening"]["strategy_ids"].append("other")
                data["history"][0]["payload"]["demands"]=demands
                with self.assertRaisesRegex(ValueError,"STRATEGY_MISMATCH"):
                    compare(data)
        for status,kind in (("rejected","cancel"),("cancelled","reject")):
            with self.subTest(status=status):
                with self.assertRaisesRegex(ValueError,"ORDER_STATUS_MISMATCH"):
                    compare(terminal_pair(status,kind))


from decimal import localcontext
import hashlib
import json
from pathlib import Path
import tempfile
from unittest.mock import patch

import test_execution_pretrade as risk_fixture
from domains.control import contracts
from domains.data_support import snapshots, storage


class CapacityDelivery(unittest.TestCase):
    """D09-13 to R07. Actual paired envelopes, no executable instructions."""

    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        contracts.install(self.db)
        self.db.execute("BEGIN")
        self.clock = risk_fixture.NOW

    def deliver(self, volume="100", *, original=None, run="run1", transform="raw",
                receipt="risk-1", unit="shares", receiver="03"):
        fields = dict(volume_qty=(volume, unit, "none"), window_seconds=("600", "seconds", "none"),
                      price_cents=("1000", "cents_per_share", "USD"),
                      bid_cents=("999", "cents_per_share", "USD"), ask_cents=("1001", "cents_per_share", "USD"))
        rules = {k: dict(unit=u, currency=c, min="0", max="100000") for k, (_, u, c) in fields.items()}
        cells = {k: dict(unit=u, currency=c, value=v) for k, (v, u, c) in fields.items()}
        when = self.clock
        rows = [dict(security_id="sec1", values=cells, batch_ids=["01"], published_at=when,
                     available_at=when, ingested_at=when, processed_at=when)]
        raw_rows = deepcopy(rows)
        market = dict(price_basis="raw", observed_at="2025-03-10T13:59:50Z", halted=False,
                      version=1, valid_until="2025-03-10T14:00:10Z", sector="software",
                      listing_mic="XNAS", asset_class="common_stock", currency="USD")
        raw_rows[0]["market"] = market
        if original is not None:
            raw_rows[0]["values"]["volume_qty"]["value"] = original
        raw = json.dumps(raw_rows, sort_keys=True).encode()
        plan = dict(snapshot_id="q-1", run_id=run, source_ref="raw-sec1", as_of=when, mode="replay",
                    purpose="capacity_review", eligibility={"sec1": "eligible"}, allow_gaps=False,
                    rules=dict(max_age_seconds=15, fields=rules),
                    versions=dict(universe_version="pool1", dataset_commit="d1", transform=transform,
                                  code_commit="c1", config="cfg1", rule_version="v1"),
                    inputs={"01": dict(source_ref="raw-sec1", license_id="license",
                                       sha256=hashlib.sha256(raw).hexdigest())}, records_digest=digest(rows))
        license_row = dict(source_ref="raw-sec1", receivers=["05", "03"], purpose="capacity_review",
                           fields=list(fields) + list(market), valid_from=risk_fixture.OPEN, valid_until=risk_fixture.END)
        grant = dict(plan=plan, licenses={"license": license_row}, sources={"01": raw})
        packet = snapshots.build_snapshot(rows, **grant, now=when)
        checksum = hashlib.sha256(packet.encode()).hexdigest()
        key = "transfer-" + receipt
        request = dict(transfer_id=key, sender="05", receiver=receiver, object_type="DataSnapshot",
                       schema_version="1.0.0", source_ref="sha256:" + checksum, run_id=run, as_of=when,
                       data=json.loads(packet)["data"])
        sent = contracts.handle(self.db, "send", request, now=when)
        incoming = dict(transfer_id=key, receipt_id=receipt, receiver=receiver, packet=sent["packet"])
        received = contracts.handle(self.db, "receive", incoming, now=when)
        self.assertEqual(received["status"], "received")
        return dict(grant, packet=packet, expected_sha256=checksum, valid_until=risk_fixture.END)

    def request(self, **updates):
        quote = risk_fixture.quote(**dict({"volume_qty": 100, "valid_until": "2025-03-10T14:00:05Z"}, **updates))
        return risk_fixture.inputs([risk_fixture.order(qty=15)], quotes=[quote])

    def bind(self, grant, request, key="risk-1"):
        return dict(grant, projection_sha256=digest([key, grant["expected_sha256"], request]))

    def review(self, grant, request, *, resolve=None, key="risk-1", read=None):
        return service.review_capacity(self.db, receipt_id=key, request=request, read_at=read or self.clock,
                                       resolve=resolve or (lambda *_: self.bind(grant, request, key)))

    def test_withdrawn_outer_grant_blocks_both_reads(self):
        request = self.request()
        grant = self.bind(self.deliver(), request)
        before = self.db.total_changes
        for change in (dict(revoked=True), dict(revoked_at=self.clock), dict(disposition="deny"),
                       dict(status="withdrawn"), dict(licensed=False), dict(eligible=False),
                       dict(valid_from=grant["valid_until"]), dict(withdrawn_at=self.clock),
                       dict(revoked=0), dict(licensed=1), dict(unknown_restriction=True)):
            for step in (1, 2):
                seen = []

                def resolve(*args):
                    seen.append(args)
                    return grant if len(seen) < step else grant | change

                with self.subTest(change=change, step=step):
                    with self.assertRaisesRegex(ValueError, "CAPACITY_GRANT"):
                        self.review(grant, request, resolve=resolve)
                    self.assertEqual(len(seen), step)
        self.assertEqual(self.db.total_changes, before)

    def test_active_terms_pinned_through_readback(self):
        request = self.request()
        grant = self.bind(self.deliver(), request)
        current = grant | dict(licensed=True, revoked=False, status="active", valid_from=self.clock)

        def resolve(*args):
            return deepcopy(current)

        self.assertFalse(self.review(grant, request, resolve=resolve)["execution_eligible"])
        for change in ("status", "licenses"):
            seen = []

            def resolve(*args):
                seen.append(args)
                copy = deepcopy(current)
                if len(seen) == 2:
                    if change == "status":
                        copy["status"] = "approved"
                    else:
                        next(iter(copy["licenses"].values()))["receivers"].append("Portal")
                return copy

            with self.subTest(change=change):
                with self.assertRaisesRegex(ValueError, "CAPACITY_REVISION"):
                    self.review(grant, request, resolve=resolve)
                self.assertEqual(len(seen), 2)

    def test_paired_rejection_preserves_requested_quantity(self):
        grant, request = self.deliver(), self.request()
        original = deepcopy(request)
        self.db.row_factory = None
        self.db.execute("PRAGMA query_only=ON")
        before = self.db.total_changes
        result = self.review(grant, request)
        self.assertEqual(result, self.review(grant, request))
        self.assertFalse(result["execution_eligible"] or result["risk"]["execution_eligible"])
        self.assertEqual(result["risk"]["decision"], "reject")
        cap, = result["risk"]["capacity"]
        self.assertEqual((cap["requested_qty"], cap["capacity_qty"]), (15, 10))
        self.assertEqual(request, original)
        self.assertEqual(before, self.db.total_changes)

    def test_zero_and_last_share(self):
        for qty, reason in [(0, "ZERO_VOLUME"), (149, "CAPACITY"), (150, "RISK_CHECKS_ONLY")]:
            key = "risk-" + str(qty)
            proof = self.review(self.deliver(str(qty), receipt=key), self.request(volume_qty=qty), key=key)
            self.assertIn(reason, proof["risk"]["reason"])
            self.assertEqual(proof["risk"]["decision"], "allow" if qty == 150 else "reject")
            self.assertFalse(proof["execution_eligible"] or proof["risk"]["execution_eligible"])

    def test_volume_cannot_round_into_compliance(self):
        grant = self.deliver("149.9999999999999999999999")
        for precision in (3, 28, 80):
            with localcontext() as ctx:
                ctx.prec = precision
                with self.assertRaisesRegex(ValueError, "CAPACITY_CONTENT"):
                    self.review(grant, self.request(volume_qty=150))

    def test_missing_volume_is_not_zero(self):
        grant, request = self.deliver("0"), self.request(volume_qty=0)
        del request["quotes"]["sec1"]["volume_qty"]
        with self.assertRaisesRegex(ValueError, "CAPACITY_INCOMPLETE"):
            self.review(grant, request)

    def test_updating_quote_hash_does_not_replace_original(self):
        grant = self.deliver()
        before = self.bind(grant, self.request())
        for name in ("volume_qty", "bid_cents", "ask_cents", "price_cents", "window_seconds"):
            changed = self.request(**{name: self.request()["quotes"]["sec1"][name] + 1})
            with self.subTest(field=name):
                with self.assertRaisesRegex(ValueError, "CAPACITY_PROJECTION"):
                    self.review(grant, changed, resolve=lambda *_: before)
                with self.assertRaisesRegex(ValueError, "CAPACITY_CONTENT"):
                    self.review(grant, changed)

    def test_recomputed_snapshot_cannot_substitute_raw_volume(self):
        grant = self.deliver("200", original="100")
        with self.assertRaisesRegex(ValueError, "CAPACITY_ORIGINAL"):
            self.review(grant, self.request(volume_qty=200))

    def test_foreign_run_cannot_use_this_receipt(self):
        with self.assertRaisesRegex(ValueError, "CAPACITY_RUN"):
            self.review(self.deliver(run="other"), self.request())

    def test_adjusted_snapshot_cannot_claim_raw_price(self):
        with self.assertRaisesRegex(ValueError, "CAPACITY_SCOPE"):
            self.review(self.deliver(transform="adjusted"), self.request())

    def test_unknown_units(self):
        with self.assertRaisesRegex(ValueError, "CAPACITY_FIELDS"):
            self.review(self.deliver(unit="lots"), self.request())

    def test_stale_missing_and_future_inputs(self):
        grant = self.deliver()
        for changes, error in [({"received_at": risk_fixture.OPEN}, "CAPACITY_TIME"),
                               ({"observed_at": "2025-03-10T13:59:59Z"}, "CAPACITY_TIME"),
                               ({"valid_until": risk_fixture.END}, "CAPACITY_QUOTE_EXPIRY"),
                               ({"field": "closeadj", "adjustment": "full"}, "CAPACITY_IDENTITY"),
                               ({"version": 2}, "CAPACITY_IDENTITY"),
                               ({"observed_at": risk_fixture.START}, "CAPACITY_TIME"),
                               ({"source_ref": "wrong"}, "CAPACITY_IDENTITY"),
                               ({"price_basis": "adjusted"}, "CAPACITY_IDENTITY")]:
            with self.subTest(changes=changes), self.assertRaisesRegex(ValueError, error):
                self.review(grant, self.request(**changes))
        for target in ("license", "grant"):
            shorter = deepcopy(grant)
            scope = shorter["licenses"]["license"] if target == "license" else shorter
            scope["valid_until"] = "2025-03-10T14:00:02Z"
            with self.subTest(target=target), self.assertRaisesRegex(ValueError, "CAPACITY_QUOTE_EXPIRY"):
                self.review(shorter, self.request())
            bound = self.request(valid_until=scope["valid_until"])
            self.assertEqual(self.review(shorter, bound)["risk"]["valid_until"], scope["valid_until"])
        limited = deepcopy(grant)
        limited["licenses"]["license"]["fields"].remove("observed_at")
        with self.assertRaisesRegex(ValueError, "CAPACITY_QUOTE_LICENSE"):
            self.review(limited, self.request())
        with self.assertRaisesRegex(ValueError, "CAPACITY_CLOCK"):
            self.review(grant, self.request(), read=risk_fixture.OPEN)
        with self.assertRaisesRegex(ValueError, "EVIDENCE_MISSING"):
            self.review(grant, self.request(), key="missing")

    def test_rights_rechecked_after_review(self):
        grant, request = self.deliver(), self.request()
        seen = []
        def resolver(*args):
            copy = self.bind(deepcopy(grant), request)
            if seen:
                copy["licenses"]["license"]["receivers"] = ["05"]
            seen.append(args)
            return copy
        with self.assertRaisesRegex(ValueError, "license_scope"):
            self.review(grant, request, resolve=resolver)
        self.assertEqual(len(seen), 2)

    def test_receipt_shadow_and_transaction(self):
        grant = self.deliver()
        self.db.execute("CREATE TEMP TABLE control_contracts AS SELECT * FROM main.control_contracts")
        with self.assertRaisesRegex(ValueError, "CONTROL_REGISTER"):
            self.review(grant, self.request())
        self.db.rollback()
        with self.assertRaisesRegex(ValueError, "TRANSACTION_REQUIRED"):
            self.review(grant, self.request())

    def test_wrong_receiver(self):
        grant = self.deliver(receiver="02")
        with self.assertRaisesRegex(ValueError, "CAPACITY_RECEIPT"):
            self.review(grant, self.request())

    def test_source_replacement_and_grant_expiry(self):
        grant = self.deliver()
        with self.assertRaisesRegex(ValueError, "CAPACITY_GRANT"):
            self.review(dict(grant, valid_until=self.clock), self.request())
        grant["sources"]["01"] += b" "
        with self.assertRaisesRegex(ValueError, "unreproducible"):
            self.review(grant, self.request())


class StoredIntentDelivery(unittest.TestCase):
    """D09-14 to X03. Private T7 storage, no sender or live ledger."""

    def setUp(self):
        storage.guard.require_external_output(storage.TEMP)
        root = Path(self.enterContext(tempfile.TemporaryDirectory(dir=storage.TEMP, prefix="intent-review-")))
        self.store = storage.IsolatedStore(root / "publications")
        from domains.control import authority
        self.control_path = root / "control.sqlite"
        storage.guard.require_external_output(self.control_path)
        self.control = sqlite3.connect(self.control_path)
        self.addCleanup(self.control.close)
        self.control.row_factory = sqlite3.Row
        authority.install(self.control)
        self.journal = root / "review.sqlite"
        storage.guard.require_external_output(self.journal)
        self.open()
        service.install(self.db)
        self.db.commit()
        self.db.execute("BEGIN IMMEDIATE")
        self.ref = self.publish("v1")

    def open(self, readonly=False):
        self.db = sqlite3.connect(self.journal.as_uri() + ("?mode=ro" if readonly else ""), uri=True)
        self.addCleanup(self.db.close)

    def publish(self, version, held=90, writer="isolated-03", account_version=3):
        account = dict(account_id="a", mode="paper_simulation", currency="USD", position_id="p",
                       version=account_version, status="reconciled", as_of=at(21), valid_until=at(51))
        payload = [fixtures.propose(*fixtures.example(held)), account]
        ref = self.store.publish("review", version, digest(payload), payload, writer=writer)
        self.authorize(ref)
        return ref

    def authorize(self, ref, revision=1, disposition="grant", **changes):
        from domains.control import authority
        key = ref["version"]
        claim = dict(decision_id=key, subject="isolated-03", scope="execution.intent.receive",
                     object_id="review", object_version=digest(ref), revision=revision,
                     currency="USD", max_minor=0, actor="fixture-owner", disposition=disposition,
                     source_sha256=digest([key, revision, disposition]), issued_at=at(20),
                     valid_from=at(21), expires_at=at(55))
        claim.update(changes)
        authority.import_verified_decision(self.control, f"fixture-{key}-{revision}",
                                           now=at(22), verifier=lambda _: claim)
        self.control.commit()

    def test_missing_receipt_grant_stops_before_private_read(self):
        self.control.execute("DELETE FROM control_authority_event")
        self.control.commit()
        with patch.object(self.store, "read", wraps=self.store.read) as read:
            with self.assertRaisesRegex(PermissionError, "missing"):
                self.stage()
            read.assert_not_called()
        self.assertEqual(self.entries(), [])

    def test_publication_grant_never_confers_receipt_rights(self):
        self.authorize(self.ref, 2, scope="storage.publish")
        with self.assertRaisesRegex(PermissionError, "scope_mismatch"):
            self.stage(revision=2)
        self.authorize(self.ref, 3, object_version=digest(self.publish("v2")))
        with self.assertRaisesRegex(PermissionError, "scope_mismatch"):
            self.stage(revision=3)
        self.authorize(self.ref, 4, expires_at=at(23))
        with self.assertRaisesRegex(PermissionError, "outside_window"):
            self.stage(revision=4)
        self.assertEqual(self.entries(), [])

    def test_withdrawal_during_readback_survives_journal_rollback(self):
        original = self.store.read
        calls = []
        def read(ref):
            calls.append(ref)
            payload = original(ref)
            if len(calls) == 2:
                self.authorize(ref, 2, "revoke")
            return payload
        with patch.object(self.store, "read", side_effect=read):
            with self.assertRaisesRegex(PermissionError, "revision_mismatch"):
                self.stage()
        self.assertEqual(len(calls), 2)
        self.assertTrue(self.db.in_transaction)
        self.assertEqual(self.entries(), [])
        with self.assertRaisesRegex(PermissionError, "revoked"):
            self.stage(revision=2)
        self.assertEqual(self.db.execute("SELECT count(*) FROM execution_intent_receipt").fetchone()[0], 0)

    def test_replay_requires_live_grant_and_preserves_original_receipt(self):
        first = self.stage()
        rows = self.entries()
        self.authorize(self.ref, 2, "deny")
        with self.assertRaisesRegex(PermissionError, "denied"):
            self.stage(revision=2)
        self.assertEqual(self.entries(), rows)
        self.authorize(self.ref, 3)
        self.assertEqual(self.stage(revision=3), first)
        proof, = first["receipts"].values()
        self.assertEqual(proof["event_id"], "fixture-v1-1")
        self.assertEqual(proof["reference_sha256"], digest(self.ref))
        self.db.execute("UPDATE execution_intent_receipt SET body='{}'")
        with self.assertRaisesRegex(ValueError, "RECEIPT_MISMATCH"):
            self.stage(revision=3)
        self.assertEqual(self.entries(), rows)

    def test_unverified_intent_cannot_gain_retroactive_receipt(self):
        proposal, account = self.store.read(self.ref)
        service.stage(self.db, proposal, account=account, expected_sha256=self.ref["input_version"],
                      source_ref=self.ref["sha256"], as_of=at(23))
        with self.assertRaisesRegex(ValueError, "RECEIPT_MISSING"):
            self.stage()
        self.assertEqual(len(self.entries()), 1)

    def stage(self, ref=None, pin=None, clock=23, revision=1):
        ref = self.ref if ref is None else ref
        return service.stage_publication(self.db, store=self.store, reference=ref,
                                         control_path=self.control_path, decision_id=ref["version"], revision=revision,
                                         expected_reference_sha256=pin or digest(ref), as_of=at(clock))

    def entries(self):
        return self.db.execute("SELECT intent_id, source_ref, body, sha256 "
                               "FROM main.execution_intent_review ORDER BY seq").fetchall()

    def test_replay_rechecks_original_authority_after_regrant(self):
        self.stage()
        self.authorize(self.ref, 2)
        row = self.control.execute("SELECT body FROM control_authority_event WHERE seq=1").fetchone()
        original = json.loads(row[0])
        original["source_sha256"] = "9" * 64
        self.control.execute("UPDATE control_authority_event SET body=? WHERE seq=1", (json.dumps(original),))
        self.control.commit()
        with self.assertRaisesRegex(ValueError, "RECEIPT_MISMATCH"):
            self.stage(revision=2)
        self.assertEqual(len(self.entries()), 1)

    def test_replay_rejects_receipt_substituted_from_another_version(self):
        first = self.stage()
        other = self.publish("other")
        key, = first["records"]
        record = first["records"][key]
        alternate = service._receipt_grant(self.control_path, "other", 1, digest(other), at(23))
        body = json.dumps(alternate, sort_keys=True)
        self.db.execute("UPDATE execution_intent_receipt SET body=?,sha256=? WHERE intent_id=?",
                        (body, digest([key, record, body]), key))
        with self.assertRaisesRegex(ValueError, "RECEIPT_MISMATCH"):
            self.stage(other)
        self.assertEqual(self.entries()[0][1], self.ref["sha256"])

    def test_restart_requires_original_decision_even_when_publication_changes(self):
        first = self.stage()
        self.db.commit()
        other = self.publish("other")
        self.db.close()
        self.open(readonly=True)
        self.db.execute("BEGIN")
        self.assertEqual(self.stage(other), first)
        self.control.execute("DELETE FROM control_authority_event WHERE object_key='v1'")
        self.control.commit()
        with self.assertRaisesRegex(ValueError, "RECEIPT_MISMATCH"):
            self.stage(other)
        self.assertEqual(self.db.total_changes, 0)

    def test_receipt_event_key_must_match_authority_record(self):
        self.control.execute("UPDATE control_authority_event SET event_id='unrelated-event'")
        self.control.commit()
        with self.assertRaisesRegex(ValueError, "RECEIPT_AUTHORITY_CHANGED"):
            self.stage()
        self.assertEqual(self.entries(), [])

    def trial_case(self, held=90):
        cash = 200000 - held * 1000
        from domains.execution.journal import IsolatedJournal, PREFIX
        from test_execution_ledger import opening, lot, event
        root = self.enterContext(tempfile.TemporaryDirectory(dir=storage.TEMP, prefix=PREFIX))
        scope = dict(account_id="a", mode="trial", position_id="p", config_id="c", run_id="run",
                     read_at=at(21), available_at=at(21), published_at=at(21))
        start = dict(opening(dict(lot(held, held * 1000, "s"), instrument_id=SID)), **scope,
                     as_of=at(21), instruments={SID: "AAA"}, strategy_ids=["s"], cash_cents=cash)
        book = IsolatedJournal.create(root, start)
        self.addCleanup(book.close)
        lease = book.acquire("first", now=at(21), until=at(25))
        cut = book.snapshot()
        req, snap = fixtures.example(held)
        if held > 100:
            snap["terms"][SID]["limit_price_cents"] = 950
        req.update(mode="trial")
        snap.update(mode="trial", account_version=1, available_cash_cents=cash, source_ref=cut["digest"])
        proof = dict(scope, currency="USD", schema_version="1.0.0", source_version="v1", as_of=at(21))
        statement = dict(proof, source_ref="statement", positions={SID: held}, cash_cents=cash,
                         fees_cents=0, frozen_cents=0, unsettled_cents=0, nav_cents=200000,
                         open_orders={}, fills={})
        marks = [dict(proof, source_ref="quote", instrument_id=SID, price_basis="raw", price_cents=1000)]
        trusted = dict(history_digest=digest([start, []]), authority_digest=digest(statement),
                       marks_digest=digest(marks))
        account = dict(account_id="a", mode="trial", position_id="p", currency="USD",
                       as_of=at(21), valid_until=at(51), version=1, status="reconciled",
                       journal_id=book.reference["journal_id"], snapshot=snap, authority=statement, marks=marks)
        payload = [fixtures.propose(req, snap), account]
        ref = self.store.publish("review", "trial1", digest(payload), payload, writer="isolated-03")
        self.authorize(ref)
        self.db.commit()
        self.change = dict(event(1, "deposit", amount_cents=100), **scope, occurred_at=at(21))
        self.trial_root, self.trial_ref = root, ref
        return dict(journal=book, lease=lease, trusted=trusted, request=req)

    def trial_stage(self, trial, clock=23):
        ref = self.trial_ref
        return service.stage_publication(self.db, store=self.store, reference=ref, trial=trial,
                                         control_path=self.control_path, decision_id=ref["version"], revision=1,
                                         expected_reference_sha256=digest(ref), as_of=at(clock))

    def test_trial_cannot_bypass_current_journal(self):
        trial = self.trial_case()
        self.db.execute("BEGIN IMMEDIATE")
        with self.assertRaisesRegex(ValueError, "TRIAL_JOURNAL_REQUIRED"):
            self.stage(self.trial_ref)
        self.assertFalse(self.entries())
        self.db.rollback()
        with self.assertRaisesRegex(ValueError, "UNVERIFIED_OR_REVISED"):
            self.trial_stage(dict(trial, trusted=dict(trial["trusted"], marks_digest=digest([]))))
        self.assertFalse(self.entries())

    def test_trial_reopen_rejects_old_fence_and_expired_lease(self):
        from domains.execution.journal import IsolatedJournal
        trial = self.trial_case()
        book = IsolatedJournal.reopen(self.trial_root, **trial["journal"].reference)
        self.addCleanup(book.close)
        latest = book.acquire("first", now=at(22), until=at(24))
        with self.assertRaisesRegex(ValueError, "LEASE_LOST"):
            self.trial_stage(trial)
        trial.update(journal=book, lease=latest)
        with self.assertRaisesRegex(ValueError, "LEASE_LOST"):
            self.trial_stage(trial, 24)
        self.assertFalse(self.entries())
        self.assertFalse(self.trial_stage(trial)["execution_eligible"])

    def test_trial_stale_cut_before_receipt_and_on_replay(self):
        trial = self.trial_case()
        receipt = self.trial_stage(trial)
        before = self.entries()
        self.assertEqual(len(before), 1)
        self.db.close()
        self.open()
        self.assertEqual(self.trial_stage(trial), receipt)
        trial["journal"].append(self.change, lease=trial["lease"], expected_version=1, now=at(23))
        with self.assertRaisesRegex(ValueError, "RECHECK_ACCOUNT"):
            self.trial_stage(trial)
        self.assertFalse(self.db.in_transaction)
        self.assertEqual(self.entries(), before)

    def test_trial_late_failure_releases_writer_and_rolls_back(self):
        trial = self.trial_case()
        with patch.object(service, "_bind_receipts", side_effect=RuntimeError("interrupted")):
            with self.assertRaisesRegex(RuntimeError, "interrupted"):
                self.trial_stage(trial)
        self.assertFalse(self.db.in_transaction)
        self.assertFalse(self.entries())
        trial["journal"].append(self.change, lease=trial["lease"], expected_version=1, now=at(23))
        with self.assertRaisesRegex(ValueError, "RECHECK_ACCOUNT"):
            self.trial_stage(trial)
        self.assertFalse(self.entries())

    def pending_trial(self, filled=0, *, cancelled=False, side="BUY"):
        from test_execution_ledger import order, fill, event
        trial = self.trial_case(60 if side == "BUY" else 140)
        book = trial["journal"]
        account = self.store.read(self.trial_ref)[1]
        snap, statement = account["snapshot"], account["authority"]
        req = trial["request"]
        records = [order(20, side, demands={"s": 20}, instrument_id=SID)]
        if filled:
            records.append(fill(filled, side, instrument_id=SID, fee_cents=25, settle_at=at(40)))
        if cancelled:
            records.append(event(len(records)+1, "cancel", order_id="o1", status="confirmed"))
        for seq, row in enumerate(records, 1):
            row.update({k: statement[k] for k in ("run_id", "account_id", "mode", "position_id", "config_id",
                                                 "published_at", "available_at", "read_at")}, occurred_at=at(21))
            cut = book.append(row, lease=trial["lease"], expected_version=seq, now=at(21))
        qty = 20 - filled
        fee = 25 if filled else 0
        held = 60 + filled if side == "BUY" else 140 - filled
        cash = 200000 - held * 1000 - fee
        frozen = qty * 1000 + 100 - fee if side == "BUY" and not cancelled else 0
        unsettled = filled * 1000 - fee if side == "SELL" else 0
        statement.update(positions={SID: held}, cash_cents=cash, fees_cents=fee,
                         frozen_cents=frozen, unsettled_cents=unsettled, nav_cents=200000-fee,
                         open_orders={} if cancelled else {"o1": qty})
        if filled:
            statement["fills"]["f1"] = dict(order_id="o1", instrument_id=SID, side=side, qty=filled,
                                            price_cents=1000, fee_cents=fee)
        req.update(holdings={SID: held})
        sellable = held if side == "BUY" or cancelled else held-qty
        state = "partial" if filled else "open"
        pending = fixtures.pending(qty, order_id="o1", side=side, status=state, available_at=at(21))
        snap.update(account_version=len(records)+1, source_ref=cut["digest"], holdings={SID: held},
                    sellable={SID: sellable}, available_cash_cents=cash-frozen-unsettled,
                    pending=[] if cancelled else [pending])
        report = {k: statement[k] for k in ("run_id", "account_id", "mode", "position_id", "config_id",
                                           "published_at", "available_at", "read_at", "currency",
                                           "schema_version", "source_version", "as_of")}
        detail = dict(instrument_id=SID, side=side, qty=20, price_cents=1000, fee_cents=100,
                      remaining_qty=qty, remaining_fee_cents=100-fee, status=state,
                      fill_ids=["f1"] if filled else [], cancel_pending=False, confirmed_at=at(21), expires_at=at(45))
        report.update(source_ref="order-query", published_at=at(22), available_at=at(22),
                      read_at=at(22), orders={} if cancelled else {"o1": detail})
        account.update(version=len(records)+1, order_report=report)
        trial["trusted"].update(history_digest=digest([book.history()["opening"], records]),
                                authority_digest=digest(statement))
        trial["order_report_sha256"] = digest(report)
        self.pending_payload = [fixtures.propose(req, snap), account]
        self.publish_pending("pending")
        return trial

    def publish_pending(self, name):
        payload = self.pending_payload
        self.trial_ref = self.store.publish("review", name, digest(payload), payload, writer="isolated-03")
        self.authorize(self.trial_ref)

    def test_current_open_order_deducted_once(self):
        trial = self.pending_trial()
        saved = self.trial_stage(trial)
        self.assertEqual(next(iter(saved["records"].values()))["intent"]["qty"], 20)
        self.assertEqual(trial["journal"].snapshot()["frozen_cents"], 20100)
        self.assertFalse(saved["execution_eligible"])

    def test_partial_order_and_restart_preserve_remaining_quantity(self):
        trial = self.pending_trial(5)
        saved = self.trial_stage(trial)
        self.db.close()
        self.open()
        self.assertEqual(self.trial_stage(trial), saved)
        self.assertEqual(len(self.entries()), 1)
        intent = next(iter(saved["records"].values()))["intent"]
        self.assertEqual((intent["qty"], intent["valid_until"]), (20, at(45)))
        self.assertEqual(trial["journal"].snapshot()["available_cents"], 119900)

    def test_order_timeout_and_changed_detail_do_not_free_cash(self):
        trial = self.pending_trial(5)
        report = self.pending_payload[1]["order_report"]
        before = trial["journal"].history()
        for key, value in (("cancel_pending", True), ("side", "SELL"), ("remaining_qty", 14),
                           ("fill_ids", []), ("expires_at", at(30))):
            original = report["orders"]["o1"][key]
            report["orders"]["o1"][key] = value
            self.publish_pending(key)
            with self.assertRaisesRegex(ValueError, "QUERY_PENDING"):
                self.trial_stage(dict(trial, order_report_sha256=digest(report)))
            report["orders"]["o1"][key] = original
        self.assertEqual(trial["journal"].history(), before)
        self.assertFalse(self.entries())

    def test_changed_order_pin_rolls_back_whole_receipt(self):
        trial = self.pending_trial(5, side="SELL")
        with self.assertRaisesRegex(ValueError, "QUERY_PENDING"):
            self.trial_stage(dict(trial, order_report_sha256=digest("other")))
        original = service._bind_receipts

        def change(*args):
            result = original(*args)
            trial["order_report_sha256"] = digest("revised")
            return result

        with patch.object(service, "_bind_receipts", change):
            with self.assertRaisesRegex(ValueError, "QUERY_PENDING"):
                self.trial_stage(trial)
        self.assertFalse(self.entries())
        self.assertEqual(self.db.execute("SELECT count(*) FROM execution_intent_receipt").fetchone(), (0,))

    def test_interruption_then_replay_and_read_only_restart(self):
        first = self.stage()
        self.assertFalse(first["execution_eligible"])
        self.assertEqual(len(self.entries()), 1)
        self.db.close()
        self.open()
        self.assertEqual(self.entries(), [])
        self.db.execute("BEGIN IMMEDIATE")
        self.assertEqual(self.stage(), first)
        self.db.commit()
        rows = self.entries()
        self.db.close()
        self.open(readonly=True)
        self.db.execute("BEGIN")
        self.assertEqual(self.stage(), first)
        self.assertEqual(self.entries(), rows)
        self.assertEqual(self.db.total_changes, 0)
        self.assertEqual(rows[0][1], self.ref["sha256"])

    def test_same_identifier_different_quantity(self):
        first = self.stage()
        more = self.publish("more", held=89)
        previous, changed = (self.store.read(ref)[0]["intents"][0] for ref in (self.ref, more))
        self.assertEqual(previous["intent_id"], changed["intent_id"])
        self.assertEqual((previous["qty"], changed["qty"]), (10, 11))
        with self.assertRaisesRegex(ValueError, "INTENT_CONFLICT"):
            self.stage(more)
        self.assertEqual(first, self.stage())
        self.assertEqual(len(self.entries()), 1)
        self.assertTrue(self.db.in_transaction)

    def test_identical_payload_new_version_preserves_original_reference(self):
        first = self.stage()
        again = self.publish("other")
        self.assertNotEqual(again["sha256"], self.ref["sha256"])
        self.assertEqual(self.stage(again), first)
        self.assertEqual(self.entries()[0][1], self.ref["sha256"])

    def test_wrong_writer_or_version_cannot_replace_authority(self):
        other = self.publish("other")
        with self.assertRaisesRegex(ValueError, "PUBLICATION_REFERENCE"):
            self.stage(other, pin=digest(self.ref))
        with self.assertRaisesRegex(ValueError, "PUBLICATION_SCOPE"):
            self.stage(self.publish("unauthorized", writer="other"))
        with self.assertRaisesRegex(ValueError, "RECHECK_ACCOUNT"):
            self.stage(self.publish("revised", account_version=4))
        self.assertEqual(self.entries(), [])

    def test_changed_publication_before_readback_rolls_back(self):
        original = self.store.read
        calls = []
        def changing(ref):
            payload = original(ref)
            if calls:
                payload[1]["version"] += 1
            calls.append(ref)
            return payload
        with patch.object(self.store, "read", side_effect=changing):
            with self.assertRaisesRegex(ValueError, "PUBLICATION_CHANGED"):
                self.stage()
        self.assertEqual(len(calls), 2)
        self.assertEqual(self.entries(), [])
        self.assertTrue(self.db.in_transaction)
        self.assertEqual(len(self.stage()["records"]), 1)

    def test_missing_publication_does_not_create_journal_rows(self):
        with patch("os.link", side_effect=InterruptedError):
            with self.assertRaises(InterruptedError):
                self.publish("failed")
        with self.assertRaises(FileNotFoundError):
            self.store.lookup("review", "failed", self.ref["input_version"])
        self.assertEqual(self.entries(), [])
        self.assertFalse(self.stage()["execution_eligible"])

    def test_journal_shadow_cannot_pass_readback(self):
        self.db.execute("CREATE TEMP TABLE execution_intent_review AS SELECT * FROM main.execution_intent_review")
        with self.assertRaisesRegex(ValueError, "INTENT_REGISTER"):
            self.stage()
        self.assertEqual(self.entries(), [])

    def test_stale_account_and_no_transaction(self):
        with self.assertRaisesRegex(ValueError, "STALE_ACCOUNT"):
            self.stage(clock=51)
        self.db.rollback()
        with self.assertRaisesRegex(ValueError, "CALLER_TRANSACTION_REQUIRED"):
            self.stage()
        self.assertEqual(self.entries(), [])


def cost_sample():
    """Two reconciled periods after opening. No order service or real data."""
    import test_execution_execution_review as fx
    import test_performance_valuation as pv
    import test_performance_returns as pf
    from domains.execution import ledger
    from domains.performance.valuation import value_account

    book, at = fx.book, fx.at
    start=dict(book.opening(),strategy_ids=['long'])
    events=[book.order(),book.fill()]
    audits=[]
    for m in [0,10,20]:
        snapshot=book.cut(start,events if m else [],m)
        marks=[dict(book.quote(), **book.proof('mark',m), as_of=at(m))] if m else []
        if m:
            statement=dict(book.statement(),**book.proof('statement',m+1),as_of=at(m))
        else:
            statement=dict(book.proof("start",1),as_of=at(0),positions={},cash_cents=100000,fees_cents=0,
                         frozen_cents=0,unsettled_cents=0,nav_cents=100000,open_orders={},fills={})
        trusted=dict(history_digest=digest([start,events if m else []]),authority_digest=digest(statement),marks_digest=digest(marks))
        audits.append(ledger.reconcile(start,events if m else [],snapshot=snapshot,authority=statement,marks=marks,
                                       checked_at=at(m+2),trusted=trusted))
    frames=[dict(fx.frame(i+1),opening_audit=audits[i],audit=audits[i+1]) for i in range(2)]
    manifest=pv.manifest(audits)|book.SCOPE|dict(ledger_id=digest(book.SCOPE),available_at=at(24),fee_ref="fees:1")
    series=value_account(start,events,audits,manifest=manifest,trusted={"manifest":digest(manifest)},as_of=at(25))
    rule=pf.convention(series,frequency="irregular")
    orig=fx.evaluate(*frames)
    receipts={r['period_id']:fx.proof(r) for r in orig['periods']}
    receipts['2'].update(fees_cents=0,net_cents=0,delay_cost_cents={"1":0})
    scenarios=[dict(name="base",extra_bps=0,delay_sessions=0),dict(name="dearer",extra_bps=25,delay_sessions=0),dict(name="late",extra_bps=25,delay_sessions=1)]
    return dict(schedule=fx.schedule(frames), records={f["period_id"]:f for f in frames},
                series=series, convention=rule, proofs=receipts, scenarios=scenarios, as_of=at(50))


class CostDelivery(unittest.TestCase):
    def setUp(self):
        self.sample = cost_sample()
        self.sample["proofs"]["1"]["net_cents"] = -100

    def review(self, expected=None):
        return service.review_cost_periods(self.sample, expected_sha256=expected or digest(self.sample))

    def revise_series(self):
        series = self.sample["series"]
        series["digest"] = digest({k:v for k,v in series.items() if k != "digest"})

    def test_net_is_already_after_fee(self):
        before = deepcopy(self.sample)
        result = self.review()
        self.assertEqual(before, self.sample)
        self.assertEqual(result["performance"]["cumulative_net_return"], "-0.001")
        self.assertIsNone(result["performance"]["annualized_return"])
        self.assertEqual(result["costs"]["scenario_net_cents"], {"base":-100, "dearer":-110, "late":-120})
        self.assertEqual(result["costs"]["covered"], 2)
        self.assertEqual(result["costs"]["details"][0]["fees_cents"], 100)
        self.assertEqual(result["costs"]["tradability"], "unverified")
        self.assertFalse(result["execution_eligible"])

    def test_positive_claim_cannot_hide_fee_loss(self):
        self.sample["proofs"]["1"]["net_cents"] = 12
        with self.assertRaisesRegex(ValueError, "COST_NET"):
            self.review()

    def test_moved_costs_between_periods(self):
        self.sample["proofs"]["1"]["net_cents"] = 0
        self.sample["proofs"]["2"]["net_cents"] = -100
        with self.assertRaisesRegex(ValueError, "COST_NET"):
            self.review()

    def test_revision_after_pin(self):
        pin = digest(self.sample)
        self.sample["scenarios"][1]["extra_bps"] += 1
        with self.assertRaisesRegex(ValueError, "COST_REVISION"):
            self.review(pin)

    def test_missing_cost_stays_excluded(self):
        del self.sample["proofs"]["1"]
        result = self.review()["costs"]
        self.assertEqual(result["covered"], 1)
        self.assertEqual(result["excluded"][0]["period_id"], "1")
        self.assertEqual(result["scope"], "observed_only")

    def test_changed_statement(self):
        self.sample["series"]["points"][1]["audit_digest"] = digest("unrelated")
        self.revise_series()
        with self.assertRaisesRegex(ValueError, "COST_CUT"):
            self.review()

    def test_shared_account_scope(self):
        self.sample["series"]["strategy_ids"].append("short")
        self.revise_series()
        with self.assertRaisesRegex(ValueError, "COST_SCOPE"):
            self.review()

    def test_wrong_fill_or_duplicate(self):
        fills = self.sample["series"]["periods"][0]["segments"][0]["fills"]
        fills.append(deepcopy(fills[0]))
        self.revise_series()
        with self.assertRaisesRegex(ValueError, "COST_FILLS"):
            self.review()

    def test_missing_or_revised_frame(self):
        self.sample["records"]["2"]["target_qty"].clear()
        with self.assertRaisesRegex(ValueError, "COST_CHAIN"):
            self.review()

    def test_proof_before_valuation(self):
        self.sample["proofs"]["1"]["available_at"] = self.sample["series"]["as_of"]
        with self.assertRaisesRegex(ValueError, "COST_TIME"):
            self.review()


import test_execution_execution_review as fixed16
import test_quant_targets as manual
from test_execution_ledger import at as clock16, A as ASSET16
from domains.quant import targets
from domains.execution import exposure


def manual_target_example():
    req = manual.request(weight="0.10", cash="0.90")
    req.update(
        account_id="account1",
        config_id="config1",
        mode="paper_simulation",
        route="quant",
        position_id="pos1",
        nav="1000.00",
        universe_sha256=digest([ASSET16]),
        decision_at=clock16(0),
        earliest_execution_at=clock16(2),
        valid_until=clock16(9),
    )
    req["legs"][0].update(instrument_id=ASSET16, judgment_ref=None)
    p = targets.build(req)
    refs = manual.records(p)
    for body in refs.values():
        body.update(account_id="account1", instrument_id=ASSET16)
        if "intent_id" in body:
            body["intent_id"] = "o1"
    refs["receipt"].update(position_id="pos1", at=clock16(0))
    refs["order"].update(quantity=4, at=clock16(1))
    refs["fills"].update(price="10.00", fees="1.00", at=clock16(2))
    refs["book"].update(fees="1.00", as_of=clock16(10))
    return req, p, refs


def incident16(stop=False):
    account = dict(
        account_id="account1",
        mode="paper_simulation",
        currency="USD",
        position_id="pos1",
        positions=[],
        pending=[],
        status="reconciled",
        as_of=clock16(0),
        available_at=clock16(0),
        valid_until=clock16(9),
    )
    health = dict(
        account_id="account1",
        mode="paper_simulation",
        currency="USD",
        position_id="pos1",
        available_at=clock16(0),
        valid_until=clock16(9),
        source_ref="health",
        connected=True,
        stop=stop,
        data_fresh=True,
        unknown_order_ids=[],
        plan=dict(
            owner="risk",
            action="pause_and_review",
            recovery="manual_review",
            source_ref="plan",
            effective_at=clock16(0),
            expires_at=clock16(12),
        ),
    )
    return account, health, dict(account=digest(account), health=digest(health))


def fixture_fault_review(stop=False):
    a, h, pins = incident16(stop)
    return exposure.assess_faults(h, account=a, trusted=pins, as_of=clock16(0))


def target_example(*, action="partial"):
    req, packet, refs = manual_target_example()
    frame = fixed16.frame()
    frame.update(
        target_id=req["decision_id"],
        target_sha256=packet["sha256"],
        target_qty={ASSET16: 10},
        risk_sha256=digest(fixture_fault_review()),
    )
    import test_execution_ledger as tx
    import test_execution_fills as opening_fixtures
    import test_execution_admission as policy_fixtures
    import test_execution_exposure as risk_fixtures
    from domains.execution import orders, ledger

    a, t = ASSET16, clock16
    opening = tx.opening()
    start_stmt = dict(tx.proof("start", 0), as_of=t(0), positions={}, cash_cents=100000,
                      fees_cents=0, frozen_cents=0, unsettled_cents=0, nav_cents=100000,
                      open_orders={}, fills={})

    def cut(events, st, marks, minute, read):
        opts = dict(authority=st, marks=marks, trusted=dict(
            history_digest=digest([opening, events]), authority_digest=digest(st), marks_digest=digest(marks)))
        audit = ledger.reconcile(opening, events, snapshot=tx.cut(opening, events, minute),
                                 checked_at=t(read), **opts)
        return audit, opts

    frame["opening_audit"], first = cut([], start_stmt, [], 0, 0)
    book = frame["opening_audit"]["snapshot"]
    report = dict(strategy_version=1, judgment_id=None, judgment_version=None,
                  judgment_ref=None, report_ref="pretrade")
    snap = dict({key: req[key] for key in orders._SCOPE.split()}, run_id=frame["run_id"],
                source_ref=book["digest"], account_version=book["account_version"], policy_id=frame["policy_id"],
                as_of=t(0), valid_until=t(9), holdings={}, sellable={}, available_cash_cents=book["available_cents"],
                pending=[], active_refs={req["legs"][0]["score_ref"]: t(9)}, reports={a: report},
                terms={a: dict(price_cents=1000, limit_price_cents=1000, fee_cents=100)})
    proposal = orders.target_orders(packet, expected=req, snapshot=snap, as_of=t(1))
    intent = proposal["intents"][0]
    oid = "other" if action == "identity" else intent["intent_id"]
    raw = [tx.order(qty=10, order_id=oid)]
    no_fill = action == "limit"
    if no_fill:
        st = dict(start_stmt, **tx.proof("statement", 11), as_of=t(10),
                  frozen_cents=10100, open_orders={oid: 10})
        marks = []
        frame.update(costs={}, fill_cost_inputs={})
        refs["fills"].update(quantity=0, price=None, fees="0.00", reason="price_limit")
        refs["book"].update(quantity=0, fees="0.00")
    else:
        raw.append(tx.fill(order_id=oid))
        st = dict(tx.statement(), **tx.proof("statement", 11), as_of=t(10))
        st["fills"]["f1"]["order_id"] = oid
        if action == "cancel":
            raw.append(tx.event(3, "cancel", order_id=oid, status="confirmed"))
        else:
            st.update(open_orders={oid: 6}, frozen_cents=6000)
        marks = [tx.quote()]
    frame["audit"], last = cut(raw, st, marks, 10, 12)
    frame["orders"] = {oid: dict(frame["orders"]["o1"], qty=10, target_id=req["decision_id"],
                                 risk_sha256=frame["risk_sha256"])}
    for rec in refs.values():
        if "intent_id" in rec:
            rec["intent_id"] = oid
    refs["order"]["quantity"] = 10
    op = opening_fixtures.opening(intent)
    op["risk"].update(as_of=t(2), valid_until=t(8))
    op["quote"].update(instrument_id=a, observed_at=t(2), available_at=t(2), received_at=t(2),
                       valid_until=t(8), executable_qty=4, price_cents=1001 if no_fill else 1000)
    op["model"].update(available_at=t(0), effective_at=t(0), valid_until=t(9))
    op["session"].update(open=t(2), close=t(40), available_at=t(0))
    pins = opening_fixtures.pins(op)
    del op["intent"]
    op.update(trusted=pins, as_of=t(2))
    origin = dict(snapshot=snap, proposal=proposal, opening_checks={intent["intent_id"]: op})
    p = policy_fixtures.policy("long", account_id="account1", mode="paper_simulation", config_id="config1",
                               confirmed_at=t(0), effective_at=t(0), available_at=t(0),
                               expires_at=t(40), max_quote_age_seconds=300)
    quotes = {} if no_fill else {a: risk_fixtures.quote(
        a, source_ref="quote:1", observed_at=t(10), available_at=t(10), received_at=t(10), valid_until=t(40))}
    closing_risk = dict(as_of=t(12), valid_until=t(40), peak_nav_cents=100000, policies=[p], quotes=quotes,
                        trusted=dict(policies={"long": digest(p)}, quotes={k: digest(v) for k, v in quotes.items()}),
                        audit_sha256=digest(frame["audit"]))
    schedule = fixed16.schedule([frame])
    slot = schedule[0]
    slot.update(decision_id=req["decision_id"])
    account, health, _ = incident16()
    slots = [
        dict(decision_id=req["decision_id"], decision_at=req["decision_at"], request_sha256=digest(req))
    ]
    window = targets.audit_window(slots, lambda _: dict(request=req, packet=packet))
    source = dict(
        health=health,
        account=account,
        checks={ASSET16: refs},
        as_of=clock16(0),
        versions={
            k: frame[k]
            for k in (
                "rules_sha256",
                "license_sha256",
                "quote_sha256",
                "data_version",
                "policy_id",
                "run_id",
            )
        },
    )
    source.update(order_origin=origin, journal=dict(opening=opening, events=raw, start=first, end=last),
                  closing_risk=closing_risk)
    return schedule, {"1": frame}, window, {"1": source}


class TargetExecutionReview(unittest.TestCase):
    def setUp(self):
        self.schedule, self.frames, self.window, self.sources = target_example()
        self.f = self.frames["1"]
        self.s = self.sources["1"]
        self.refs = self.s["checks"][ASSET16]

    def run_check(self, *, refresh=True, **kw):
        if refresh:
            for slot in self.schedule:
                if slot["period_id"] in self.frames:
                    slot["sha256"] = digest(self.frames[slot["period_id"]])
        pins = {k: digest(v) for k, v in self.sources.items()}
        args = dict(
            schedule=self.schedule,
            window=self.window,
            as_of=clock16(50),
            expected_sha256=digest([self.schedule, self.window, pins]),
            source_pins=pins,
            read=self.frames.get,
            read_source=self.sources.get,
        )
        return service.review_target_periods(**(args | kw))

    def gap(self, field, **kw):
        report = self.run_check(**kw)
        self.assertFalse(report["complete"])
        self.assertEqual((report["required"], report["covered"]), (1, 0))
        self.assertEqual(report["periods"][0]["status"], "gap")
        self.assertIn(field, report["periods"][0]["reason"])
        self.assertFalse(report["execution_eligible"])

    def test_partial_uses_actual_four_not_target_ten(self):
        self.schedule, self.frames, self.window, self.sources = target_example(action="identity")
        self.gap("TARGET_ORIGINAL_ORDER")
        self.setUp()
        self.schedule, self.frames, self.window, self.sources = target_example(action="cancel")
        cancelled = self.run_check()["periods"][0]["sources"]["order_review"]
        self.assertEqual(cancelled["frozen_cents"], 0)
        self.assertEqual(next(iter(cancelled["orders"].values()))["released"], 6)
        self.schedule, self.frames, self.window, self.sources = target_example(action="limit")
        limit = self.run_check()["periods"][0]
        self.assertEqual(limit["status"], "no_fill")
        self.assertFalse(limit["sources"]["post_trade_risk"]["positions"])
        self.setUp()
        del self.s["journal"]
        self.gap("TARGET_ORIGIN_REQUIRED")
        self.setUp()
        marks = self.s["closing_risk"]
        marks["quotes"].clear()
        marks["trusted"]["quotes"].clear()
        partial = self.run_check()
        self.assertFalse(partial["complete"])
        self.assertEqual(partial["covered"], 0)
        risk = partial["periods"][0]["sources"]["post_trade_risk"]
        self.assertIsNone(risk["nav_cents"])
        self.assertEqual(risk["uncovered"][0]["qty"], 4)
        self.setUp()
        row = self.run_check()["periods"][0]
        self.assertEqual(row["status"], "partial_fill")
        self.assertEqual(row["sources"]["order_review"]["frozen_cents"], 6000)
        self.assertEqual(row["sources"]["post_trade_risk"]["deviations"][0]["delta_qty"], -6)
        result = self.run_check()
        self.assertTrue(result["complete"], result)
        self.assertFalse(result["execution_eligible"])
        self.assertEqual(
            result["periods"][0]["differences"][ASSET16], {"start": 0, "target": 10, "actual": 4, "gap": 6}
        )
        self.assertEqual(result["periods"][0]["sources"]["target"], self.f["target_sha256"])
        self.assertEqual(result["periods"][0]["sources"]["risk"], self.f["risk_sha256"])
        self.assertEqual(result, self.run_check())
        self.assertEqual(digest({k: v for k, v in result.items() if k != "digest"}), result["digest"])

    def test_freeze_cannot_hide_quantity_change(self):
        self.f["target_qty"][ASSET16] = 4
        self.gap("TARGET_QUANTITY")

    def test_freeze_cannot_replace_target_digest(self):
        self.f["target_sha256"] = digest("other_packet")
        self.gap("TARGET_IDENTITY")

    def test_stop_cannot_create_new_order(self):
        self.s["health"]["stop"] = True
        self.f["risk_sha256"] = digest(fixture_fault_review(True))
        self.f["orders"][self.refs["order"]["intent_id"]]["risk_sha256"] = self.f["risk_sha256"]
        self.gap("PAUSED_WITH_NEW_ORDER")

    def test_prior_period_cannot_replace_missing_source(self):
        self.sources.clear()
        self.gap("MISSING_TARGET_SOURCE")

    def test_unknown_risk_hash(self):
        self.s["health"]["unknown_order_ids"] = ["o9"]
        self.gap("RISK_REVISION")

    def test_wrong_fee_even_when_book_and_fill_claim_same_value(self):
        self.refs["book"]["fees"] = self.refs["fills"]["fees"] = "0.00"
        self.gap("TARGET_FEE")

    def test_wrong_order_is_not_sufficient_even_if_matched_by_instrument(self):
        for k in ("book", "fills", "order"):
            self.refs[k]["intent_id"] = "other"
        self.gap("TARGET_ORDER")

    def test_unrelated_account(self):
        self.s["account"]["account_id"] = "other"
        self.gap("TARGET_ACCOUNT")

    def test_wrong_licence(self):
        self.s["versions"]["license_sha256"] = digest("other terms")
        self.gap("TARGET_VERSION")

    def test_changed_source_at_read(self):
        self.gap("TARGET_SOURCE_REVISION", read_source=lambda k: dict(self.s, health=None))

    def test_changed_record_after_freezing(self):
        self.f["target_qty"][ASSET16] = 4
        self.gap("REVISED_PERIOD", refresh=False)

    def test_lost_score_evidence(self):
        self.window["periods"][0].update(status="gap", reason="NO_SCORE")
        self.window["covered"] = 0
        self.gap("NO_SCORE")

    def test_bad_window_pin(self):
        with self.assertRaisesRegex(ValueError, "TARGET_WINDOW_REVISION"):
            self.run_check(expected_sha256=digest("other window"))

    def test_incomplete_period_remains_in_denominator(self):
        self.schedule.append(
            dict(
                self.schedule[0],
                period_id="2",
                decision_id="run-2",
                start=clock16(10),
                end=clock16(20),
                sha256=digest(None),
            )
        )
        self.window["required"] = 2
        self.window["periods"].append(dict(status="gap", decision_id="run-2", reason="NO_SCORE"))
        result = self.run_check()
        self.assertEqual([r["status"] for r in result["periods"]], ["partial_fill", "gap"])
        self.assertEqual((result["required"], result["covered"], result["complete"]), (2, 1, False))

    def test_wrong_execution_price(self):
        self.refs["fills"]["price"] = "10.01"
        self.gap("TARGET_FILL_PRICE")

    def test_order_before_risk_observation(self):
        self.s["as_of"] = clock16(2)
        self.f["orders"][self.refs["order"]["intent_id"]]["risk_sha256"] = self.f["risk_sha256"] = digest(
            exposure.assess_faults(
                self.s["health"], account=self.s["account"], trusted=incident16()[2], as_of=clock16(2)
            )
        )
        self.gap("TARGET_ORDER_TIME")

    def test_stale_execution_time_even_if_aggregated_price_matches(self):
        self.refs["fills"]["at"] = clock16(3)
        self.gap("TARGET_FILL_TIME")

    def test_wrong_starting_nav(self):
        req = deepcopy(self.window["periods"][0]["target"]["request"])
        req["nav"] = "1001.00"
        new = targets.build(req)
        self.window["periods"][0].update(target=new, request_sha256=digest(req))
        self.f["target_sha256"] = new["sha256"]
        for part in self.refs.values():
            part["target_sha256"] = new["sha256"]
        self.gap("TARGET_NAV")

    def test_ledger_must_match_transaction_by_strategy(self):
        row = self.f["audit"]["snapshot"]
        row["orders"][self.refs["order"]["intent_id"]]["demands"] = {"short": 10}
        self.gap("TARGET_ORDER")

    def test_out_of_window_order(self):
        self.refs["book"]["as_of"] = clock16(11)
        self.gap("TARGET_CLOSE")

    def test_malformed_receipt_cannot_hide_later_records(self):
        del self.refs["receipt"]
        self.gap("MISSING_TARGET_CHECK")

    def test_receipt_after_risk_review(self):
        self.refs["receipt"]["at"] = clock16(1)
        self.gap("TARGET_ORDER_TIME")

    def test_same_period_with_other_decision(self):
        self.schedule[0]["decision_id"] = "other"
        self.gap("TARGET_IDENTITY")

    def test_window_changed_while_reading(self):
        def replacement(key):
            self.window["periods"][0]["decision_at"] = clock16(4)
            return self.frames[key]

        with self.assertRaisesRegex(ValueError, "TARGET_WINDOW_REVISION"):
            self.run_check(read=replacement)


def scored_example(q):
    from domains.execution import ledger

    window = q.audit()
    first, second = window["periods"]
    req = first["target"]["request"]
    start, end = first["decision_at"], second["decision_at"]
    position = req["position_id"]
    identity = dict(account_id="acct", mode="trial", currency="USD", position_id=position)

    def proof(cut, ref):
        return dict(
            identity,
            run_id="review",
            config_id="cfg1",
            schema_version="1.0.0",
            source_ref=ref,
            source_version="v1",
            available_at=cut,
            published_at=cut,
            read_at=cut,
            as_of=cut,
        )

    opening = dict(
        proof(start, "initial"),
        calendar_ref="cal",
        cost_method="FIFO",
        cash_cents=100000,
        instruments={"C": "CC", "D": "DD"},
        strategy_ids=["long"],
        lots=[],
        orders=[],
        unsettled=[],
    )

    def cut(when):
        view = ledger.replay(opening, [], event_upper_seq=0, as_of=when)
        statement = dict(
            proof(when, "statement-" + when),
            positions={},
            fills={},
            open_orders={},
            fees_cents=0,
            cash_cents=100000,
            frozen_cents=0,
            unsettled_cents=0,
            nav_cents=100000,
        )
        return ledger.reconcile(
            opening,
            [],
            snapshot=view,
            authority=statement,
            marks=[],
            checked_at=when,
            trusted=dict(
                history_digest=digest([opening, []]),
                authority_digest=digest(statement),
                marks_digest=digest([]),
            ),
        )

    point = first["checkpoint"]
    before = first["target"]["sha256"]
    acct = dict(
        identity,
        positions=[],
        pending=[],
        status="reconciled",
        as_of=start,
        available_at=start,
        valid_until=end,
    )
    health = dict(
        identity,
        source_ref="incident",
        available_at=start,
        valid_until=end,
        connected=True,
        data_fresh=True,
        stop=True,
        unknown_order_ids=[],
        plan=None,
    )
    risk = exposure.assess_faults(
        health, account=acct, as_of=point, trusted=dict(account=digest(acct), health=digest(health))
    )
    versions = dict(
        run_id="review",
        policy_id="policy",
        data_version="d1",
        quote_sha256=digest("quotes"),
        rules_sha256=digest("rules"),
        license_sha256=digest("trial"),
    )
    frame = dict(
        versions,
        target_id="r6",
        target_sha256=before,
        period_id="p6",
        strategy_id="long",
        strategy_version=1,
        risk_sha256=digest(risk),
        opening_audit=cut(start),
        audit=cut(end),
        available_at=end,
        target_qty={"C": 50, "D": 50},
        orders={},
        costs={},
    )
    checks = {}
    for sid in ("C", "D"):
        evidence = dict(
            receipt=dict(accepted=True, prior_qty=0, position_id=position, at=start),
            order=dict(quantity=0, side="buy", intent_id="no-order-" + sid, at=point),
            fills=dict(
                quantity=0, fees="0.00", intent_id="no-order-" + sid, at=point, price=None, reason="stop"
            ),
            book=dict(quantity=0, fees="0.00", intent_id="no-order-" + sid, as_of=end),
        )
        checks[sid] = {
            k: dict(
                v,
                kind=k,
                source_ref=sid + "-" + k,
                target_sha256=before,
                account_id="acct",
                instrument_id=sid,
            )
            for k, v in evidence.items()
        }
    source = dict(
        account=acct,
        health=health,
        checks=checks,
        versions=versions,
        as_of=point,
        receipt=q.records["r6"]["receipt"],
        policy=q.records["r6"]["proposal"]["policy"],
    )
    slot = dict(
        account_id="acct",
        mode="trial",
        config_id="cfg1",
        strategy_id="long",
        strategy_version=1,
        period_id="p6",
        start=start,
        end=end,
        decision_id="r6",
        sha256=digest(frame),
    )
    schedule = [
        slot,
        dict(slot, start=end, end=q.now, decision_id="r13", period_id="p13", sha256=digest(None)),
    ]
    return schedule, window, {"p6": source}, {"p6": frame}


class ScoredExecutionReview(unittest.TestCase):
    def setUp(self):
        import test_quant_integration as reviewed

        q = reviewed.ScoredWindowTests()
        self.addCleanup(q.doCleanups)
        q.setUp()
        self.q = q
        self.schedule, self.w, self.src, self.frames = scored_example(q)

    def report(self):
        pins = {k: digest(v) for k, v in self.src.items()}
        before = self.q.db.total_changes
        r = service.review_target_periods(
            schedule=self.schedule,
            window=self.w,
            source_pins=pins,
            expected_sha256=digest([self.schedule, self.w, pins]),
            as_of=self.q.now,
            read=self.frames.get,
            read_source=self.src.get,
        )
        self.assertEqual(self.q.db.total_changes, before)
        self.assertTrue(self.q.db.in_transaction)
        self.assertFalse(r["complete"] or r["execution_eligible"])
        self.assertEqual(r["required"], 2)
        return r

    def test_stopped_with_no_order_and_missing_period(self):
        r = self.report()
        first, missing = r["periods"]
        self.assertEqual((r["covered"], first["status"], missing["status"]), (1, "no_fill", "gap"), r)
        self.assertTrue(first["sources"]["pause_new"])
        self.assertEqual(first["differences"]["C"]["gap"], 50)
        self.assertEqual(missing["reason"], "MISSING_PERIOD")

    def test_wrong_period_id(self):
        self.w["periods"][0]["period_id"] = "p13"
        self.assertEqual(self.report()["periods"][0]["reason"], "TARGET_IDENTITY")

    def test_revised_receipt(self):
        self.src["p6"]["receipt"]["status"] = "replaced"
        self.assertEqual(self.report()["periods"][0]["reason"], "SCORED_TARGET_REVISION")

    def test_revised_policy(self):
        self.src["p6"]["policy"]["config_id"] = "other"
        self.assertEqual(self.report()["periods"][0]["reason"], "SCORED_TARGET_REVISION")

    def test_withdrawn_permission_after_initial_check(self):
        for right in self.q.rights["r6"]["scores"].values():
            right["withdrawn_at"] = self.q.slots[0]["checkpoint"]
        self.w = self.q.audit()
        self.assertEqual(self.w["covered"], 1)
        self.assertEqual(self.report()["covered"], 0)

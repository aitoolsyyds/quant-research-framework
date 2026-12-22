"""Reopen an isolated journal after closing the writer. No business run or access change."""
from contextlib import closing
from datetime import UTC, datetime
import hashlib
import json
import sqlite3
import unittest
from unittest.mock import patch
from urllib.parse import urlencode

import serve
import test_acceptance_evidence as fx
import test_control_boot as boot
from domains.control import service
from domains.control.contracts import digest
from domains.portal import account, host, routes


def now():
    return datetime.now(UTC).isoformat()


def path(state, pin, ext="json"):
    return state / ("portal-" + pin + "." + ext)


def put(state, value):
    pin = digest(value)
    with path(state, pin).open("x") as f:
        json.dump(value, f, sort_keys=True)
    return pin


def record(state, manifest):
    refs = manifest["inputs"]
    task = dict(task_id=manifest["task_id"], category="test", business_key=manifest["run_id"],
                goal="Only closed fixtures", scope=manifest["scope"], input_refs=list(refs),
                input_sha256=digest(refs) if len(refs) > 1 else next(iter(refs.values())),
                config_sha256=manifest["config"]["digest"], config_version=manifest["config"]["version"])
    service.dispatch("tasks.submit", task, state=state, write=True)
    return service.dispatch("contracts.record_run", manifest, state=state, write=True)


def bundle(state, *, change_task=None, attach=True, metadata=None):
    serve.main(["--initialize", "--state-dir", str(state)])
    with closing(fx.conn()) as db, closing(fx.conn()) as logs:
        args, base, packets, facts = fx.c.setup(db)
        args["trusted"]["task_runs"] = {}
        if attach:
            src, val, pins = fx.experiment(base)
            if put(state,src) != pins["archive"] or put(state,val) != pins["validation"]:
                raise AssertionError("unverified experiment fixture")
            args["trusted"]["experiments"] = {"ex": pins}
            fx.contracts.install(logs)
            for key in ("done", "failure"):
                m = fx.task(logs, base, key, key == "failure")["manifest"]
                if change_task and key == "done":
                    change_task(m)
                args["trusted"]["task_runs"][key] = digest(record(state, m))
        if metadata:
            args["trusted"]["component_index"] = metadata
        for packet in packets.values():
            put(state, packet)
        inputs = {account.SOURCE: put(state, args["trusted"])}
        docs, terms = {}, {}
        for item in args["current"]["sources"].values():
            for card_id in item["references"]:
                card = fx.m.judgment.current(db, card_id, at=base["started_at"])
                for fact in card["card"]["review"]["facts"] + card["card"]["review"]["inferences"]:
                    docs[fact["id"]] = args["host"]["resolve"](fact["id"])
                v = card["version"]
                terms[card_id] = {str(v): args["host"]["review_terms"](card_id, v, base["started_at"])}
        db.commit()
        journal = db.serialize()
    pin = hashlib.sha256(journal).hexdigest()
    with path(state, pin, "sqlite3").open("xb") as f:
        f.write(journal)
    records = dict(documents=docs, terms=terms, context_evidence=facts, journal_sha256=pin,
                   published_at=now(), inputs_sha256=inputs[account.SOURCE],
                   **{k: args[k] for k in ("current", "prior", "statuses", "config")})
    inputs[host.RECORDS] = put(state, records)
    return inputs, records, args["trusted"]


def fixture_decision(state, row, kind, *, revoked=False):
    if not state.is_relative_to(host.storage.guard.ROOT / ".临时计算"):
        raise AssertionError("permission scenarios only in temporary test directories")
    ref = dict(decision_id="fixture-" + kind, revision=2 if revoked else 1)
    claims = dict(ref, disposition="revoke" if revoked else "grant", actor="isolated-fixture",
                  subject=row["account_id"], scope="portal." + kind, currency=row["currency"],
                  object_id=row["run_id"], object_version=digest(row), max_minor=0,
                  issued_at=now(), valid_from=now(), expires_at="2099-01-01T00:00:00Z", source_sha256=digest(ref))
    service.import_decision("fixture:" + digest(ref), verifier=lambda _:claims, state=state)
    return ref


def register(state, refs, *, expire=False, omit_records=False, edit=None, without_grant=False):
    row = host.build_candidate(state, refs)
    pin = put(state, row)
    proof = host.verify_candidate(state, refs, pin)
    access = dict(run_id=row["run_id"], account_id=row["account_id"], status="active",
                  snapshot_sha256=pin, effective_at=row["published_at"], last_verified_at=proof["checked_at"],
                  expires_at=now() if expire else "2099-01-01T00:00:00Z", permissions=["read", "export"])
    if not without_grant:
        access["decision_refs"] = {k:fixture_decision(state,row,k) for k in ("read","export")}
    copied = dict(refs, ledger=row["source_ledger_sha256"])
    if omit_records:
        copied.pop(host.RECORDS)
    m = dict(schema_version="1.0.0", component="Portal", task_id="frozen", run_id=row["run_id"],
             source_ref="fixture", as_of=now(), code_version="host", scope=row["scope"],
             config=dict(version=row["config_id"], digest=row["config_sha256"]),
             sample_window=[row["started_at"],row["valuation_at_utc"]], command=["test"],
             ledger=dict(ledger_id=row["ledger_id"], event_upper_seq=row["event_upper_seq"],
                         digest=row["ledger_snapshot_sha256"]), inputs=copied, environment={"test":"only"},
             artifacts={"portal.snapshot":pin, "portal.access":put(state, access), account.REVIEW:put(state, proof)},
             evidence_ref="fixture", feedback_ids=[], exit_code=0)
    if edit:
        edit(m)
    record(state, m)
    return row, proof, pin


class HostReview(unittest.TestCase):
    setUp = boot.IsolatedBoot.setUp
    boot = boot.IsolatedBoot.boot

    def prepare(self, **kw):
        self.refs, self.records, self.trusted = bundle(self.state, **kw)
        self.db = path(self.state, self.records["journal_sha256"], "sqlite3")

    def build(self):
        return host.build_candidate(self.state, self.refs)

    def verify(self, pin):
        return host.verify_registered(self.state, "run1", "account1", pin)

    def test_reopen_current_and_failed_records_after_writer_exit(self):
        self.prepare()
        row, proof, pin = register(self.state, self.refs)
        before = boot.snapshot(self.state)
        self.assertEqual(self.verify(pin), dict(status="matched_records", business="unverified",
                         execution_eligible=False, review_sha256=digest(proof), snapshot_sha256=pin))
        self.assertEqual({r["status"] for r in row["pages"]["infrastructure"]}, {"recorded", "failed"})
        self.assertEqual(row["pages"]["quant"][0]["experiment_id"], "ex")
        self.assertEqual(row["pages"]["evolution"][0]["result"], "retain_for_review")
        self.assertEqual(len(row["pages"]["macro"]), 9)
        self.assertEqual(len(row["pages"]["research"]), 2)
        self.assertEqual(row, self.build())
        self.assertEqual(boot.snapshot(self.state), before)

    def test_later_task_pause_does_not_change_historical_review(self):
        self.prepare()
        _, proof, pin = register(self.state, self.refs)
        updated = service.dispatch("tasks.pause", {"task_id":"inspect-done", "reason":"later hold"},
                                   state=self.state, write=True)
        self.assertEqual(updated["status"], "paused")
        self.assertEqual(self.verify(pin)["review_sha256"], digest(proof))

    def test_no_experiment_or_task_never_defaults_to_latest(self):
        self.prepare(attach=False)
        _, _, pin = register(self.state, self.refs)
        self.assertFalse(self.verify(pin)["execution_eligible"])
        page = routes.open_run(self.state, "run1", "account1", now())
        for name in ("quant", "evolution", "infrastructure"):
            self.assertEqual(page.query(name)["status"], "gap")

    def test_wrong_account_version_and_run_cannot_read_sources(self):
        self.prepare()
        _, _, pin = register(self.state, self.refs)
        with patch.object(host, "_replay", side_effect=AssertionError("unexpected read")):
            for args in (("run1","account2",pin),("run2","account1",pin),("run1","account1",digest("other"))):
                with self.subTest(args=args), self.assertRaises(ValueError):
                    host.verify_registered(self.state, *args)

    def test_expired_read_access(self):
        self.prepare()
        _, _, pin = register(self.state, self.refs, expire=True)
        with self.assertRaisesRegex(ValueError,"READ_FORBIDDEN"):
            self.verify(pin)

    def test_old_snapshot_without_archive_cannot_claim_reverification(self):
        self.prepare()
        _, _, pin = register(self.state, self.refs, omit_records=True)
        with self.assertRaisesRegex(ValueError,"HOST_RECORDS_REQUIRED"):
            self.verify(pin)

    def reject_both(self, pin, reason):
        for fn in (lambda:routes.open_run(self.state,"run1","account1",now()), lambda:self.verify(pin)):
            with self.assertRaisesRegex(ValueError, reason):
                fn()

    def test_registered_window_must_match_both_endpoints(self):
        self.prepare(attach=False)
        _, _, pin = register(self.state,self.refs,edit=lambda m:m.update(
            sample_window=["2024-11-29T13:00:00Z", "2024-11-29T19:00:00Z"]))
        self.reject_both(pin,"ACCOUNT_WINDOW_CONFLICT")

    def test_reissued_bundle_with_same_page_cannot_reuse_review(self):
        self.prepare(attach=False)
        other = put(self.state,dict(self.records,documents=dict(self.records["documents"], extra={"id":"unused"})))
        _, _, pin = register(self.state,self.refs,edit=lambda m:m["inputs"].update({host.RECORDS: other}))
        self.reject_both(pin,"HOST_RECORDS_CONFLICT")

    def test_missing_access_decision_denies_unverified_archive(self):
        self.prepare(attach=False)
        _, _, pin = register(self.state,self.refs,without_grant=True)
        self.reject_both(pin,"READ_FORBIDDEN")

    def test_later_revocation_applies_separately_to_read_and_export(self):
        self.prepare(attach=False)
        row, _, pin = register(self.state,self.refs)
        fixture_decision(self.state,row,"export",revoked=True)
        self.assertEqual(self.verify(pin)["status"],"matched_records")
        model = routes.open_run(self.state,"run1","account1",now())
        self.assertEqual(model.query("overview")["snapshot_sha256"],pin)
        with self.assertRaisesRegex(ValueError,"EXPORT_FORBIDDEN"):
            model.export()
        fixture_decision(self.state,row,"read",revoked=True)
        self.reject_both(pin,"READ_FORBIDDEN")

    def test_closed_journal_and_companion_files(self):
        self.prepare()
        side = self.db.with_name(self.db.name+"-journal")
        side.touch()
        with self.assertRaisesRegex(ValueError, "JOURNAL_NOT_CLOSED"):
            self.build()
        side.unlink()
        saved = self.db.read_bytes()
        self.db.write_bytes(saved + b"changed")
        with self.assertRaisesRegex(ValueError, "JOURNAL_CHANGED"):
            self.build()
        self.db.write_bytes(saved)
        alias = self.db.with_suffix(".backup")
        self.db.rename(alias)
        self.db.symlink_to(alias)
        with self.assertRaisesRegex(RuntimeError,"Redirected"):
            self.build()

    def test_journal_replacement_during_review_is_rejected(self):
        self.prepare()
        actual = account.build_snapshot
        def replace(*args, **kw):
            snap = actual(*args, **kw)
            other = self.db.with_suffix(".new")
            other.write_bytes(self.db.read_bytes())
            other.replace(self.db)
            return snap
        with patch.object(account,"build_snapshot",side_effect=replace), self.assertRaisesRegex(
                ValueError,"JOURNAL_REPLACED"):
            self.build()

    def test_archive_validation_and_context_are_required_when_pinned(self):
        self.prepare()
        for pin in (self.trusted["contexts"]["macro"], self.trusted["experiments"]["ex"]["archive"],
                    self.trusted["experiments"]["ex"]["validation"]):
            file = path(self.state,pin)
            raw = file.read_bytes()
            file.unlink()
            with self.subTest(pin=pin), self.assertRaisesRegex(ValueError,"SOURCE_NOT_AVAILABLE"):
                self.build()
            file.write_bytes(raw)

    def test_conflicting_source_hash_and_duplicate_field_are_rejected(self):
        self.prepare()
        f = path(self.state,self.trusted["experiments"]["ex"]["validation"])
        raw = f.read_text()
        f.write_text('{"risk_bps":0,'+raw[1:])
        with self.assertRaisesRegex(ValueError,"Duplicate field"):
            self.build()
        f.write_text(json.dumps(dict(json.loads(raw),risk_bps=999999)))
        with self.assertRaisesRegex(ValueError,"ARTIFACT_CHANGED"):
            self.build()

    def test_frozen_basis_and_current_inputs_must_match(self):
        self.prepare()
        self.refs[account.SOURCE] = put(self.state,dict(self.trusted, experiments={}))
        with self.assertRaisesRegex(ValueError,"HOST_INPUT_BINDING"):
            self.build()

    def test_different_account_window_rejected_even_for_recorded_task(self):
        self.prepare(change_task=lambda m:m["inputs"].update({"account.window":digest("other")}))
        with self.assertRaisesRegex(ValueError,"TASK_SCOPE"):
            self.build()

    def test_saved_review_rejects_edited_report_after_rehash(self):
        self.prepare()
        row = self.build()
        row["pages"]["quant"][0]["candidate_correct"] = 888
        pin = put(self.state,row)
        with self.assertRaisesRegex(ValueError,"ACCOUNT_DISPLAY_CONFLICT"):
            host.verify_candidate(self.state,self.refs,pin)

    def test_saved_review_refuses_terms_from_other_decisions(self):
        self.prepare()
        self.records["terms"]["card-sec1"]["1"]["valuation_cap"] = "800.00"
        self.refs[host.RECORDS] = put(self.state,self.records)
        with self.assertRaisesRegex(ValueError,"RECHECK_RESEARCH"):
            self.build()

    def test_control_receipt_requires_original_event(self):
        self.prepare()
        with closing(sqlite3.connect(self.state/"control.sqlite3")) as db:
            db.execute("DELETE FROM control_events WHERE result_sha256=?", (self.trusted["task_runs"]["done"],))
            db.commit()
        with self.assertRaisesRegex(ValueError,"HOST_RECORD_EVENT"):
            self.build()

    def test_control_receipt_requires_original_request(self):
        self.prepare()
        with closing(sqlite3.connect(self.state/"control.sqlite3")) as db:
            db.execute("UPDATE control_contracts SET request_sha256=? WHERE kind='run' AND identifier='done'",
                       (digest("other"),))
            db.commit()
        with self.assertRaisesRegex(ValueError,"HOST_TASK_CONFLICT"):
            self.build()

    def test_frozen_http_reads_have_no_private_inputs_or_task_commands(self):
        self.prepare()
        _, _, pin = register(self.state,self.refs)
        def inspect(request):
            params = dict(run_id="run1", account_id="account1", snapshot_sha256=pin)
            code, body = request("/api/workspace?"+urlencode(dict(params,export=1)))
            self.assertEqual(code,200)
            pages = json.loads(body)["pages"]
            self.assertEqual(len(pages),15)
            for key in ("research","macro","quant","infrastructure","evolution","data","factors"):
                code, single = request("/api/workspace?"+urlencode(dict(params,page=key)))
                self.assertEqual(code,200)
                self.assertEqual(json.loads(single),pages[key])
            for text in (b"hidden-command",b"not-for-export",b"private traceback",
                         b"journal_sha256",b"portal.records",b".sqlite3"):
                self.assertNotIn(text,body)
            self.assertEqual(request("/api/workspace?"+urlencode(dict(params,source="x")))[0],400)
            self.assertEqual(request("/api/workspace?"+urlencode(params),"POST")[0],405)
        with patch.object(host,"_replay",side_effect=AssertionError("HTTP must not rebuild")):
            self.boot(inspect)

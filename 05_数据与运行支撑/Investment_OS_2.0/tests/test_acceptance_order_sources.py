"""Verify strategy ownership, carried evidence and strict separation from older Portal runs."""
import json
from pathlib import Path
import sqlite3
import subprocess
import unittest

from domains.control.contracts import digest
from domains.portal.execution import MISSING, SOURCE_KEYS, TRACE_KEYS
import test_acceptance_account as account
import test_acceptance_carry as carry
import test_acceptance_mixed as mixed
import test_acceptance_display_sources as display


def fills(snapshot):
    return {r["fill_id"]: r for r in snapshot["pages"]["execution"]}


class OrderSources(unittest.TestCase):
    def read(self, *, previous=False, tail="filled", missing=False):
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        if previous:
            args, at = account.inputs(db, tail, missing=missing)
        else:
            args = mixed.inputs(db, tail)
        db.execute("PRAGMA query_only=ON")
        before = db.total_changes
        value, review = account.reviewed(db, args, at) if previous else mixed.review(db, args)
        self.assertEqual(before, db.total_changes)
        self.assertFalse(review["execution_eligible"])
        self.assertEqual(review["business"], "unverified")
        self.db, self.args, self.value = db, args, value
        return fills(value)

    def independently(self):
        if "host" in self.args:
            return mixed.verify_independent(self.db, self.args, self.value)
        current = self.args["current"]
        updated = dict(current, portfolio=dict(current["portfolio"], view=self.value))
        return carry.read(self.db, dict(current=updated, statuses=self.args["statuses"], prior=self.args["prior"]))

    def test_different_strategies_on_the_same_security(self):
        rows = self.read()
        first, second = rows["f2"], rows["f3"]
        self.assertEqual((first["instrument_id"], first["target_id"]), (second["instrument_id"], second["target_id"]))
        self.assertEqual((first["origin_strategy_id"], second["origin_strategy_id"]), ("S", "L"))
        self.assertNotEqual(first["strategy_target_sha256"], second["strategy_target_sha256"])
        self.assertNotIn("judgment_sha256", first)
        self.assertEqual((first["route"], second["route"]), ("quant", "joint"))
        for row in rows.values():
            sid = row["origin_strategy_id"]
            original = self.args["current"]["sources"][sid]["receipt"]
            self.assertEqual(original["target_sha256"], row["strategy_target_sha256"])
            self.assertEqual(digest(original), row["strategy_receipt_sha256"])

    def test_execution_links_to_original_opportunity_and_card(self):
        row = self.read()["f3"]
        model = account.query(self.value)
        opportunity, = model.export("opportunities", filters={"target_id": row["strategy_target_sha256"],
                                                              "instrument_id": row["instrument_id"]})["items"]
        card, = model.query("research", record_id=opportunity["record_id"])["items"]
        self.assertEqual(row["score_sha256"], opportunity["score_sha256"])
        self.assertEqual(row["judgment_sha256"], card["source_sha256"])
        self.assertEqual(row["origin_strategy_id"], card["origin_strategy_id"])
        self.assertNotEqual(row["target_id"], opportunity["target_id"])

    def test_mislabeled_strategy_is_rejected_even_after_repinning(self):
        rows = self.read()
        rows["f3"].update(origin_strategy_id="S", strategy_target_sha256=rows["f2"]["strategy_target_sha256"])
        with self.assertRaisesRegex(ValueError, "DISPLAY_STRATEGY_SOURCE"):
            self.independently()

    def test_entire_source_swapped_to_a_real_sibling(self):
        rows = self.read()
        for key in TRACE_KEYS:
            rows["f3"].pop(key, None)
            if key in rows["f2"]:
                rows["f3"][key] = rows["f2"][key]
        with self.assertRaisesRegex(ValueError, "DISPLAY_STRATEGY_SOURCE"):
            self.independently()

    def test_altered_source_fields_are_checked_separately(self):
        row = self.read()["f3"]
        for field in TRACE_KEYS:
            with self.subTest(field=field):
                value = row[field]
                row[field] = {"route": "quant", "origin_strategy_id": "S"}.get(field, "e"*64)
                with self.assertRaisesRegex(ValueError, "DISPLAY_STRATEGY_SOURCE"):
                    self.independently()
                row[field] = value

    def test_no_fabricated_judgment_on_quant_only_exit(self):
        rows = self.read()
        rows["f1"]["judgment_sha256"] = rows["f3"]["judgment_sha256"]
        with self.assertRaisesRegex(ValueError, "DISPLAY_STRATEGY_SOURCE"):
            self.independently()

    def test_missing_original_target_cannot_be_hidden(self):
        del self.read()["f3"]["strategy_target_sha256"]
        with self.assertRaisesRegex(ValueError, "DISPLAY_INCOMPLETE_STRATEGY"):
            account.query(self.value)

    def test_partial_fills_cannot_disagree(self):
        rows = self.read()
        rows["f4"]["strategy_target_sha256"] = rows["f3"]["strategy_target_sha256"]
        with self.assertRaisesRegex(ValueError, "DISPLAY_SPLIT_DECISION"):
            account.query(self.value)

    def test_consistently_forged_split_cannot_pass_original_record_check(self):
        rows = self.read(tail="repeat")
        for name in ("f2", "f4"):
            rows[name]["order_report_sha256"] = rows["f1"]["order_report_sha256"]
        with self.assertRaisesRegex(ValueError, "DISPLAY_STRATEGY_SOURCE"):
            self.independently()

    def test_carry_links_to_its_own_prior_strategy_target(self):
        for tail in ("filled", "open", "cancel", "old-open", "old-cancel"):
            with self.subTest(tail=tail):
                row = self.read(previous=True, tail=tail)["f3"]
                original = self.args["prior"]["prior-run"]["sources"]["L"]["receipt"]
                current = self.args["current"]["sources"]["L"]["receipt"]
                self.assertNotEqual(current["target_sha256"], original["target_sha256"])
                self.assertEqual(row["strategy_target_sha256"], original["target_sha256"])
                self.assertEqual(row["strategy_receipt_sha256"], digest(original))
                self.assertEqual(row["decision_run_id"], "prior-run")
                row["strategy_target_sha256"] = current["target_sha256"]
                with self.assertRaisesRegex(ValueError, "DISPLAY_STRATEGY_SOURCE"):
                    self.independently()

    def test_unknown_history_only_exposes_ledger_fields(self):
        self.read(previous=True, missing=True)
        view = account.query(self.value)
        page = view.export("execution", record_id="f3")
        self.assertEqual(page, view.query("execution", record_id="f3"))
        item, = page["items"]
        self.assertEqual((page["status"], item["missing_reason"]), ("partial", MISSING))
        self.assertFalse(set(SOURCE_KEYS + TRACE_KEYS) & item.keys())
        self.assertEqual(item["quantity"], "2")
        item = fills(self.value)["f3"]
        item["origin_strategy_id"] = "L"
        with self.assertRaisesRegex(ValueError, "DISPLAY_UNVERIFIED_STRATEGY"):
            self.independently()

    def test_no_approval_even_with_consistent_fake_origin(self):
        rows = self.read(previous=True, missing=True)
        prior = rows["f3"]
        del prior["missing_reason"]
        prior.update(decision_run_id="made-up", target_id="f"*64, order_sha256="a"*64, decision_sha256="b"*64)
        with self.assertRaisesRegex(ValueError, "DISPLAY_INCOMPLETE_STRATEGY"):
            self.independently()
        prior.update({k: rows["f1"][k] for k in TRACE_KEYS if k in rows["f1"]})
        with self.assertRaisesRegex(ValueError, "DISPLAY_UNVERIFIED_PRIOR"):
            self.independently()

    def test_browser_labels_distinguish_both_targets(self):
        self.read()
        view = account.query(self.value)
        page = view.export("execution", filters={"origin_strategy_id": "L"})
        html = display.render(page)
        self.assertEqual([r["fill_id"] for r in page["items"]], ["f3"])
        for expected in ("策略 L", "合并前的策略目标编号", "合并后的账户目标编号", "研究与量化", "研究判断摘要"):
            self.assertIn(expected, html)
        self.assertNotIn("策略 S", html)


class IsolatedRoutes(unittest.TestCase):
    setUp = account.AccountRoutes.setUp
    boot = account.AccountRoutes.boot
    path = account.AccountRoutes.path
    create = account.AccountRoutes.create

    def test_export_with_strategy_selection_after_reopening(self):
        with sqlite3.connect(":memory:") as db:
            args = mixed.inputs(db)
            db.execute("PRAGMA query_only=ON")
            snap, proof = mixed.review(db, args)
        db.close()
        self.pin, self.query = account.register(self.state, snap, proof, args["now"])

        def inspect(request):
            for sid, refs in (("L", ["f3"]), ("S", ["f1", "f2", "f4"])):
                params = dict(page="execution", snapshot_sha256=self.pin, filters=json.dumps({"origin_strategy_id": sid}))
                response = request(self.path(**params))
                self.assertEqual(response[0], 200)
                self.assertEqual(response, request(self.path(**params, export=1)))
                self.assertEqual([r["fill_id"] for r in json.loads(response[1])["items"]], refs)
        self.boot(inspect)

    def test_missing_snapshot_does_not_use_another_archive(self):
        self.create()
        current = self.state / ("portal-" + self.pin + ".json")
        other = dict(json.loads(current.read_text()), source_ref="legacy-unverified")
        stale = self.state / ("portal-" + digest(other) + ".json")
        stale.write_text(json.dumps(other))
        old = stale.read_bytes()

        call = self.path(page="execution", snapshot_sha256=self.pin)

        def unavailable(request):
            for query in (call, self.path(page="execution"), call + "&export=1"):
                code, body = request(query)
                self.assertEqual(code, 503)
                self.assertNotIn("items", json.loads(body))

        self.boot(lambda request: self.assertEqual(request(call)[0], 200))
        original = self.state / "isolated-unavailable.json"
        current.rename(original)
        try:
            self.boot(unavailable)
            current.write_bytes(old)
            self.boot(lambda request: self.assertEqual(request(call)[0], 409))
        finally:
            original.replace(current)
        self.boot(lambda request: self.assertEqual(request(call)[0], 200))
        self.assertEqual(stale.read_bytes(), old)


class PageSelection(unittest.TestCase):
    def test_explicit_run_never_falls_back_to_history_or_local_drafts(self):
        web = Path(__file__).resolve().parents[1] / "apps/web"
        script = r"""
const assert = require("node:assert/strict");
const nodes = new Map(), paths = [];
function find(k) {
  if (!nodes.has(k)) nodes.set(k,{isConnected:true, innerHTML:'', textContent:'', lastChild:{},
    addEventListener(){}, insertAdjacentHTML(){}, replaceChildren(){this.innerHTML='';}, value:''});
  return nodes.get(k);
}
const document={querySelector:find,addEventListener(){}}, window={scrollTo(){},addEventListener(){}};
const location={hash:'',search:'',pathname:'/apps/web/'}, history={replaceState(){}};
const localStorage={getItem(){return JSON.stringify([{title:'OLD-DRAFT',path:'previous',question:'stale'}]);}};
async function fetch(url) {
  paths.push(url);
  return {ok:false,status:503,json:async()=>({})};
}
""" + "\n".join((web / name).read_text() for name in ("workspace.js","app.js")) + r"""
(async()=>{
  assert.equal(paths.length,0);
  for (const old of ['archive','paper']) {
    for (const [page] of modules) {
      location.search='?workspace='+old+'&run_id=current&account_id=acct';
      location.hash='#'+page;
      const before=paths.length;
      render();
      await new Promise(done=>setImmediate(done));
      assert.equal(paths.length,before+1);
      const url=new URL(paths.at(-1),'http://127.0.0.1');
      assert.equal(url.pathname,'/api/workspace');
      assert.equal(url.searchParams.get('run_id'),'current');
      assert.equal(url.searchParams.get('account_id'),'acct');
      assert.equal(url.searchParams.get('page'),page);
      assert.equal(find('#run-message').textContent,runErrors[503]);
      assert.equal(find('#run-result').innerHTML,'');
      assert.equal(find('#run-filter').hidden,true);
    }
  }
  assert.equal(paths.length,30);
})().catch(e=>{console.error(e);process.exitCode=1;});
"""
        result = subprocess.run(["node", "-"], input=script, text=True, capture_output=True, timeout=15)
        self.assertEqual(result.returncode, 0, result.stderr)

"""History is an explicit destination. It must not supply a missing research window."""
from copy import deepcopy
import json
from pathlib import Path
import sqlite3
import subprocess
import unittest

import test_acceptance_mixed as m
import test_investment_context as c
from domains.control.contracts import digest
from domains.portal import account
from domains.portal.context import context_page


def attach(args, base):
    card = base["pages"]["research"][0]
    rows = [c.indicator(), c.evidence("policy", "official_policy", {"topic":"Guidance", "finding":"No change"})]
    sector = [c.industry_finding(key, key) for key in ("demand", "supply", "inventory", "price", "cost")]
    records = rows + sector
    packets = {}
    args["trusted"]["contexts"] = {}
    args["context_host"] = dict(read_context=packets.get,
                                resolve_context_evidence=lambda key: c.resolver(*records)(key))
    for kind, spec in [
        ("macro", dict(question="Rates?", pins=c.pins(*rows),
                       paths=[c.path("Equity", ["indicator"], ["policy"], confounders=["FX"])])),
        ("industry", dict(industry="Materials", pins=c.pins(*sector), valid_until="2025-03-13T12:00:00Z",
                          paths=[c.path("Buyer", ["demand"], ["cost"], role="buyer", **c.scope())]))
    ]:
        packet = {k: base[k] for k in ("run_id", "account_id", "config_id")}
        packet.update({k: card[k] for k in ("instrument_id", "card_id", "origin_strategy_id", "version")})
        packet.update(context_id=kind, kind=kind, spec=spec, as_of=c.MID, published_at=c.CLOSE,
                      received_at=c.LATE, card_sha256=card["source_sha256"])
        packets[kind] = packet
        repin(args, packet)
    return packets, records


def repin(args, packet):
    fn = c.context.macro_context if packet["kind"] == "macro" else c.context.industry_context
    output = fn(**packet["spec"], as_of=packet["as_of"], resolve=args["context_host"]["resolve_context_evidence"])
    packet["result_sha256"] = digest(output)
    args["trusted"]["contexts"][packet["context_id"]] = digest(packet)


def setup(db):
    args = m.inputs(db)
    db.execute("PRAGMA query_only=ON")
    base = account.build_snapshot(db, **args, published_at=m.later(7))
    return args, base, *attach(args, base)


class ContextReview(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.a, self.base, self.p, self.records = setup(self.db)
        self.pins = self.a["trusted"]["contexts"]

    def page(self):
        return context_page(self.base, self.pins, self.a["context_host"])

    def test_real_projection_displays_separate_hypotheses_no_raw_text(self):
        before = self.db.total_changes
        s, proof = m.review(self.db, self.a)
        self.assertEqual(self.db.total_changes, before)
        self.assertFalse(proof["execution_eligible"])
        self.assertEqual(proof["business"], "unverified")
        model = m.acct.query(s)
        view = model.query("macro")
        self.assertEqual(view["status"], "available")
        self.assertEqual(view, model.export("macro"))
        self.assertEqual(len(view["items"]), 9)
        self.assertEqual(len(model.query("macro", filters={"item_type":"研究假设"})["items"]), 2)
        html = m.render(view)
        for text in ("因果未证实", "原文位置", "原件版本", "4.25", "35.0500", "No change", "FX"):
            self.assertIn(text, html)
        for text in ("Frozen excerpt", "fixture://", "execution_eligible"):
            self.assertNotIn(text, html)
        for page in self.base["pages"]:
            self.assertEqual(s["pages"][page], self.base["pages"][page])

    def test_unpinned_never_loads_any_history(self):
        self.assertEqual(m.acct.query(self.base).query("macro")["reason"], "SOURCE_NOT_PROVIDED")
        self.pins.clear()
        self.a["context_host"]["read_context"] = self.fail
        s, _ = m.review(self.db, self.a)
        self.assertEqual(m.acct.query(s).query("macro")["status"], "gap")

    def test_one_side_only_does_not_report_full_coverage(self):
        del self.pins["industry"]
        s, _ = m.review(self.db, self.a)
        view = m.acct.query(s).query("macro")
        self.assertEqual((view["status"], view["gaps"]), ("partial", ["INDUSTRY_MISSING"]))
        self.assertIn("行业资料", m.render(view))

    def test_rehashed_wrong_account_strategy_security_card_version_or_run(self):
        original = deepcopy(self.p["macro"])
        for key in ("run_id", "account_id", "config_id", "origin_strategy_id", "instrument_id",
                    "card_id", "card_sha256", "version", "context_id"):
            self.p["macro"] = dict(original, **{key: True if key == "version" else "other"})
            self.pins["macro"] = digest(self.p["macro"])
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "CONTEXT_(CARD|SCOPE)"):
                self.page()

    def test_late_or_out_of_order_attachment_is_rejected(self):
        original = deepcopy(self.p["macro"])
        for key, value in [("received_at", m.DECISION), ("published_at", c.OPEN), ("received_at", c.MID)]:
            self.p["macro"] = dict(original, **{key:value})
            self.pins["macro"] = digest(self.p["macro"])
            with self.assertRaisesRegex(ValueError, "CONTEXT_TIME"):
                self.page()

    def test_expired_at_decision_refused(self):
        self.p["industry"]["spec"]["valid_until"] = self.base["pages"]["research"][0]["decision_at"]
        repin(self.a, self.p["industry"])
        with self.assertRaisesRegex(ValueError, "CONTEXT_EXPIRED"):
            self.page()

    def test_raw_change_or_loss_requires_new_verification(self):
        self.records[0]["data"]["value"] = "4.26"
        with self.assertRaisesRegex(ValueError, "CONTEXT_REPLAY"):
            self.page()
        self.records.clear()
        with self.assertRaisesRegex(ValueError, "CONTEXT_REPLAY"):
            self.page()

    def test_revision_read_later_does_not_rewrite_original_window(self):
        original = self.page()
        revised = c.indicator(rev="v2", parent="v1", received=c.LATE, read=c.LATE)
        revised["data"]["value"] = "999"
        self.records.append(revised)
        self.assertEqual(self.page(), original)
        revised.update(received_at=c.MID, read_at=c.MID)
        with self.assertRaisesRegex(ValueError, "CONTEXT_REPLAY"):
            self.page()
        repin(self.a, self.p["macro"])
        rows, gaps = self.page()
        self.assertIn("MACRO_LIMITED", gaps)
        self.assertNotIn("indicator", [r.get("evidence_ref") for r in rows])

    def test_forked_chains_or_absent_locator_text_never_support_hypothesis(self):
        self.records.append(c.indicator(rev="fork"))
        self.records[1]["excerpt"] = None
        repin(self.a, self.p["macro"])
        rows, gaps = self.page()
        self.assertIn("MACRO_MISSING", gaps)
        self.assertEqual({r["context_id"] for r in rows}, {"industry"})

    def test_duplicate_pin_and_renamed_copy_refused(self):
        self.p["copy"] = dict(self.p["macro"], context_id="copy")
        self.pins["copy"] = digest(self.p["copy"])
        with self.assertRaisesRegex(ValueError, "CONTEXT_DUPLICATE"):
            self.page()
        del self.pins["copy"]
        pins = self.p["macro"]["spec"]["pins"]
        pins.append(pins[0])
        self.pins["macro"] = digest(self.p["macro"])
        with self.assertRaisesRegex(ValueError, "CONTEXT_DUPLICATE"):
            self.page()

    def test_missing_reader_wrong_hash_or_mode_override(self):
        with self.assertRaisesRegex(ValueError, "CONTEXT_READER"):
            context_page(self.base, self.pins, {})
        self.p["macro"]["spec"]["mode"] = "research"
        with self.assertRaisesRegex(ValueError, "CONTEXT_PIN"):
            self.page()
        self.pins["macro"] = digest(self.p["macro"])
        with self.assertRaisesRegex(ValueError, "CONTEXT_SPEC"):
            self.page()

    def test_rehashed_wrong_page_cannot_override_original(self):
        s = account.build_snapshot(self.db, **self.a, published_at=m.later(7))
        s["pages"]["macro"][0]["value"] = "9.99"
        with self.assertRaisesRegex(ValueError, "ACCOUNT_DISPLAY_CONFLICT"):
            account.verify_snapshot(self.db, **self.a, snapshot=s, expected_sha256=digest(s))


class ReadOnlyContext(unittest.TestCase):
    setUp = m.acct.AccountRoutes.setUp
    boot = m.acct.AccountRoutes.boot
    path = m.acct.AccountRoutes.path

    def test_reopen_and_export_without_source_access(self):
        db = sqlite3.connect(":memory:")
        try:
            a, _, _, _ = setup(db)
            s, proof = m.review(db, a)
        finally:
            db.close()
        self.pin, self.query = m.acct.register(self.state, s, proof, a["now"])

        def check(request):
            def get(**params):
                code, payload = request(self.path(page="macro", snapshot_sha256=self.pin, **params))
                self.assertEqual(code, 200, payload)
                return json.loads(payload)
            view = get()
            self.assertEqual(view, get(export=1))
            self.assertEqual(len(view["items"]), 9)
            for row in view["items"]:
                self.assertEqual(get(record_id=row["record_id"], export=1)["items"], [row])
            self.assertEqual(request(self.path(page="macro", account_id="wrong"))[0], 403)
            self.assertEqual(request(self.path(page="macro", snapshot_sha256=digest("old")))[0], 409)
        self.boot(check)


class RunLinks(unittest.TestCase):
    def test_follow_rendered_links_on_failure_keeps_account_and_version(self):
        web = Path(__file__).resolve().parents[1] / "apps/web"
        script = r"""
const assert = require('node:assert/strict'), nodes=new Map(), paths=[];
function find(k) {
  if(!nodes.has(k)) nodes.set(k,{isConnected:true,innerHTML:'',textContent:'',lastChild:{},
    addEventListener(){},insertAdjacentHTML(){},replaceChildren(){this.innerHTML='';}});
  return nodes.get(k);
}
const document={querySelector:find,addEventListener(){}}, window={scrollTo(){},addEventListener(){}};
const location=new URL('http://127.0.0.1/apps/web/'), history={replaceState(){}};
const localStorage={getItem(){return '[]';}};
async function fetch(url){paths.push(url);return {ok:false,status:503,json:async()=>({})};}
""" + "\n".join((web / f).read_text() for f in ('workspace.js','app.js')) + r"""
(async()=>{
  const pin='c'.repeat(64);
  location.search='?workspace=archive&run_id=current&account_id=acct&snapshot_sha256='+pin;
  location.hash='#overview';
  for(const dest of ['research','opportunities','research','macro','research']){
    const i=paths.length;
    render();
    await new Promise(done=>setImmediate(done));
    assert.equal(paths.length,i+1);
    const query=new URL(paths.at(-1),location);
    assert.equal(query.pathname,'/api/workspace');
    for(const key of ['run_id','account_id','snapshot_sha256']) {
      assert.equal(query.searchParams.get(key),location.searchParams.get(key));
    }
    assert.equal(query.searchParams.get('snapshot_sha256'),pin);
    assert.equal(query.searchParams.get('page'),location.hash.slice(1));
    assert.equal(find('#run-result').innerHTML,'');
    assert.equal(find('#run-message').textContent,runErrors[503]);
    const links=[...find('#content').innerHTML.matchAll(/href="([^"]+)"/g)].map(m=>m[1]);
    assert(!links.includes('/apps/web/opportunities'));
    const target=links.find(h=>h==='#'+dest);
    assert(target);
    location.href=new URL(target,location).href;
  }
})().catch(e=>{console.error(e);process.exitCode=1;});
"""
        p = subprocess.run(["node", "-"], input=script, text=True, capture_output=True, timeout=10)
        self.assertEqual(p.returncode, 0, p.stderr)

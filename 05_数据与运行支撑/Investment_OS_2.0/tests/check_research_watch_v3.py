"""Run separately from the frozen eight-stage test manifest using only synthetic packets."""
import json
import unittest
from copy import deepcopy

from domains.execution import orders
from domains.portal.research_watch_v3 import preview
from domains.quant import targets


def fixture(count=2):
    rows = [dict(security_id=f"S{i:02d}", ticker=f"TEST{i}", score=100 - i // 3, rank=i,
                 reason="样例 <b>不可执行</b>", risk={"natr14": None if i == 1 else 0})
            for i in range(1, min(count, 20) + 1)]
    return dict(schema="research-watch-v3", line="long", variant="equal_weight",
                as_of="2025-01-31T16:00:00-05:00", source_version="fixture",
                method_status="unverified", status="research_only",
                coverage=dict(eligible=count + 2, scored=count), rows=rows)


def view(packet, **overrides):
    expected = dict(line="long", variant="equal_weight", as_of="2025-01-31T21:00:00Z",
                    source_version="fixture")
    return preview(packet if isinstance(packet, bytes) else json.dumps(packet), **(expected | overrides))


class Watch(unittest.TestCase):
    def test_scored_population_and_empty_universe_are_rejected(self):
        scored = fixture()
        scored["status"] = "insufficient"
        scored["rows"] = []
        self.assertRaises(ValueError, view, scored)
        universe = fixture(0)
        universe["status"] = "insufficient"
        universe["coverage"] = dict(eligible=0, scored=0)
        self.assertRaises(ValueError, view, universe)

    def test_watch_size_is_utf8_bytes_for_str_and_bytes(self):
        from domains.portal.research_watch_v3 import LIMIT

        expected = dict(line="long", variant="equal_weight", as_of="2025-01-31T21:00:00Z",
                        source_version="fixture")
        payload = json.dumps(fixture(), ensure_ascii=False).encode("utf-8")
        self.assertLess(len(payload), LIMIT)
        self.assertGreater(len(payload), len(payload.decode("utf-8")))
        exact = payload + b" " * (LIMIT - len(payload))
        self.assertEqual(len(exact), LIMIT)
        preview(exact, **expected)
        preview(exact.decode("utf-8"), **expected)
        over = exact + b" "
        self.assertEqual(len(over), LIMIT + 1)
        with self.assertRaisesRegex(ValueError, "WATCH_SIZE"):
            preview(over, **expected)
        with self.assertRaisesRegex(ValueError, "WATCH_SIZE"):
            preview(over.decode("utf-8"), **expected)

    def test_separate_boards(self):
        for line, names in (("long", ["momentum_12_1", "gross_profit_assets", "equal_weight"]),
                            ("short", ["roc10_trend", "roc10_reversal"])):
            for variant in names:
                data = dict(fixture(25), line=line, variant=variant)
                html = view(data, line=line, variant=variant)
                self.assertIn("方法尚未验证", html)
                self.assertIn("已评分 25 / 符合条件 27", html)
                self.assertEqual(html.count("<tr>"), 21)
                self.assertIn("&lt;b&gt;", html)
                self.assertNotIn("<b>", html)
                self.assertIn("缺失", html)
                self.assertNotIn("<form", html)
                self.assertRaises(ValueError, view, data, line="short" if line == "long" else "long",
                                  variant=variant)

    def test_no_fallback(self):
        data = dict(fixture(0), status="insufficient")
        self.assertIn("资料不足", view(data))
        self.assertRaises(ValueError, view, fixture(0))
        self.assertRaises(ValueError, view, dict(fixture(), status="insufficient"))
        for key, value in (("schema", "v2"), ("method_status", "verified"), ("status", "ready"),
                           ("line", "short"), ("variant", "momentum_12_1"), ("source_version", "stale"),
                           ("as_of", "2025-01-31T21:00:00"), ("as_of", "2025-02-01T21:00:00Z"),
                           ("coverage", dict(scored=2, eligible=1)), ("coverage", dict(scored=True, eligible=2)),
                           ("coverage", dict(scored=1, eligible=2)), ("orders", []), ("rows", {})):
            self.assertRaises(ValueError, view, dict(fixture(), **{key: value}))

    def test_rows_fail_closed(self):
        for key, value in (("security_id", "S01"), ("security_id", "A"), ("rank", True), ("rank", 3),
                           ("score", 101), ("score", -1), ("score", True), ("score", float("nan")),
                           ("ticker", ""), ("reason", None), ("weight", 1), ("risk", {"natr14": -1}),
                           ("risk", {"natr14": float("inf")}), ("risk", {"natr14": 1, "qty": 1})):
            data = fixture()
            data["rows"][1][key] = value
            self.assertRaises(ValueError, view, data)
        data = fixture(21)
        data["rows"].append(dict(data["rows"][-1], security_id="S21", rank=21))
        self.assertRaises(ValueError, view, data)
        data = fixture()
        data["rows"][0]["score"] = 90
        self.assertRaises(ValueError, view, data)

    def test_duplicate_keys_and_invalid_encoding(self):
        raw = json.dumps(fixture()).encode()
        self.assertIn("TEST1", view(raw))
        for item in (raw.replace(b'"natr14": null', b'"natr14": 1,"natr14": null'),
                     b'{"status":"ready",' + raw[1:], b'\xff', raw + raw, raw + b' ' * 262144):
            self.assertRaises(ValueError, view, item)

    def test_order_and_target_receivers_reject_packet_rows_and_view(self):
        packet = fixture()
        before = deepcopy(packet)
        for item in (packet, packet["rows"][0], view(packet)):
            self.assertRaisesRegex(ValueError, "FIELD_INVALID", targets.build, item)
            self.assertRaisesRegex(ValueError, "FIELD_INVALID", orders.target_orders, item,
                                   expected=item, snapshot={}, as_of=packet["as_of"])
            self.assertRaisesRegex(ValueError, "MISSING|RECORD_REQUIRED", orders.manual_order, item,
                                   snapshot={}, as_of=packet["as_of"])
        self.assertEqual(packet, before)


import hashlib
from pathlib import Path
from unittest.mock import patch

import test_portal_routes as portal
import test_acceptance_host as host
from domains.portal import research_watch_v3 as watch


def encode(obj):
    return json.dumps(obj, ensure_ascii=False, allow_nan=False, sort_keys=True).encode()


def sha(data):
    return hashlib.sha256(data).hexdigest()


def bundle(state, line, *, change=None, task="1"*64):
    base = state / "因子历史库/研究与榜单/V3.0"
    pool = base / "输入" / (line + ".json")
    pool.parent.mkdir(parents=True, exist_ok=True)
    cut = "2024-12-31T21:00:01Z"
    scope = dict(line=line, source_version="sample", as_of=cut)
    inputs = [dict(security_id="A", ticker="TEST", available_at=cut, **{"TALIB::NATR": 1}),
              dict(security_id="B", ticker="MISSING", excluded="缺输入")]
    inputs[0].update({"JKP153:ret_12_1": 0.1, "JKP153:gp_at": 0.8} if line == "long" else {"TALIB::ROC": 2})
    pool.write_bytes(encode(dict(scope, expected_ids=["A", "B"], rows=inputs, purpose="research_only")))
    fingerprint = dict(scope, task=task, adapter="2"*64, input_sha256=sha(pool.read_bytes()), source=str(pool))
    folder = base / "观察" / line / cut[:10] / sha(encode(fingerprint))
    folder.mkdir(parents=True)
    files = {}
    for name in watch.BOARDS[line]:
        row = dict(security_id="A", ticker="TEST", rank=1, score=100, reason=watch.REASONS[name] + "，前20观察",
                   risk=dict(natr14=1))
        packet = dict(scope, schema="research-watch-v3", method_status="unverified", status="research_only",
                      variant=name, coverage=dict(eligible=2, scored=1), rows=[row])
        full = dict(full=[dict(row)], excluded={"B": "缺输入"})
        if change:
            change(packet, full)
        for suffix, value in ((".json", packet), ("-全榜.json", full)):
            data = encode(value)
            (folder / (name + suffix)).write_bytes(data)
            files[name + suffix] = sha(data)
    source = encode(dict(fingerprint, files=files))
    (folder / "来源.json").write_bytes(source)
    return dict(fingerprint, manifest_sha256=sha(source)), folder


class WatchPortal(unittest.TestCase):
    setUp = portal.PortalReadback.setUp
    boot = portal.PortalReadback.boot
    path = portal.PortalReadback.path

    def qualify(self, line, binding):
        management = self.state / '金融数据中心/00_执行管理'
        folder = management / 'V3.1当期资格'
        folder.mkdir(parents=True, exist_ok=True)
        tasks = management / 'V3.1任务.json'
        tasks.write_bytes(encode({"version": 31}))
        receipt = management / (line + '-review.json')
        receipt.write_bytes(encode({"sample": True}))
        stamp = dict(grade="A", actual_at=binding["as_of"])
        fields = ["JKP153:ret_12_1", "JKP153:gp_at"] if line == "long" else ["TALIB::ROC"]
        proof = {k: binding[k] for k in ("line", "as_of", "source_version", "input_sha256")}
        proof.update(scope="current", universe_complete=True, tasks=sha(tasks.read_bytes()),
                     valid_until="2090-06-01T00:00:00Z" if line == "long" else "2090-06-02T00:00:00Z",
                     evidence_sha256={str(receipt): sha(receipt.read_bytes())},
                     records={"A": dict(ticker="TEST", reason=None, signals=dict.fromkeys(fields, stamp), risk=stamp),
                              "B": dict(ticker="MISSING", reason="缺输入", signals={}, risk=None)})
        path = folder / (line + ".json")
        path.write_bytes(encode(proof))
        return dict(proof=str(path), proof_sha256=sha(path.read_bytes()))

    def test_qualification_expiry_is_per_line_including_during_read(self):
        from datetime import UTC, datetime
        from email.message import Message
        from types import SimpleNamespace
        from urllib.parse import urlsplit
        from domains.portal import routes

        self.prepare(qualified=True)
        handler = SimpleNamespace(state_dir=self.state, headers=Message(),
                                  server=SimpleNamespace(server_port=8080), send_json=lambda code, body: (code, body))
        handler.headers["Host"] = "127.0.0.1:8080"
        before = datetime(2090, 5, 31, 23, 59, 59, tzinfo=UTC)
        expiry = datetime(2090, 6, 1, tzinfo=UTC)
        for start, end in [(before, before), (before, expiry), (expiry, expiry)]:
            with self.subTest(start=start, end=end), patch.object(routes, "datetime") as clock:
                clock.now.side_effect = [start, start, end]
                status, body = routes.get(handler, urlsplit(self.path(page="factors")))
                self.assertEqual(status, 200)
                self.assertNotIn("proof", json.dumps(body["watch"]))
                self.assertEqual(len(body["watch"]["short"]["boards"]), 2)
                if end == expiry:
                    self.assertEqual(body["watch"]["long"], {"status": "invalid"})
                else:
                    self.assertEqual(len(body["watch"]["long"]["boards"]), 3)

    def test_changed_qualification_receipt_hides_only_its_line(self):
        self.prepare(qualified=True)
        (self.state / "金融数据中心/00_执行管理/long-review.json").write_bytes(b"{}")

        def inspect(request):
            status, raw = request(self.path(page="factors"))
            self.assertEqual(status, 200)
            lines = json.loads(raw)["watch"]
            self.assertEqual(lines["long"], {"status": "invalid"})
            self.assertEqual(len(lines["short"]["boards"]), 2)

        self.boot(inspect)

    def prepare(self, *, qualified=False):
        import serve
        from test_portal_workspace import original, VERIFIED, PUBLISHED
        serve.main(["--initialize", "--state-dir", str(self.state)])
        row = original()
        self.pin = host.put(self.state, row)
        self.query = dict(run_id=row["run_id"], account_id=row["account_id"])
        refs = {k: host.fixture_decision(self.state, row, k) for k in ("read", "export")}
        pins, proofs = {}, {}
        task = "1"*64
        if qualified:
            frozen = self.state / "金融数据中心/00_执行管理/V3.0任务.json"
            frozen.parent.mkdir(parents=True, exist_ok=True)
            frozen.write_bytes(encode({"version": 30}))
            task = sha(frozen.read_bytes())
        self.folders = {}
        for line in ("long", "short"):
            binding, self.folders[line] = bundle(self.state, line, task=task)
            pins["portal.watch." + line] = host.put(self.state, binding)
            if qualified:
                proofs["portal.qualification." + line] = host.put(self.state, self.qualify(line, binding))
        access = dict(self.query, permissions=["read", "export"], snapshot_sha256=self.pin,
                      last_verified_at=VERIFIED, effective_at=PUBLISHED, expires_at="2099-01-01T12:00:00Z",
                      status="active", corrections=[], decision_refs=refs, watch=pins)
        manifest = dict(schema_version="1.0.0", run_id=row["run_id"], task_id="watch-test", as_of=VERIFIED,
                        scope=row["scope"], component="Portal", source_ref="test", code_version="1.0",
                        sample_window=[row["config"]["effective_at"], row["valuation_at_utc"]],
                        command=["review"], config=dict(version=row["config_id"], digest=row["config_sha256"]),
                        ledger=dict(ledger_id=row["ledger_id"], digest=row["ledger_snapshot_sha256"],
                                    event_upper_seq=row["event_upper_seq"]),
                        feedback_ids=[], exit_code=0, evidence_ref="isolated",
                        inputs=dict(pins, ledger=row["source_ledger_sha256"], **proofs), environment={"test": "only"},
                        artifacts={"portal.snapshot": self.pin, "portal.access": host.put(self.state, access)})
        host.record(self.state, manifest)
        return row

    def test_restricted_grade_does_not_enter_watch(self):
        original = self.qualify

        def restricted(line, binding):
            pointer = original(line, binding)
            if line == "short":
                path = Path(pointer["proof"])
                proof = json.loads(path.read_bytes())
                proof["records"]["A"]["signals"]["TALIB::ROC"]["grade"] = "B"
                path.write_bytes(encode(proof))
                pointer["proof_sha256"] = sha(path.read_bytes())
            return pointer

        with patch.object(self, "qualify", side_effect=restricted):
            self.prepare(qualified=True)

        def inspect(request):
            status, raw = request(self.path(page="factors"))
            self.assertEqual(status, 200)
            lines = json.loads(raw)["watch"]
            self.assertEqual(lines["short"], {"status": "invalid"})
            self.assertEqual(len(lines["long"]["boards"]), 3)

        self.boot(inspect)

    def test_http_read_only_and_separate(self):
        self.prepare()
        def inspect(request):
            url = self.path(page="factors", snapshot_sha256=self.pin)
            status, raw = request(url)
            self.assertEqual(status, 200)
            view = json.loads(raw)
            self.assertIn("watch", view)
            self.assertEqual([len(view["watch"][line]["boards"]) for line in ("long", "short")], [3, 2])
            self.assertNotIn("input_sha256", str(view))
            for extra in ("&export=1", "&record_id=score-1"):
                code, payload = request(url + extra)
                self.assertEqual(code, 200)
                self.assertNotIn("watch", json.loads(payload))
            self.assertNotIn("watch", json.loads(request(self.path(page="portfolio"))[1]))
            self.assertEqual(request(url + "&line=long")[0], 400)
            self.assertEqual(request(url, "POST")[0], 405)
            self.assertEqual(request(url, "HEAD"), (200, b""))
        self.boot(inspect)

    def test_gap_counts_are_bounded_and_do_not_leak_exclusions(self):
        reasons = {"A": "代码待核", "B": "输入晚到或无时间", "C": "同池比较缺项",
                   "D": "<img>private", "E": "缺输入", "F": "代码待核"}
        counts = watch._gap_counts(reasons)
        self.assertEqual(counts, {"代码待核": 2, "输入晚到或无时间": 1, "同池比较缺项": 1,
                                  "缺输入": 1, "其他排除": 1})
        self.assertEqual(watch._gap_counts({}), {})
        self.assertEqual(sum(counts.values()), len(reasons))

    def test_watch_gap_counts_are_per_line_and_never_exported(self):
        self.prepare()

        def inspect(request):
            path = self.path(page="factors", snapshot_sha256=self.pin)
            status, payload = request(path)
            self.assertEqual(status, 200)
            lines = json.loads(payload)["watch"]
            for line in ("long", "short"):
                self.assertEqual(lines[line]["gaps"], {"缺输入": 1})
                self.assertNotIn("MISSING", str(lines[line]))
                for board in lines[line]["boards"]:
                    self.assertNotIn("gaps", board)
                    counts = board["coverage"]
                    self.assertEqual(counts["eligible"] - counts["scored"], sum(lines[line]["gaps"].values()))
            code, raw = request(path + "&export=1")
            self.assertEqual(code, 200)
            self.assertNotIn("watch", json.loads(raw))
        self.boot(inspect)

    def test_browser_export_rechecks_access_and_never_downloads_watch(self):
        import subprocess
        row = self.prepare()
        replies = {}

        def inspect(request):
            path = self.path(page="factors", snapshot_sha256=self.pin)
            for op, suffix in (("read", ""), ("export", "&export=1")):
                code, body = request(path + suffix)
                allowed = phase == "normal" or (phase == "read_only" and op == "read")
                self.assertEqual(code, 200 if allowed else 403)
                replies[phase + "_" + op] = [code, json.loads(body)]

        for phase in ("normal", "read_only", "revoked"):
            if phase != "normal":
                host.fixture_decision(self.state, row, "export" if phase == "read_only" else "read",
                                      revoked=True)
            self.boot(inspect)
        web = Path(__file__).resolve().parents[1] / "apps/web"
        script = "const replies=" + json.dumps(replies) + ";\n" + (web / "workspace.js").read_text()
        script += r"""
const assert=require('node:assert/strict');
const nodes={};
const $=k=>nodes[k]??={isConnected:true,replaceChildren(){this.innerHTML='';}};
const history={replaceState(){}}, heading=()=>'', escapeHTML=String;
let files=[], clicks=0;
const document={createElement:()=>({click(){clicks++}})};
URL.createObjectURL=blob=>{files.push(blob); return 'blob:fake';};
const pause=()=>new Promise(done=>setImmediate(done));
let phase, calls;
const shown=replies.normal_read[1], expected=replies.normal_export[1];
async function fetch(path,opts){
  const q=new URL(path,'http://localhost').searchParams;
  const op=q.has('export')?'export':'read';
  calls.push(op);
  assert.equal(q.get('snapshot_sha256'), shown.snapshot_sha256);
  const [status,body]=replies[phase+'_'+op];
  return {status,ok:status===200,json:async()=>structuredClone(body)};
}
(async()=>{
  replies.leak_export=replies.normal_read;
  replies.drift_export=[200,{...expected,items: [{label:'not displayed'}]}];
  const seen={};
  for(const mode of ['normal','read_only','revoked','leak','drift']){
    calls=[]; phase='normal';
    const {run_id,account_id}=shown.binding;
    renderRun('factors','','',new URLSearchParams({run_id,account_id,snapshot_sha256:shown.snapshot_sha256}));
    await pause();
    const root=$('#run-result'), filters=$('#run-filter');
    assert.ok(root.innerHTML.includes('研究观察榜'));
    phase=mode;
    const before=clicks;
    filters.onsubmit({preventDefault(){},submitter:{value:'export'}});
    await pause();
    seen[mode]=[clicks-before,root.innerHTML.includes('研究观察榜'),filters.hidden,
                Boolean($('#run-message').textContent),calls.join(',')];
    if (filters.hidden) assert.equal(root.innerHTML,'');
  }
  console.error(JSON.stringify(seen));
  assert.deepEqual(seen,{
    normal:[1,true,false,false,'read,export,read'], read_only:[0,true,false,true,'read,export,read'],
    revoked:[0,false,true,true,'read,export'], leak:[0,false,true,true,'read,export'], drift:[0,false,true,true,'read,export']
  });
  assert.equal(files.length,1);
  assert.deepEqual(JSON.parse(await files[0].text()),expected);
  assert.ok(!Object.hasOwn(expected,'watch'));
})().catch(error=>{console.error(error);process.exitCode=1;});
"""
        run = subprocess.run(["node", "-"], input=script, text=True, capture_output=True, timeout=12)
        self.assertEqual(run.returncode, 0, run.stderr[-1600:])

    def test_changed_export_does_not_hide_other_line(self):
        self.prepare()
        (self.folders["long"] / "equal_weight-全榜.json").write_bytes(b"{}")
        def inspect(request):
            status, raw = request(self.path(page="factors"))
            self.assertEqual(status, 200)
            result = json.loads(raw)
            self.assertIn("watch", result)
            self.assertEqual(result["watch"]["long"], {"status": "invalid"})
            self.assertEqual(len(result["watch"]["short"]["boards"]), 2)
        self.boot(inspect)

    def test_untrusted_files_and_dates(self):
        plan, folder = bundle(self.state, "long")
        def read(**kwargs):
            return watch.read_line(self.state, plan | kwargs, line="long", cutoff="2025-01-02T22:00:00Z")
        self.assertEqual(len(read()["boards"]), 3)
        for field in ("source_version", "input_sha256", "task", "adapter", "manifest_sha256", "line"):
            with self.assertRaises(ValueError):
                read(**{field: "0" * 64})
        with self.assertRaises(ValueError):
            read(as_of="2026-01-01T21:00:01Z")
        pool = Path(plan["source"])
        original = pool.read_bytes()
        pool.write_bytes(original + b" ")
        with self.assertRaises(ValueError):
            read()
        pool.write_bytes(original)
        item = folder / "来源.json"
        target = item.rename(self.state / "elsewhere")
        item.symlink_to(target)
        with self.assertRaises((ValueError, OSError)):
            read()

    def test_rehashed_score_and_archive_must_agree_with_input(self):
        def wrong_score(packet, archive):
            packet["rows"][0]["score"] = archive["full"][0]["score"] = 99
        for line in ("long", "short"):
            with self.subTest(line=line):
                plan, _ = bundle(self.state, line, change=wrong_score)
                with self.assertRaisesRegex(ValueError, "WATCH_SCORE"):
                    watch.read_line(self.state, plan, line=line, cutoff="2025-01-02T22:00:00Z")

    def test_rehashed_reason_cannot_name_a_different_method(self):
        def wrong_reason(packet, archive):
            text = "ROC 反转百分位，前20观察"
            packet["rows"][0]["reason"] = archive["full"][0]["reason"] = text
        plan, _ = bundle(self.state, "long", change=wrong_reason)
        with self.assertRaisesRegex(ValueError, "WATCH_REASON"):
            watch.read_line(self.state, plan, line="long", cutoff="2025-01-02T22:00:00Z")

    def test_scores_include_ties_reversal_and_equal_weight_before_rounding(self):
        inputs = {sid: dict(zip((*watch.SIGNALS["long"], *watch.SIGNALS["short"]), values))
                  for sid, values in zip("ABC", [(1, 9, -1), (1, 5, -1), (3, 5, 2)])}
        for variant, scores in {
            "momentum_12_1": [50, 50, 100], "gross_profit_assets": [100, 50, 50],
            "equal_weight": [75, 50, 75], "roc10_trend": [50, 50, 100],
            "roc10_reversal": [250/3, 250/3, 100/3],
        }.items():
            rows = [dict(security_id=sid, rank=n, score=score, reason=watch.REASONS[variant] + "，前20观察")
                    for n, (sid, score) in enumerate(zip("ABC", scores), 1)]
            watch._check_scores(variant, rows, inputs)
            rows[0]["score"] += 0.01
            with self.assertRaisesRegex(ValueError, "WATCH_SCORE"):
                watch._check_scores(variant, rows, inputs)

    def test_hidden_tail_must_also_match_input(self):
        inputs = {str(n): {"TALIB::ROC": -n} for n in range(1, 22)}
        rows = [dict(security_id=str(n), rank=n, score=100 * (22 - n) / 21,
                     reason="ROC 追涨百分位" + ("，前20观察" if n <= 20 else "，展示范围外"))
                for n in range(1, 22)]
        watch._check_scores("roc10_trend", rows, inputs)
        rows[-1]["score"] = 0
        with self.assertRaisesRegex(ValueError, "WATCH_SCORE"):
            watch._check_scores("roc10_trend", rows, inputs)

    def test_self_consistent_manifest_with_false_top(self):
        def mismatch(packet, full):
            full["full"][0]["score"] = 99
        plan, _ = bundle(self.state, "short", change=mismatch)
        with self.assertRaises(ValueError):
            watch.read_line(self.state, plan, line="short", cutoff="2025-01-02T22:00:00Z")

    def check_watch_expiration(self, missing, expired_at_start):
        from datetime import UTC, datetime
        from email.message import Message
        from types import SimpleNamespace
        from urllib.parse import urlsplit
        import test_portal_workspace as workspace
        from domains.portal import routes

        snapshot = workspace.original()
        snapshot["expires_at"] = "2090-06-01T00:00:00Z"
        if missing:
            snapshot["pages"].pop("factors")
        with patch.object(workspace, "original", return_value=snapshot):
            self.prepare()
        handler = SimpleNamespace(state_dir=self.state, headers=Message(),
                                  server=SimpleNamespace(server_port=8080), send_json=lambda code, body: (code, body))
        handler.headers["Host"] = "127.0.0.1:8080"
        before = datetime(2090, 5, 31, 23, 59, 59, tzinfo=UTC)
        expiry = datetime(2090, 6, 1, tzinfo=UTC)
        url = urlsplit(self.path(page="factors"))
        with patch.object(routes, "datetime") as clock:
            clock.now.return_value = before
            code, valid = routes.get(handler, url)
            self.assertEqual(code, 200)
            self.assertEqual(set(valid["watch"]), {"long", "short"})
            with patch.object(watch, "read_line", wraps=watch.read_line) as read:
                clock.now.side_effect = [expiry if expired_at_start else before, expiry]
                code, expired = routes.get(handler, url)
                self.assertEqual(code, 200)
                self.assertNotIn("watch", expired)
                self.assertEqual(expired["status"], "expired")
                self.assertEqual(read.call_count, 0 if expired_at_start else 2)

    def test_missing_factors_do_not_mask_snapshot_expiry(self):
        self.check_watch_expiration(missing=True, expired_at_start=True)

    def test_watch_expires_before_response(self):
        self.check_watch_expiration(missing=False, expired_at_start=False)

    def test_read_withdrawn_during_watch(self):
        row = self.prepare()
        from domains.portal import routes
        from email.message import Message
        from types import SimpleNamespace
        from urllib.parse import urlsplit
        handler = SimpleNamespace(state_dir=self.state, headers=Message(),
                                  server=SimpleNamespace(server_port=8080), send_json=lambda code, body: (code, body))
        handler.headers["Host"] = "127.0.0.1:8080"
        original = watch.read_line
        def withdraw(*args, **kwargs):
            out = original(*args, **kwargs)
            if kwargs["line"] == "long":
                host.fixture_decision(self.state, row, "read", revoked=True)
            return out
        with patch.object(watch, "read_line", side_effect=withdraw):
            code, payload = routes.get(handler, urlsplit(self.path(page="factors")))
        self.assertEqual(code, 403)
        self.assertNotIn("watch", payload)

    def test_scored_pool_cannot_be_silently_reduced(self):
        def drop(packet, full):
            full["excluded"]["A"] = "无理由移除"
            full["full"] = []
            packet.update(status="insufficient", rows=[], coverage={"eligible": 2, "scored": 0})
        plan, _ = bundle(self.state, "long", change=drop)
        with self.assertRaises(ValueError):
            watch.read_line(self.state, plan, line="long", cutoff=plan["as_of"])


    def test_explicit_exclusions_must_have_no_signal_or_risk(self):
        for line, signals in (("long", ("JKP153:ret_12_1", "JKP153:gp_at")), ("short", ("TALIB::ROC",))):
            row = {"security_id": "A", "ticker": "TEST", "excluded": "无许可"}
            for field in (*signals, "TALIB::NATR"):
                with self.subTest(line=line, field=field):
                    self.assertRaises(ValueError, watch._expected_exclusions, {"A": {**row, field: 0}}, line, None)
                    self.assertEqual({"A": "无许可"},
                                     watch._expected_exclusions({"A": {**row, field: None}}, line, None))

    def test_input_rejects_future_labels(self):
        plan, folder = bundle(self.state, "short")
        src = Path(plan["source"])
        pool = json.loads(src.read_bytes())
        pool["rows"][0]["forward_return"] = 0.5
        src.write_bytes(encode(pool))
        plan.pop("manifest_sha256")
        plan["input_sha256"] = sha(src.read_bytes())
        target = folder.rename(folder.parent / sha(encode(plan)))
        record = target / "来源.json"
        record.write_bytes(encode(json.loads(record.read_bytes()) | plan))
        plan["manifest_sha256"] = sha(record.read_bytes())
        with self.assertRaises(ValueError):
            watch.read_line(self.state, plan, line="short", cutoff=plan["as_of"])


if __name__ == "__main__":
    unittest.main()

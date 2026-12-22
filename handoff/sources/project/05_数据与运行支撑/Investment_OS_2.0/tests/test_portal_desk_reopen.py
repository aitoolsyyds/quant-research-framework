"""Read-only Portal projections and independent fixed queries against disposable fixtures."""
from contextlib import closing
from copy import deepcopy
from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest

# In a frozen verification tree this file may live under 专项, outside the app.
if __name__ == "__main__" and sys.argv[1:] == ["--fixed-query"]:
    sys.path[:0] = [os.getcwd(), str(Path.cwd() / "tests")]

import test_portal_workspace as fixture
from domains.control import contracts
from domains.data_support import storage
from domains.portal import workspace


def _require(condition, reason):
    if not condition:
        raise AssertionError(reason)


def _row(label, value, proof):
    row = dict(label=label, value=value, proof=proof)
    _require(all(type(s) is str and s.strip() and s.isprintable() and len(s) <= 180 for s in row.values()),
             "核对字段不完整")
    return row


def _open(snapshot, pin, **options):
    # Use exactly the original test's isolated read/export context, never a host grant.
    case = fixture.PortalWorkspaceTests()
    case.snapshot, case.pin = snapshot, pin
    return case.open(**options)


def _reopen(store):
    snapshot = fixture.original()
    snapshot["gaps"] = {"performance": ["BENCHMARK_MISSING"]}
    pin = contracts.digest(snapshot)
    archive = store.publish("portal", "1", pin, snapshot, writer="fixture")
    correction = fixture.correction()
    first = _open(snapshot, pin, now=fixture.VERIFIED, corrections=[correction],
                  clickup=dict(task_id="fixture-1", status="paused"))
    before = first.export()
    _require(tuple(before["pages"]) == workspace.PAGES and not before["corrections"], "更正提前可见或页面缺失")
    for page, data in before["pages"].items():
        _require(data["read_only"] and data == first.query(page) == first.export(page), "导出与查询不一致")
    opportunity, = first.query("opportunities", filters={"path": "value"})["items"]
    card, = first.query("research", record_id=opportunity["card_id"])["items"]
    portfolio, = first.query("portfolio")["items"]
    _require(card["evidence_ids"] == ["filing-1"] and portfolio["target_qty"] == "3", "判断或组合来源不符")
    tasks = first.query("infrastructure")
    _require(tasks["clickup"]["task_url"].endswith("/fixture-1") and tasks["items"][0]["status"] == "paused",
             "维护入口或任务状态不符")

    changed = deepcopy(snapshot)
    changed["config"].update(config_id="cfg-2", budget="8000.00", risk_preference="高波动")
    changed.update(config_id="cfg-2", config_sha256=contracts.digest(changed["config"]),
                   report_id=correction["report_id"], ledger_id=correction["ledger_id"],
                   ledger_snapshot_sha256=correction["ledger_snapshot_sha256"],
                   event_upper_seq=correction["event_upper_seq"])
    changed["pages"]["holdings"][0].update(event_seq=5, quantity="3")
    changed["pages"]["performance"][0].update(record_id="report-2", report_id="report-2")
    new_pin = contracts.digest(changed)
    updated = store.publish("portal", "2", new_pin, changed, writer="fixture")
    new_view = _open(store.read(updated), new_pin)
    new_config, = new_view.query("personal")["items"]
    _require(new_config["budget"] == "8000.00" and new_view.query("holdings")["items"][0]["event_seq"] == 5,
             "换版对照未改变")
    try:
        _open(changed, pin)
    except workspace.WorkspaceError as exc:
        _require((exc.status, exc.code) == (409, "SNAPSHOT_MISMATCH"), "快照拒绝原因异常")
        refusal = f"{exc.status} · {exc.code}"
    else:
        raise AssertionError("旧摘要错误接收了新内容")

    limited = dict(status="rate_limited", task_id=tasks["clickup"]["task_id"], last_verified_at=fixture.VERIFIED)
    pending = store.publish("pending", "1", pin, limited, writer="fixture")
    saved = store.read(store.lookup("pending", "1", pin))
    _require(saved == limited, "待同步条目未读回")
    saved.update(pending_ref=pending["key"], synced=True, business_complete=True)
    restored = store.read(store.lookup("portal", "1", pin))
    _require(restored == snapshot and archive["input_version"] == pin, "旧版读回有差异")
    after = _open(restored, pin, clickup=saved, corrections=[correction]).export()
    sync = after["pages"]["infrastructure"]["clickup"]
    _require(sync["status"] == "pending_sync" and sync["reason"] == "rate_limited"
             and sync["pending_ref"] == pending["key"] and sync["last_verified_at"] == fixture.VERIFIED
             and not ({"synced", "business_complete"} & sync.keys()), "限流被错误表述为已完成")
    _require(after["binding"] == before["binding"] and after["snapshot_sha256"] == pin, "重开场次绑定改变")
    for page in ("personal", "holdings", "risk", "performance"):
        _require(after["pages"][page]["items"] == before["pages"][page]["items"], "重开原截面改变")
    config, = after["pages"]["personal"]["items"]
    holding, = after["pages"]["holdings"]["items"]
    report = after["pages"]["performance"]
    revision, = after["corrections"]
    binding = after["binding"]
    _require(config["budget"] == "1234.50" and config["risk_preference"] == "低波动"
             and config["source_sha256"] == binding["config_sha256"], "原资金或风险不符")
    _require(binding["event_upper_seq"] == holding["event_seq"] == 4 and revision["event_upper_seq"] == 5
             and revision["supersedes"] == binding["report_id"] and revision["source_ref"] == correction["source_ref"],
             "历史序号与补记未分离")
    _require((report["status"], report["reason"], report["last_verified_at"]) ==
             ("partial", "BENCHMARK_MISSING", fixture.VERIFIED), "复盘限制或核实时间缺失")
    rows = [
        _row("场次只读导出", f'{binding["run_id"]} 共 {len(before["pages"])} 页，机会 {opportunity["record_id"]} 关联判断 {card["record_id"]}，组合目标 {portfolio["target_qty"]} 股',
             contracts.digest(before)),
        _row("配置换版后重开", f'新版预算 {new_config["budget"]}，原版 {binding["config_id"]} 仍为 {config["budget"]} {config["currency"]}、{config["risk_preference"]}，最大回撤 {config["max_drawdown_pct"]}%',
             config["source_sha256"]),
        _row("拒绝混用版本", f'新配置配旧摘要被拒绝，{refusal}', new_pin),
        _row("原账本与补记", f'{binding["ledger_id"]} 截止序号 {holding["event_seq"]}，持仓 {holding["quantity"]} 股。更正 {revision["report_id"]} 单列至序号 {revision["event_upper_seq"]}',
             binding["ledger_snapshot_sha256"] + " → " + revision["ledger_snapshot_sha256"]),
        _row("限流与待同步", f'隔离输入 {sync["task_id"]} 因限流待同步，最近核实 {sync["last_verified_at"]}，未连接 ClickUp', sync["pending_ref"]),
        _row("复盘受限", f'缺少基准，净值 {report["items"][0]["closing_nav"]}，最近核实 {report["last_verified_at"]}',
             binding["report_id"] + " · " + contracts.digest(report)),
    ]
    return rows, restored, pin


def _worker():
    request = json.load(sys.stdin)
    store = storage.IsolatedStore(Path(request["directory"]))
    try:
        view = _open(request["snapshot"], request["pin"])
    except workspace.WorkspaceError as exc:
        print(json.dumps({"reason": exc.code, "status": exc.status}))
        return 1
    report = storage.run_sample(store)
    result = view.query("holdings")
    ref = store.publish("holdings", "1", request["pin"], result, writer="fixture")
    _require(store.read(ref) == result, "场次查询回读不符")
    print(json.dumps(dict(report=report, holdings=ref)))
    return 0


def _execute(directory, snapshot, pin):
    command = [sys.executable, "-IB", str(Path(__file__).resolve()), "--fixed-query"]
    request = dict(directory=str(directory), snapshot=snapshot, pin=pin)
    child = subprocess.run(command, cwd=Path(storage.__file__).resolve().parents[2],
                           input=json.dumps(request), text=True, capture_output=True, timeout=40)
    _require(child.returncode in (0, 1) and child.stdout.strip(), "独立查询进程无结构化结果")
    result = json.loads(child.stdout)
    artifacts = {}
    if child.returncode == 0:
        report = result["report"]
        _require(report["node"] == sys.executable and report["resources"]["volume"] == storage.guard.UUID,
                 "执行环境与预期不一致")
        _require(report["output"]["input_version"] == report["source"]["sha256"], "查询未绑定固定输入")
        expected = dict(source=storage.fixed_input(), output={"A": 5}, holdings=_open(snapshot, pin).query("holdings"))
        readback = {}
        for name, payload in expected.items():
            ref = result["holdings"] if name == "holdings" else report[name]
            raw = (directory / (ref["key"] + ".json")).read_bytes()
            meta, data = json.loads(raw)
            _require(meta == ref and data == payload, "独立读回产物与预期不一致")
            readback[name] = data
            artifacts[name] = sha256(raw).hexdigest()
        result["count"] = len(readback["source"])
        result["total"] = readback["output"]["A"]
        _require(result["total"] == sum(r["units"] for r in readback["source"] if r["id"] == "A"),
                 "固定查询与源行不一致")
    else:
        _require(result == {"reason": "SNAPSHOT_MISMATCH", "status": 409}, "失败进程并非预期的摘要拒绝")
    return child.returncode, result, artifacts


def _audit(root, snapshot, pin):
    ids = ("desk-original", "desk-replay", "desk-rejected")
    pins = (pin, pin, contracts.digest({"wrong": pin}))
    results = [_execute(root / name, snapshot, expected) for name, expected in zip(ids, pins)]
    _require([r[0] for r in results] == [0, 0, 1], "独立场次退出状态异常")
    report = results[0][1]["report"]
    _require(results[0] == results[1], "独立查询结果或环境不一致")
    code = contracts.digest([sha256(Path(file).read_bytes()).hexdigest()
                             for file in (__file__, storage.__file__, workspace.__file__, fixture.__file__, contracts.__file__)])
    version = report["inventory"]["python"]
    env = dict(python=version["version"] + "." + str(version["patch"]), platform=sys.platform,
               interpreter=Path(report["node"]).name)
    common = dict(schema_version=contracts.VERSION, task_id="desk-query", component="Portal",
                  scope=snapshot["scope"], source_ref=snapshot["run_id"], as_of=fixture.VERIFIED,
                  sample_window=[snapshot["valuation_at_utc"], snapshot["published_at"]],
                  command=[env["interpreter"], "-IB", Path(__file__).name, "--fixed-query"],
                  code_version=code, environment=env, feedback_ids=[],
                  config=dict(version=snapshot["config_id"], digest=snapshot["config_sha256"]),
                  ledger=dict(ledger_id=snapshot["ledger_id"], event_upper_seq=snapshot["event_upper_seq"],
                              digest=snapshot["ledger_snapshot_sha256"]))
    with closing(sqlite3.connect(":memory:")) as db:
        db.row_factory = sqlite3.Row
        contracts.install(db)

        def call(action, **fields):
            return contracts.handle(db, action, fields, now=fixture.LATER)

        def record(name, manifest):
            body = dict(manifest, run_id=name, evidence_ref="isolated:" + name)
            saved = call("record_run", **body)
            read = call("get_run", run_id=name)
            _require(saved == read and read["manifest"] == body and read["digest"] == contracts.digest(body),
                     "审计记录与输入不符")
            return read

        records = []
        for name, expected, (exit_code, result, files) in zip(ids, pins, results):
            inputs = dict(snapshot=pin, expected=expected, fixed=contracts.digest(storage.fixed_input()))
            manifest = dict(common, exit_code=exit_code, artifacts=files, inputs=inputs)
            if exit_code:
                manifest["failure"] = result["reason"]
            records.append(record(name, manifest))
        original, replay, failed = records
        _require([r["status"] for r in records] == ["recorded", "recorded", "failed"], "错误退出未记录")
        match = call("verify_run", run_id=ids[0], replay_id=ids[1])
        _require(match["status"] == "match" and not match["differences"]
                 and match["digests"] == [original["digest"], replay["digest"]]
                 and len(set(match["evidence_refs"])) == 2, "复现对照缺独立证据")
        try:
            call("verify_run", run_id=ids[0], replay_id=ids[0])
        except ValueError as exc:
            _require(str(exc) == "INDEPENDENT_EVIDENCE_REQUIRED", "重复证据拒绝原因异常")
            refusal = str(exc)
        else:
            raise AssertionError("同一记录被错误当作独立证据")
        partial = dict(replay["manifest"], inputs={})
        del partial["environment"]
        gap = record("desk-gap", partial)
        check = call("verify_run", run_id=ids[0], replay_id=gap["manifest"]["run_id"])
        _require(gap["status"] == check["status"] == "gap" and set(gap["gaps"]) == {"environment", "inputs"},
                 "缺环境或输入未识别")
        _require(call("verify_run", run_id=ids[0], replay_id=ids[2])["status"] == "failed", "错误退出被误认作一致")
    first = original["manifest"]
    rows = [
        _row("固定场次查询", f'{first["run_id"]} 退出码 {first["exit_code"]}，配置 {first["config"]["version"]}，事件上限 {first["ledger"]["event_upper_seq"]}，产物 {len(first["artifacts"])} 件',
             original["digest"]),
        _row("独立进程复现", f'{replay["manifest"]["run_id"]} 退出码 {replay["manifest"]["exit_code"]}，同代码、环境、配置和输入，差异 {len(match["differences"])} 项',
             "两次记录 " + " · ".join(match["digests"])),
        _row("拒绝自我比对", f'{first["run_id"]} 不能既作原始记录又作复现证据', refusal + " · " + original["digest"]),
        _row("错误退出", f'快照摘要不符，拒绝查询，退出码 {failed["manifest"]["exit_code"]}，产物 {len(failed["manifest"]["artifacts"])} 件',
             failed["manifest"]["run_id"] + " · " + failed["digest"]),
        _row("复现资料缺口", f'删减副本缺环境和输入，共 {len(gap["gaps"])} 项，无法复现', gap["digest"]),
    ]
    return rows, results[0][1], first["artifacts"]


def _environment(result, artifacts):
    report = result["report"]
    inventory = report["inventory"]
    python = inventory["python"]
    _require(report["ok"] and report["available"] == ["python"] and python["ran"] is True,
             "固定查询环境不满足原模块要求")
    required = {"python": python["version"], "fixture-dependency": "1"}
    missing = storage.environment_report(report["node"], inventory, required, resources=report["resources"])
    _require(not missing["ok"] and missing["available"] == ["python"]
             and missing["missing"] == ["fixture-dependency"], "未识别缺依赖")
    unavailable = storage.environment_report(report["node"], dict(inventory, probe=dict(version="1", ran=False)),
                                              {"probe": "1"}, resources=report["resources"])
    _require(not unavailable["ok"] and unavailable["failed"] == ["probe"] and not unavailable["available"],
             "安装记录被误当成可执行")
    return [
        _row("解释器与资源", f'Python {python["version"]}.{python["patch"]}，逻辑核数 {report["resources"]["cpu_count"]}，已执行固定查询',
             contracts.digest({"inventory": inventory, "resources": report["resources"]})),
        _row("依赖缺项反例", f'可运行 {len(missing["available"])} 项，虚构依赖缺失 {len(missing["missing"])} 项', contracts.digest(missing["missing"])),
        _row("无法执行反例", f'虚构工具有版本但未运行，可用 {len(unavailable["available"])} 项，拒绝 {len(unavailable["failed"])} 项',
             contracts.digest(unavailable["inventory"])),
        _row("固定输入与产物", f'读取 {result["count"]} 条，A 合计 {result["total"]}，两个隔离目录均已读回',
             "输入与输出 " + artifacts["source"] + " · " + artifacts["output"]),
    ]


def collect():
    temp = Path(os.environ["TMPDIR"])
    storage.guard.require_external_output(temp)
    _require(temp.resolve(strict=True) == temp and temp.is_relative_to(storage.TEMP), "需要受保护的临时目录")
    with tempfile.TemporaryDirectory(dir=temp, prefix="desk-reopen-") as directory:
        root = Path(directory)
        portal, snapshot, pin = _reopen(storage.IsolatedStore(root / "archive"))
        audit, result, artifacts = _audit(root, snapshot, pin)
        return {"D00-09": portal, "D00-08": audit, "D09-16": _environment(result, artifacts)}


class ReopenEvidence(unittest.TestCase):
    def test_collect(self):
        result = collect()
        self.assertEqual(set(result), {"D00-09", "D00-08", "D09-16"})
        for rows in result.values():
            self.assertIs(type(rows), list)
            self.assertGreaterEqual(len(rows), 3)
            for row in rows:
                self.assertEqual(set(row), {"label", "value", "proof"})
                for s in row.values():
                    self.assertIs(type(s), str)
                    self.assertTrue(s.strip())
                    self.assertLessEqual(len(s), 180)
                    self.assertNotRegex(s, r"[/\\]|://|密钥|已通过")
        self.assertIn("待同步", str(result["D00-09"]))
        self.assertIn("退出码 1", str(result["D00-08"]))
        self.assertIn("INDEPENDENT_EVIDENCE_REQUIRED", str(result["D00-08"]))
        self.assertIn("合计 5", str(result["D09-16"]))

    def test_out_of_range_event_and_invalid_correction(self):
        snapshot = fixture.original()
        snapshot["pages"]["holdings"][0]["event_seq"] = 5
        with self.assertRaisesRegex(workspace.WorkspaceError, "EVENT_AFTER_CUTOFF"):
            _open(snapshot, contracts.digest(snapshot))
        snapshot = fixture.original()
        with self.assertRaisesRegex(workspace.WorkspaceError, "CORRECTION_CHAIN_MISMATCH"):
            _open(snapshot, contracts.digest(snapshot), corrections=[fixture.correction(supersedes="wrong")])

    def test_rate_limit_without_local_reference(self):
        snapshot = fixture.original()
        state = dict(status="rate_limited", task_id="fixture-1")
        result = _open(snapshot, contracts.digest(snapshot), clickup=state).query("infrastructure")["clickup"]
        self.assertEqual(result["status"], "pending_sync")
        self.assertIsNone(result["pending_ref"])
        with self.assertRaisesRegex(workspace.WorkspaceError, "MISSING_READBACK"):
            _open(snapshot, contracts.digest(snapshot), clickup=dict(state, status="synced"))


if __name__ == "__main__":
    if sys.argv[1:] == ["--fixed-query"]:
        sys.exit(_worker())
    unittest.main()

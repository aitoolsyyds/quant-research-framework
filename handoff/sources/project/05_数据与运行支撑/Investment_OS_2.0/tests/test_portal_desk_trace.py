"""Replay synthetic desk evidence against the original modules. No live readers or dispatch."""
from contextlib import contextmanager
from copy import deepcopy
from datetime import datetime
import unittest

from domains.acceptance.acceptance import trace_chain
from domains.control import tasks
from domains.data_support import triggers
import test_acceptance_acceptance as chain
import test_control_tasks as control
import test_support_triggers as events


def _row(label, value, proof):
    row = dict(label=label, value=value, proof=proof)
    if not all(type(s) is str and s.strip() and s.isprintable() and len(s) <= 180 for s in row.values()):
        raise AssertionError("核对字段缺失或超长")
    return row


@contextmanager
def _isolated(case):
    # The original fixtures install their schemas on fresh :memory: connections.
    try:
        case.setUp()
        yield case
    finally:
        case.doCleanups()


def _report():
    check = unittest.TestCase()
    request = chain.request(*chain.fixture())
    full = trace_chain(**request)
    check.assertEqual(full["chain_status"], "passed")
    check.assertEqual(full["covered"], full["required"])
    check.assertFalse(full["execution_eligible"])
    check.assertEqual(full["grades"]["business"]["status"], "paused")
    check.assertEqual(full["grades"]["business"]["reason"], "AUTHORIZATION_MISSING")
    nodes = {r["stage"]: r for r in full["trace"]}
    check.assertEqual(set(nodes), set(full["required"]))
    check.assertEqual(list(nodes)[:6], ["report", "ledger", "execution", "order", "risk", "target"])
    for r in nodes.values():
        check.assertTrue(r["verified"])
        for stage, link in r["parents"].items():
            check.assertEqual(link, {key: nodes[stage][key] for key in link})

    report, ledger = nodes["report"]["data"], nodes["ledger"]["data"]
    fill = nodes["execution"]["data"]["fills"][0]
    check.assertEqual(report["nav_cents"], ledger["cash_cents"] +
                      sum(ledger["positions"].values()) * ledger["mark_price_cents"])
    check.assertEqual(ledger["fill_ids"], [fill["fill_id"]])
    check.assertEqual(nodes["risk"]["data"]["decision"], "allow")
    check.assertEqual(nodes["judgment"]["data"]["decision"], "candidate")
    check.assertEqual(nodes["data"]["data"]["records_digest"], chain.digest("原始资料"))

    missing = deepcopy(request)
    risk = next(r for r in missing["records"] if r["stage"] == "risk")
    missing["records"].remove(risk)
    part = trace_chain(**missing)
    check.assertEqual(part["chain_status"], "partial")
    check.assertEqual(part["required"], full["required"])
    check.assertIn("target", part["covered"])
    check.assertNotIn("report", part["covered"])
    gap, blocked = part["issues"][:2]
    check.assertEqual((gap["stage"], gap["reason"]), ("risk", "MISSING_RECORD"))
    check.assertEqual((blocked["stage"], blocked["parents"]), ("order", ["risk"]))
    missing["records"].extend([risk, deepcopy(risk)])
    replay = trace_chain(**missing)
    check.assertEqual(replay["trace"], full["trace"])
    check.assertEqual(replay["duplicates"], ["risk"])

    swapped = deepcopy(request)
    wrong = next(r for r in swapped["records"] if r["stage"] == "report")
    wrong["parents"]["ledger"]["source_version"] = "different"
    swapped["trusted"]["pins"]["report"] = chain.digest(wrong)
    denied = trace_chain(**swapped)
    check.assertEqual(denied["chain_status"], "failed")
    check.assertEqual(denied["issues"][0]["reason"], "BROKEN_LINK")
    check.assertFalse(denied["trace"])

    def refs(*stages):
        return " → ".join(nodes[s]["record_id"] for s in stages)

    return nodes, [
        _row("隔离报告回查", f"覆盖 {len(full['covered'])}/{len(full['required'])} 个环节，缺少业务授权，正式业务暂停",
             full["input_digest"]),
        _row("报告与账本", f"净值 {report['nav_cents']} 美分，现金 {ledger['cash_cents']} 美分，账本截至事件 {report['event_upper_seq']}",
             refs("report", "ledger")),
        _row("账本与成交", f"订单 {nodes['order']['data']['qty']} 股，成交 {fill['qty']} 股，费用 {fill['fee_cents']} 美分",
             refs("ledger", "execution", "order") + " · " + fill["fill_id"]),
        _row("决定与目标", f"样例风控允许，目标合计 {nodes['target']['data']['target_qty']} 股；本次只读核对",
             refs("order", "risk", "target")),
        _row("评分与研究判断", f"评分 {nodes['score']['data']['score']}，研究判断为候选，共用资料版本 {nodes['data']['source_version']}",
             refs("target", "score", "data") + "；" + refs("target", "judgment", "data")),
        _row("原始资料", f"可用时间 {nodes['data']['available_at']}，读取时间 {nodes['data']['data']['read_at']}",
             nodes["data"]["data"]["records_digest"]),
        _row("断点与重放", f"缺风控记录，订单起无法核实，覆盖 {len(part['covered'])}/{len(part['required'])}；补件后重复记录 {len(replay['duplicates'])} 条",
             gap["reason"] + " · " + blocked["digest"]),
        _row("错版拒收", f"报告引用的账本版本不符，拒绝连接，返回 {len(denied['trace'])} 个追溯节点",
             denied["issues"][0]["reason"] + " · " + denied["issues"][0]["digest"]),
    ]


def _health(case, report):
    case.assertEqual(case.submit(paused=True)["status"], "paused")
    case.expect("close-1", 3)
    case.expect("event-2", 6, second=1, trigger="material_event")
    previous = case.observation("verification", cycle_id="close-1", observed=3, second=4,
                                evidence_ref=report["record_id"])["evidence"]
    initial = case.status(second=5)["health"]
    case.assertEqual(initial["status"], "succeeded")
    case.assertEqual(initial["cycle_receipt"], previous)
    case.observation("notice-2", kind="notification", result="failed", observed=6, second=6)
    case.observation("refresh-2", kind="refresh", observed=7, second=7)
    case.observation("late-old", cycle_id="close-1", observed=2, second=8)
    case.observation("live", kind="heartbeat", result="healthy", observed=8, second=8, valid_for_seconds=5)
    before = case.db.total_changes
    view = case.status(second=9)
    case.assertEqual(before, case.db.total_changes)
    health = view["health"]
    case.assertEqual(health["status"], "stale")
    case.assertIsNone(health["cycle_receipt"])
    case.assertEqual(health["last_success"], previous)
    case.assertEqual(health["liveness"]["result"], "healthy")
    notice, refresh = health["notification"], health["refresh"]
    case.assertEqual((notice["result"], notice["observed_at"]), ("failed", control.stamp(6)))
    case.assertEqual((refresh["result"], refresh["observed_at"]), ("succeeded", control.stamp(7)))
    case.observation("failed-2", cycle_id="event-2", result="failed", observed=9, second=10)
    current = case.status(second=10)["health"]
    case.assertEqual(current["status"], "failed")
    case.assertEqual(current["last_success"], previous)

    def time(event, key="observed_at"):
        return datetime.fromisoformat(event[key]).isoformat(timespec="seconds")

    old = health["last_success"]
    failed = current["cycle_receipt"]
    return [
        _row("上次业务成功", f"观察 {time(old)}，登记 {time(old, 'recorded_at')}",
             f"{old['source']} · {old['cycle_id']} · {old['evidence_ref']}"),
        _row("下一周期待查", f"应到 {time(health['due'], 'due_at')}，查询 {time(view, 'reported_at')}。缺本期回执，旧结果已陈旧",
             health["due"]["cycle_id"] + " · " + health["due"]["evidence_ref"]),
        _row("通知状态", f"样例通知失败，观察 {time(notice)}", notice["event_id"]),
        _row("页面刷新", f"样例刷新成功，观察 {time(refresh)}，不能替代业务回执", refresh["event_id"]),
        _row("业务失败回执", f"本期失败，观察 {time(failed)}；心跳正常仍保留失败", failed["event_id"]),
    ]

def _updates(case, nodes):
    rows = []
    for reason, text, inputs in (
        ("observation_interrupted", "来源失联，观察中断", {"source_online": False}),
        ("budget_hold", "预算不足，暂缓依赖调用", {"budget_status": "insufficient"}),
        ("data_pending", "数据未就绪，等待资料", {"ready_at": None}),
    ):
        result = case.register(**inputs)
        case.assertEqual(result["status"], reason)
        rows.append(_row("暂缓原因", text, result["status"] + " · " + chain.digest(result)))
    case.assertEqual(case.db.execute("SELECT count(*) FROM control_tasks").fetchone()[0], 0)

    for kind, label in (("daily", "日更"), ("weekly", "周汇"), ("critical", "关键通知")):
        event = dict(events.EVENT, kind=kind, evidence_sha256=nodes["data"]["digest"])
        original = case.register(event)
        key = original["plan_id"]
        case.assertEqual(original["decision"], "research")
        case.assertFalse(original["scheduled"])
        case.assertEqual(tasks.handle(case.db, "status", {"task_id": key}, now=events.NOW)["status"], "paused")
        case.assertEqual(case.register(event), original)
        for step in ("discover", "review"):
            case.observe(key, step)
        # Only test_support_triggers' synthetic lookup table is used. No delivery occurs.
        unknown = case.observe(key, "portal", "unknown", "lost." + key)
        case.assertIsNone(unknown["next_step"])
        case.assertEqual(case.register(event)["status"], "query_original")
        lookup = case.observe(key, "portal", "not_applied", "lookup." + key)
        case.assertEqual(lookup["next_step"], "portal")
        done = case.observe(key, "portal")
        case.assertEqual(case.observe(key, "portal"), done)
        case.assertEqual(case.register(event), done)
        with case.assertRaisesRegex(ValueError, "step not eligible"):
            case.observe(key, "portal", ref="duplicate." + key)
        actual = triggers.status(case.db, key)
        case.assertEqual(done, actual)
        confirmed = [r for r in actual["history"] if r["outcome"] == "confirmed"]
        case.assertEqual([r["step"] for r in confirmed], ["discover", "review", "portal"])
        case.assertEqual(actual["status"], "confirmed")
        case.assertEqual([r["outcome"] for r in actual["history"][-3:]],
                         ["unknown", "not_applied", "confirmed"])
        rows.append(_row(label + "去重", f"隔离样例：发现、复核后，应用未知先查原记录，查明未应用后确认 {sum(r['step'] == 'portal' for r in confirmed)} 次。未外发",
                         actual["history"][-3]["receipt_id"] + " → " + confirmed[-1]["receipt_id"]))
    ids = [row[0] for row in case.db.execute("SELECT task_id FROM control_tasks ORDER BY task_id")]
    plans = [triggers.status(case.db, key) for key in ids]
    case.assertCountEqual([p["event"]["kind"] for p in plans], ["daily", "weekly", "critical"])
    case.assertTrue(all(not p["scheduled"] and p["decision"] == "research" for p in plans))
    rows.append(_row("机会与更新", f"重复收件后共 {len(plans)} 条研究计划，任务保持暂停，不触发调度", chain.digest(plans)))

    conflict = dict(events.EVENT, kind="critical", event_id=nodes["judgment"]["record_id"],
                    finding="conflict", evidence_sha256=nodes["judgment"]["digest"])
    old = case.register(conflict)
    case.assertEqual(old["decision"], "uncertain")
    case.assertEqual(old["issues"], ["evidence_conflict"])
    rows.append(_row("冲突判断", "证据冲突，保留不确定判断", old["plan_id"]))
    case.assertGreater(nodes["order"]["data"]["qty"], sum(f["qty"] for f in nodes["execution"]["data"]["fills"]))
    revision = dict(conflict, revision=2, finding="invalidated", prior_judgment=conflict["event_id"],
                    open_targets=[nodes["target"]["record_id"]], filled=nodes["ledger"]["data"]["fill_ids"],
                    evidence_sha256=nodes["report"]["digest"])
    new = case.register(revision)
    prior = triggers.status(case.db, old["plan_id"])
    case.assertEqual((prior["status"], prior["superseded_by"], prior["next_step"]),
                     ("superseded", new["plan_id"], None))
    case.assertEqual(new["decision"], "withdraw")
    case.assertEqual(new["event"]["prior_judgment"], nodes["judgment"]["record_id"])
    case.assertEqual(new["cancel_targets"], [nodes["target"]["record_id"]])
    case.assertEqual(new["review_fills"], [nodes["execution"]["data"]["fills"][0]["fill_id"]])
    case.assertFalse(new["scheduled"])
    with case.assertRaisesRegex(ValueError, "step not eligible"):
        case.observe(old["plan_id"], "discover")
    rows.extend([
        _row("修订替换", f"修订 {prior['event']['revision']} → {new['event']['revision']}，旧计划不可继续推进",
             prior["plan_id"] + " → " + prior["superseded_by"]),
        _row("撤回关联", f"撤回旧判断 {new['event']['prior_judgment']}，待撤目标 {new['cancel_targets'][0]}，已成交 {new['review_fills'][0]} 只待复核。未执行撤单",
             new["plan_id"]),
    ])
    return rows


def collect():
    nodes, report = _report()
    with _isolated(control.TasksTest()) as status_case:
        health = _health(status_case, nodes["report"])
    with _isolated(events.TriggerTests()) as update_case:
        updates = _updates(update_case, nodes)
    return {"D00-12": report, "D00-03": health, "AUTO-01": updates}


class DeskTrace(unittest.TestCase):
    def test_replay_and_projection(self):
        evidence = collect()
        self.assertEqual(evidence, collect())
        self.assertEqual(set(evidence), {"D00-12", "D00-03", "AUTO-01"})
        for group in evidence.values():
            self.assertGreaterEqual(len(group), 3)
            for row in group:
                self.assertEqual(set(row), {"label", "value", "proof"})
                for value in row.values():
                    self.assertIs(type(value), str)
                    self.assertTrue(value.strip())
                    self.assertLessEqual(len(value), 180)
                    self.assertNotRegex(value, r"/(?:Users|Volumes|tmp)/|@|原始资料原文|account_id|authorization|token")
        self.assertEqual(len([r for r in evidence["AUTO-01"] if r["label"].endswith("去重")]), 3)
        for invalid in ("", " ", "过" * 181, "两\n行", None, 42):
            with self.subTest(field=invalid), self.assertRaises(AssertionError):
                _row("字段", invalid, "来源")

    def test_each_missing_link_and_rebound_wrong_amount(self):
        req = chain.request(*chain.fixture())
        for i, record in enumerate(req["records"]):
            with self.subTest(stage=record["stage"]):
                broken = deepcopy(req)
                broken["records"].pop(i)
                partial = trace_chain(**broken)
                self.assertEqual(partial["chain_status"], "partial")
                self.assertEqual(partial["issues"][0]["stage"], record["stage"])
                self.assertNotIn("report", partial["covered"])
        binding, data = chain.fixture()
        data["report"]["data"]["nav_cents"] += 1
        failed = trace_chain(**chain.request(binding, data))
        self.assertEqual(failed["issues"][0]["reason"], "REPORT_AMOUNTS")
        self.assertFalse(failed["execution_eligible"])

    def test_missing_first_receipt_and_unverified_update(self):
        with _isolated(control.TasksTest()) as case:
            case.submit(paused=True)
            case.expect("first-due", due=2)
            case.observation("live", "heartbeat", "healthy", 2, 2, valid_for_seconds=5)
            self.assertEqual(case.status(second=2)["health"]["status"], "needs_check")
        with _isolated(events.TriggerTests()) as case:
            plan = case.register()
            with self.assertRaisesRegex(PermissionError, "unverified receipt"):
                triggers.observe(case.db, plan["plan_id"], "missing", verifier=case.receipts.get, now=events.NOW)
            self.assertEqual(triggers.status(case.db, plan["plan_id"]), plan)

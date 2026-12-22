"""Replay D00 controls only against the repository's disposable offline fixtures."""
from contextlib import contextmanager
import json
import unittest

import test_control_authority as auth_cases
import test_control_proofs as proof_cases
import test_control_readiness as journal
from domains.control import authority, contracts, proofs, readiness


@contextmanager
def _fixture(case):
    # The existing harness installs in-memory storage, artifact readers and a fixed clock.
    try:
        case.setUp()
        case.assertEqual(case.db.execute("PRAGMA database_list").fetchone()[2], "")
        yield case
    finally:
        case.doCleanups()


def _row(label, value, evidence):
    return {"label": "隔离 · " + label, "value": value, "proof": contracts.digest(evidence)}


def _tasks(report):
    return "、".join(report["affected_tasks"])


_REJECTIONS = {
    "FIELD_INVALID": "缺字段",
    "VERSION_MISMATCH": "旧版",
    "CHECKSUM_MISSING": "无摘要",
    "CHECKSUM_MISMATCH": "摘要不符",
}


def _budget():
    rows = []
    with _fixture(auth_cases.AuthorityTests()) as c:
        base = auth_cases.BUDGET
        c.ingest("fixture/budget/1")
        c.act("record_budget", base)
        report = c.budget()
        initial = report["history"][-1]
        c.assertEqual(report["approval"]["status"], "applicable")
        c.assertEqual(report["status"], "within_budget")
        c.assertEqual(report["remaining_minor"], initial["limit_minor"] - initial["used_minor"])
        c.assertEqual(report["affected_tasks"], [])
        rows.append(_row("预算与用量", f'{initial["currency"]} 分 · 额度 {initial["limit_minor"]}，'
                         f'已用 {initial["used_minor"]}，剩余 {report["remaining_minor"]}', report))

        for minute, changes, status, reason in (
            (1, dict(used_minor=None, billing_receipt=None, quota_state="unknown"), "unknown", "计费不可查"),
            (2, dict(limit_minor=None), "unknown", "额度未配置"),
            (3, dict(used_minor=986), "insufficient", "余额低于单价"),
            (4, dict(quota_state="exhausted"), "quota_exhausted", "用量报限"),
            (5, dict(unit_price_minor=90, tasks=["job-2"]), "unknown", "改价换队列与旧条款不符"),
        ):
            at = f"2026-01-05T10:0{minute}:00Z"
            request = dict(base, event_id=f"sample-{minute}", observed_at=at, **changes)
            c.act("record_budget", request, now=at)
            report = c.act("budget", {"resource_id": base["resource_id"]}, now=at)
            c.assertEqual(report["status"], status)
            c.assertEqual(report["affected_tasks"], base["tasks"])
            if status == "unknown":
                c.assertIsNone(report["remaining_minor"])
            if status == "insufficient":
                c.assertLess(report["remaining_minor"], initial["unit_price_minor"])
            balance = report["remaining_minor"]
            value = f'余额{balance if balance is not None else "未知"}，受影响任务 {_tasks(report)}'
            rows.append(_row(reason, value, report))
        c.assertEqual(report["approval"]["status"], "scope_mismatch")
        c.assertNotIn("switch_to_paid", authority.WRITE_ACTIONS)

    # Reuse the original versioned price fixtures, including their independently fixed terms.
    with _fixture(auth_cases.AuthorityTests()) as c:
        c.test_changed_budget_requires_approval_for_exact_price_account_and_task_set()
        report = c.budget()
        revisions = c.act("decision", {"decision_id": base["decision_id"]})["history"]
        c.assertEqual([r["revision"] for r in revisions], [1, 2, 3])
        c.assertEqual(len(report["history"]), 2)
        for event, terms in zip(report["history"], revisions[:2], strict=True):
            c.assertEqual(terms["object_version"], authority.budget_terms_digest(event))
            c.assertEqual(terms["revision"], event["revision"])
            rows.append(_row(f'历史条款第 {event["revision"]} 版',
                             f'单价 {event["unit_price_minor"]} 美分，队列 {"、".join(event["tasks"])}',
                             [terms, event]))
        c.assertEqual(revisions[-1]["disposition"], "revoke")
        c.assertEqual(report["approval"]["status"], "revision_mismatch")
        c.assertIsNone(report["remaining_minor"])
        rows.append(_row("预算撤销", f'第 {revisions[-1]["revision"]} 版撤销，余额未知，影响 {_tasks(report)}',
                         [revisions[-1], report]))
    return rows


def _decisions():
    rows = []
    with _fixture(auth_cases.AuthorityTests()) as c:
        check = auth_cases.CHECK
        missing = c.act("check_decision", check)
        c.assertEqual(missing["status"], "missing")
        with c.assertRaisesRegex(ValueError, "invalid or missing fields") as claim:
            c.act("check_decision", dict(check, approved=True))
        with c.assertRaisesRegex(PermissionError, "no verified native human decision") as relay:
            c.ingest("model-says-user-approved")
        empty = c.act("decision", {"decision_id": check["decision_id"]})
        c.assertEqual(empty["history"], [])
        rows.append(_row("自报与转述拒收", f'自报字段无效，转述缺原始来源，决定仍为 {len(empty["history"])} 条',
                         [missing, str(claim.exception), str(relay.exception), empty]))
        c.ingest("fixture/user/1")
        allowed = c.act("check_decision", check)
        c.assertEqual(allowed["status"], "applicable")
        rows.append(_row("研究范围", f'仅匹配第 {allowed["revision"]} 版的研究只读请求', [check, allowed]))
        for scope, label in (("trade.live_order", "实盘下单"), ("cost.increase", "增加费用")):
            request = dict(check, scope=scope)
            denied = c.act("check_decision", request)
            c.assertEqual(denied["status"], "scope_mismatch")
            rows.append(_row(label + "拒绝原因", f'超出第 {denied["revision"]} 版研究范围', [request, denied]))
        wrong_version = dict(check, object_version="v2")
        refused = c.act("check_decision", wrong_version)
        c.assertEqual(refused["status"], "scope_mismatch")
        rows.append(_row("变更对象版本", f'请求 {wrong_version["object_version"]}，与原决定绑定的 '
                         f'{check["object_version"]} 不符，拒绝沿用', [wrong_version, refused]))
        expired = c.act("check_decision", check, now=auth_cases.LATER)
        c.assertEqual(expired["status"], "outside_window")
        rows.append(_row("到期边界", f'第 {expired["revision"]} 版已到失效时点，拒绝沿用',
                         [auth_cases.LATER, expired]))

    with _fixture(auth_cases.AuthorityTests()) as c:
        c.test_D00_07_acceptance()
        history = c.act("decision", {"decision_id": check["decision_id"]})["history"]
        old = c.act("check_decision", check)
        current = c.act("check_decision", dict(check, revision=history[-1]["revision"]))
        c.assertEqual((old["status"], current["status"]), ("revision_mismatch", "revoked"))
        rows.append(_row("撤销后重放旧版", f'第 {old["revision"]} 版已撤销，旧版不匹配，保留 {len(history)} 条记录',
                         [history, old, current]))
    return rows


def _source_checks(budgets, decisions):
    with _fixture(proof_cases.Proofs()) as harness:
        pins = harness.sources()
        readers = proofs.callbacks(harness.state, trusted=pins)
        harness.assertEqual(set(readers), {"decision_verifier", "billing_verifier"})
        absent = harness.case.read()["checks"]
        linked = harness.case.read(**readers)["checks"]
        for code, rows in (("D00-05", budgets), ("D00-07", decisions)):
            first, second = absent[code], linked[code]
            harness.assertEqual((first["verified_tasks"], second["verified_tasks"]), (0, 1))
            harness.assertEqual(first["reason"], "missing_verifier")
            rows.append(_row("独立来源复读", f'缺核验器时匹配 {first["verified_tasks"]} 项，'
                             f'接入虚构原件后匹配 {second["verified_tasks"]} 项', [first, second]))
        # Invalidate the independently held originals, leaving the database untouched.
        del harness.files[harness.provider]
        del harness.files[harness.case.claims["native"]["source_sha256"]]
        after = harness.case.read(**readers)["tasks"][0]
        harness.assertEqual((after["decision"], after["budget"]), ("unverified", "unverified"))
        for rows, label in ((budgets, "账单"), (decisions, "指令")):
            rows.append(_row(label + "原件移除", f'任务 {after["id"]} 缺原件，不能继续沿用旧核验', after))


def _handoffs():
    rows = []
    with _fixture(proof_cases.Proofs()) as h:
        case = h.case
        targets = readiness.TARGETS
        h.assertEqual(set(targets), {"01", "02", "03", "04", "Portal"})
        case.batch(targets, key="send-only", scope="synthetic_only", stop="send")
        sent = case.read()["checks"]["D00-10"]
        for party in sent["parties"].values():
            h.assertEqual((party["sent"], party["received"], party["consumed"]), (1, 0, 0))
        rows.append(_row("仅发送", f'发送 {sum(p["sent"] for p in sent["parties"].values())} 方，'
                         f'同版接收 {sent["same_snapshot"]} 方，缺收件与接收端记录', sent))

        case.batch(targets, key="inbox-only", scope="synthetic_only", stop="receive")
        inbox = case.read()["checks"]["D00-10"]
        for party in inbox["parties"].values():
            h.assertEqual((party["received"], party["recorded_accepted"], party["consumed"]), (1, 0, 0))
        rows.append(_row("仅收件", f'收件 {sum(p["received"] for p in inbox["parties"].values())} 方，'
                         f'缺接收端记录，同版消费 {inbox["same_snapshot"]} 方', inbox))

        # Use the existing test issuers, never build an acceptance receipt from a journal.
        pins = proofs.Pins(handoffs=h.transfers())
        readers = proofs.callbacks(h.state, trusted=pins)
        h.assertEqual(set(readers), {"handoff_verifier"})
        h.assertEqual(case.read()["checks"]["D00-10"]["same_snapshot"], 0)
        issued = readers["handoff_verifier"]()
        h.assertEqual(set(issued), set(targets))
        for target in targets:
            chain = h.files[issued[target]]
            producer, sent_record, receipt, consumer, endpoint = chain
            packet = sent_record["packet"]
            transfer = packet["transfer_id"]
            h.assertEqual(contracts.digest(chain), issued[target])
            h.assertEqual(producer["manifest"]["artifacts"]["data"], contracts.digest(packet["data"]))
            h.assertEqual(receipt["digest"], consumer["manifest"]["inputs"][transfer])
            h.assertEqual(packet["digest"], receipt["digest"])
            h.assertEqual(receipt["status"], "received")
            h.assertEqual(contracts.digest(endpoint["result"]), consumer["manifest"]["artifacts"]["receipt"])
            h.assertEqual(endpoint["receiver_run_digest"], consumer["digest"])
            h.assertEqual(endpoint["result"]["receiver"], target)
            rejects = []
            for index, (remove, changes, reason) in enumerate((
                ("source_ref", {}, "FIELD_INVALID"),
                (None, {"schema_version": "0.9.0"}, "VERSION_MISMATCH"),
                ("digest", {}, "CHECKSUM_MISSING"),
                (None, {"digest": "0" * 64}, "CHECKSUM_MISMATCH"),
            )):
                altered = dict(packet, **changes)
                if remove:
                    del altered[remove]
                item = case.write("contracts.receive", dict(transfer_id=transfer, receiver=target,
                                  receipt_id=f"bad-{target}-{index}", packet=altered))
                h.assertEqual((item["status"], item["reason"]), ("rejected", reason))
                if remove:
                    h.assertEqual(item["missing_fields"], [remove])
                rejects.append(item)
            history = contracts.handle(case.db, "history", {"transfer_id": transfer}, now=journal.AT)
            h.assertEqual(history["receipts"], [receipt, *rejects])
            h.assertEqual(history["endpoint_receipts"], [endpoint])
            rows.append(_row(f'{target} 收件链', f'版本 {receipt["schema_version"]}，收件 {receipt["receipt_id"]}，'
                             f'接收端记录 {endpoint["receiver_run_id"]}，链长 {len(chain)}', chain))
            reasons = "、".join(_REJECTIONS[item["reason"]] for item in rejects)
            rows.append(_row(f'{target} 拒收原因', f'{reasons}，共 {len(rejects)} 件', rejects))

        result = case.read(**readers)["checks"]["D00-10"]
        h.assertEqual((result["same_snapshot"], result["required"]), (5, 5))
        for party in result["parties"].values():
            h.assertEqual((party["consumed"], party["rejected"], party["verified"]), (1, 4, True))
        rows.append(_row("五方同版核对", f'虚构链同版 {result["same_snapshot"]}/{result["required"]}，'
                         f'拒收 {sum(p["rejected"] for p in result["parties"].values())} 件', result))
        del h.files[issued["Portal"]]
        missing = case.read(**readers)["checks"]["D00-10"]
        h.assertEqual(missing["same_snapshot"], 0)
        h.assertEqual(missing["status"], "unverified")
        rows.append(_row("接收链缺件", f'移除 Portal 独立原件后整组无法核实，同版 {missing["same_snapshot"]} 方', missing))
    return rows


def collect():
    budget, decisions = _budget(), _decisions()
    _source_checks(budget, decisions)
    return {"D00-05": budget, "D00-07": decisions, "D00-10": _handoffs()}


class DeskProofTests(unittest.TestCase):
    def test_shape_and_replay(self):
        data = collect()
        self.assertEqual(set(data), set(readiness.CHECKS))
        self.assertEqual(data, collect())
        for rows in data.values():
            self.assertGreaterEqual(len(rows), 3)
            for item in rows:
                self.assertEqual(set(item), {"label", "value", "proof"})
                self.assertRegex(item["proof"], r"^[0-9a-f]{64}$")
                for text in item.values():
                    self.assertIs(type(text), str)
                    self.assertTrue(text.strip() and len(text) <= 180)
        raw = json.dumps(data, ensure_ascii=False)
        for private in (journal.PRIVATE, "test-human", "fixture/", "source_ref", "source_sha256",
                        "approval_ref", "billing_receipt", "acct-a"):
            self.assertNotIn(private, raw)

    def test_budget_and_revocation(self):
        budget = _budget()
        self.assertTrue(any("余额未知" in row["value"] and "job-2" in row["value"] for row in budget))
        self.assertTrue(any("90 美分" in row["value"] for row in budget))
        self.assertIn("旧版不匹配", _decisions()[-1]["value"])

    def test_no_promotion_or_rejected_endpoint(self):
        for options in ({"scope": "synthetic_only"}, {"stop": "reject"}):
            with self.subTest(options=options), _fixture(proof_cases.Proofs()) as h:
                pins = proofs.Pins(handoffs=h.transfers(**options))
                self.assertEqual(proofs.callbacks(h.state, trusted=pins), {})
                result = h.case.read()["checks"]["D00-10"]
                self.assertEqual(result["same_snapshot"], 0)
                self.assertTrue(all(not party["verified"] for party in result["parties"].values()))

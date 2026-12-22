"""Replay isolated desk checks from the original fixtures. No engine or durable store."""
from contextlib import closing, contextmanager
from copy import deepcopy
from decimal import Decimal
import sqlite3
import unittest

from domains.control import contracts
from domains.control.contracts import digest
from domains.execution import orders, pretrade, service
from domains.investment import judgment
from domains.quant import targets
import test_execution_integration as periods
import test_execution_orders as plans
import test_execution_pretrade as risk
import test_investment_judgment as cards


def _check(condition, reason):
    if not condition:
        raise AssertionError(reason)


def _row(label, value, proof):
    for field in (label, value, proof):
        _check(type(field) is str and 0 < len(field) <= 180 and field.strip() == field
               and field.isprintable(), "主台字段格式异常")
    return dict(label=label, value=value, proof=proof)


def _reject(code, fn, *args, **kwargs):
    try:
        fn(*args, **kwargs)
    except ValueError as exc:
        _check(str(exc) == code, "拒绝原因不符 " + code)
        return str(exc)
    raise AssertionError("未拒绝 " + code)


def _exchange(db, kind, receiver, data, source, at, run):
    key = digest([kind, source, receiver])
    request = dict(schema_version=contracts.VERSION, run_id=run, as_of=at, source_ref=source,
                   object_type=kind, sender=contracts.OBJECTS[kind][0], receiver=receiver,
                   transfer_id=key, data=data)
    sent = contracts.handle(db, "send", request, now=at)
    received = contracts.handle(db, "receive", dict(transfer_id=key, receipt_id=digest(sent),
                                packet=sent["packet"], receiver=receiver), now=at)
    history = contracts.handle(db, "history", dict(transfer_id=key), now=at)
    packet = history["sent"]["packet"]
    _check(history["sent"] == sent and history["receipts"] == [received]
           and received["status"] == "received" and received["receiver"] == receiver
           and received["digest"] == packet["digest"] == digest(request)
           and received["observed_sha256"] == digest(packet) and received["source_ref"] == source,
           "发件与收件版本不一致")
    return packet, received


def _risk(db):
    args = risk.inputs()
    original = pretrade.assess_plan(**args)
    order = args["orders"][0]
    binding, = original["bindings"]
    _check(original["decision"] == "allow" and not original["execution_eligible"]
           and original["sha256"] == digest({k:v for k,v in original.items() if k != "sha256"})
           and binding["order_sha256"] == digest(order) and binding["order_id"] == order["order_id"]
           and original["account_sha256"] == digest(args["account"]), "原风控决定绑定异常")
    pin = digest(original)
    originals = {original["sha256"]: deepcopy(original)}
    packet, inbox = _exchange(db, "RiskDecision", "Portal", dict(target_id=binding["target_id"],
        decision=original["decision"], reason=original["reason"]), original["sha256"], risk.NOW, original["run_id"])
    prior = originals[inbox["source_ref"]]
    _check(packet["data"]["target_id"] == order["target_id"] and
           packet["data"]["decision"] == prior["decision"], "目标或决定被替换")

    def reread(data, at=risk.NEXT):
        trusted = dict(data["trusted"], decision=pin)
        return pretrade.recheck(prior, **dict(data, as_of=at, trusted=trusted))

    final = reread(args)
    _check(final["decision"] == "allow" and not final["execution_eligible"]
           and final["decision_sha256"] == inbox["source_ref"] and final["bindings"] == [binding]
           and final["valid_until"] == original["valid_until"], "终读版本不符")
    changed = risk.inputs()
    risk.set_limit(changed, "account_limits", max_positions=2)
    cases = {
        "数量": risk.inputs([risk.order(qty=8)]),
        "参考价": risk.inputs([risk.order(price_cents=999)]),
        "限价": risk.inputs([risk.order(limit_price_cents=1001)]),
        "币种": risk.inputs([risk.order(currency="EUR")]),
        "账户": risk.inputs([risk.order(account_id="other")]),
        "持仓": risk.inputs([risk.order(position_id="pos2")]),
        "期限": risk.inputs([risk.order(valid_until="2025-03-10T15:00:00Z")]),
        "快照": risk.inputs(account=risk.book(source_ref="revised")),
        "账户版本": risk.inputs([risk.order(account_version=2)], account=risk.book(version=2)),
        "政策": changed,
    }
    blocked = {}
    for name, data in cases.items():
        result = reread(data)
        _check(result["decision"] == "hold" and result["reason"] and not result["execution_eligible"], name)
        blocked[name] = [digest(data), result["reason"]]
    for name in ("数量", "账户版本", "政策"):
        _check(blocked[name][1] == "DECISION_BINDING_CHANGED", name + "未识别版本变化")
    expired = reread(args, prior["valid_until"])
    _check(expired["decision"] == "hold" and expired["reason"] == "EXPIRED_OR_FUTURE", "失效时刻仍可复用")
    return [
        _row("风控决定收件", f"隔离收件与原决定同版，绑定 {order['qty']} 股、{order['currency']}、限价 {order['limit_price_cents']} 美分", inbox["digest"]),
        _row("原单终读", f"复核 {len(final['bindings'])} 笔，账户快照第 {prior['account_version']} 版，仅供风控核对", final["decision_sha256"]),
        _row("旧决定拒用", f"{len(blocked)} 种变更与原绑定不符，均暂停复用。涉及" + "、".join(blocked), digest(blocked)),
        _row("有效期边界", f"到达截止时刻 {expired['as_of']}，原决定到期，拒绝复用", digest([prior["sha256"], expired])),
    ]


def _decision(db, sample, expected_cap):
    req, docs, policy, terms = sample
    context = dict(resolve=docs.get, policy=policy, terms=terms)
    names = {"candidate":"买入候选", "watch":"观察", "abandon":"放弃", "insufficient_evidence":"证据不足"}
    reviews = [judgment.review(req, **dict(context, terms=terms | delta)) for delta in
               ({}, dict(quote="10.51"), dict(invalidated=True), dict(basis="adjusted"))]
    _check([r["decision"] for r in reviews] == list(names) and all(not r["execution_eligible"] for r in reviews),
           "判断分类异常")
    gaps = [judgment.review(dict(req, model_opinion="certain"), **(context | delta)) for delta in
            (dict(policy=None), dict(terms=None), dict(resolve=lambda _: None))]
    _check(all(r["decision"] == "insufficient_evidence" and r["gaps"] for r in gaps), "模型意见覆盖了缺口")
    issued = judgment.publish(db, req, version=1, published_at=cards.VISIBLE, received_at=cards.VISIBLE,
                              effective_at=cards.FORMED, **context)

    def handoff(at, **options):
        return judgment.handoff(db, req["judgment_id"], at=at, resolve=docs.get, policy=policy, **options)

    ref = handoff(cards.LATER)
    _check(ref["receiver"] == "02" and ref["eligible"] and not ref["execution_eligible"]
           and "target" not in ref and ref["sha256"] == digest(issued) and ref["card"] == reviews[0],
           "判断原件不符")
    fields = contracts.OBJECTS["ResearchCard"][1].split() + [
        "judgment_id", "policy_version", "rule_version", "account_id", "gaps"]
    data = {key: ref["card"][key] for key in fields}
    data.update(judgment_version=ref["version"], first_visible_at=ref["visible_at"], card_digest=ref["sha256"])
    packet, inbox = _exchange(db, "ResearchCard", ref["receiver"], data, ref["judgment_id"], cards.LATER, "fixture")
    card = packet["data"]
    _check(card["path"] == "value" and card["buy_price_cap"] == expected_cap and card["evidence_ids"]
           and card["counter_evidence"] and card["invalidation_rule"], "判断卡缺少必要字段")
    sid, key = card["instrument_id"], card["card_digest"]
    plan, snap = plans.example(held=0, route="research")
    scope = dict(account_id=card["account_id"], strategy_id=card["strategy_id"], mode=policy["mode"])
    plan.update(scope, decision_at=cards.LATER, earliest_execution_at=cards.at("09:45"),
                valid_until=card["valid_until"], universe_sha256=digest([sid]))
    plan["legs"][0].update(instrument_id=sid, judgment_ref=key, price=terms["quote"],
                           buy_price_cap=card["buy_price_cap"])
    report = snap["reports"][plans.SID]
    report.update(judgment_id=card["judgment_id"], judgment_version=card["judgment_version"], judgment_ref=key)
    price = snap["terms"][plans.SID]
    price.update(price_cents=int(Decimal(terms["quote"])*100), limit_price_cents=int(Decimal(card["buy_price_cap"])*100))
    snap.update(scope, as_of=cards.LATER, valid_until=card["valid_until"], active_refs={key:card["valid_until"]},
                terms={sid:price}, reports={sid:report}, policy_id=card["policy_version"])
    missing = handoff(cards.LATER, combined=True)
    _check(not missing["eligible"] and missing["reason"] == "score_missing", "联合判断误收缺分卡")
    score_error = _reject("MISSING_SCORE_REF", targets.build, dict(plan, route="joint"))
    target = targets.build(plan)

    def propose(snapshot, at):
        return orders.target_orders(target, expected=plan, snapshot=snapshot, as_of=at)

    proposal = propose(snap, cards.LATER)
    intent, = proposal["intents"]
    _check(not proposal["execution_eligible"] and intent["source_sha256"] == target["sha256"]
           and intent["judgment_ref"] == key and intent["limit_price_cents"] == int(Decimal(expected_cap) * 100)
           and intent["valid_until"] == card["valid_until"], "目标未继承判断限制")
    high = deepcopy(snap)
    high["terms"][sid]["limit_price_cents"] += 1
    cap_error = _reject("BUY_CAP", propose, high, cards.LATER)
    expired = _reject("INVALID_ORDER_WINDOW", propose, snap, card["valid_until"])
    links = [dict(type="target", id=target["sha256"], version=ref["version"], judgment_id=ref["judgment_id"])]
    revoked = judgment.withdraw(db, ref["judgment_id"], previous_version=ref["version"], reason="retraction",
                                published_at=cards.EXIT, received_at=cards.EXIT, effective_at=cards.EXIT)
    notices = judgment.impact(db, ref["judgment_id"], at=cards.EXIT, links=links)
    _check(revoked["supersedes"]["prior_digest"] == key and handoff(cards.EXIT)["reason"] == "withdrawn"
           and handoff(cards.LATER) == ref and not judgment.impact(db, ref["judgment_id"], at=cards.LATER, links=links)
           and [(n["id"], n["action"]) for n in notices] == [(target["sha256"], "invalidate")],
           "撤回未定位原目标")
    active = {k:v for k,v in snap["active_refs"].items() if k != revoked["supersedes"]["prior_digest"]}
    withdrawn = _reject("WITHDRAWN_EVIDENCE", propose, dict(snap, active_refs=active), cards.EXIT)
    return [
        _row("判断分流", "、".join(names[r["decision"]] for r in reviews), digest(reviews)),
        _row("关键输入缺失", f"政策、估值条件或证据缺失，{len(gaps)} 组均列出缺口，模型意见不能补齐", digest(gaps)),
        _row("判断卡收件", f"价值路径第 {card['judgment_version']} 版，上限 {card['buy_price_cap']} 美元，"
             f"支持 {len(card['evidence_ids'])} 条、反证 {len(card['counter_evidence'])} 条，附重评条件", inbox["digest"]),
        _row("联合方案缺分", "缺少评分引用，判断交接与组合建标均拒绝新增目标", digest([missing, score_error])),
        _row("价格与期限", f"限价 {intent['limit_price_cents']} 美分，超 1 美分或到达 {intent['valid_until']} 均拒绝",
             digest([proposal, cap_error, expired])),
        _row("撤回影响", f"第 {revoked['version']} 版撤回，关联 {len(notices)} 个目标失效，移除引用后拒绝旧目标", digest([notices, withdrawn])),
    ]

def _period(action):
    schedule, frames, window, sources = periods.target_example(action=action)
    slot, = schedule
    key = slot["period_id"]
    slot["sha256"] = digest(frames[key])
    pins = {key:digest(sources[key])}
    report = service.review_target_periods(schedule=schedule, window=window, as_of=periods.clock16(50),
        expected_sha256=digest([schedule, window, pins]), source_pins=pins, read=frames.get, read_source=sources.get)
    _check(not report["execution_eligible"] and report["digest"] == digest(
        {k:v for k,v in report.items() if k != "digest"}), "复核摘要异常")
    return report, frames[key]["audit"], sources[key], window["periods"][0]["target"]


def _reconcile(packet, expected, checks):
    def lookup(kind, ref, sid):
        _check(ref == packet["sha256"] and sid == periods.ASSET16, "读取范围异常")
        return checks.get(kind)
    return targets.reconcile(packet, expected=expected, read=lookup)


def _chain(db):
    sid, clock = periods.ASSET16, periods.clock16
    expected, _, _ = periods.manual_target_example()
    report, audit, source, packet = _period("partial")
    period, = report["periods"]
    _check(report["complete"] and period["status"] == "partial_fill" and audit["status"] == "reconciled",
           "部分确认未对账")
    origin = source["order_origin"]
    snap = origin["snapshot"]
    current = {k:snap[k] for k in (*targets.KEYS, "config_id", "position_id", "holdings", "as_of")}
    price = Decimal(snap["terms"][sid]["price_cents"]).scaleb(-2)
    current.update(active_refs=list(snap["active_refs"]), prices={sid:f"{price:.2f}"})
    receipt = targets.receive(db, packet, expected=expected, current=current, at=clock(0))
    proposal = orders.target_orders(packet, expected=expected, snapshot=snap, as_of=clock(1))
    intent, = proposal["intents"]
    order_review = period["sources"]["order_review"]
    reviewed = order_review["orders"][intent["intent_id"]]
    _check(not receipt["execution_eligible"] and receipt["status"] == "received_for_risk_review"
           and receipt["target_sha256"] == proposal["source_sha256"] == period["sources"]["target"]
           and digest(proposal) == order_review["proposal_sha256"] and reviewed["intent_sha256"] == intent["sha256"],
           "收件、意向与原始目标不一致")
    checks = source["checks"][sid]
    result = _reconcile(packet, expected, checks)
    row, = result["rows"]
    book = audit["snapshot"]
    filled = sum(f["qty"] for f in book["fills"].values() if f["order_id"] == intent["intent_id"])
    actual = book["positions"][sid]["qty"]
    _check(result["evidence_complete"] and not result["execution_eligible"]
           and (row["target"], row["ordered"], row["filled"], row["actual"], row["unfilled"]) == (10,10,4,4,6)
           and row["ordered"] == reviewed["requested"] == intent["qty"]
           and row["filled"] == reviewed["filled"] == filled == actual == row["actual"]
           and row["unfilled"] == reviewed["remaining"] == period["differences"][sid]["gap"],
           "委托、确认与账本不符")

    # Only the reconciled closing book supplies the next opening quantity.
    ledger_data = dict(account_id=book["account_id"], currency=book["currency"], position_id=book["position_id"],
        event_upper_seq=book["event_upper_seq"], cash=f"{Decimal(book['cash_cents']).scaleb(-2):.2f}",
        quantity=f"{actual}.000000", mark_price=f"{Decimal(audit['marks'][0]['price_cents']).scaleb(-2):.2f}",
        as_of=book["as_of"], supersedes=None)
    message, received = _exchange(db, "LedgerSnapshot", "02", ledger_data, book["digest"], clock(12), book["run_id"])
    opening = message["data"]
    following = dict(expected, decision_id=digest(received), decision_at=clock(20), earliest_execution_at=clock(22),
                     valid_until=clock(29), position_id=received["source_ref"],
                     nav=f"{Decimal(audit['nav_cents']).scaleb(-2):.2f}", holdings={sid:int(Decimal(opening["quantity"]))})
    next_target = targets.build(following)
    old = next_target["quantities"][0]["old_qty"]
    _check(old == actual and not next_target["execution_eligible"]
           and opening["account_id"] == expected["account_id"] and opening["position_id"] == expected["position_id"]
           and audit["marks"][0]["instrument_id"] == sid, "次期未绑定原账本")

    limit, empty, alternative, same = _period("limit")
    zero, = limit["periods"]
    zero_order = zero["sources"]["order_review"]["orders"][intent["intent_id"]]
    quote = alternative["order_origin"]["opening_checks"][intent["intent_id"]]["quote"]
    refused = _reconcile(same, expected, alternative["checks"][sid])["rows"][0]
    _check(same == packet and limit["complete"] and zero["status"] == "no_fill"
           and quote["price_cents"] > intent["limit_price_cents"]
           and zero_order["opening_reason"] == "PRICE_LIMIT" and refused["reason"] == "price_limit"
           and refused["actual"] == zero_order["opening_capacity"] == zero_order["filled"] == 0
           and empty["status"] == "reconciled" and not empty["snapshot"]["positions"]
           and not empty["snapshot"]["fills"], "越价样例未保持零确认")
    missing = _reconcile(packet, expected, {})
    absent = missing["rows"][0]["missing"]
    mismatch = _period("identity")[0]
    _check(not missing["evidence_complete"] and absent == ["receipt","order","fills","book"]
           and not mismatch["complete"] and mismatch["periods"][0]["status"] == "gap"
           and "TARGET_ORIGINAL_ORDER" in mismatch["periods"][0]["reason"], "缺失或错配未被识别")
    return [
        _row("组合目标收件", f"收到 {row['target']} 股目标，原意向 {reviewed['requested']} 股，仅待风控复核", digest(receipt)),
        _row("虚构成交与差额", f"确认 {filled} 股，仍有 {reviewed['remaining']} 股未成，费用 {row['fees']} 美元", report["digest"]),
        _row("账本回传", f"组合收到第 {opening['event_upper_seq']} 号事件后的持仓 {actual} 股", received["digest"]),
        _row("次期回读", f"组合以账本 {old} 股为起点，未沿用目标 {row['target']} 股", next_target["sha256"]),
        _row("开盘越价", f"开盘 {quote['price_cents']} 美分超限价 {intent['limit_price_cents']} 美分，确认 {zero_order['filled']} 股", limit["digest"]),
        _row("缺件与错单", f"缺 {len(absent)} 类记录时无法对账，委托身份不符时可核期数为 {mismatch['covered']}，保留缺口", digest([missing, mismatch])),
    ]


@contextmanager
def _isolated():
    with closing(sqlite3.connect(":memory:")) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA temp_store=MEMORY")
        db.execute("BEGIN")
        contracts.install(db)
        judgment.install(db)
        targets.install(db)
        yield db


def collect():
    with _isolated() as db:
        return {"R08": _risk(db), "DEC-01": _decision(db, cards.example(), "10.50"), "S04-14": _chain(db)}


class DeskChain(unittest.TestCase):
    def test_repeatable_public_projection(self):
        result = collect()
        self.assertEqual(result, collect())
        self.assertEqual(set(result), {"R08", "DEC-01", "S04-14"})
        for group in result.values():
            self.assertGreaterEqual(len(group), 3)
            for row in group:
                self.assertEqual(set(row), {"label", "value", "proof"})
                self.assertRegex(row["proof"], r"^[0-9a-f]{64}$")
                for field in row.values():
                    self.assertIs(type(field), str)
                    self.assertTrue(field.strip())
                    self.assertLessEqual(len(field), 180)
                    self.assertNotRegex(field, r"/|@|account_id|token|authorization|Change:|revision or expiry")
        for bad in ("", " ", None, 42, "长"*181, "多\n行"):
            with self.assertRaises(AssertionError):
                _row("测试", bad, "来源")

    def test_lower_valuation_changes_card_and_downstream_limit(self):
        sample = cards.example()
        sample[-1]["valuation_cap"] = "10.49"
        with _isolated() as db:
            rows = {r["label"]:r["value"] for r in _decision(db, sample, "10.49")}
        self.assertIn("10.49 美元", rows["判断卡收件"])
        self.assertIn("1049 美分", rows["价格与期限"])

    def test_rebound_evidence(self):
        req, packet, _ = periods.manual_target_example()
        checks = periods.target_example()[3]["1"]["checks"][periods.ASSET16]
        for kind, field, value, reason in (
            ("book","quantity",10,"BOOK_MISMATCH"), ("book","fees","5.00","FEES_MISMATCH"),
            ("fills","price","10.51","PRICE_CAP"), ("receipt","account_id","other","EVIDENCE_SCOPE"),
            ("fills","intent_id","other","INTENT_MISMATCH"), ("fills","at",periods.clock16(1),"FILL_TIME"),
        ):
            changed = deepcopy(checks)
            changed[kind][field] = value
            with self.subTest(kind=kind, field=field), self.assertRaisesRegex(ValueError, reason):
                _reconcile(packet, req, changed)

    def test_replaced_decision_does_not_inherit_original_pin(self):
        args = risk.inputs()
        original = pretrade.assess_plan(**args)
        changed = risk.inputs([risk.order(qty=9)])
        replacement = pretrade.assess_plan(**changed)
        self.assertEqual(replacement["decision"], "allow")
        trusted = dict(changed["trusted"], decision=digest(original))
        result = pretrade.recheck(replacement, **dict(changed, as_of=risk.NEXT, trusted=trusted))
        self.assertEqual(result["decision"], "hold")
        self.assertIn("UNVERIFIED", result["reason"])
        self.assertFalse(result["execution_eligible"])

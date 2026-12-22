"""Replay S04 desk checks on synthetic fixtures only. No store or execution service."""
from contextlib import closing
from copy import deepcopy
import json
import sqlite3
import unittest

from domains.control.contracts import digest
from domains.data_support.universe import security_master
from domains.execution import orders
from domains.quant import allocation, ranking, strategy_budget, targets
import test_execution_orders as order_inputs
import test_quant_allocation as books
import test_quant_ranking as scores
import test_quant_strategy_budget as budgets
import test_quant_targets as packets


def _check(condition, reason):
    if not condition:
        raise AssertionError(reason)


def _row(label, value, source, *evidence):
    return {"label": label, "value": value, "proof": f"{source} · SHA256 {digest(list(evidence))}"}


def _reject(code, fn, *args, **kwargs):
    try:
        fn(*args, **kwargs)
    except ValueError as error:
        # Some errors append internal details. Expose only the checked reason code.
        actual = str(error).partition(":")[0]
        _check(actual == code, f"预期 {code}，实际 {actual}")
        return actual
    raise AssertionError(f"未拒绝 {code}")


def _identity():
    data = scores.case({"A": 0, "O1": 3, "O2": 4, "U": 2, "B": 5})
    market = data["market"]
    mappings = market["mappings"]
    change = "2026-03-06T21:08:00Z"
    mappings[0]["valid_to"] = change
    mappings.append(dict(mappings[0], record_id="renamed", valid_from=change,
                         valid_to=None, symbol="NEW"))
    for row, expiry in zip(mappings[1:3], ("2026-06-12", "2026-06-19"), strict=True):
        row.update(asset_type="option", market="OPRA", option=dict(
            underlying_id="A", expiry=expiry, right="call", strike="10", multiplier="100"))
    history = market["history"]["records"]
    history.pop(3)
    history[-1]["listing_status"] = "not_yet_listed"
    history.append(dict(history[-1], version="2", listing_status="listed",
                        available_at=scores.END, received_at=scores.END, processed_at=scores.END))
    result = ranking.rank_candidates(**scores.pin(data))
    batch, = data["batches"]
    before = security_master(mappings, batch["signal_available_at"], replay=True)
    after = security_master(mappings, result["plan"]["as_of"], replay=True)
    _check(not before["issues"] and not after["issues"] and not result["execution_eligible"], "身份表冲突")
    old = {r["security_id"]: r for r in before["records"]}
    new = {r["security_id"]: r for r in after["records"]}
    ranked, = result["ranked"]
    sid = ranked["instrument_id"]
    _check(result["selected"] == ["A"] and old[sid]["symbol"] == batch["rows"][0]["symbol"] == "A"
           and ranked["symbol"] == new[sid]["symbol"] == "NEW", "改名未关联")
    options = {k: r["option"]["expiry"] for k, r in new.items() if r["asset_type"] == "option"}
    _check(options == {"O1": "2026-06-12", "O2": "2026-06-19"} and
           result["excluded"] == {"O1": "outside_scope", "O2": "outside_scope", "B": "not_yet_listed"}
           and result["review"] == {"U": "no_visible_history"}, "资格或合约身份错配")
    bad = scores.case({"A": 1, "B": 2})
    bad["market"]["mappings"][0]["symbol"] = "B"
    ambiguous = _reject("AMBIGUOUS_MAPPING", ranking.rank_candidates, **scores.pin(bad))
    ambiguous_pin = bad["plan"]["market_sha256"]
    bad["market"]["mappings"].pop(0)
    absent = _reject("UNRESOLVED_SCORE_MAPPING", ranking.rank_candidates, **scores.pin(bad))
    return [
        _row("评分时与判断时", f"永久编号 {sid}，代码从 {old[sid]['symbol']} 改为 {ranked['symbol']}，"
             f"本批第 {ranked['rank']} 名", batch["batch_id"], before, after, result),
        _row("资格与未来修订", f"未上市 B 排除（{result['excluded']['B']}），后到修订不回填。"
             f"U 无可见历史，待查（{result['review']['U']}）", "rank_candidates", history, result),
        _row("不同到期日", "、".join(f"{k} 到期 {v}" for k, v in sorted(options.items())) +
             "，两份合约分别识别，均在普通股范围外", "security_master", after, result["excluded"]),
        _row("映射拒收", f"代码多义 {ambiguous}，缺少评分时映射 {absent}", "rank_candidates",
             ambiguous_pin, ambiguous, bad["plan"]["market_sha256"], absent),
    ]


def _carry(filled):
    # Prior synthetic 02 packet -> 03 read-only intent and event fold -> next 02 snapshot.
    req = packets.request()
    req.update(mode="paper_simulation", account_id="acct", config_id="cfg1",
               decision_at="2026-03-05T14:00:00Z", earliest_execution_at="2026-03-05T14:30:00Z",
               valid_until=scores.END, nav="1000.00", cash_weight="0.9")
    leg, = req["legs"]
    leg["weight"] = "0.1"
    packet = targets.build(req)
    _, prior = order_inputs.example(0)
    prior.update({k: req[k] for k in (*targets.KEYS, "config_id", "position_id")})
    prior.update(as_of=req["decision_at"], valid_until=scores.END, available_cash_cents=100000,
                 active_refs={leg[k]: scores.END for k in ("score_ref", "judgment_ref")})
    terms = prior["terms"].pop(order_inputs.SID)
    terms.update(limit_price_cents=1000, fee_cents=0)
    prior["terms"]["A"] = terms
    report = prior["reports"].pop(order_inputs.SID)
    prior["reports"]["A"] = dict(report, judgment_ref=leg["judgment_ref"])
    plan = orders.target_orders(packet, expected=req, snapshot=prior, as_of=prior["as_of"])
    intent, = plan["intents"]
    time = req["earliest_execution_at"]
    events = [order_inputs.event(intent, 1, "accepted", at=time, available_at=time)]
    if filled:
        events.append(order_inputs.event(intent, 2, "fill", at=time, available_at=time,
                                         qty=filled, fee_cents=0))
    state = orders.order_state(intent, events, as_of=scores.AT)
    quantity, = packet["quantities"]
    _check(intent["source_sha256"] == packet["sha256"] and not state["requires_review"]
           and not state["execution_eligible"] and state["filled_qty"] == filled
           and state["remaining_qty"] + filled == quantity["target_qty"] == 10, "上期目标与回报不符")

    # The book is an independent fixture, not filled from the observed intent.
    data = books.fixture({"A": 1}, held={"A": filled} if filled else {}, k=1)
    data["snapshot"]["mode"] = data["expected"]["mode"] = req["mode"]
    rank_input = scores.case({"A": 1}, held=["A"] if filled else [], k=1)
    rank_input["plan"]["mode"] = req["mode"]
    data["ranking"] = ranking.rank_candidates(**rank_input)
    pending = books.pending(order_id=state["intent_id"], status="partial" if filled else "open",
                            remaining=10-filled, reserved_cents=(10-filled)*1000)
    data["snapshot"].update(pending=[pending], frozen_cents=pending["reserved_cents"])
    books.repin(data)
    book = allocation.validate_snapshot(data["snapshot"], expected=data["expected"])
    result = allocation.allocate(**data)
    item = books.positions(result)["A"]
    _check(not result["execution_eligible"] and not result["issues"] and
           all(result[k] == intent[k] for k in ("account_id", "strategy_id")) and
           item["instrument_id"] == intent["instrument_id"] == pending["instrument_id"] and
           pending["order_id"] == intent["intent_id"] and
           item["actual"] == book["holdings"].get("A", 0) == state["filled_qty"] and
           item["pending_change"] == book["pending"]["A"] == state["remaining_qty"] and
           item["target_qty"] == 100 and book["free_cash_cents"] == result["checks"]["required_free_cents"]
           == 90000, "实际旧仓、在途或冻结现金不符")
    return _row("部分成交" if filled else "未成交", f"上期目标 {quantity['target_qty']} 股，"
                f"成交 {state['filled_qty']} 股，本期实持 {item['actual']} 股、在途 {item['pending_change']} 股，"
                f"可用 {book['free_cash_cents']} 美分", f"{intent['intent_id'][:12]} → {book['snapshot_id']}",
                packet, state, book, result)


def _snapshots():
    errors, pins = [], []
    for change, code in ((dict(valid_until=scores.AT), "STALE_SNAPSHOT"),
                         (dict(version=2), "SNAPSHOT_VERSION_OR_STATUS")):
        data = books.fixture({"A": 1})
        data["snapshot"].update(change)
        errors.append(_reject(code, allocation.allocate, **books.repin(data)))
        pins.append(data["expected"]["snapshot_sha256"])
    return [_carry(0), _carry(4), _row("旧仓拒收", f"已到期 {errors[0]}，版本不符 {errors[1]}",
                                     "allocate", pins, errors)]

def _delivery():
    request = packets.request()
    packet = targets.build(request)
    qty, = packet["quantities"]
    _check(qty["target_qty"] == 10 and qty["invested"] == "100.00" and
           packet["cash_after_rounding"] == "106.000" and not packet["execution_eligible"], "目标换算错误")
    with closing(sqlite3.connect(":memory:")) as db:
        targets.install(db)
        db.execute("BEGIN")

        def receive(plan=request, minute=2, **changes):
            return targets.receive(db, packet if plan is request else targets.build(plan), expected=plan,
                                   current=packets.current(plan) | changes, at=packets.clock(1, minute))

        first = receive()
        retry = receive(minute=3)
        _check(first == retry and first["intent_key"] == packet["intent_key"] and
               first["target_sha256"] == packet["sha256"] and not first["execution_eligible"]
               and first["status"] == "received_for_risk_review", "重复包未返回原意图")
        rows = [
            _row("目标包换算", f"{qty['instrument_id']} 目标 {qty['target_qty']} 股，投入 {qty['invested']} 美元，"
                 f"取整后现金 {packet['cash_after_rounding']} 美元", request["decision_id"], packet)
        ]
        for label, code, changes in (
            ("价格高于上限", "PRICE_CAP", {"prices": {"A": "10.51"}}),
            ("限内参考价变化", "RECHECK_PRICE", {"prices": {"A": "10.20"}}),
            ("旧仓发生变化", "RECHECK_HOLDINGS", {"holdings": {"A": 1}}),
            ("配置版本变化", "RECHECK_CONFIG_ID", {"config_id": "new"}),
            ("到期边界", "STALE_TARGET", {"minute": 10}),
            ("判断及评分撤回", "WITHDRAWN_EVIDENCE", {"active_refs": []}),
        ):
            error = _reject(code, receive, **changes)
            detail = (f"现价 {changes['prices']['A']}，上限 {request['legs'][0]['buy_price_cap']} 美元，"
                      if "prices" in changes else "")
            rows.append(_row(label, f"{detail}原包重放拒收 · {error}",
                             "targets.receive", packet["sha256"], changes, error))
        other = packets.request(weight="0.75", cash="0.25")
        conflict = _reject("DECISION_CONFLICT", receive, other)
        invalid = deepcopy(request)
        invalid["legs"][0]["buy_price_cap"] = None
        missing = _reject("MISSING_CAP", targets.build, invalid)
        unbalanced = _reject("WEIGHTS_NOT_BALANCED", targets.build, dict(request, cash_weight="0.4"))
        corrupt = deepcopy(packet)
        corrupt["quantities"][0]["target_qty"] += 1
        mismatch = _reject("TARGET_MISMATCH", targets.verify, corrupt, request)
        records = db.execute("SELECT intent_key, packet_sha256, body, body_sha256 FROM main.quant_targets").fetchall()
        (key, fingerprint, raw, proof), = records
        stored = json.loads(raw)
        _check(key == first["intent_key"] and fingerprint == first["target_sha256"] and digest(stored) == proof
               and stored == {"receipt": first, "packet": packet} and receive(minute=4) == first, "原收件发生变化")
        rows.extend([
            _row("缺条件与错包", f"缺限价 {missing}，权重不平 {unbalanced}，改股数 {mismatch}",
                 "targets.verify", missing, unbalanced, mismatch, corrupt),
            _row("同键异内容", f"改权重拒收 · {conflict}，原包仍可读", request["decision_id"], other, conflict, proof),
            {"label": "重复收件", "value": f"重发沿用意图 {key[:12]}，内存留存 {len(records)} 条，仅待风控复核",
             "proof": f"targets.receive · SHA256 {proof}"},
        ])
    return rows


def _budgets():
    paper = budgets.budget()
    paper["portal"]["allocation"] = {"L": 5000, "S": 4000}
    planning = budgets.budget()
    planning["request"].update(mode="actual_planning", request_id="act-1", policy_ref="actual-1",
                               snapshot_id="plan-snapshot")
    for source in (planning["account"], planning["portal"], *planning["strategies"]):
        source["mode"] = "actual_planning"
    planning["portal"].update(source_ref="actual-1", allocation={"L": 4100, "S": 3200})
    planning["account"]["source_ref"] = planning["request"]["snapshot_id"]
    for source in planning["strategies"]:
        source.update(policy_ref="actual-1", snapshot_id=planning["request"]["snapshot_id"],
                      source_ref="plan-" + source["strategy_id"])

    def read(data):
        return strategy_budget.plan_budget(**budgets.pinned(data))

    rows = []
    for label, data in (("试算配置", paper), ("规划配置", planning)):
        out = read(data)
        req, plan, books_out = out["request"], out["account_target"], out["strategies"]
        amounts = {k: v["budget_cents"] for k, v in books_out.items()}
        cash = sum(v["target_cash_cents"] for v in books_out.values())
        unused = out["unallocated_cents"]
        shared = out["overlap"]["A"]
        _check(out["status"] == "ok" and out["execution_eligible"] is False and
               amounts == data["portal"]["allocation"] and req["policy_ref"] == data["portal"]["source_ref"]
               and sum(amounts.values()) + unused == out["nav_cents"] == 10001
               and cash + unused == plan["cash_cents"] == 4001 and plan["invested_cents"] == 6000
               and shared["owners"] == ["L", "S"] and shared["target"] == 6, "策略预算或现金不平")
        rows.append(_row(label, f"虚构来源 {req['policy_ref']}，长线 {amounts['L']}、短线 {amounts['S']}、"
                         f"未分配 {unused} 美分。策略现金 {cash} 加未分配为 {plan['cash_cents']} 美分，"
                         f"共同目标 A 合计 {shared['target']} 股", f"{req['request_id']} · {req['snapshot_id']}", out))
    mixed = dict(paper, request=planning["request"])
    mismatch = _reject("SCOPE_MISMATCH", strategy_budget.plan_budget, **budgets.pinned(mixed))
    rows.append(_row("配置隔离", f"规划请求误取试算来源，拒收 {mismatch}", "plan_budget", mixed, mismatch))
    for label, code in (("账户可用不足", "ACCOUNT_LIMIT"), ("总额度不足", "PORTAL_LIMIT")):
        bad = deepcopy(paper)
        if code == "ACCOUNT_LIMIT":
            bad["account"]["available_cents"] = 9999
        else:
            bad["portal"]["allocation"]["L"] = 5002
        result = read(bad)
        _check(result["status"] == "conflict" and code in result["conflicts"]
               and result["account_target"] is None and not result["execution_eligible"], "未识别资金冲突")
        rows.append(_row(label, f"预算与预留合计超过限制，未生成账户目标 · {'、'.join(result['conflicts'])}",
                         "plan_budget", result))
    return rows


def collect():
    return {"S04-03": _identity(), "S04-06": _snapshots(), "S04-13": _delivery(), "S04-X01": _budgets()}


class DeskBookTests(unittest.TestCase):
    def test_replay_is_stable_and_public_fields_are_bounded(self):
        rows = collect()
        self.assertEqual(set(rows), {"S04-03", "S04-06", "S04-13", "S04-X01"})
        self.assertEqual(collect(), rows)
        for group in rows.values():
            self.assertGreaterEqual(len(group), 3)
            for row in group:
                self.assertEqual(set(row), {"label", "value", "proof"})
                for text in row.values():
                    self.assertIs(type(text), str)
                    self.assertTrue(text.strip() and len(text) <= 180)
                    self.assertNotRegex(text, r"[/\\]|[\r\n]")
                self.assertRegex(row["proof"], r"SHA256 [0-9a-f]{64}$")

    def test_carry_another_partial_and_reject_overfill(self):
        self.assertIn("实持 7 股、在途 3 股", _carry(7)["value"])
        with self.assertRaisesRegex(AssertionError, "上期目标与回报不符"):
            _carry(11)

    def test_conflict_does_not_replace_original(self):
        text = " ".join(r["value"] for r in _delivery())
        for reason in ("DECISION_CONFLICT", "PRICE_CAP", "STALE_TARGET", "RECHECK_CONFIG_ID",
                       "RECHECK_HOLDINGS", "MISSING_CAP", "内存留存 1 条"):
            self.assertIn(reason, text)

    def test_sources_and_identity_boundaries(self):
        values = " ".join(r["value"] for r in _identity())
        for item in ("NEW", "2026-06-12", "2026-06-19", "no_visible_history",
                     "AMBIGUOUS_MAPPING", "UNRESOLVED_SCORE_MAPPING"):
            self.assertIn(item, values)
        values = " ".join(r["value"] for r in _budgets())
        for item in ("policy-2", "actual-1", "SCOPE_MISMATCH", "PORTAL_LIMIT", "ACCOUNT_LIMIT"):
            self.assertIn(item, values)

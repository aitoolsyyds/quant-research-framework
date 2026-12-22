"""Check the design fixture and stage map without calling a business engine."""

from collections import Counter
from datetime import datetime
from decimal import Decimal
from pathlib import Path
import csv
import json


HERE = Path(__file__).resolve().parent
SPEC_DIR = HERE.parent / "2026-12-05" / "制作规格"
TASKS = SPEC_DIR / "148项功能规格与原生任务映射.json"
MANUAL = SPEC_DIR / "五板块完整制作规格_文字树状图_V1.2.md"
OUTLINE = HERE / "制作阶段与原任务.csv"


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def timestamp(value):
    time = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if time.utcoffset() is None:
        raise ValueError(f"Timestamp without time zone: {value}")
    return time


def one_record_per_fill(events):
    fills = {}
    for event in events:
        fill_id = event["fill_id"]
        if fill_id in fills and fills[fill_id] != event:
            raise ValueError(f"Conflicting fill: {fill_id}")
        fills[fill_id] = event
    return list(fills.values())


def check_fixture(fixture):
    assert fixture["fixture"] == "synthetic_only"
    decision = timestamp(fixture["decision_at"])
    signal = timestamp(fixture["signal_available_at"])
    earliest = timestamp(fixture["earliest_execution_at"])
    available = [
        x for x in fixture["evidence"] if timestamp(x["available_at"]) <= decision
    ]
    assert available
    latest_evidence = max(available, key=lambda x: timestamp(x["available_at"]))
    assert timestamp(latest_evidence["available_at"]) <= min(signal, decision)
    assert max(signal, decision) < earliest
    assert fixture["active_config_id"] != fixture["draft_config_id"]
    cash_open = Decimal(fixture["starting_cash"])
    qty_open = fixture["starting_qty"]
    assert qty_open == 0, "This fixture marks flat starting positions only"
    target = fixture["target_qty"]
    limit = Decimal(fixture["max_price"])

    receipts = {}
    for scenario in fixture["scenarios"]:
        execution = timestamp(scenario["execution_at"])
        assert max(signal, decision) < execution and earliest <= execution
        price = Decimal(scenario["open_price"])
        qty_allowed = (
            0 if price > limit else min(scenario["available_qty"], target - qty_open)
        )
        events = one_record_per_fill(scenario["events"])
        assert all(
            Decimal(e["price"]) <= limit and Decimal(e["price"]) == price
            and e["qty"] > 0 and Decimal(e["fee"]) == Decimal(scenario["fee_per_fill"])
            for e in events
        )
        qty_executed = sum(e["qty"] for e in events)
        qty_close = qty_open + qty_executed
        cash_close = cash_open - sum(
            Decimal(e["price"]) * e["qty"] + Decimal(e["fee"]) for e in events
        )
        nav = cash_close + qty_close * price
        net_return_pct = ((nav / cash_open - 1) * 100).quantize(Decimal("0.01"))
        if price > limit:
            state = "NO_TRADE_PRICE_OUT_OF_BOUNDS"
        elif 0 < qty_executed < target - qty_open:
            state = "PARTIAL_REMAINDER_CANCELLED"
        else:
            raise AssertionError("Fixture must cover an over-limit open or partial fill")
        assert qty_executed == qty_allowed
        assert scenario["expected_evidence_id"] == latest_evidence["id"]
        assert scenario["expected_order_state"] == state
        assert scenario["expected_qty"] == qty_close
        assert Decimal(scenario["expected_cash"]) == cash_close
        assert Decimal(scenario["expected_nav"]) == nav
        assert Decimal(scenario["expected_net_return_pct"]) == net_return_pct
        receipts[scenario["name"]] = {
            "cash": str(cash_close), "qty": qty_close,
            "nav": str(nav), "return_pct": str(net_return_pct), "state": state
        }

    controls = fixture["negative_controls"]
    invalid_time = timestamp(controls["too_early_execution_at"])
    assert invalid_time < max(decision, signal) < earliest
    assert controls["future_revision_id"] not in {x["id"] for x in available}
    part_fill = next(
        s["events"][0] for s in fixture["scenarios"] if s["events"]
    )
    assert one_record_per_fill([part_fill, part_fill]) == [part_fill]
    conflict = {**part_fill, "qty": controls["conflicting_fill_qty"]}
    try:
        one_record_per_fill([part_fill, conflict])
    except ValueError:
        pass
    else:
        raise AssertionError("Same fill ID with different quantity must conflict")
    multi = fixture["multi_strategy"]
    for n in (1, 2):
        before = multi["positions"]
        deltas = multi[f"deltas_{n}"]
        assert before.keys() == deltas.keys()
        after = {key: qty + deltas[key] for key, qty in before.items()}
        assert min(after.values()) >= 0
        assert sum(after.values()) == multi[f"expected_target_{n}"]
        assert sum(deltas.values()) == multi[f"expected_net_delta_{n}"]
    return receipts


def stage_for(key):
    for prefix, stage, scope in (
        ("S01-", "P2", "政策、偏好、观点及判断边界"),
        ("S02-", "P2", "研究路径、证据与判断"),
        ("F03-", "P3", "因子研究，实际运行保持暂停"),
        ("S04-X", "P8", "单策略联验后推进合并及相关扩展"),
        ("S04-", "P4", "评分接收、组合建议与目标"),
        ("R", "P5", "独立风控"),
        ("X", "P5", "模拟执行、回执与账本"),
        ("S07-", "P6", "净值、成本与绩效"),
        ("S08-", "P6", "方法比较与采用证据"),
        ("D09-", "P1", "数据、证券身份及来源"),
        ("D00-", "P1", "运行、配置、接收及恢复"),
    ):
        if key.startswith(prefix):
            return stage, scope
    raise ValueError(f"Unmapped task {key}")


def check_and_write_task_map():
    rows = read_json(TASKS)
    assert len({r["feature_id"] for r in rows}) == len(rows) == 148
    assert len({r["task_id"] for r in rows}) == len(rows)
    assert Counter(r["section"] for r in rows) == {
        "01": 34, "02": 28, "03": 27, "04": 28, "05": 31
    }
    manual = MANUAL.read_text(encoding="utf-8")
    overrides = {
        "DEC-01": ("P2", "判断卡与价格条件"),
        "AUTO-01": ("P7", "自主运行，通过局部联验后启用"),
        "S01-10": ("P8", "P2先定义观点，P8才接实际融合"),
        "S02-19": ("P6", "根据验证与复盘反馈更新研究"),
        "S02-20": ("P7", "真实研究、评分及联合增量比较"),
        "D00-06": ("P0", "问题登记从盘点开始，随后各阶段维护"),
        "D00-12": ("P7", "完整链路验收"),
        "D00-11": ("P3", "因子批次登记"),
        "S01-13": ("P3", "因子采用证据"),
        "S04-15": ("P7", "真实评分到逐期目标"),
        "S04-16": ("P7", "真实评分复用增量"),
        "X16": ("P7", "真实目标及模拟联验"),
        "X17": ("P7", "执行与成本评价"),
        "S07-11": ("P8", "多策略归因与共享成本"),
        "S07-14": ("P7", "真实策略比较"),
        "S07-16": ("P7", "真实策略样本外核验"),
        "S08-07": ("P7", "已获准的影子评估"),
        "S08-09": ("P7", "实际漂移观察"),
    }
    mapped = []
    for r in rows:
        key = r["feature_id"]
        source_fields = r["six_fields"]
        assert {"输入", "处理", "输出", "异常", "验收", "顺序"} <= source_fields.keys()
        assert key + " " in manual
        stage, scope = overrides[key] if key in overrides else stage_for(key)
        mapped.append((
            r["section"], key, r["task_id"], stage, scope, source_fields["顺序"]
        ))
    with OUTLINE.open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(("板块", "原功能", "原任务", "主交付阶段", "阶段说明", "V1.2原顺序"))
        writer.writerows(mapped)
    return {
        "count": len(mapped),
        "by_section": dict(Counter(r[0] for r in mapped)),
        "by_stage": dict(Counter(r[3] for r in mapped))
    }


if __name__ == "__main__":
    results = {
        "status": "SYNTHETIC_ARCHITECTURE_CHECK_ONLY",
        "scenarios": check_fixture(read_json(HERE / "贯通案例.json")),
        "task_map": check_and_write_task_map()
    }
    print(json.dumps(results, ensure_ascii=False, indent=2))

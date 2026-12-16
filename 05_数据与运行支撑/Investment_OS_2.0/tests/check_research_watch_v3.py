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


if __name__ == "__main__":
    unittest.main()

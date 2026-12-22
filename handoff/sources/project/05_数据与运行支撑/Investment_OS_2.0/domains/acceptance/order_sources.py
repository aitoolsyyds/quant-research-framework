"""Independently compare displayed fills with validated 02 packets and 03 orders."""
from domains.control.contracts import _require
from domains.portal.execution import MISSING, SOURCE_KEYS, TRACE_KEYS


def verify_rows(view, orders, *, absent=()):
    """The same symbol or net target can belong to multiple strategies and runs."""
    combined = "account_sources_sha256" in view or view.get("source_ref") == "combined-account/1"
    for item in view["pages"].get("execution", ()):
        key = item["order_id"]
        shown = {k: item[k] for k in TRACE_KEYS if k in item}
        if key in absent:
            _require(not shown and (not combined or (not any(k in item for k in SOURCE_KEYS)
                     and item.get("missing_reason") == MISSING)), "DISPLAY_UNVERIFIED_PRIOR")
            continue
        if key not in orders or (not combined and not shown):
            continue
        record = orders[key]
        expected = dict(origin_strategy_id=record["strategy_id"], route=record["route"],
                        strategy_target_sha256=record["packet_sha256"],
                        strategy_receipt_sha256=record["receipt_sha256"],
                        order_report_sha256=record["report_sha256"])
        if record["score_ref"] is not None:
            expected["score_sha256"] = record["score_ref"]
        if record["judgment_ref"] is not None:
            expected["judgment_sha256"] = record["judgment_ref"]
        _require(shown == expected and item["instrument_id"] == record["instrument_id"]
                 and item.get("target_id") == record["target_id"]
                 and all(k in item for k in SOURCE_KEYS), "DISPLAY_STRATEGY_SOURCE")

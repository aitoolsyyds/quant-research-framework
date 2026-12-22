"""Read two Wave 24 runs, recalculate source economics and compare native books."""
from datetime import date
from decimal import Decimal, ROUND_HALF_UP
from fractions import Fraction
from hashlib import file_digest
from pathlib import Path
import json
import sqlite3
import sys

import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[4]


def read(path):
    return json.loads(path.read_bytes())


def checksum(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def read_events(directory, receipt):
    db = directory / "ledger.sqlite3"
    assert checksum(db) == receipt["ledger_sha256"]
    with sqlite3.connect(db.as_uri() + "?mode=ro", uri=True) as connection:
        assert connection.execute("PRAGMA quick_check").fetchone() == ("ok",)
        assert connection.execute("SELECT COUNT(*) FROM portfolio_runs").fetchone() == (1,)
        events = [json.loads(item[0]) for item in connection.execute(
            "SELECT snapshot FROM portfolio_events WHERE run_id=? ORDER BY seq", (receipt["run_id"],)
        )]
    assert events == read(directory / "03_book.json")["events"]
    assert len(events) == receipt["events"] and events[-1]["kind"] == "liquidate"
    return [{key: value for key, value in event.items()
             if key not in {"marks_ref", "ledger_id", "previous_ledger_id"}} for event in events]


def main(left, right):
    a, b = (read(path / "audit.json") for path in (left, right))
    assert a["protected_input_sha256"] == b["protected_input_sha256"]
    for ref in a["protected_input_sha256"].values():
        assert checksum(ROOT / ref["path"]) == ref["sha256"]
    case_rows = {(row["security_id"].split(":")[-1], row["score_month"]): row for row in a["cases"]}
    assert a["cases"] == b["cases"] and len(case_rows) == 7
    originals = [row for row in a["affected_windows"]]
    assert [row["window_order"] for row in originals] == [1, 3, 4, 5, 9, 10, 11, 18, 19, 20, 30, 32, 33, 34]
    masks = lambda value: [{key: val for key, val in row.items() if key != "native_receipt"}
                           for row in value["affected_windows"]]
    assert masks(a) == masks(b)
    assert originals[9]["candidate_native_result"] == "REFUSED OPEN_MISSING_OR_ZERO_VOLUME:SHARADAR:191955"

    close_and_cash = {}
    for (sid, month), case in case_rows.items():
        start = date.fromisoformat(case["original_label"]["entry_at"][:10])
        end = date.fromisoformat(case["original_label"]["exit_at"][:10])
        q = pq.read_table(ROOT / a["open_price_source"]["path"],
                          columns=["date", "open", "volume", "zero_volume"],
                          filters=[("permaticker", "=", int(sid)), ("date", "in", [start, end])]).to_pylist()
        opens = {row["date"]: Fraction(str(row["open"])) for row in q
                 if row["volume"] > 0 and row["zero_volume"] is False}
        assert case["original_label"]["label_status"] == "action_unresolved"
        assert not case["original_label"]["forward_return"] and case["cash_credited_to_account_at"] is None
        assert case["historical_first_intake_at"] is None and not case["official_frozen_label_replace"]
        key = f"{sid}/{month}"
        if end in opens:
            result = opens[end] / opens[start] - 1
            assert Fraction(case["economics"]["open_to_open_fraction"]) == result
            close_and_cash[key] = str(result)
        else:
            assert case["native_exit_gate"]["reason"] == f"OPEN_MISSING_OR_ZERO_VOLUME:SHARADAR:{sid}"
            if case["cash_claim_usd"]:
                result = Fraction(case["cash_claim_usd"]) / opens[start] - 1
                assert Fraction(case["economics"]["claim_only_return_fraction"]) == result
                close_and_cash[key] = str(result)
    assert close_and_cash == {"123496/201907": "-384/521", "123496/201908": "27/548",
                              "123498/202010": "-74633/103633", "191767/201801": "1/269",
                              "194343/202006": "-51/251", "195395/201811": "1/239"}
    odd_share = case_rows["123496", "201907"]
    assert Fraction("5.48") / Fraction("10.42") - 1 == Fraction(
        odd_share["illustrative_single_odd_old_share_return_fraction"]) == Fraction(-247, 521)

    folders = {}
    for x, y in zip(originals, b["affected_windows"], strict=True):
        if x.get("candidate_native_result") == "PASS_ISOLATED_RESEARCH":
            folders[f"window_{x['window_order']:02d}"] = (x["native_receipt"], y["native_receipt"])
    assert set(folders) == {"window_32", "window_33", "window_34"}
    folders["dmtk_single_month_control"] = (a["dmtk_single_month_control"]["native_receipt"],
                                            b["dmtk_single_month_control"]["native_receipt"])
    for folder, (one, two) in folders.items():
        first, second = (read_events(run / folder, receipt) for run, receipt in ((left, one), (right, two)))
        assert first == second
        assert one["affected_security_fills"] == two["affected_security_fills"]
        for item in one["affected_security_fills"]:
            qty, price = Decimal(item["quantity"]), Decimal(item["modeled_open_usd"])
            assert (qty * price).quantize(Decimal(".01"), rounding=ROUND_HALF_UP) == Decimal(item["notional"])
    dmtk = folders["dmtk_single_month_control"][0]
    buy, sell = dmtk["affected_security_fills"]
    assert buy["side"] == "buy" and sell["side"] == "sell" and buy["quantity"] == sell["quantity"]
    assert Decimal(sell["notional"]) - Decimal(buy["notional"]) - Decimal(buy["fee"]) - Decimal(sell["fee"]) == Decimal("4.72")
    return {"checked_windows": len(originals), "checked_label_keys": len(case_rows),
            "protected_inputs": len(a["protected_input_sha256"]), "cash_or_price_fractions": close_and_cash,
            "native_sqlite_reopens": 2 * len(folders), "matched_event_business_fields": list(folders),
            "dmtk_modeled_seat_cash_net_fees_usd": "4.72",
            "excluded_from_cross_run_comparison": ["binding-path-based references", "run and chained event digests"]}


if __name__ == "__main__":
    first, second = (HERE / leaf for leaf in sys.argv[1:])
    print(json.dumps(main(first, second), indent=2))

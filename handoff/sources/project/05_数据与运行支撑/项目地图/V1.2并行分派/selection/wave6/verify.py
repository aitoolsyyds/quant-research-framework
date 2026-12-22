"""Recheck prices against frozen rows and value manually transcribed integer lots exactly."""
from collections import Counter
from datetime import date
from fractions import Fraction as F
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path
import sys

import pyarrow.parquet as pq


HERE = Path(__file__).resolve().parent
PRICE_SHA = "f82a4727b8366b9b51b83dffac85637e2b8d7d20dd2bd1408017a7870c0390d3"
# period, target, recipient, entry day, mark day, nominal opens, legal whole-share
# lot, nominal base cash after fixed fees, nominal dividend per recipient, mark basis
MANUAL = [
    ("202104", 124375, 199327, "2021-05-03", "2021-06-01", "14.43", "105.30", 10000, 1393, "0", "1.34", "1"),
    ("202104", 165896, 195399, "2021-05-03", "2021-06-01", "219.00", "179.07", 25000, 3009, "199.90", "0", "1"),
    ("202104", 199000, 196247, "2021-05-03", "2021-06-01", "60.25", "422.37", 5000, 359, "28", "0", "1"),
    ("202105", 187458, 191005, "2021-06-01", "2021-07-01", "171.47", "208.17", 80, 33, "80", "0", "1"),
    ("202105", 198280, 198834, "2021-06-01", "2021-07-01", "15.39", "561.91", 2500, 57, "2.10", "0", "1"),
    ("202105", 199854, 199641, "2021-06-01", "2021-07-01", "47.95", "14.33", 2500, 7507, "0", "0.15", "1"),
    ("202106", 119241, 196953, "2021-07-01", "2021-08-02", "30.57", "44.80", 10000, 6603, "0", "0", "1"),
    ("202106", 197642, 124621, "2021-07-01", "2021-08-02", "183.87", "57.05", 10000, 21243, "60", "0", "0.5"),
]


def check(condition, reason):
    if not condition:
        raise ValueError(reason)


def case_key(row):
    return row["period"], row["security_id"]


def verify(report, prices, remaining_notes):
    overlays = report["overlays"]
    inventory = report["inventory"]
    rows = {case_key(row): row for row in overlays}
    check(len(rows) == len(overlays) == len(MANUAL), "Wrong number of unique marks")
    proof = []
    for period, target, receiver, entry, expiry, buy, mark, old, new, cash, div, scale in MANUAL:
        sid = f"SHARADAR:{target}"
        row = rows[period, sid]
        q_in, q_out = prices[target, entry], prices[receiver, expiry]
        check(row["recipient"]["security_id"] == f"SHARADAR:{receiver}"
              and row["entry_at"] == entry + "T13:30:00+00:00"
              and row["horizon_exit_at"] == expiry + "T13:30:00+00:00"
              and row["target_entry_open_evidence"]["frozen_source_row"] == q_in
              and row["recipient_exit_open_evidence"]["frozen_source_row"] == q_out
              and row["original_label_status"] == "action_unresolved"
              and row["original_forward_return"] is None, f"{sid} bad original boundary or evidence")
        observed_scale = F(str(q_out["closeunadj"])) / F(str(q_out["close"]))
        check(F(str(q_in["open"])) == F(buy) and observed_scale == F(scale)
              and F(str(q_out["open"])) * observed_scale == F(mark)
              and not q_in["zero_volume"] and not q_out["zero_volume"]
              and q_in["field_issue_mask"] == q_out["field_issue_mask"] == 0,
              f"{sid} bad raw quote or nominal conversion")
        stock = new * F(mark)
        dividend = new * F(div)
        cash_lot = old * F(cash)
        capital = old * F(buy)
        horizon = stock + dividend + cash_lot
        expected_return = horizon / capital - 1
        check((row["theoretical_exact_lot_in_nominal_target_units"],
               row["theoretical_exact_lot_in_nominal_recipient_units"]) == (old, new)
              and F(row["nominal_recipient_units_per_nominal_target"]) == F(new, old)
              and F(row["frozen_recipient_units_per_frozen_target"]) == F(new, old) * F(scale)
              and F(row["economic_value_per_frozen_target_at_horizon"]) == horizon / old
              and F(row["recipient_stock_economic_value_per_frozen_target"]) == stock / old
              and F(row["recipient_dividend_economic_value_per_frozen_target"]) == dividend / old
              and F(row["merger_cash_economic_value_per_frozen_target"]) == F(cash)
              and abs(F(row["economic_return_decimal"]) - expected_return) < F(1, 10**37),
              f"{sid} incorrect consideration or exact-lot arithmetic")
        check(all(row[k] is None for k in ("cash_credited_at", "cash_available_to_reinvest_at",
                                           "securities_delivered_at", "executed_exit_at",
                                           "account_specific_cash_in_lieu")), f"{sid} unsupported availability")
        proof.append({
            "period": period, "security_id": sid, "buy_lot_usd": str(capital),
            "recipient_nominal_open": mark, "mark_stock_lot_usd": str(stock),
            "merger_cash_lot_usd": str(cash_lot), "dividend_lot_usd": str(dividend),
            "horizon_value_exact_per_target_usd": str(horizon / old),
            "return_exact_fraction": str(expected_return),
        })

    pra = rows["202105", "SHARADAR:187458"]["quarantined_target_exit_quote"]
    check(pra == prices[187458, "2021-07-01"] and pra["open"] == 165.21 and
          all(row["quarantined_target_exit_quote"] is None for k, row in rows.items()
              if k != ("202105", "SHARADAR:187458")), "Invalid quarantine evidence")
    remaining = inventory["remaining"]
    unresolved = {case_key(row) for row in remaining}
    ordinary = {case_key(row) for row in remaining if row["route"] == "bind_action_amount_units_entitlement_and_timing"}
    check(len(unresolved) == len(remaining) == 62 and not unresolved & rows.keys() and
          ordinary == {case_key(row) for row in remaining_notes["ordinary_seats"]},
          "Bad remaining coverage or overlapping supplements")
    check(Counter(row["period"] for row in remaining) == {"202104": 7, "202105": 28, "202106": 27}
          and inventory["eligible_denominators"] == {"202104": 2848, "202105": 2913, "202106": 2957}
          and inventory["original_valid_counts"] == {"202104": 2833, "202105": 2879, "202106": 2925}
          and inventory["economically_marked_after_19"] == 8656
          and inventory["full_same_pool_return"] is None, "Bad benchmark denominator or completion status")
    return proof


def main():
    first_path, second_path = map(Path, sys.argv[1:])
    raw = first_path.read_bytes()
    check(raw == second_path.read_bytes(), "Independent rerun output differs")
    report = json.loads(raw)
    references = report["input_references"]
    all_refs = [ref for key, ref in references.items() if key != "label_files"]
    all_refs.extend(references["label_files"].values())
    for reference in all_refs:
        bound = Path(reference["path"]).read_bytes()
        check(sha256(bound).hexdigest() == reference["sha256"], f"Input drift {reference['path']}")

    price_bytes = Path(references["quotes"]["path"]).read_bytes()
    check(sha256(price_bytes).hexdigest() == PRICE_SHA, "Unexpected frozen price table")
    ids = sorted({sid for _, old, new, *_ in MANUAL for sid in (old, new)})
    days = sorted({date.fromisoformat(day) for row in MANUAL for day in row[3:5]})
    actual = pq.read_table(BytesIO(price_bytes),
                           columns=["permaticker", "date", "ticker", "open", "close", "closeunadj",
                                    "volume", "zero_volume", "field_issue_mask"],
                           filters=[("permaticker", "in", ids), ("date", "in", days)],
                           use_threads=False, pre_buffer=False).to_pylist()
    prices = {(row["permaticker"], row["date"].isoformat()): dict(row, date=row["date"].isoformat())
              for row in actual}
    check(len(actual) == len(prices), "Ambiguous prices in independent read")
    notes = json.loads((HERE / "remaining_ordinary.json").read_text())
    proof = verify(report, prices, notes)
    print(json.dumps({"status": "PASS", "input_hashes_reopened": len(all_refs),
                      "byte_identical_replay_sha256": sha256(raw).hexdigest(),
                      "whole_lots_verified": len(proof), "independent_exact_arithmetic": proof}, indent=2))


if __name__ == "__main__":
    main()

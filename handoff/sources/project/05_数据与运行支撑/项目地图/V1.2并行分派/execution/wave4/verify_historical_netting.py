"""Check the combined book independently against both native SQLite files and a synthetic cross."""
import argparse
from contextlib import closing
from copy import deepcopy
from decimal import Decimal
from fractions import Fraction
from hashlib import sha256
import json
from pathlib import Path
import sqlite3

from historical_netting import HERE, POLICY, PROJECT, SCOPE, combine, document, hash_body, net_symbol, write
from historical_portfolio import events_for

FIRST = "2021-05-03T13:30:00+00:00"
SECOND = "2021-06-01T13:30:00+00:00"
LAST = "2021-07-01T13:30:00+00:00"
NS = "SHARADAR:900001"
OTHER = "SHARADAR:900002"


def read(path):
    return json.loads(path.read_bytes())


def sha(path):
    return sha256(path.read_bytes()).hexdigest()


def book_from_sqlite(entry):
    path = PROJECT / entry["sqlite"]["path"]
    assert sha(path) == entry["sqlite"]["sha256"]
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        rows = db.execute("SELECT seq, snapshot FROM portfolio_events WHERE run_id=? ORDER BY seq",
                          (entry["run_id"],)).fetchall()
        assert [seq for seq, _ in rows] == list(range(len(rows)))
    return [json.loads(s) for _, s in rows]


def split_into_states(snapshot):
    return Fraction(snapshot["cash"]), Fraction(snapshot.get("fees", snapshot.get("fees_to_date"))), {
        name: Fraction(quantity) for name, quantity in snapshot["positions"].items()
    }, Fraction(snapshot.get("nav", snapshot.get("nav_exact")))


def verify_real(manifest, run):
    book = read(run / "combined_book.json")
    ledger = read(run / "combined_04_ledger_input.json")
    report = read(run / "combined_04_report.json")
    books = {name: book_from_sqlite(entry) for name, entry in manifest["sources"].items()}
    assert book["policy"] == manifest["policy"] == POLICY
    assert book["scope"] == SCOPE and ledger["source_ledger_sha256"] == document(book)[1]
    assert report["ledger_snapshot_sha256"] == document(ledger)[1]
    assert report["source_ledger_id"] == ledger["source_ledger_id"] == book["events"][-1]["ledger_id"]
    count, previous, gross_turnover = 0, None, Fraction()
    period_checks = []
    for i, row in enumerate(book["events"]):
        snapshots = {name: events[i] for name, events in books.items()}
        assert row["previous_ledger_id"] == previous
        assert row["event_upper_seq"] == i
        previous = row["ledger_id"]
        assert previous == hash_body({name: val for name, val in row.items() if name != "ledger_id"})
        assert not row["overlaps"] and not row["modeled_internal_transfers"]
        assert all(Fraction(value) == 0 for value in row["bridge"].values())
        positions, shares_by_fill = {}, {}
        combined_cash = combined_fees = combined_nav = Fraction()
        for owner, snapshot in snapshots.items():
            assert row["source_ledger_ids"][owner] == snapshot["ledger_id"]
            assert row["kind"] == snapshot["kind"] and row["as_of"] == snapshot["as_of"]
            cash, fees, held, nav = split_into_states(snapshot)
            assert (cash, fees, held, nav) == split_into_states(row["strategies"][owner]["native"])
            assert (cash, fees, held, nav) == split_into_states(row["strategies"][owner]["net_modeled"])
            combined_cash += cash
            combined_fees += fees
            combined_nav += nav
            for key, qty in held.items():
                positions[key] = positions.get(key, Fraction()) + qty
            for fill in snapshot.get("fills", []):
                gross_turnover += Fraction(fill["notional"])
                key = fill["security_id"]
                shares_by_fill[owner, key] = (Fraction(fill["quantity"]) * (1 if fill["side"] == "buy" else -1),
                                             Fraction(fill["notional"]), Fraction(fill["fee"]))
        assert split_into_states(row["account"]) == (combined_cash, combined_fees, positions, combined_nav)
        assert row["account_native_sum"] == row["account"]
        assert len(shares_by_fill) == row["native_fill_count"] == len(row["modeled_external_fills"])
        for fill in row["modeled_external_fills"]:
            assert len(fill["strategies"]) == 1
            owner, allocation = next(iter(fill["strategies"].items()))
            expected = shares_by_fill.pop((owner, fill["security_id"]))
            assert (Fraction(fill["signed_quantity"]), Fraction(allocation["notional"]),
                    Fraction(allocation["fee"])) == expected
        assert not shares_by_fill
        count += row["native_fill_count"]
        period_checks.append({"event": i, "as_of": row["as_of"], "kind": row["kind"],
                              "instruments_held": len(positions), "native_fills": row["native_fill_count"],
                              "cash": row["account"]["cash"], "fees": row["account"]["fees"],
                              "nav": row["account"]["nav"]})
    assert report["opening_nav"] == "2000.00" and report["closing_nav"] == "1709.01"
    assert report["fees"] == "6.64" and report["net_return_pct"] == "-14.54950000"
    assert count == 92 and len(period_checks) == 8
    return {"status": "PASS", "event_cash_positions_fees_nav_checks": len(period_checks) * 4,
            "native_fills_reconciled": count, "gross_open_notional_usd": str(Decimal(gross_turnover.numerator)
                                                                           / Decimal(gross_turnover.denominator)),
            "same_open_overlap_groups": 0, "opposite_groups": 0, "rounds": period_checks}


def synthetic_native(owner, before, after):
    config = {
        "scope": SCOPE, "account_id": owner, "currency": "USD", "starting_cash": "1000.00", "fee_bps": 10,
        "max_positions": 1, "matching": "modeled_complete_fill_at_observed_open", "price_basis": "vendor_split_normalized",
        "effective_at": "2021-04-30T20:00:00+00:00", "strategy_id": owner,
    }
    prices = {NS: "10.00", OTHER: "20.00"}
    quote_ref, report_ref = "synthetic-price", "synthetic-labels"
    packet = {"config": config, "source_bindings": {"sha256": quote_ref}, "research_report_sha256": report_ref,
              "periods": []}
    for index, (start, stop, choice) in enumerate(((FIRST, SECOND, before), (SECOND, LAST, after))):
        target = {
            "publisher": "02", "scope": SCOPE, "schema_version": "V1.2.02.historical_target.v1",
            "target_kind": "PORTFOLIO_WEIGHTS", "strategy_id": owner, "currency": "USD",
            "decision_at": ["2021-04-30T20:05:00+00:00", "2021-05-31T20:05:00+00:00"][index],
            "earliest_execution_at": start, "expires_at": start.replace("13:30", "20:00"),
            "cash_weight": "0.2", "positions": [{"security_id": choice, "target_weight": "0.8"}],
        }
        opening = {choice: prices[choice]}
        if index:
            opening[before] = prices[before]
        ending = {choice: prices[choice]}
        packet["periods"].append({
            "target": {"target": target, "target_id": hash_body(target), "status": "TARGET"},
            "open_at": start, "close_at": stop, "open_prices": opening, "close_prices": ending,
            "cash_per_unit": {choice: "0.00"}, "open_ref": hash_body([quote_ref, start, opening]),
            "close_ref": hash_body([quote_ref, stop, ending, report_ref]),
        })
    return {"run_id": hash_body(packet), "config": config, "events": events_for(packet)}


def verify_synthetic():
    books = {"alpha": synthetic_native("alpha", NS, OTHER), "beta": synthetic_native("beta", OTHER, NS)}
    combined = combine(books, "synthetic_two_symbol")
    swap = combined["events"][3]
    assert len(swap["overlaps"]) == len(swap["modeled_internal_transfers"]) == 2
    assert {item["direction"] for item in swap["overlaps"]} == {"opposite"}
    cross_value = sum(Fraction(item["notional"]) for item in swap["modeled_internal_transfers"])
    assert {item["fee"] for item in swap["modeled_internal_transfers"]} == {"0.00"}
    assert cross_value == Fraction("1596.16")
    assert [item["notional"] for item in swap["modeled_external_fills"]] == ["1.28", "1.28"]
    assert [item["fee"] for item in swap["modeled_external_fills"]] == ["0.00", "0.00"]
    assert combined["events"][-1]["account"]["positions"] == {}
    assert Fraction(combined["events"][-1]["bridge"]["native_fees_minus_net"]) == 4 * Fraction("0.80")

    zero, transfers = net_symbol(NS, {"alpha": Decimal("2"), "beta": Decimal("-2")},
                                 Decimal("12"), Decimal("0.001"), "fixture-zero")
    assert zero is None and len(transfers) == 1 and Decimal(transfers[0]["notional"]) == 24
    same, none = net_symbol(NS, {"alpha": Decimal("3"), "beta": Decimal("2")},
                           Decimal("15.29"), Decimal("0.001"), "fixture-same")
    assert not none and Decimal(same["signed_quantity"]) == 5
    assert same["strategies"]["alpha"]["fee"] == "0.05" and same["strategies"]["beta"]["fee"] == "0.03"
    assert sum(Fraction(row["notional"]) for row in same["strategies"].values()) == Fraction(same["notional"])
    assert net_symbol(NS, {"beta": Decimal("2"), "alpha": Decimal("3")},
                      Decimal("15.29"), Decimal("0.001"), "fixture-same") == (same, none)

    def rejects(label, change, reason):
        broken = deepcopy(books)
        change(broken["beta"])
        try:
            combine(broken, "synthetic_" + label)
        except ValueError as error:
            assert str(error).startswith(reason), error
        else:
            raise AssertionError("failure was accepted: " + label)
        return label

    rejected = [
        rejects("wrong_currency", lambda book: book["config"].update(currency="AUD"), "INCOMPATIBLE_RESEARCH_CONFIG"),
        rejects("different_window", lambda book: book["events"][1].update(as_of=SECOND), "ALIGNED_SOURCE_WINDOW_REQUIRED"),
        rejects("shared_quote_conflict", lambda book: book["events"][3]["price_grid"].update({NS: "10.01"}),
                "COMMON_OPEN_PRICE_CONFLICT"),
        rejects("bad_cash", lambda book: book["events"][0].update(cash="1000.01"), "NATIVE_REPLAY_DIVERGENCE"),
    ]
    return {"scope": "synthetic_only", "crossed_symbols": [item["security_id"] for item in swap["overlaps"]],
            "crosses": swap["modeled_internal_transfers"], "swap_residual_fills": swap["modeled_external_fills"],
            "terminal_bridge": combined["events"][-1]["bridge"], "zero_net_external_fills": int(zero is not None),
            "same_direction_cents": same["strategies"], "rejected": rejected}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--actual", type=Path, required=True)
    parser.add_argument("--reproduction", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    output = args.out.resolve()
    assert output.is_relative_to(HERE)
    outputs = ("combined_book.json", "combined_04_ledger_input.json", "combined_04_report.json")
    same = {name: sha(args.actual / name) for name in outputs}
    assert same == {name: sha(args.reproduction / name) for name in outputs}
    result = {"status": "PASS", "reproduction_sha256": same,
              "historical": verify_real(read(args.manifest), args.actual), "synthetic": verify_synthetic()}
    write(output, result)
    print(json.dumps({"status": result["status"], "historical_checks": result["historical"]["event_cash_positions_fees_nav_checks"],
                      "synthetic_crossed_symbols": result["synthetic"]["crossed_symbols"], "identical_artifacts": len(same)}))


if __name__ == "__main__":
    main()

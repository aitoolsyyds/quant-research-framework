"""Independently verify target rankings, reopened SQLite and the netting cash bridge."""
import argparse
from collections import defaultdict
from fractions import Fraction
from hashlib import sha256
import json
from pathlib import Path
import sqlite3

import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
CONTRACT = PROJECT / "因子研究与量化选股/中控/新中控接手_2026-12-01/首批正式执行合同_v1.json"
R = Fraction


def read(path):
    return json.loads(path.read_bytes())


def capped_cents(value):
    return R((value * 100 + R(1, 2)) // 1, 100)


def file_hash(path):
    return sha256(path.read_bytes()).hexdigest()


def by_security(rows):
    return {key: R(value) for key, value in rows.items()}


def ensure_rankings(scan):
    input_ref = read(CONTRACT)["inputs"]["scores"]
    source = Path(input_ref["path"])
    assert file_hash(source) == input_ref["sha256"]
    rows = read(scan / "targets.json")
    pair = {(entry["receipt"]["factor_id"], entry["receipt"]["period_id"]): entry["envelope"] for entry in rows}
    ranking = defaultdict(list)
    raw = pq.read_table(source, columns=["factor_id", "period_id", "security_id", "score"], use_threads=False,
                        filters=[("period_id", "in", sorted({each[1] for each in pair}))]).to_pylist()
    for row in raw:
        ranking[row["factor_id"], row["period_id"]].append((row["score"], row["security_id"]))
    for key, target in pair.items():
        observed = [item["security_id"] for item in target["target"]["positions"]]
        names = [name for _, name in sorted(ranking[key], key=lambda item: (-item[0], item[1]))[:10]]
        assert observed == names, key
    return len(pair), len(raw)


def read_native(path, run_id):
    with sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True) as db:
        assert db.execute("PRAGMA quick_check").fetchall() == [("ok",)]
        records = db.execute("SELECT seq,snapshot FROM portfolio_events WHERE run_id=? ORDER BY seq", (run_id,)).fetchall()
        assert [row[0] for row in records] == list(range(len(records))) and len(records) == 8
        assert db.execute("SELECT COUNT(*) FROM portfolio_runs").fetchall() == [(1,)]
    return [json.loads(raw) for _, raw in records]


def check_events(value, native):
    marks = {}
    holdings = {owner: defaultdict(R) for owner in native}
    cash = {owner: R(0) for owner in native}
    fees = {owner: R(0) for owner in native}
    before, net, group_receipts, checked = 0, 0, [], set()
    for i, entry in enumerate(value["book"]["events"]):
        source = {owner: records[i] for owner, records in native.items()}
        moves = defaultdict(dict)
        if i == 0:
            cash.update({owner: R(item["cash"]) for owner, item in source.items()})
        for owner, snapshot in source.items():
            assert entry["source_ledger_ids"][owner] == snapshot["ledger_id"]
            assert (entry["as_of"], entry["kind"]) == (snapshot["as_of"], snapshot["kind"])
            cash[owner] += sum(by_security(snapshot.get("cash_distributions", {})).values())
            marks.update(by_security(snapshot.get("price_grid", snapshot["marks"])))
            for fill in snapshot.get("fills", []):
                name = fill["security_id"]
                qty = R(fill["quantity"])
                moves[name][owner] = qty if fill["side"] == "buy" else -qty
                before += 1
        cross = {row["security_id"]: row for row in entry["modeled_internal_transfers"]}
        market = {row["security_id"]: row for row in entry["modeled_external_fills"]}
        assert len(cross) == len(entry["modeled_internal_transfers"])
        assert len(market) == len(entry["modeled_external_fills"])
        net += len(market)
        for symbol, deltas in moves.items():
            residual = dict(deltas)
            bid_ask_offset = min(sum(max(q, 0) for q in deltas.values()),
                                 sum(max(-q, 0) for q in deltas.values()))
            if bid_ask_offset:
                transfer = cross[symbol]
                buyer, seller = (key for key, q in deltas.items() if q > 0), (key for key, q in deltas.items() if q < 0)
                assert (transfer["buyer"], transfer["seller"]) == (next(buyer), next(seller))
                assert R(transfer["quantity"]) == bid_ask_offset and R(transfer["fee"]) == 0
                assert R(transfer["notional"]) == capped_cents(bid_ask_offset * marks[symbol])
                assert transfer["transfer_id"] not in checked
                checked.add(transfer["transfer_id"])
                b, s, amount = transfer["buyer"], transfer["seller"], R(transfer["notional"])
                cash[b] -= amount
                cash[s] += amount
                holdings[b][symbol] += bid_ask_offset
                holdings[s][symbol] -= bid_ask_offset
                residual[b] -= bid_ask_offset
                residual[s] += bid_ask_offset
            net_units = sum(deltas.values())
            if net_units:
                receipt = market[symbol]
                assert receipt["fill_id"] not in checked
                checked.add(receipt["fill_id"])
                sign = 1 if net_units > 0 else -1
                fee, notional = R(receipt["fee"]), R(receipt["notional"])
                assert R(receipt["signed_quantity"]) == net_units
                assert notional == capped_cents(abs(net_units) * marks[symbol])
                assert fee == capped_cents(notional / 1000)
                allocs = receipt["strategies"]
                assert set(allocs) == {owner for owner, quantity in residual.items() if quantity}
                assert sum(R(row["fee"]) for row in allocs.values()) == fee
                assert sum(R(row["notional"]) for row in allocs.values()) == notional
                for owner, row in allocs.items():
                    assert sign * R(row["quantity"]) == residual[owner]
                    holdings[owner][symbol] += residual[owner]
                    cash[owner] -= sign * R(row["notional"]) + R(row["fee"])
                    fees[owner] += R(row["fee"])
            if len(deltas) == 2:
                group_receipts.append({"as_of": entry["as_of"], "security_id": symbol,
                                       "net_units": market.get(symbol, {}).get("signed_quantity", "0"),
                                       "market_fee": market.get(symbol, {}).get("fee", "0.00"),
                                       "internal": cross.get(symbol)})
        sum_holdings, summed_nav = defaultdict(R), R(0)
        for owner, holdings_at in holdings.items():
            positive = {key: qty for key, qty in holdings_at.items() if qty}
            assert positive == by_security(source[owner]["positions"])
            sleeve = entry["strategies"][owner]["net_modeled"]
            expected_nav = cash[owner] + sum(qty * marks[key] for key, qty in positive.items())
            assert (R(sleeve["cash"]), R(sleeve["fees"]), by_security(sleeve["positions"]), R(sleeve["nav"])) == (
                cash[owner], fees[owner], positive, expected_nav)
            summed_nav += expected_nav
            for key, qty in positive.items():
                sum_holdings[key] += qty
        account = entry["account"]
        assert (R(account["cash"]), R(account["fees"]), by_security(account["positions"]), R(account["nav"])) == (
            sum(cash.values()), sum(fees.values()), sum_holdings, summed_nav)
    assert before - net == 3 and len(group_receipts) == 3
    assert [item["net_units"] for item in group_receipts] == ["0.015416", "-0.000222", "-0.007137"]
    assert [item["internal"]["notional"] for item in group_receipts if item["internal"]] == ["4.15", "9.71"]
    return before, net, group_receipts


def run(base, result_path):
    first, repeat = (read(base / name) for name in ("first_run.json", "replay_run.json"))
    assert (first["status"], repeat["status"]) == ("NEW", "REPLAYED")
    assert first["run_id"] == repeat["run_id"] and first["sqlite_sha256"] == repeat["sqlite_sha256"]
    assert first["payload_sha256"] == repeat["payload_sha256"]
    assert set(repeat["reopened_native_unchanged"]) == {"Mom12m", "AssetGrowth"}
    actual = base / "actual"
    for filename, digest in repeat["sqlite_sha256"].items():
        assert file_hash(actual / filename) == digest
    with sqlite3.connect((actual / "combined.sqlite3").as_uri() + "?mode=ro", uri=True) as db:
        stored_rows = db.execute("SELECT run_id,payload,payload_sha256 FROM replay").fetchall()
        assert len(stored_rows) == 1
        run_id, text, digest = stored_rows[0]
        assert run_id == first["run_id"] and sha256(text.encode()).hexdigest() == digest
        value = json.loads(text)
    for name, file in (("book", "combined_book.json"), ("ledger_04", "combined_04_input.json"),
                       ("report_04", "combined_04_report.json"), ("native_04_reports", "native_04_reports.json")):
        assert read(actual / file) == value[name]
    native = {name: read_native(actual / (name + ".sqlite3"), run_id) for name, run_id in repeat["source_runs"].items()}
    before, net, groups = check_events(value, native)
    terminal = value["book"]["events"][-1]
    assert terminal["bridge"] == {"net_cash_minus_native": "0.04", "native_fees_minus_net": "0.03",
                                  "signed_notional_rounding_delta": "0.01"}
    assert value["report_04"]["closing_nav"] == "2021.52" and value["report_04"]["fees"] == "7.18"
    assert sum(R(report["closing_nav"]) for report in value["native_04_reports"].values()) == R("2021.48")
    assert sum(R(report["fees"]) for report in value["native_04_reports"].values()) == R("7.21")
    rank_count, score_count = ensure_rankings(base / "target_scan")
    output = {"status": "PASS", "native_fills": before, "modeled_net_fills": net, "same_open_groups": groups,
              "account_field_checks": len(value["book"]["events"]) * 4, "rankings_verified": rank_count,
              "canon_scores": score_count, "repeat_sqlite_hashes_equal": True, "native_04_summation_verified": True}
    with result_path.open("x") as handle:
        json.dump(output, handle, indent=2)
        handle.write("\n")
    print(json.dumps({"status": "PASS", "native_fills": before, "modeled_net_fills": net, "rankings": rank_count}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    result_path = parser.parse_args().output.resolve()
    assert result_path.is_relative_to(HERE)
    run(HERE, result_path)
